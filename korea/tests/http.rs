//! Serwer z jednym serwisem HTTP (`Server::serve_http`): serwis dostaje każde żądanie, połączenia
//! trzymają się granic (`Limits`), a zamknięcie jest łagodne.

#![cfg(not(target_arch = "wasm32"))]

use std::convert::Infallible;
use std::future::Ready;
use std::net::SocketAddr;
use std::num::NonZeroU32;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};
use std::time::{Duration, Instant};

use bytes::Bytes;
use connectrpc::client::{ClientTransport, Http2Connection, SharedHttp2Connection, full_body};
use http_body_util::BodyExt;
use korea::envelope::{Envelope, Variables};
use korea::server::{Limits, Server, ServerEnvelope, ServerError};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::sync::oneshot;
use tokio::task::JoinHandle;

/// Ścieżka, na której ciało odpowiedzi czeka na koniec ciała żądania.
const HOLD: &str = "/hold";

/// Ścieżka, na której odpowiedzią jest adres dzwoniącego.
const PEER: &str = "/peer";

/// Serwis, który odpowiada metodą i ścieżką żądania.
#[derive(Clone, Default)]
struct Mirror {
    /// Ścieżki żądań, które serwis dostał, po kolei.
    done: Arc<Mutex<Vec<String>>>,
}

impl<B> tower_service::Service<http::Request<B>> for Mirror
where
    B: http_body::Body<Data = Bytes> + Send + 'static,
{
    type Response = http::Response<axum::body::Body>;
    type Error = Infallible;
    type Future = Ready<Result<Self::Response, Infallible>>;

    fn poll_ready(&mut self, _: &mut Context<'_>) -> Poll<Result<(), Infallible>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, request: http::Request<B>) -> Self::Future {
        let path = request.uri().path().to_owned();
        self.done.lock().unwrap().push(path);
        let body = if request.uri().path() == HOLD {
            let ended = request.into_body().collect();
            let held = futures::stream::once(async move {
                let ended = ended.await.map_err(|_| std::io::Error::other("a body"));
                ended.map(|_| "held")
            });
            axum::body::Body::from_stream(held)
        } else if request.uri().path() == PEER {
            let peer = request.extensions().get::<connectrpc::server::PeerAddr>();
            peer.expect("the server names the peer")
                .0
                .to_string()
                .into()
        } else {
            format!("{} {}", request.method(), request.uri().path()).into()
        };
        std::future::ready(Ok(http::Response::new(body)))
    }
}

const PATIENCE: Duration = Duration::from_secs(10);

/// Błąd wywołania, którego serwer nie przyjął, bo zamyka połączenie przez `GOAWAY` bez błędu: klient
/// jeszcze go nie wysłał albo jego strumień ma numer wyższy niż ostatni przyjęty z `GOAWAY`. Takie
/// wywołanie można ponowić. Ucięte w toku ma inny błąd.
const UNSENT: &str = "connection error received: not a result of an error";

/// Granice, w których mieszczą się wszystkie testy poza tym, który sprawdza daną granicę.
const LIMITS: Limits = Limits {
    connections: 4,
    wait: Duration::from_millis(200),
    streams: NonZeroU32::new(8).unwrap(),
    stream_window: 16 * 1024,
    connection_window: 128 * 1024,
    header_list: 8 * 1024,
    socket_buffer: 64 * 1024,
    preface: PATIENCE,
    idle: Duration::from_secs(60),
};

/// Działający serwer z [`Mirror`]: adres, koniec i wynik.
struct Serving {
    address: SocketAddr,
    stop: oneshot::Sender<()>,
    served: JoinHandle<Result<(), ServerError>>,
    mirror: Mirror,
}

impl Serving {
    async fn start(limits: Limits) -> Self {
        let envelope = ServerEnvelope::read(&Variables::from_pairs([
            ("KOREA_SERVER_LISTEN", "127.0.0.1:0"),
            ("KOREA_SERVER_SHUTDOWN_NOTICE", "100ms"),
        ]))
        .unwrap();
        Self::on(Server::bind(&envelope).await.unwrap(), limits)
    }

    fn on(server: Server, limits: Limits) -> Self {
        let address = server.local_addr();
        let (stop, stopped) = oneshot::channel::<()>();
        let mirror = Mirror::default();
        let served = tokio::spawn(server.serve_http(mirror.clone(), limits, async move {
            let _ = stopped.await;
        }));
        Self {
            address,
            stop,
            served,
            mirror,
        }
    }

    /// Ścieżki żądań, które serwis dostał, po kolei.
    fn done(&self) -> Vec<String> {
        self.mirror.done.lock().unwrap().clone()
    }

    async fn connect(&self) -> SharedHttp2Connection {
        let uri = format!("http://{}", self.address).parse().unwrap();
        tokio::time::timeout(PATIENCE, Http2Connection::connect_plaintext(uri))
            .await
            .unwrap()
            .unwrap()
            .shared(4)
    }

    /// Odpowiedź na `path` tym połączeniem; błąd jako napis. Wywołanie, którego serwer nie przyjął, bo
    /// właśnie zamyka połączenie ([`UNSENT`]), idzie następnym; razem najwyżej [`PATIENCE`].
    async fn ask(&self, connection: SharedHttp2Connection, path: &str) -> Result<Bytes, String> {
        let answered = async {
            loop {
                match self.once(connection.clone(), path).await {
                    Err(error) if error.contains(UNSENT) => {}
                    answered => return answered,
                }
            }
        };
        tokio::time::timeout(PATIENCE, answered)
            .await
            .expect("the server takes the call in time")
    }

    async fn once(&self, connection: SharedHttp2Connection, path: &str) -> Result<Bytes, String> {
        let request = http::Request::post(format!("http://{}{path}", self.address))
            .body(full_body(Bytes::from_static(b"body")))
            .unwrap();
        let response = tokio::time::timeout(PATIENCE, connection.send(request))
            .await
            .unwrap()
            .map_err(|error| told(&error))?;
        response
            .into_body()
            .collect()
            .await
            .map(http_body_util::Collected::to_bytes)
            .map_err(|error| told(&error))
    }

    async fn end(self) {
        drop(self.stop);
        tokio::time::timeout(PATIENCE, self.served)
            .await
            .expect("the server stops in time")
            .unwrap()
            .expect("the server stops without an error");
    }
}

/// Błąd razem ze swoimi przyczynami.
fn told(error: &dyn std::error::Error) -> String {
    std::iter::successors(Some(error), |error| error.source())
        .map(ToString::to_string)
        .collect::<Vec<_>>()
        .join(": ")
}

/// Ciało żądania, które kończy się dopiero, gdy zniknie pierwsza wartość.
fn held_body() -> (oneshot::Sender<()>, connectrpc::client::ClientBody) {
    let (hold, held) = oneshot::channel::<()>();
    let end = futures::stream::once(async move {
        let _ = held.await;
        Ok::<_, connectrpc::ConnectError>(http_body::Frame::data(Bytes::new()))
    });
    (hold, http_body_util::StreamBody::new(end).boxed())
}

/// Wszystko, co serwer odpowie na surowe `bytes`, aż zamknie połączenie.
async fn raw(address: SocketAddr, bytes: &[u8]) -> Vec<u8> {
    let mut stream = TcpStream::connect(address).await.unwrap();
    let mut answer = Vec::new();
    tokio::time::timeout(PATIENCE, async {
        // Serwer mógł już zamknąć: wtedy odpowiedzi nie ma, a o to pyta test.
        let _ = stream.write_all(bytes).await;
        let _ = stream.read_to_end(&mut answer).await;
    })
    .await
    .expect("the server closes the connection");
    answer
}

#[tokio::test(flavor = "multi_thread")]
async fn a_http_service_gets_every_request_and_there_is_no_probe() {
    let serving = Serving::start(LIMITS).await;
    for path in [
        "/xboards.echo.v1.Echo/Say",
        "/",
        "/grpc.health.v1.Health/Check",
    ] {
        let connection = serving.connect().await;
        let body = serving.ask(connection, path).await.unwrap();
        assert_eq!(body, format!("POST {path}").as_bytes(), "{path}");
    }
    serving.end().await;
}

/// Połączenie ponad granicę, na które nikt nie zwolnił miejsca, serwer zamyka po czekaniu, a miejsce
/// wraca z końcem innego.
#[tokio::test(flavor = "multi_thread")]
async fn a_connection_over_the_limit_is_closed_and_a_place_comes_back() {
    let serving = Serving::start(Limits {
        connections: 2,
        ..LIMITS
    })
    .await;
    // Ciche połączenia zajmują miejsca do terminu wstępu, więc nikomu ich nie oddają.
    let silent = TcpStream::connect(serving.address).await.unwrap();
    let mut held = TcpStream::connect(serving.address).await.unwrap();
    held.write_all(b"PRI * HT").await.unwrap();
    let asked = Instant::now();
    assert_eq!(raw(serving.address, b"").await, b"");
    assert!(asked.elapsed() >= LIMITS.wait, "it did not wait");

    drop(silent);
    let connection = serving.connect().await;
    assert_eq!(
        serving.ask(connection, "/").await.unwrap(),
        b"POST /".as_slice()
    );
    drop(held);
    serving.end().await;
}

/// Brama otwiera połączenie z każdego wątku: gdy bezczynne trzymają wszystkie miejsca, nowe dostają
/// je po kolei od najdłużej bezczynnych, a żadne wywołanie nie przepada.
#[tokio::test(flavor = "multi_thread")]
async fn a_new_connection_gets_the_place_of_the_longest_idle_one() {
    let serving = Serving::start(Limits {
        connections: 2,
        wait: PATIENCE,
        ..LIMITS
    })
    .await;
    // Klient łączy się sam od nowa, więc o tym, czyje połączenie serwer zamknął, mówi port klienta.
    let (first, second) = (serving.connect().await, serving.connect().await);
    let one = serving.ask(first.clone(), PEER).await.unwrap();
    let two = serving.ask(second.clone(), PEER).await.unwrap();
    // Drugie jest teraz dłużej bezczynne niż pierwsze.
    assert_eq!(serving.ask(first.clone(), PEER).await.unwrap(), one);

    let third = serving.connect().await;
    let three = serving.ask(third.clone(), PEER).await.unwrap();
    assert_eq!(serving.ask(first, PEER).await.unwrap(), one);
    assert_eq!(serving.ask(third, PEER).await.unwrap(), three);
    assert_ne!(serving.ask(second, PEER).await.unwrap(), two);
    serving.end().await;
}

/// Połączenie bez żadnego wywołania trzyma miejsce tylko do terminu wstępu.
#[tokio::test(flavor = "multi_thread")]
async fn a_connection_with_no_call_gives_its_place_up() {
    let preface = Duration::from_millis(300);
    let serving = Serving::start(Limits {
        connections: 1,
        wait: PATIENCE,
        preface,
        ..LIMITS
    })
    .await;
    let opened = Instant::now();
    let unused = serving.connect().await;
    let next = serving.connect().await;
    serving.ask(next, "/").await.unwrap();
    assert!(
        opened.elapsed() >= preface,
        "a new connection lost its place"
    );
    drop(unused);
    serving.end().await;
}

/// Gdy wszystkie połączenia mają wywołania w toku, nowe czeka, aż któreś je skończy; ani wywołanie,
/// ani jego odpowiedź się nie urywa.
#[tokio::test(flavor = "multi_thread")]
async fn a_connection_with_a_call_keeps_its_place_until_the_call_ends() {
    let serving = Serving::start(Limits {
        connections: 1,
        wait: PATIENCE,
        ..LIMITS
    })
    .await;
    let connection = serving.connect().await;
    // Odpowiedź idzie dopiero po żądaniu z całym ciałem ([`Mirror`]), a jej ciało czeka na odbiór.
    let (body, pending) = held_body();
    let request = http::Request::post(format!("http://{}{HOLD}", serving.address))
        .body(pending)
        .unwrap();
    let response = tokio::time::timeout(PATIENCE, connection.send(request))
        .await
        .unwrap()
        .unwrap();

    let address = serving.address;
    let uri = format!("http://{address}").parse().unwrap();
    let next = tokio::spawn(async move {
        let connection = Http2Connection::connect_plaintext(uri).await.unwrap();
        let request = http::Request::post(format!("http://{address}/next"))
            .body(full_body(Bytes::new()))
            .unwrap();
        connection.shared(4).send(request).await.unwrap().status()
    });
    tokio::time::sleep(LIMITS.wait).await;
    assert!(!next.is_finished(), "it took the place of a call");

    drop(body);
    let whole = response.into_body().collect().await.unwrap().to_bytes();
    assert_eq!(whole, b"held".as_slice());
    let next = tokio::time::timeout(PATIENCE, next).await;
    assert_eq!(next.unwrap().unwrap(), http::StatusCode::OK);
    serving.end().await;
}

/// Klient, który nie kończy zamykania, nie zabiera miejsca innym: nowe połączenie dostaje miejsce
/// następnego bezczynnego, a jego własne serwer w końcu zrywa.
#[tokio::test(flavor = "multi_thread")]
async fn a_connection_that_does_not_leave_loses_its_place() {
    let serving = Serving::start(Limits {
        connections: 2,
        wait: PATIENCE,
        preface: Duration::from_millis(200),
        ..LIMITS
    })
    .await;
    let mut stuck = TcpStream::connect(serving.address).await.unwrap();
    stuck
        .write_all(b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n\0\0\0\x04\0\0\0\0\0")
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(400)).await;
    let idle = serving.connect().await;
    serving.ask(idle.clone(), "/").await.unwrap();

    let began = Instant::now();
    let next = serving.connect().await;
    serving.ask(next.clone(), "/").await.unwrap();
    let waited = began.elapsed();
    assert!(
        waited >= Duration::from_secs(1) && waited < Duration::from_secs(4),
        "{waited:?}"
    );
    let mut rest = Vec::new();
    let _ = tokio::time::timeout(PATIENCE, stuck.read_to_end(&mut rest))
        .await
        .expect("the server ends the connection");
    serving.end().await;
}

/// Dzwoniący, który sam układa ramki HTTP/2 i sam wybiera chwilę odpowiedzi na `PING` serwera:
/// kolejność żądania i zamykania nie zależy wtedy od zegara.
struct Caller(TcpStream);

/// Ramka HTTP/2 od serwera.
struct Frame {
    kind: u8,
    stream: u32,
    payload: Vec<u8>,
}

/// Rodzaje ramek (RFC 9113, 6) i znacznik: ostatnia ramka strumienia albo odpowiedź na `PING`.
const DATA: u8 = 0;
const HEADERS: u8 = 1;
const SETTINGS: u8 = 4;
const PING: u8 = 6;
const GOAWAY: u8 = 7;
const LAST: u8 = 1;

/// Pierwsza ramka `GOAWAY` łagodnego zamykania: ostatni strumień bez granicy i `NO_ERROR`.
const LEAVE: (u32, u32) = (u32::MAX >> 1, 0);

fn frame(kind: u8, flags: u8, stream: u32, payload: &[u8]) -> Vec<u8> {
    let length = u32::try_from(payload.len()).unwrap().to_be_bytes();
    [&length[1..], &[kind, flags], &stream.to_be_bytes(), payload].concat()
}

/// Całe żądanie `POST` na `path` strumieniem `stream`, z nagłówkami bez kompresji.
fn request(stream: u32, path: &str) -> Vec<u8> {
    let mut block = Vec::new();
    for (name, value) in [
        (":method", "POST"),
        (":scheme", "http"),
        (":authority", "a"),
        (":path", path),
    ] {
        // Literał bez indeksu (RFC 7541, 6.2.2).
        block.push(0);
        for text in [name, value] {
            block.push(u8::try_from(text.len()).unwrap());
            block.extend(text.as_bytes());
        }
    }
    // 4: koniec nagłówków.
    [
        frame(HEADERS, 4, stream, &block),
        frame(DATA, LAST, stream, b"body"),
    ]
    .concat()
}

impl Caller {
    async fn open(address: SocketAddr) -> Self {
        let mut stream = TcpStream::connect(address).await.unwrap();
        let start = [
            &b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n"[..],
            &frame(SETTINGS, 0, 0, &[]),
        ];
        stream.write_all(&start.concat()).await.unwrap();
        Self(stream)
    }

    async fn send(&mut self, frames: &[Vec<u8>]) {
        self.0.write_all(&frames.concat()).await.unwrap();
    }

    /// Następna ramka; `None`, gdy połączenie się skończyło.
    async fn next(&mut self) -> Option<Frame> {
        let read = async {
            let mut head = [0; 9];
            self.0.read_exact(&mut head).await.ok()?;
            let length = u32::from_be_bytes([0, head[0], head[1], head[2]]);
            let mut payload = vec![0; usize::try_from(length).unwrap()];
            self.0.read_exact(&mut payload).await.ok()?;
            Some(Frame {
                kind: head[3],
                stream: u32::from_be_bytes([head[5], head[6], head[7], head[8]]),
                payload,
            })
        };
        tokio::time::timeout(PATIENCE, read)
            .await
            .expect("the server sends a frame or ends the connection")
    }

    /// Czyta wszystko do końca połączenia: odpowiedzi według strumieni i ramki `GOAWAY`.
    async fn rest(&mut self) -> (Vec<(u32, Vec<u8>)>, Vec<(u32, u32)>) {
        let (mut answers, mut goodbyes) = (Vec::new(), Vec::new());
        while let Some(frame) = self.next().await {
            match frame.kind {
                DATA if !frame.payload.is_empty() => answers.push((frame.stream, frame.payload)),
                GOAWAY => goodbyes.push(goodbye(&frame)),
                _ => {}
            }
        }
        (answers, goodbyes)
    }

    /// Wysyła żądanie na `path` strumieniem `stream` i czeka na jego odpowiedź.
    async fn ask(&mut self, stream: u32, path: &str) {
        self.send(&[request(stream, path)]).await;
        loop {
            let frame = self.next().await.expect("the connection lives");
            assert_ne!(frame.kind, GOAWAY, "{:?}", goodbye(&frame));
            if frame.kind == DATA && !frame.payload.is_empty() {
                assert_eq!(
                    (frame.stream, frame.payload),
                    (stream, answer(path)),
                    "{path}"
                );
                return;
            }
        }
    }

    /// Czeka, aż serwer poprosi o zamknięcie, i oddaje treść jego `PING`, na który dzwoniący jeszcze
    /// nie odpowiedział.
    async fn told_to_leave(&mut self) -> Vec<u8> {
        let mut leave = None;
        loop {
            let frame = self.next().await.expect("the connection lives");
            match frame.kind {
                GOAWAY => leave = Some(goodbye(&frame)),
                PING => {
                    assert_eq!(leave, Some(LEAVE));
                    return frame.payload;
                }
                _ => {}
            }
        }
    }
}

/// Ostatni strumień i kod z ramki `GOAWAY`.
fn goodbye(frame: &Frame) -> (u32, u32) {
    let number = |at: usize| u32::from_be_bytes(frame.payload[at..at + 4].try_into().unwrap());
    (number(0), number(4))
}

fn answer(path: &str) -> Vec<u8> {
    format!("POST {path}").into_bytes()
}

/// Serwer z jednym miejscem, bezczynne połączenie, które ma je oddać, i drugie, które na nie czeka.
async fn leaving() -> (Serving, Caller, Vec<u8>, Caller) {
    let serving = Serving::start(Limits {
        connections: 1,
        wait: PATIENCE,
        ..LIMITS
    })
    .await;
    let mut idle = Caller::open(serving.address).await;
    idle.ask(1, "/first").await;
    let next = Caller::open(serving.address).await;
    let ping = idle.told_to_leave().await;
    (serving, idle, ping, next)
}

/// Żądania, które dzwoniący wysłał, zanim odpowiedział na `PING`, serwer przyjmuje: każde dostaje
/// odpowiedź, serwis wykonuje je raz, a druga ramka `GOAWAY` podaje numer ostatniego.
#[tokio::test(flavor = "multi_thread")]
async fn a_request_that_crosses_the_goaway_is_done_once() {
    let (serving, mut idle, ping, mut next) = leaving().await;
    idle.ask(3, "/crossed").await;
    // Żądanie i odpowiedź na `PING` w jednym zapisie: serwer czyta żądanie pierwsze.
    let pong = frame(PING, LAST, 0, &ping);
    idle.send(&[request(5, "/last"), pong]).await;
    let (answers, goodbyes) = idle.rest().await;
    println!("GOAWAY {LEAVE:?}, then {goodbyes:?}");
    assert_eq!(answers, [(5, answer("/last"))]);
    assert_eq!(goodbyes, [(5, 0)]);

    next.ask(1, "/next").await;
    assert_eq!(serving.done(), ["/first", "/crossed", "/last", "/next"]);
    drop((idle, next));
    serving.end().await;
}

/// Żądania po odpowiedzi na `PING` serwer nie przyjmuje: serwis go nie wykonuje, a druga ramka
/// `GOAWAY` ma niższy numer, więc dzwoniący wie, że może je powtórzyć nowym połączeniem.
#[tokio::test(flavor = "multi_thread")]
async fn a_request_after_the_goaway_is_not_done_and_the_caller_learns_it() {
    let (serving, mut idle, ping, mut next) = leaving().await;
    let pong = frame(PING, LAST, 0, &ping);
    idle.send(&[pong, request(3, "/late")]).await;
    let (answers, goodbyes) = idle.rest().await;
    println!("GOAWAY {LEAVE:?}, then {goodbyes:?}");
    assert_eq!(answers, []);
    assert_eq!(goodbyes, [(1, 0)]);
    assert_eq!(serving.done(), ["/first"]);

    next.ask(1, "/late").await;
    assert_eq!(serving.done(), ["/first", "/late"]);
    drop((idle, next));
    serving.end().await;
}

/// Żądanie, które leży w gnieździe, gdy mija termin oddania miejsca, się nie wykonuje, a miejsce dostaje
/// czekający. Zegar stoi i przesuwa go test, a wszystko biegnie na jednym wątku, więc serwer dowiaduje
/// się o żądaniu i o terminie w tej samej chwili. Rund jest dużo, bo przy losowym wyborze między nimi
/// jedna zwykle by się udała.
#[tokio::test]
async fn a_request_that_waits_when_the_time_to_leave_ends_is_not_done() {
    const ROUNDS: usize = 40;

    /// Zadania serwera robią wszystko, co mogą, bez czekania.
    async fn settle() {
        for _ in 0..200 {
            tokio::task::yield_now().await;
        }
    }

    let serving = Serving::start(Limits {
        connections: 1,
        wait: PATIENCE,
        ..LIMITS
    })
    .await;
    let mut idle = Caller::open(serving.address).await;
    idle.ask(1, "/taken").await;
    for round in 0..ROUNDS {
        let mut next = Caller::open(serving.address).await;
        idle.told_to_leave().await;

        tokio::time::pause();
        settle().await;
        // Sekunda na oddanie miejsca i pięć na resztę odpowiedzi, każde z zapasem.
        tokio::time::advance(Duration::from_secs(2)).await;
        settle().await;
        let late = request(3, "/late");
        assert_eq!(idle.0.try_write(&late).unwrap(), late.len());
        // Bez oddania wątku: system przekazuje bajty do gniazda serwera, a serwer jeszcze nie patrzy.
        std::thread::sleep(Duration::from_millis(20));
        tokio::time::advance(Duration::from_secs(6)).await;
        settle().await;
        tokio::time::resume();

        assert_eq!(idle.rest().await, (Vec::new(), Vec::new()), "{round}");
        next.ask(1, "/taken").await;
        assert!(
            serving.done().iter().all(|path| path == "/taken"),
            "round {round}: {:?}",
            serving.done()
        );
        idle = next;
    }
    assert_eq!(serving.done().len(), ROUNDS + 1);
    drop(idle);
    serving.end().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn many_connections_share_the_places_and_no_call_is_lost() {
    let serving = Serving::start(Limits {
        connections: 8,
        wait: PATIENCE,
        ..LIMITS
    })
    .await;
    let callers = (0..40).map(|_| async {
        for _ in 0..20 {
            let connection = serving.connect().await;
            serving.ask(connection, "/").await.unwrap();
        }
    });
    futures::future::join_all(callers).await;
    serving.end().await;
}

/// Obcy, którzy bez przerwy otwierają połączenia i niczego nie wołają, zabierają miejsca bezczynnym,
/// ale nie wywołaniom: każde wywołanie innych dostaje odpowiedź, najwyżej później.
#[tokio::test(flavor = "multi_thread")]
async fn connections_without_calls_take_no_call_of_others() {
    let serving = Serving::start(Limits {
        connections: 4,
        wait: PATIENCE,
        preface: Duration::from_millis(50),
        ..LIMITS
    })
    .await;
    let address = serving.address;
    let strangers: Vec<_> = (0..12)
        .map(|_| {
            tokio::spawn(async move {
                loop {
                    let mut stream = TcpStream::connect(address).await.unwrap();
                    let _ = stream.write_all(b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n").await;
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
            })
        })
        .collect();
    let callers = (0..8).map(|_| async {
        let connection = serving.connect().await;
        for _ in 0..30 {
            serving.ask(connection.clone(), "/").await.unwrap();
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    });
    futures::future::join_all(callers).await;
    strangers.iter().for_each(JoinHandle::abort);
    serving.end().await;
}

/// Kolejka też ma granicę, więc połączenia ponad nią serwer zamyka od razu.
#[tokio::test(flavor = "multi_thread")]
async fn the_queue_for_a_place_has_its_bound() {
    const QUEUE: usize = 64;

    let serving = Serving::start(Limits {
        connections: 1,
        wait: PATIENCE,
        ..LIMITS
    })
    .await;
    let mut held = Vec::new();
    for _ in 0..=QUEUE {
        held.push(TcpStream::connect(serving.address).await.unwrap());
        // Serwer przyjmuje po kolei, więc każde z tych jest przed następnym.
    }
    let asked = Instant::now();
    assert_eq!(raw(serving.address, b"").await, b"");
    assert!(asked.elapsed() < PATIENCE / 2, "it waited");
    // Pozostałe dalej czekają: żadne nie jest zamknięte.
    for stream in &held {
        let read = stream.try_read(&mut [0]).unwrap_err();
        assert_eq!(read.kind(), std::io::ErrorKind::WouldBlock);
    }
    drop(held);
    serving.end().await;
}

/// HTTP/1.1, śmieci i cisza: odmowa przy pierwszym innym bajcie, a cisza po terminie wstępu.
#[tokio::test(flavor = "multi_thread")]
async fn only_http2_gets_in_and_a_silent_connection_ends() {
    let serving = Serving::start(LIMITS).await;
    for start in [
        &b"POST / HTTP/1.1\r\nhost: a\r\n\r\n"[..],
        b"PRI * HTTP/1.1\r\n",
        b"\x16\x03\x01",
    ] {
        let answer = raw(serving.address, start).await;
        assert!(
            answer.is_empty() || answer.starts_with(b"HTTP/1.1 505 "),
            "{answer:?}"
        );
    }
    let mut http1 = TcpStream::connect(serving.address).await.unwrap();
    http1.write_all(b"G").await.unwrap();
    let mut answer = [0; 12];
    tokio::time::timeout(PATIENCE, http1.read_exact(&mut answer))
        .await
        .expect("the refusal does not wait for the whole request")
        .unwrap();
    assert_eq!(&answer, b"HTTP/1.1 505");
    serving.end().await;

    let hasty = Serving::start(Limits {
        preface: Duration::from_millis(100),
        ..LIMITS
    })
    .await;
    assert_eq!(raw(hasty.address, b"").await, b"");
    assert_eq!(raw(hasty.address, b"PRI * HTTP/2.0\r\n").await, b"");
    hasty.end().await;
}

/// Wstęp HTTP/2 w kawałkach to dalej HTTP/2: serwer odpowiada swoimi ustawieniami (ramka 4).
#[tokio::test(flavor = "multi_thread")]
async fn a_preface_in_pieces_gets_in() {
    let serving = Serving::start(LIMITS).await;
    let mut stream = TcpStream::connect(serving.address).await.unwrap();
    stream.set_nodelay(true).unwrap();
    for piece in [&b"PRI * HT"[..], b"TP/2.0\r\n\r\nSM", b"\r\n\r\n"] {
        stream.write_all(piece).await.unwrap();
        tokio::time::sleep(Duration::from_millis(30)).await;
    }
    stream
        .write_all(&[0, 0, 0, 4, 0, 0, 0, 0, 0])
        .await
        .unwrap();
    let mut settings = [0; 9];
    tokio::time::timeout(PATIENCE, stream.read_exact(&mut settings))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(settings[3], 4, "{settings:?}");
    drop(stream);
    serving.end().await;
}

/// Strumienie, okna i listę nagłówków serwer podaje dzwoniącemu w swoich ustawieniach (RFC 9113, 6.5.2),
/// a okno połączenia w pierwszej ramce, która je powiększa.
#[tokio::test(flavor = "multi_thread")]
async fn a_caller_learns_the_limits_of_a_connection() {
    let serving = Serving::start(LIMITS).await;
    let mut stream = TcpStream::connect(serving.address).await.unwrap();
    stream
        .write_all(b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n\0\0\0\x04\0\0\0\0\0")
        .await
        .unwrap();
    let mut settings = std::collections::BTreeMap::new();
    let mut window = 65_535;
    tokio::time::timeout(PATIENCE, async {
        while settings.is_empty() || window == 65_535 {
            let mut head = [0; 9];
            stream.read_exact(&mut head).await.unwrap();
            let length = usize::from(head[1]) << 8 | usize::from(head[2]);
            let mut payload = vec![0; length];
            stream.read_exact(&mut payload).await.unwrap();
            let number = |bytes: &[u8]| u32::from_be_bytes(bytes.try_into().unwrap());
            match head[3] {
                4 => settings.extend(payload.chunks(6).map(|one| (one[1], number(&one[2..])))),
                8 => window += number(&payload),
                _ => {}
            }
        }
    })
    .await
    .expect("the server says its limits first");
    assert_eq!(settings.get(&3), Some(&LIMITS.streams.get()));
    assert_eq!(settings.get(&4), Some(&LIMITS.stream_window));
    assert_eq!(settings.get(&6), Some(&LIMITS.header_list));
    assert_eq!(window, LIMITS.connection_window);
    drop(stream);
    serving.end().await;
}

/// Połączenie bez żądań serwer zamyka po czasie bezczynności.
#[tokio::test(flavor = "multi_thread")]
async fn an_idle_connection_ends() {
    let serving = Serving::start(Limits {
        idle: Duration::from_millis(200),
        ..LIMITS
    })
    .await;
    let mut start = b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n".to_vec();
    start.extend([0, 0, 0, 4, 0, 0, 0, 0, 0]);
    let answer = raw(serving.address, &start).await;
    assert!(!answer.is_empty());
    serving.end().await;
}

/// Ciche połączenie nie wstrzymuje zamykania.
#[tokio::test(flavor = "multi_thread")]
async fn a_silent_connection_does_not_hold_the_end() {
    let serving = Serving::start(LIMITS).await;
    let silent = TcpStream::connect(serving.address).await.unwrap();
    let connection = serving.connect().await;
    serving.ask(connection, "/").await.unwrap();
    serving.end().await;
    drop(silent);
}

/// Serwer na gnieździe, które związał ktoś inny (nadzorca w komórce): obsługuje na nim, a koperta
/// musi mówić o tym samym adresie.
#[tokio::test(flavor = "multi_thread")]
async fn a_server_serves_on_a_listener_bound_by_another() {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();

    let other = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let elsewhere = ServerEnvelope::read(&Variables::from_pairs([(
        "KOREA_SERVER_LISTEN",
        other.local_addr().unwrap().to_string().as_str(),
    )]))
    .unwrap();
    let refused = Server::on(listener.try_clone().unwrap(), &elsewhere).unwrap_err();
    assert!(
        refused
            .to_string()
            .contains("not on the address of the envelope"),
        "{refused}"
    );

    let envelope = ServerEnvelope::read(&Variables::from_pairs([
        ("KOREA_SERVER_LISTEN", address.to_string().as_str()),
        ("KOREA_SERVER_SHUTDOWN_NOTICE", "100ms"),
    ]))
    .unwrap();
    let server = Server::on(listener, &envelope).unwrap();
    assert_eq!(server.local_addr(), address);
    let serving = Serving::on(server, LIMITS);
    let connection = serving.connect().await;
    let body = serving
        .ask(connection, "/xboards.echo.v1.Echo/Say")
        .await
        .unwrap();
    assert_eq!(body, "POST /xboards.echo.v1.Echo/Say".as_bytes());
    serving.end().await;
}
