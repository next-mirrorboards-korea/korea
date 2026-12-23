//! Serwer z jednym serwisem HTTP (`Server::serve_http`): serwis dostaje każde żądanie, połączenia
//! trzymają się granic (`Limits`), a zamknięcie jest łagodne.

#![cfg(not(target_arch = "wasm32"))]

use std::convert::Infallible;
use std::future::Ready;
use std::net::SocketAddr;
use std::num::NonZeroU32;
use std::task::{Context, Poll};
use std::time::Duration;

use bytes::Bytes;
use connectrpc::client::{ClientTransport, Http2Connection, full_body};
use http_body_util::BodyExt;
use korea::envelope::{Envelope, Variables};
use korea::server::{Limits, Server, ServerEnvelope, ServerError};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::sync::oneshot;
use tokio::task::JoinHandle;

/// Serwis, który odpowiada metodą, ścieżką i ciałem żądania.
#[derive(Clone)]
struct Mirror;

impl<B> tower_service::Service<http::Request<B>> for Mirror
where
    B: http_body::Body<Data = Bytes> + Send + 'static,
{
    type Response = http::Response<String>;
    type Error = Infallible;
    type Future = Ready<Result<Self::Response, Infallible>>;

    fn poll_ready(&mut self, _: &mut Context<'_>) -> Poll<Result<(), Infallible>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, request: http::Request<B>) -> Self::Future {
        let line = format!("{} {}", request.method(), request.uri().path());
        std::future::ready(Ok(http::Response::new(line)))
    }
}

const PATIENCE: Duration = Duration::from_secs(10);

/// Granice, w których mieszczą się wszystkie testy poza tym, który sprawdza daną granicę.
const LIMITS: Limits = Limits {
    connections: 4,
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
        let served = tokio::spawn(server.serve_http(Mirror, limits, async move {
            let _ = stopped.await;
        }));
        Self {
            address,
            stop,
            served,
        }
    }

    async fn connect(&self) -> Http2Connection {
        let uri = format!("http://{}", self.address).parse().unwrap();
        tokio::time::timeout(PATIENCE, Http2Connection::connect_plaintext(uri))
            .await
            .unwrap()
            .unwrap()
    }

    /// Odpowiedź na `path` tym połączeniem; błąd jako napis.
    async fn ask(&self, connection: Http2Connection, path: &str) -> Result<Bytes, String> {
        let request = http::Request::post(format!("http://{}{path}", self.address))
            .body(full_body(Bytes::from_static(b"body")))
            .unwrap();
        let response = tokio::time::timeout(PATIENCE, connection.shared(4).send(request))
            .await
            .unwrap()
            .map_err(|error| error.to_string())?;
        response
            .into_body()
            .collect()
            .await
            .map(http_body_util::Collected::to_bytes)
            .map_err(|error| error.to_string())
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

/// Połączenie ponad granicę serwer zamyka od razu, a miejsce wraca z końcem innego.
#[tokio::test(flavor = "multi_thread")]
async fn a_connection_over_the_limit_is_closed_and_a_place_comes_back() {
    let serving = Serving::start(Limits {
        connections: 2,
        ..LIMITS
    })
    .await;
    // Ciche połączenia zajmują miejsca tak samo jak te z żądaniami.
    let silent = TcpStream::connect(serving.address).await.unwrap();
    let mut held = TcpStream::connect(serving.address).await.unwrap();
    held.write_all(b"PRI * HT").await.unwrap();
    assert_eq!(raw(serving.address, b"").await, b"");

    drop(silent);
    let answer = tokio::time::timeout(PATIENCE, async {
        loop {
            let uri = format!("http://{}", serving.address).parse().unwrap();
            if let Ok(connection) = Http2Connection::connect_plaintext(uri).await
                && let Ok(body) = serving.ask(connection, "/").await
            {
                return body;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("a place comes back");
    assert_eq!(answer, b"POST /".as_slice());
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
