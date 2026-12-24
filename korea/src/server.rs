//! Start procesu serwera.
//!
//! Serwer odpowiada przez gRPC, gRPC-Web i Connect z jednej obsługi wywołania (FW-62):
//! `connectrpc` rozpoznaje protokół na tej samej trasie. Obsługą są typowane usługi
//! ([`Server::serve`], [`run`]) albo jeden serwis HTTP, który sam czyta żądania, np. strażnik
//! ([`Server::serve_http`], [`run_http`]). Strumienie bez końca trzyma przy życiu keepalive HTTP/2.
//!
//! Typowane usługi mają sondę zdrowia `grpc.health.v1.Health` (FW-72): mówi `SERVING`, dopóki serwer
//! się nie zamyka, a połączenia prowadzi pętla connectrpc (`connectrpc::axum::serve`).
//!
//! Serwis HTTP stoi na porcie, do którego łączą się obcy, więc serwer trzyma go w granicach
//! [`Limits`]: liczy połączenia, dla nowego ponad granicę łagodnie zamyka bezczynne, ogłasza małe
//! okna i przyjmuje samo HTTP/2 od pierwszego bajtu.
//! Sondy na tym porcie nie ma: każde żądanie dostaje serwis. Połączenia przyjmuje własna pętla,
//! a każde prowadzi `connectrpc::server::serve_connection`.
//!
//! Zamknięcie idzie w czterech krokach:
//! 1. sonda, jeśli jest, przechodzi na `NOT_SERVING`, a jej strumienie `Watch` to pokazują;
//! 2. przez `shutdown_notice` serwer dalej przyjmuje wywołania, żeby równoważący ruch zdążył
//!    zauważyć zmianę;
//! 3. [`Stopping`] się spełnia: usługi kończą swoje strumienie bez końca czystym statusem,
//!    a serwer przestaje przyjmować połączenia i czeka na trwające wywołania;
//! 4. po `shutdown_grace` zamknięcie przegrywa z [`ServerError::DrainTimeout`].
//!
//! Unarna odpowiedź Connect typowanej usługi ma dokładny `Content-Length`: strażnik aury odmawia
//! unarnej odpowiedzi bez niego, bo inaczej nie zna rozmiaru wiadomości przed jej przekazaniem
//! (FW-294). Ciało takiej odpowiedzi connectrpc trzyma i tak w pamięci w całości.
//!
//! W [`run`] drugi SIGTERM albo SIGINT w trakcie zamykania kończy proces od razu.

use std::future::Future;
use std::io::IsTerminal;
use std::net::SocketAddr;
use std::num::NonZeroU32;
use std::os::fd::AsFd;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use std::convert::Infallible;

use axum::body::Body;
use axum::response::{IntoResponse, Response};
use connectrpc::server::{ConnectionConfig, ConnectionInfo};
use connectrpc::{ConnectError, Router};
use connectrpc_health::{Checker, HealthExt, HealthService, StaticChecker, Status, StatusStream};
use futures::StreamExt;
use http::{HeaderValue, StatusCode, header};
use tokio::io::AsyncWriteExt;
use tokio::net::{TcpListener, TcpStream};
use tokio::task::JoinSet;
use tokio_util::sync::CancellationToken;
use tower_service::Service;

use crate::envelope::{Envelope, EnvelopeError, NonZeroDuration};

mod places;

pub use places::HANDOVER;
use places::{Counted, Places};

/// Koperta serwera.
#[derive(Debug, Clone, PartialEq, Eq, crate::Envelope)]
#[envelope(kind = "korea_server")]
pub struct ServerEnvelope {
    /// Adres, na którym serwer przyjmuje połączenia.
    #[field(default = "127.0.0.1:8080")]
    pub listen: SocketAddr,
    /// Filtr dziennika w składni `tracing_subscriber::EnvFilter`, np. `info` albo
    /// `info,connectrpc=debug`.
    #[field(default = "info")]
    pub log: String,
    /// Czas między przejściem sondy na `NOT_SERVING` a początkiem zamykania; większy od zera,
    /// żeby strumienie `Watch` sondy zdążyły pokazać `NOT_SERVING`.
    #[field(default = "1s")]
    pub shutdown_notice: NonZeroDuration,
    /// Najdłuższe czekanie na trwające wywołania przy zamykaniu.
    #[field(default = "10s")]
    pub shutdown_grace: Duration,
    /// Odstęp pingów HTTP/2, które trzymają przy życiu długie strumienie; większy od zera.
    #[field(default = "20s")]
    pub http2_keepalive: NonZeroDuration,
    /// Najwięcej równoczesnych strumieni HTTP/2 (wywołań) na jedno połączenie; większe od zera.
    #[field(default = "128")]
    pub max_streams: NonZeroU32,
}

/// Granice portu, do którego łączą się obcy ([`Server::serve_http`]). Od tych pól razy
/// [`connections`](Limits::connections) zależy, ile pamięci zajmą połączenia, zanim serwis cokolwiek
/// przeczyta; do ich sumy dochodzi narzut biblioteki HTTP na ramki i nagłówki.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Limits {
    /// Najwięcej połączeń, które serwer prowadzi naraz. Dla następnego łagodnie zamyka najdłużej
    /// bezczynne (bez wywołań w toku), a ono czeka. Czeka najwyżej 64: niczego z nich nie czyta,
    /// ale każde trzyma swój [`socket_buffer`](Limits::socket_buffer).
    pub connections: usize,
    /// Najdłuższe czekanie połączenia ponad granicę na miejsce; potem serwer je zamyka, żeby łączący
    /// się dostał błąd, a nie ciszę.
    pub wait: Duration,
    /// Najwięcej równoczesnych strumieni (wywołań) na jedno połączenie.
    pub streams: NonZeroU32,
    /// Najwięcej nieprzeczytanych bajtów ciała jednego strumienia (okno strumienia HTTP/2).
    pub stream_window: u32,
    /// Najwięcej nieprzeczytanych bajtów ciał jednego połączenia (okno połączenia HTTP/2).
    pub connection_window: u32,
    /// Najwięcej bajtów nagłówków jednego żądania po rozpakowaniu.
    pub header_list: u32,
    /// Bufor jądra na odbiór i osobno na wysyłkę jednego połączenia. Linux liczy podwójną wartość.
    pub socket_buffer: usize,
    /// Najdłuższe czekanie na wstęp HTTP/2 od otwarcia połączenia, a po nim na pierwsze wywołanie:
    /// bez niego połączenie liczy się jak bezczynne.
    pub preface: Duration,
    /// Po takim czasie bez żadnego żądania w toku serwer łagodnie zamyka połączenie.
    pub idle: Duration,
}

/// Wstęp połączenia HTTP/2 (RFC 9113, 3.4).
const PREFACE: &[u8] = b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n";

/// Odpowiedź na początek, który nie jest wstępem HTTP/2: krótka i czytelna dla klienta HTTP/1.1.
const NOT_HTTP2: &[u8] =
    b"HTTP/1.1 505 HTTP Version Not Supported\r\ncontent-length: 0\r\nconnection: close\r\n\r\n";

/// Przerwa po błędzie `accept` (np. brak deskryptorów), zanim serwer spróbuje znowu.
const ACCEPT_PAUSE: Duration = Duration::from_millis(100);

/// Najczęściej, jak często dziennik mówi o połączeniach zamkniętych przez granice.
const REFUSALS_LOGGED: Duration = Duration::from_secs(10);

/// Sygnał zamykania dla usług: spełnia się, gdy serwer zaczyna kończyć wywołania.
#[derive(Debug, Clone, Default)]
pub struct Stopping {
    token: CancellationToken,
}

impl Stopping {
    /// Czeka, aż serwer zacznie się zamykać.
    pub async fn wait(&self) {
        self.token.cancelled().await;
    }

    /// Czy serwer już się zamyka.
    pub fn is_stopping(&self) -> bool {
        self.token.is_cancelled()
    }
}

/// Serwer związany z adresem, jeszcze bez obsługi.
pub struct Server {
    listener: TcpListener,
    local_addr: SocketAddr,
    keepalive: Duration,
    max_streams: NonZeroU32,
    notice: Duration,
    grace: Duration,
    stopping: Stopping,
}

impl std::fmt::Debug for Server {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("Server")
            .field("local_addr", &self.local_addr)
            .field("notice", &self.notice)
            .field("grace", &self.grace)
            .finish_non_exhaustive()
    }
}

impl Server {
    /// Wiąże serwer z adresem z koperty.
    pub async fn bind(envelope: &ServerEnvelope) -> Result<Self, ServerError> {
        let listener =
            TcpListener::bind(envelope.listen)
                .await
                .map_err(|source| ServerError::Bind {
                    address: envelope.listen,
                    reason: source.to_string(),
                })?;
        Self::with(listener, envelope)
    }

    /// Serwer na gnieździe `listener`, które związał już ktoś inny (np. nadzorca procesu, który
    /// trzyma port przez restart dziecka), z resztą ustawień z koperty. Gniazdo musi słuchać
    /// na adresie koperty, żeby koperta mówiła prawdę o serwerze; port 0 w kopercie przyjmuje
    /// każdy port tego adresu. Wołane w runtime tokio.
    pub fn on(
        listener: std::net::TcpListener,
        envelope: &ServerEnvelope,
    ) -> Result<Self, ServerError> {
        let bind_error = |reason: String| ServerError::Bind {
            address: envelope.listen,
            reason,
        };
        let address = listener
            .local_addr()
            .map_err(|source| bind_error(source.to_string()))?;
        let wanted = envelope.listen;
        if address.ip() != wanted.ip() || (wanted.port() != 0 && address.port() != wanted.port()) {
            return Err(bind_error(format!(
                "the given listener is on {address}, not on the address of the envelope"
            )));
        }
        listener
            .set_nonblocking(true)
            .map_err(|source| bind_error(source.to_string()))?;
        let listener =
            TcpListener::from_std(listener).map_err(|source| bind_error(source.to_string()))?;
        Self::with(listener, envelope)
    }

    fn with(listener: TcpListener, envelope: &ServerEnvelope) -> Result<Self, ServerError> {
        let local_addr = listener.local_addr().map_err(|source| ServerError::Bind {
            address: envelope.listen,
            reason: source.to_string(),
        })?;
        Ok(Self {
            listener,
            local_addr,
            keepalive: envelope.http2_keepalive.get(),
            max_streams: envelope.max_streams,
            notice: envelope.shutdown_notice.get(),
            grace: envelope.shutdown_grace,
            stopping: Stopping::default(),
        })
    }

    /// Adres, na którym serwer naprawdę słucha (przy porcie 0 przydzielony przez system).
    pub fn local_addr(&self) -> SocketAddr {
        self.local_addr
    }

    /// Sygnał zamykania dla usług tego serwera.
    pub fn stopping(&self) -> Stopping {
        self.stopping.clone()
    }

    /// Obsługuje wywołania usług z `router`, aż `shutdown` się spełni, i zamyka się w krokach
    /// z opisu modułu. `services` to pełne nazwy usług dla sondy zdrowia, np.
    /// `xboards.echo.v1.Echo`.
    pub async fn serve(
        self,
        router: Router,
        services: &[&str],
        shutdown: impl Future<Output = ()> + Send + 'static,
    ) -> Result<(), ServerError> {
        let (statuses, router) = self.health(router, services);
        // Bez kompresji w obie strony (FW-294): rejestr pusty jawnie, bo cechy kompresji connectrpc
        // wracają do grafu przez unifikację cech (`connectrpc-health` bierze domyślne).
        let service = connectrpc::ConnectRpcService::new(router)
            .with_compression(connectrpc::CompressionRegistry::new());
        let app = axum::Router::new()
            .fallback_service(service)
            .layer(axum::middleware::map_response(exact_length));
        let serving = connectrpc::axum::serve(self.listener, app)
            .with_connection_config(
                ConnectionConfig::new()
                    .with_http2_keepalive_interval(self.keepalive)
                    .with_max_concurrent_streams(self.max_streams.get()),
            )
            .with_graceful_shutdown(self.stopping.token.clone().cancelled_owned());
        let serving = std::future::IntoFuture::into_future(serving);
        let serving = async { serving.await.map_err(serve_error) };
        let closing = Closing {
            notice: self.notice,
            grace: self.grace,
            stopping: self.stopping,
        };
        closing
            .close(serving, shutdown, || statuses.shutdown())
            .await
    }

    /// Obsługuje każde żądanie przez `service` w granicach `limits`, aż `shutdown` się spełni,
    /// i zamyka się tak jak [`Server::serve`]. `service` sam czyta żądanie i odpowiada w jego
    /// protokole; ciało żądania ma typ, który daje mu serwer. Limit strumieni bierze z `limits`,
    /// nie z koperty.
    pub async fn serve_http<S>(
        self,
        service: S,
        limits: Limits,
        shutdown: impl Future<Output = ()> + Send + 'static,
    ) -> Result<(), ServerError>
    where
        S: Service<http::Request<axum::body::Body>, Error = Infallible>
            + Clone
            + Send
            + Sync
            + 'static,
        S::Response: IntoResponse,
        S::Future: Send + 'static,
    {
        let app = axum::Router::new().fallback_service(service);
        let token = self.stopping.token.clone();
        // Połączenie dziedziczy bufory gniazda, które je przyjęło. Ustawione dopiero na nim nie
        // zabierają danych, które już przyszły.
        buffers(&self.listener, limits.socket_buffer).map_err(serve_error)?;
        let serving = async {
            accept(self.listener, app, limits, self.keepalive, token).await;
            Ok(())
        };
        let closing = Closing {
            notice: self.notice,
            grace: self.grace,
            stopping: self.stopping,
        };
        closing.close(serving, shutdown, || ()).await
    }

    /// Sonda zdrowia dla `services`, zarejestrowana w `router` z jej limitami żądań.
    fn health(&self, router: Router, services: &[&str]) -> (Arc<StaticChecker>, Router) {
        let statuses = Arc::new(StaticChecker::with_services(services.iter().copied()));
        let health = Arc::new(HealthService::new(Health {
            statuses: Arc::clone(&statuses),
            stopping: self.stopping.clone(),
        }));
        let router = connectrpc_health::apply_request_limits(
            health.register(router),
            connectrpc_health::request_limits(),
        );
        (statuses, router)
    }
}

/// Zamykanie serwera w krokach z opisu modułu.
struct Closing {
    notice: Duration,
    grace: Duration,
    stopping: Stopping,
}

impl Closing {
    /// Prowadzi `serving`, aż `shutdown` się spełni, i zamyka je: `announce` ogłasza koniec, a po
    /// `notice` obsługa ma `grace` na trwające wywołania.
    async fn close(
        self,
        serving: impl Future<Output = Result<(), ServerError>>,
        shutdown: impl Future<Output = ()>,
        announce: impl FnOnce(),
    ) -> Result<(), ServerError> {
        tokio::pin!(serving);
        let announced = async {
            shutdown.await;
            tracing::info!("not serving; stopping after the notice");
            announce();
            tokio::time::sleep(self.notice).await;
            tracing::info!("stopping; draining calls");
            self.stopping.token.cancel();
        };
        tokio::select! {
            served = &mut serving => return served,
            () = announced => {}
        }
        match tokio::time::timeout(self.grace, serving).await {
            Ok(served) => served,
            Err(_) => Err(ServerError::DrainTimeout { grace: self.grace }),
        }
    }
}

/// Przyjmuje połączenia z `listener` w granicach `limits` i każde prowadzi przez `app`, aż `stop`;
/// potem nie przyjmuje nowych i czeka, aż trwające się skończą. Porzucona kończy je wszystkie.
async fn accept(
    listener: TcpListener,
    app: axum::Router,
    limits: Limits,
    keepalive: Duration,
    stop: CancellationToken,
) {
    let config = ConnectionConfig::new()
        .with_http2_adaptive_window(false)
        .with_http2_initial_stream_window_size(limits.stream_window)
        .with_http2_initial_connection_window_size(limits.connection_window)
        .with_http2_max_header_list_size(limits.header_list)
        .with_http2_keepalive_interval(keepalive)
        .with_max_concurrent_streams(limits.streams.get())
        .with_header_read_timeout(limits.preface)
        .with_max_connection_idle(limits.idle);
    let places = Places::new(limits.connections, limits.wait);
    let refusals = Arc::new(Refusals::default());
    let mut connections = JoinSet::new();
    loop {
        let accepted = tokio::select! {
            biased;
            () = stop.cancelled() => break,
            Some(ended) = connections.join_next() => {
                if let Err(error) = ended {
                    tracing::error!(%error, "a connection stopped");
                }
                continue;
            }
            accepted = listener.accept() => accepted,
        };
        let (stream, peer) = match accepted {
            Ok(accepted) => accepted,
            Err(error) => {
                tracing::warn!(%error, "took no connection");
                tokio::time::sleep(ACCEPT_PAUSE).await;
                continue;
            }
        };
        let place = places.free();
        let waiting = if place.is_none() {
            places.queue()
        } else {
            None
        };
        if place.is_none() && waiting.is_none() {
            refusals.log("too many connections wait for a place");
            continue;
        }
        let (app, config, stop) = (app.clone(), config.clone(), stop.clone());
        let refusals = Arc::clone(&refusals);
        connections.spawn(async move {
            if let Err(error) = bounded(&stream, limits.socket_buffer) {
                tracing::warn!(%error, "the options of a connection");
                return;
            }
            let place = match waiting {
                None => place,
                Some(waiting) => tokio::select! {
                    place = waiting.place() => place,
                    () = stop.cancelled() => return,
                },
            };
            let Some(place) = place.map(Arc::new) else {
                refusals.log("every place for a connection is taken");
                return;
            };
            let mut stream = stream;
            let opened = tokio::select! {
                opened = tokio::time::timeout(limits.preface, speaks_http2(&stream)) => opened,
                () = stop.cancelled() => return,
            };
            match opened {
                Ok(Ok(true)) => {
                    let ending = {
                        let closing = place.closing();
                        async move {
                            tokio::select! {
                                () = closing.cancelled() => {}
                                () = stop.cancelled() => {}
                            }
                        }
                    };
                    let unused = async {
                        tokio::time::sleep(limits.preface).await;
                        place.unused();
                        std::future::pending::<()>().await;
                    };
                    let app = Counted {
                        app,
                        place: Arc::clone(&place),
                    };
                    let peer = ConnectionInfo::new().with_peer_addr(peer);
                    // Termin oddania miejsca jest pierwszy: żądania, które leży w gnieździe, gdy termin
                    // minął, serwer już nie czyta. Odczytane tuż przed nim może się jeszcze wykonać,
                    // choć odpowiedź przepadnie z połączeniem.
                    tokio::select! {
                        biased;
                        () = place.linger() => refusals.log("a connection did not give its place up in time"),
                        _ = connectrpc::server::serve_connection(stream, peer, app, config, ending) => {}
                        () = unused => {}
                    }
                }
                Ok(Ok(false)) => {
                    refusals.log("a connection does not speak HTTP/2");
                    let _ = tokio::time::timeout(ACCEPT_PAUSE, stream.write_all(NOT_HTTP2)).await;
                }
                Ok(Err(error)) => tracing::debug!(%error, "a connection ended before its preface"),
                Err(_) => refusals.log("a connection sent no HTTP/2 preface in time"),
            }
        });
    }
    drop(listener);
    while connections.join_next().await.is_some() {}
}

/// Bufory jądra połączenia `stream` po `bytes`, także gdy przyszło, zanim miało je gniazdo, które je
/// przyjęło, i wysyłka bez zwłoki.
fn bounded(stream: &TcpStream, bytes: usize) -> std::io::Result<()> {
    buffers(stream, bytes)?;
    stream.set_nodelay(true)
}

/// Bufory jądra gniazda `socket` po `bytes`.
fn buffers(socket: &impl AsFd, bytes: usize) -> std::io::Result<()> {
    rustix::net::sockopt::set_socket_recv_buffer_size(socket, bytes)?;
    rustix::net::sockopt::set_socket_send_buffer_size(socket, bytes)?;
    Ok(())
}

/// Czy `stream` zaczyna się całym wstępem HTTP/2; `false` przy pierwszym innym bajcie i przy końcu
/// strumienia. Niczego nie zabiera ze strumienia.
async fn speaks_http2(stream: &TcpStream) -> std::io::Result<bool> {
    let mut start = [0; PREFACE.len()];
    loop {
        let read = stream.peek(&mut start).await?;
        if read == 0 || start[..read] != PREFACE[..read] {
            return Ok(false);
        }
        if read == PREFACE.len() {
            return Ok(true);
        }
        // Część wstępu zostaje w gnieździe, więc jest ono dalej gotowe do odczytu.
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

/// Zamknięte przez granice połączenia w dzienniku: pierwsze od razu, dalsze najwyżej raz na
/// [`REFUSALS_LOGGED`], żeby obcy nie zapełnił dziennika.
#[derive(Default)]
struct Refusals(Mutex<Option<(Instant, u64)>>);

impl Refusals {
    fn log(&self, reason: &'static str) {
        let mut last = self.0.lock().expect("the lock of refusals is not poisoned");
        match &mut *last {
            Some((logged, quiet)) if logged.elapsed() < REFUSALS_LOGGED => *quiet += 1,
            other => {
                let quiet = other.map_or(0, |(_, quiet)| quiet);
                *other = Some((Instant::now(), 0));
                tracing::warn!(quiet, "closed a connection: {reason}");
            }
        }
    }
}

/// `response` z dokładnym `Content-Length`, gdy to unarna odpowiedź Connect (`application/proto`
/// albo `application/json`) bez niego. Strumienie i odpowiedzi gRPC zostają bez zmian.
async fn exact_length(response: Response) -> Response {
    let unary = response
        .headers()
        .get(header::CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .map(|value| {
            value
                .split(';')
                .next()
                .unwrap_or_default()
                .trim()
                .to_ascii_lowercase()
        })
        .is_some_and(|base| base == "application/proto" || base == "application/json");
    if !unary || response.headers().contains_key(header::CONTENT_LENGTH) {
        return response;
    }
    let (mut parts, body) = response.into_parts();
    match axum::body::to_bytes(body, usize::MAX).await {
        Ok(bytes) => {
            parts
                .headers
                .insert(header::CONTENT_LENGTH, HeaderValue::from(bytes.len()));
            Response::from_parts(parts, Body::from(bytes))
        }
        Err(error) => {
            tracing::warn!(%error, "the body of a unary answer did not come whole");
            StatusCode::INTERNAL_SERVER_ERROR.into_response()
        }
    }
}

fn serve_error(source: impl std::fmt::Display) -> ServerError {
    ServerError::Serve {
        reason: source.to_string(),
    }
}

/// Sonda zdrowia: stany z [`StaticChecker`], a strumień `Watch` kończy się, gdy serwer zaczyna
/// kończyć wywołania, żeby nie trzymał zamykania do końca `shutdown_grace`.
struct Health {
    statuses: Arc<StaticChecker>,
    stopping: Stopping,
}

impl Checker for Health {
    async fn check(&self, service: &str) -> Result<Status, ConnectError> {
        self.statuses.check(service).await
    }

    async fn watch(&self, service: &str) -> Result<StatusStream, ConnectError> {
        let statuses = self.statuses.watch(service).await?;
        let stopping = self.stopping.clone();
        Ok(StatusStream::new(statuses.take_until(async move {
            stopping.wait().await;
        })))
    }
}

/// Proces serwera: koperta ze środowiska, dziennik, wiązanie i obsługa do sygnału zamknięcia.
/// `services` buduje router z sygnałem zamykania; `names` to pełne nazwy usług dla sondy.
pub async fn run(
    services: impl FnOnce(Stopping) -> Router,
    names: &[&str],
) -> Result<(), ServerError> {
    run_with(names, |server, shutdown| async move {
        let router = services(server.stopping());
        server.serve(router, names, shutdown).await
    })
    .await
}

/// Proces serwera z jednym serwisem HTTP ([`Server::serve_http`]) w granicach `limits`, np.
/// strażnika: ta sama koperta, dziennik i sygnały co [`run`]. `service` dostaje sygnał zamykania.
pub async fn run_http<S>(
    service: impl FnOnce(Stopping) -> S,
    limits: Limits,
) -> Result<(), ServerError>
where
    S: Service<http::Request<axum::body::Body>, Error = Infallible> + Clone + Send + Sync + 'static,
    S::Response: IntoResponse,
    S::Future: Send + 'static,
{
    run_with(&[], |server, shutdown| async move {
        let service = service(server.stopping());
        server.serve_http(service, limits, shutdown).await
    })
    .await
}

/// Wspólny przebieg procesu: koperta, dziennik, sygnały, wiązanie; `serve` obsługuje do
/// pierwszego sygnału, a drugi kończy proces od razu.
async fn run_with<F, Fut>(names: &[&str], serve: F) -> Result<(), ServerError>
where
    F: FnOnce(Server, Shutdown) -> Fut,
    Fut: Future<Output = Result<(), ServerError>>,
{
    let envelope = ServerEnvelope::from_env()?;
    let filter = tracing_subscriber::EnvFilter::try_new(&envelope.log).map_err(|error| {
        EnvelopeError::Invalid {
            variable: "KOREA_SERVER_LOG".to_owned(),
            reason: error.to_string(),
        }
    })?;
    tracing_subscriber::fmt()
        .with_env_filter(filter)
        .with_writer(std::io::stderr)
        .with_ansi(std::io::stderr().is_terminal())
        // Wpis, którego nie da się sformatować albo zapisać, przepada bez śladu. Domyślnie biblioteka
        // zgłasza to przez `eprintln!`, a on przerywa proces, gdy standardowy błąd nie przyjmuje zapisu.
        .log_internal_errors(false)
        .init();

    let mut signals = Signals::install()?;
    let server = Server::bind(&envelope).await?;
    tracing::info!(address = %server.local_addr(), services = ?names, "serving");

    let (first, first_received) = tokio::sync::oneshot::channel::<()>();
    let forced = async move {
        signals.next().await;
        let _ = first.send(());
        signals.next().await;
    };
    let shutdown: Shutdown = Box::pin(async move {
        let _ = first_received.await;
    });
    tokio::select! {
        served = serve(server, shutdown) => served?,
        () = forced => return Err(ServerError::Forced),
    }
    tracing::info!("stopped");
    Ok(())
}

/// Pierwszy sygnał zamknięcia.
type Shutdown = std::pin::Pin<Box<dyn Future<Output = ()> + Send + 'static>>;

/// SIGTERM i SIGINT jako jeden ciąg sygnałów.
struct Signals {
    terminate: tokio::signal::unix::Signal,
    interrupt: tokio::signal::unix::Signal,
}

impl Signals {
    fn install() -> Result<Self, ServerError> {
        use tokio::signal::unix::{SignalKind, signal};
        let install = |kind| {
            signal(kind).map_err(|error| ServerError::Signal {
                reason: error.to_string(),
            })
        };
        Ok(Self {
            terminate: install(SignalKind::terminate())?,
            interrupt: install(SignalKind::interrupt())?,
        })
    }

    async fn next(&mut self) {
        tokio::select! {
            _ = self.terminate.recv() => {}
            _ = self.interrupt.recv() => {}
        }
        tracing::info!("shutdown signal received");
    }
}

/// Błąd startu albo pracy serwera.
#[derive(Debug, thiserror::Error)]
pub enum ServerError {
    /// Koperta serwera jest niepełna albo błędna.
    #[error(transparent)]
    Envelope(#[from] EnvelopeError),
    /// Obsługa sygnałów się nie zainstalowała.
    #[error("cannot handle shutdown signals: {reason}")]
    Signal { reason: String },
    /// Serwer nie związał się z adresem.
    #[error("cannot listen on {address}: {reason}")]
    Bind { address: SocketAddr, reason: String },
    /// Obsługa połączeń przerwała się błędem.
    #[error("serving failed: {reason}")]
    Serve { reason: String },
    /// Trwające wywołania nie skończyły się w czasie zamykania.
    #[error("calls did not finish within the shutdown grace of {grace:?}")]
    DrainTimeout { grace: Duration },
    /// Drugi sygnał przerwał zamykanie.
    #[error("a second shutdown signal forced the exit")]
    Forced,
}

#[cfg(test)]
mod tests {
    use rustix::net::sockopt;
    use tokio::net::{TcpListener, TcpStream};

    use super::{bounded, buffers};

    /// Bufory połączenia są takie, jak każe granica, a nie takie, jak wybrałoby jądro: od początku,
    /// po gnieździe, które je przyjęło.
    #[tokio::test]
    async fn the_buffers_of_a_connection_have_their_bound() {
        const BYTES: usize = 40 * 1024;

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let connection = async || {
            let (caller, accepted) = tokio::join!(TcpStream::connect(address), listener.accept());
            (caller.unwrap(), accepted.unwrap().0)
        };
        let sizes = |stream: &TcpStream| {
            let receive = sockopt::socket_recv_buffer_size(stream).unwrap();
            (receive, sockopt::socket_send_buffer_size(stream).unwrap())
        };
        // Linux liczy i podaje podwójną wartość.
        let bound = if cfg!(target_os = "linux") {
            2 * BYTES
        } else {
            BYTES
        };
        let (_caller, stream) = connection().await;
        bounded(&stream, BYTES).unwrap();
        assert_eq!(sizes(&stream), (bound, bound));
        assert!(stream.nodelay().unwrap());

        buffers(&listener, BYTES).unwrap();
        let (_caller, inherits) = connection().await;
        // macOS powiększa odziedziczony bufor odbioru do wielokrotności segmentu.
        if cfg!(target_os = "linux") {
            assert_eq!(sizes(&inherits), (bound, bound));
        }
    }
}
