//! Start procesu serwera.
//!
//! Serwer odpowiada przez gRPC, gRPC-Web i Connect z jednej obsługi wywołania (FW-62):
//! `connectrpc` rozpoznaje protokół na tej samej trasie. Obsługą są typowane usługi
//! ([`Server::serve`], [`run`]) albo jeden serwis HTTP, który sam czyta żądania, np. strażnik
//! ([`Server::serve_http`], [`run_http`]). Każdy serwer ma sondę zdrowia
//! `grpc.health.v1.Health` (FW-72), a strumienie bez końca trzyma przy życiu keepalive HTTP/2.
//! Sonda mówi `SERVING`, dopóki serwer się nie zamyka; serwer z gotowością ([`Server::ready_when`],
//! np. strażnik, który obsługuje dopiero po sekretach) mówi `SERVING` tylko wtedy, gdy jest gotowy.
//! Oba rodzaje obsługi korea składa w jeden router i podaje pętli połączeń connectrpc
//! (`connectrpc::axum::serve`): ten sam sterownik połączeń, keepalive i łagodne zamknięcie.
//!
//! Zamknięcie idzie w czterech krokach:
//! 1. sonda przechodzi na `NOT_SERVING`, a jej strumienie `Watch` to pokazują;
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
use std::sync::Arc;
use std::time::Duration;

use std::convert::Infallible;

use axum::body::Body;
use axum::response::{IntoResponse, Response};
use connectrpc::server::ConnectionConfig;
use connectrpc::{ConnectError, Router};
use connectrpc_health::{Checker, HealthExt, HealthService, StaticChecker, Status, StatusStream};
use futures::StreamExt;
use http::{HeaderValue, StatusCode, header};
use tokio::net::TcpListener;
use tokio::sync::watch;
use tokio_util::sync::CancellationToken;
use tower_service::Service;

use crate::envelope::{Envelope, EnvelopeError, NonZeroDuration};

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
    ready: Option<watch::Receiver<bool>>,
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
            ready: None,
        })
    }

    /// Serwer, którego sonda zdrowia mówi `SERVING` tylko wtedy, gdy `ready` ma `true`, a poza
    /// tym `NOT_SERVING` (dla całego procesu i każdej usługi). Od zamykania sonda mówi
    /// `NOT_SERVING` bez względu na `ready`; gotowość, której nadawca zniknął, zostaje przy
    /// ostatniej wartości.
    pub fn ready_when(mut self, ready: watch::Receiver<bool>) -> Self {
        self.ready = Some(ready);
        self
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
        self.serve_app(app, statuses, shutdown).await
    }

    /// Obsługuje każde żądanie przez `service`, poza sondą zdrowia, aż `shutdown` się spełni,
    /// i zamyka się tak jak [`Server::serve`]. `service` sam czyta żądanie i odpowiada w jego
    /// protokole; ciało żądania ma typ, który daje mu serwer. `services` to nazwy dla sondy.
    pub async fn serve_http<S>(
        self,
        service: S,
        services: &[&str],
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
        let (statuses, health) = self.health(Router::new(), services);
        let methods: Vec<String> = health
            .methods()
            .map(|method| format!("/{method}"))
            .collect();
        let health = health.into_axum_service();
        let app = methods
            .iter()
            .fold(axum::Router::new(), |app, path| {
                app.route_service(path, health.clone())
            })
            .fallback_service(service);
        self.serve_app(app, statuses, shutdown).await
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

    /// Obsługuje `app` w pętli połączeń connectrpc i zamyka się w krokach z opisu modułu.
    async fn serve_app(
        self,
        app: axum::Router,
        statuses: Arc<StaticChecker>,
        shutdown: impl Future<Output = ()> + Send + 'static,
    ) -> Result<(), ServerError> {
        // Gotowość przed pierwszym połączeniem: sonda nie mówi `SERVING`, zanim serwer jest gotowy.
        let following = self.ready.map(|mut ready| {
            ready_status(&statuses, *ready.borrow_and_update());
            let statuses = Arc::clone(&statuses);
            async move {
                while ready.changed().await.is_ok() {
                    ready_status(&statuses, *ready.borrow_and_update());
                }
                std::future::pending::<Infallible>().await
            }
        });
        let token = self.stopping.token.clone();
        let serving = connectrpc::axum::serve(self.listener, app)
            .with_connection_config(
                ConnectionConfig::new()
                    .with_http2_keepalive_interval(self.keepalive)
                    .with_max_concurrent_streams(self.max_streams.get()),
            )
            .with_graceful_shutdown(token.clone().cancelled_owned());
        let serving = std::future::IntoFuture::into_future(serving);
        tokio::pin!(serving);

        let notice = self.notice;
        let announced = async move {
            // Gotowość zmienia sondę tylko do zamykania.
            match following {
                Some(following) => tokio::select! {
                    () = shutdown => {}
                    never = following => match never {},
                },
                None => shutdown.await,
            }
            tracing::info!("not serving; stopping after the notice");
            statuses.shutdown();
            tokio::time::sleep(notice).await;
            tracing::info!("stopping; draining calls");
            token.cancel();
        };
        tokio::select! {
            served = &mut serving => return served.map_err(serve_error),
            () = announced => {}
        }

        match tokio::time::timeout(self.grace, serving).await {
            Ok(served) => served.map_err(serve_error),
            Err(_) => Err(ServerError::DrainTimeout { grace: self.grace }),
        }
    }
}

/// Stan sondy dla całego procesu i każdej usługi z gotowości `ready`.
fn ready_status(statuses: &StaticChecker, ready: bool) {
    let status = if ready {
        Status::Serving
    } else {
        Status::NotServing
    };
    for service in statuses.services() {
        statuses
            .set_status(&service, status)
            .expect("the service is registered");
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

/// Proces serwera z jednym serwisem HTTP ([`Server::serve_http`]), np. strażnika: ta sama
/// koperta, dziennik, sygnały i sonda co [`run`], a sonda mówi `SERVING` tylko przy gotowości
/// `ready` ([`Server::ready_when`]). `service` dostaje sygnał zamykania; `names` to nazwy dla
/// sondy.
pub async fn run_http<S>(
    service: impl FnOnce(Stopping) -> S,
    ready: watch::Receiver<bool>,
    names: &[&str],
) -> Result<(), ServerError>
where
    S: Service<http::Request<axum::body::Body>, Error = Infallible> + Clone + Send + Sync + 'static,
    S::Response: IntoResponse,
    S::Future: Send + 'static,
{
    run_with(names, |server, shutdown| async move {
        let service = service(server.stopping());
        server
            .ready_when(ready)
            .serve_http(service, names, shutdown)
            .await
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
