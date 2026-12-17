//! Start procesu serwera.
//!
//! Serwer odpowiada przez gRPC, gRPC-Web i Connect z jednej obsługi wywołania (FW-62):
//! `connectrpc` rozpoznaje protokół na tej samej trasie. Każdy serwer ma sondę zdrowia
//! `grpc.health.v1.Health` (FW-72), a strumienie bez końca trzyma przy życiu keepalive HTTP/2.
//!
//! Zamknięcie idzie w czterech krokach:
//! 1. sonda przechodzi na `NOT_SERVING`, a jej strumienie `Watch` to pokazują;
//! 2. przez `shutdown_notice` serwer dalej przyjmuje wywołania, żeby równoważący ruch zdążył
//!    zauważyć zmianę;
//! 3. [`Stopping`] się spełnia: usługi kończą swoje strumienie bez końca czystym statusem,
//!    a serwer przestaje przyjmować połączenia i czeka na trwające wywołania;
//! 4. po `shutdown_grace` zamknięcie przegrywa z [`ServerError::DrainTimeout`].
//!
//! W [`run`] drugi SIGTERM albo SIGINT w trakcie zamykania kończy proces od razu.

use std::future::Future;
use std::io::IsTerminal;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use connectrpc::{BoundServer, ConnectError, Router};
use connectrpc_health::{Checker, HealthExt, HealthService, StaticChecker, Status, StatusStream};
use futures::StreamExt;
use tokio_util::sync::CancellationToken;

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
    bound: BoundServer,
    local_addr: SocketAddr,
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
        let bind_error = |reason: String| ServerError::Bind {
            address: envelope.listen,
            reason,
        };
        let bound = connectrpc::Server::bind(envelope.listen)
            .await
            .map_err(|source| bind_error(source.to_string()))?
            .with_http2_keepalive_interval(envelope.http2_keepalive.get());
        let local_addr = bound
            .local_addr()
            .map_err(|source| bind_error(source.to_string()))?;
        Ok(Self {
            bound,
            local_addr,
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
        let statuses = Arc::new(StaticChecker::with_services(services.iter().copied()));
        let health = Arc::new(HealthService::new(Health {
            statuses: Arc::clone(&statuses),
            stopping: self.stopping.clone(),
        }));
        let router = connectrpc_health::apply_request_limits(
            health.register(router),
            connectrpc_health::request_limits(),
        );

        let token = self.stopping.token.clone();
        let serving = self
            .bound
            .serve_with_graceful_shutdown(router, token.clone().cancelled_owned());
        tokio::pin!(serving);

        let notice = self.notice;
        let announced = async move {
            shutdown.await;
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
    let router = services(server.stopping());
    tracing::info!(address = %server.local_addr(), services = ?names, "serving");

    let (first, first_received) = tokio::sync::oneshot::channel::<()>();
    let forced = async move {
        signals.next().await;
        let _ = first.send(());
        signals.next().await;
    };
    let shutdown = async move {
        let _ = first_received.await;
    };
    tokio::select! {
        served = server.serve(router, names, shutdown) => served?,
        () = forced => return Err(ServerError::Forced),
    }
    tracing::info!("stopped");
    Ok(())
}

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
