//! Start procesu serwera.
//!
//! Serwer odpowiada przez gRPC, gRPC-Web i Connect z jednej obsługi wywołania (FW-62):
//! wszystkie trzy protokoły obsługuje `connectrpc` na tej samej trasie. Każdy serwer ma sondę
//! zdrowia `grpc.health.v1.Health` (FW-72) i zamyka się łagodnie na SIGTERM albo SIGINT:
//! sonda przechodzi na `NOT_SERVING`, nowe połączenia nie wchodzą, trwające kończą się.

use std::future::Future;
use std::net::SocketAddr;

use connectrpc::{BoundServer, Router};

use crate::envelope::{Envelope, EnvelopeError};

/// Koperta serwera.
#[derive(Debug, Clone, PartialEq, Eq, crate::Envelope)]
#[envelope(kind = "korea_server")]
pub struct ServerEnvelope {
    /// Adres, na którym serwer przyjmuje połączenia.
    #[field(default = "127.0.0.1:8080")]
    pub listen: SocketAddr,
}

/// Serwer związany z adresem, jeszcze bez obsługi.
pub struct Server {
    bound: BoundServer,
    local_addr: SocketAddr,
}

impl std::fmt::Debug for Server {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("Server")
            .field("local_addr", &self.local_addr)
            .finish_non_exhaustive()
    }
}

impl Server {
    /// Wiąże serwer z adresem z koperty.
    pub async fn bind(envelope: &ServerEnvelope) -> Result<Self, ServerError> {
        let bound = connectrpc::Server::bind(envelope.listen)
            .await
            .map_err(|source| ServerError::Bind {
                address: envelope.listen,
                reason: source.to_string(),
            })?;
        let local_addr = bound.local_addr().map_err(|source| ServerError::Bind {
            address: envelope.listen,
            reason: source.to_string(),
        })?;
        Ok(Self { bound, local_addr })
    }

    /// Adres, na którym serwer naprawdę słucha (przy porcie 0 przydzielony przez system).
    pub fn local_addr(&self) -> SocketAddr {
        self.local_addr
    }

    /// Obsługuje wywołania usług z `router`, aż `shutdown` się spełni. `services` to pełne
    /// nazwy usług dla sondy zdrowia, np. `xboards.echo.v1.Echo`.
    pub async fn serve(
        self,
        router: Router,
        services: &[&str],
        shutdown: impl Future<Output = ()> + Send + 'static,
    ) -> Result<(), ServerError> {
        let (router, health) = connectrpc_health::install_static(router, services.iter().copied());
        let signal = async move {
            shutdown.await;
            health.shutdown();
        };
        self.bound
            .serve_with_graceful_shutdown(router, signal)
            .await
            .map_err(|source| ServerError::Serve {
                reason: source.to_string(),
            })
    }
}

/// Proces serwera: dziennik, koperta ze środowiska, wiązanie i obsługa do sygnału zamknięcia.
pub async fn run(router: Router, services: &[&str]) -> Result<(), ServerError> {
    tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .with_writer(std::io::stderr)
        .init();

    let envelope = ServerEnvelope::from_env()?;
    let server = Server::bind(&envelope).await?;
    tracing::info!(address = %server.local_addr(), ?services, "serving");
    server.serve(router, services, shutdown_signal()).await?;
    tracing::info!("stopped");
    Ok(())
}

/// Spełnia się przy SIGTERM albo SIGINT.
pub async fn shutdown_signal() {
    let interrupt = tokio::signal::ctrl_c();
    #[cfg(unix)]
    {
        let mut terminate =
            tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
                .expect("the SIGTERM handler installs");
        tokio::select! {
            _ = interrupt => {}
            _ = terminate.recv() => {}
        }
    }
    #[cfg(not(unix))]
    {
        let _ = interrupt.await;
    }
    tracing::info!("shutdown signal received");
}

/// Błąd startu albo pracy serwera.
#[derive(Debug, thiserror::Error)]
pub enum ServerError {
    /// Koperta serwera jest niepełna albo błędna.
    #[error(transparent)]
    Envelope(#[from] EnvelopeError),
    /// Serwer nie związał się z adresem.
    #[error("cannot listen on {address}: {reason}")]
    Bind { address: SocketAddr, reason: String },
    /// Obsługa połączeń przerwała się błędem.
    #[error("serving failed: {reason}")]
    Serve { reason: String },
}
