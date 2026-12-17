//! Korea: wspólny zestaw serwerów i klientów usług w Rust (FW-72, FW-225).
//!
//! - [`caller`]: dzwoniący z nagłówków `Aura-Caller-*`, które pisze strażnik (FW-184);
//! - [`envelope`]: koperta konfiguracji, jedyna droga konfiguracji do procesu (FW-56…FW-59);
//! - [`server`]: start procesu serwera, jedna obsługa wywołania dla gRPC, gRPC-Web i Connect
//!   (FW-62), sonda zdrowia `grpc.health.v1` i zamykanie na sygnał;
//! - [`fetch`]: transport klienta w przeglądarce (`wasm32-unknown-unknown`) na Fetch API.

// Makra odwołują się do `::korea`, także wewnątrz tego crate'a.
extern crate self as korea;

pub mod caller;
pub mod envelope;

#[cfg(not(target_arch = "wasm32"))]
pub mod server;

#[cfg(target_arch = "wasm32")]
pub mod fetch;

pub use korea_macros::Envelope;
