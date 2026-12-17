//! Koperta serwera: adres, na którym serwer przyjmuje połączenia.

#![cfg(not(target_arch = "wasm32"))]

use std::net::SocketAddr;

use korea::envelope::{Envelope, Variables};
use korea::server::ServerEnvelope;

#[test]
fn the_server_envelope_reads_its_listen_address() {
    let default: SocketAddr = "127.0.0.1:8080".parse().unwrap();
    let chosen: SocketAddr = "0.0.0.0:9000".parse().unwrap();

    assert_eq!(
        ServerEnvelope::read(&Variables::default()).map(|envelope| envelope.listen),
        Ok(default)
    );
    assert_eq!(
        ServerEnvelope::read(&Variables::from_pairs([(
            "KOREA_SERVER_LISTEN",
            "0.0.0.0:9000"
        )]))
        .map(|envelope| envelope.listen),
        Ok(chosen)
    );
}
