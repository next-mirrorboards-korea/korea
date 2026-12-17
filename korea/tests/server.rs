//! Koperta serwera: wartości domyślne i nadpisane.

#![cfg(not(target_arch = "wasm32"))]

use std::time::Duration;

use korea::envelope::{Envelope, Variables};
use korea::server::ServerEnvelope;

#[test]
fn the_server_envelope_has_defaults_for_every_field() {
    assert_eq!(
        ServerEnvelope::read(&Variables::default()),
        Ok(ServerEnvelope {
            listen: "127.0.0.1:8080".parse().unwrap(),
            log: "info".to_owned(),
            shutdown_notice: Duration::from_secs(1),
            shutdown_grace: Duration::from_secs(10),
            http2_keepalive: Duration::from_secs(20),
        })
    );
}

#[test]
fn set_variables_win_in_the_server_envelope() {
    assert_eq!(
        ServerEnvelope::read(&Variables::from_pairs([
            ("KOREA_SERVER_LISTEN", "0.0.0.0:9000"),
            ("KOREA_SERVER_LOG", "debug"),
            ("KOREA_SERVER_SHUTDOWN_NOTICE", "0ms"),
            ("KOREA_SERVER_SHUTDOWN_GRACE", "30s"),
            ("KOREA_SERVER_HTTP2_KEEPALIVE", "5s"),
        ])),
        Ok(ServerEnvelope {
            listen: "0.0.0.0:9000".parse().unwrap(),
            log: "debug".to_owned(),
            shutdown_notice: Duration::ZERO,
            shutdown_grace: Duration::from_secs(30),
            http2_keepalive: Duration::from_secs(5),
        })
    );
}
