//! Koperta serwera: wartości domyślne i nadpisane.

#![cfg(not(target_arch = "wasm32"))]

use std::num::NonZeroU32;
use std::time::Duration;

use korea::envelope::{Envelope, EnvelopeError, NonZeroDuration, Variables};
use korea::server::ServerEnvelope;

#[test]
fn the_server_envelope_has_defaults_for_every_field() {
    assert_eq!(
        ServerEnvelope::read(&Variables::default()),
        Ok(ServerEnvelope {
            listen: "127.0.0.1:8080".parse().unwrap(),
            log: "info".to_owned(),
            shutdown_notice: positive(Duration::from_secs(1)),
            shutdown_grace: Duration::from_secs(10),
            http2_keepalive: positive(Duration::from_secs(20)),
            max_streams: NonZeroU32::new(128).unwrap(),
        })
    );
}

#[test]
fn set_variables_win_in_the_server_envelope() {
    assert_eq!(
        ServerEnvelope::read(&Variables::from_pairs([
            ("KOREA_SERVER_LISTEN", "0.0.0.0:9000"),
            ("KOREA_SERVER_LOG", "debug"),
            ("KOREA_SERVER_SHUTDOWN_NOTICE", "200ms"),
            ("KOREA_SERVER_SHUTDOWN_GRACE", "30s"),
            ("KOREA_SERVER_HTTP2_KEEPALIVE", "5s"),
            ("KOREA_SERVER_MAX_STREAMS", "16"),
        ])),
        Ok(ServerEnvelope {
            listen: "0.0.0.0:9000".parse().unwrap(),
            log: "debug".to_owned(),
            shutdown_notice: positive(Duration::from_millis(200)),
            shutdown_grace: Duration::from_secs(30),
            http2_keepalive: positive(Duration::from_secs(5)),
            max_streams: NonZeroU32::new(16).unwrap(),
        })
    );
}

#[test]
fn the_notice_and_the_keepalive_must_be_greater_than_zero() {
    for variable in [
        "KOREA_SERVER_SHUTDOWN_NOTICE",
        "KOREA_SERVER_HTTP2_KEEPALIVE",
    ] {
        assert_eq!(
            ServerEnvelope::read(&Variables::from_pairs([(variable, "0s")])),
            Err(EnvelopeError::Invalid {
                variable: variable.to_owned(),
                reason: "must be greater than zero".to_owned(),
            })
        );
    }
    assert_eq!(
        ServerEnvelope::read(&Variables::from_pairs([(
            "KOREA_SERVER_SHUTDOWN_GRACE",
            "0s"
        )]))
        .map(|envelope| envelope.shutdown_grace),
        Ok(Duration::ZERO),
        "a zero grace means no waiting for calls"
    );
}

fn positive(duration: Duration) -> NonZeroDuration {
    NonZeroDuration::new(duration).expect("the duration is not zero")
}

#[test]
fn the_stream_limit_must_be_greater_than_zero() {
    assert_eq!(
        ServerEnvelope::read(&Variables::from_pairs([("KOREA_SERVER_MAX_STREAMS", "0")])),
        Err(EnvelopeError::Invalid {
            variable: "KOREA_SERVER_MAX_STREAMS".to_owned(),
            reason: "must be greater than zero".to_owned(),
        })
    );
}
