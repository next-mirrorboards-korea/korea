//! Koperta konfiguracji: pola z derive, odczyt ze zmiennych, błędy z nazwą zmiennej.

use std::path::PathBuf;

use korea::envelope::{Envelope, EnvelopeError, Field, FieldKind, Variables};

/// Koperta próbna.
#[derive(Debug, PartialEq, Eq, korea::Envelope)]
#[envelope(kind = "probe_service")]
struct ProbeEnvelope {
    /// Nazwa usługi.
    name: String,
    /// Największa wiadomość
    /// w bajtach.
    #[field(default = "4194304")]
    max_message_bytes: u64,
    /// Tryb próbny.
    #[field(default = "false")]
    dry_run: bool,
    /// Katalog danych.
    data_dir: Option<PathBuf>,
}

#[test]
fn the_derive_declares_every_field_in_order() {
    assert_eq!(ProbeEnvelope::KIND, "probe_service");
    assert_eq!(
        ProbeEnvelope::FIELDS,
        [
            Field {
                suffix: "NAME",
                kind: FieldKind::String,
                optional: false,
                default: None,
                description: "Nazwa usługi.",
            },
            Field {
                suffix: "MAX_MESSAGE_BYTES",
                kind: FieldKind::Integer,
                optional: false,
                default: Some("4194304"),
                description: "Największa wiadomość w bajtach.",
            },
            Field {
                suffix: "DRY_RUN",
                kind: FieldKind::Boolean,
                optional: false,
                default: Some("false"),
                description: "Tryb próbny.",
            },
            Field {
                suffix: "DATA_DIR",
                kind: FieldKind::Path,
                optional: true,
                default: None,
                description: "Katalog danych.",
            },
        ]
    );
    assert_eq!(
        ProbeEnvelope::FIELDS[1].variable(ProbeEnvelope::KIND),
        "PROBE_SERVICE_MAX_MESSAGE_BYTES"
    );
}

#[test]
fn defaults_and_absent_options_fill_what_is_not_set() {
    let variables = Variables::from_pairs([("PROBE_SERVICE_NAME", " echo ")]);

    assert_eq!(
        ProbeEnvelope::read(&variables),
        Ok(ProbeEnvelope {
            name: "echo".to_owned(),
            max_message_bytes: 4_194_304,
            dry_run: false,
            data_dir: None,
        })
    );
}

#[test]
fn set_variables_win_over_defaults() {
    let variables = Variables::from_pairs([
        ("PROBE_SERVICE_NAME", "echo"),
        ("PROBE_SERVICE_MAX_MESSAGE_BYTES", "1024"),
        ("PROBE_SERVICE_DRY_RUN", "true"),
        ("PROBE_SERVICE_DATA_DIR", "/var/lib/echo"),
    ]);

    assert_eq!(
        ProbeEnvelope::read(&variables),
        Ok(ProbeEnvelope {
            name: "echo".to_owned(),
            max_message_bytes: 1024,
            dry_run: true,
            data_dir: Some(PathBuf::from("/var/lib/echo")),
        })
    );
}

#[test]
fn a_missing_required_variable_is_named() {
    let empty = Variables::from_pairs([("PROBE_SERVICE_NAME", "  ")]);

    assert_eq!(
        ProbeEnvelope::read(&empty),
        Err(EnvelopeError::Missing {
            variable: "PROBE_SERVICE_NAME".to_owned()
        })
    );
    assert_eq!(
        ProbeEnvelope::read(&empty).unwrap_err().to_string(),
        "PROBE_SERVICE_NAME is required"
    );
}

#[test]
fn an_invalid_value_is_named_with_the_reason() {
    let variables = Variables::from_pairs([
        ("PROBE_SERVICE_NAME", "echo"),
        ("PROBE_SERVICE_DRY_RUN", "yes"),
    ]);

    assert_eq!(
        ProbeEnvelope::read(&variables),
        Err(EnvelopeError::Invalid {
            variable: "PROBE_SERVICE_DRY_RUN".to_owned(),
            reason: "expected true or false".to_owned(),
        })
    );
}
