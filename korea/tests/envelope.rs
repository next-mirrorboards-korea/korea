//! Koperta konfiguracji: pola z derive, odczyt ze zmiennych, błędy z nazwą zmiennej.

use std::path::PathBuf;
use std::time::Duration;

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
fn a_blank_required_variable_counts_as_missing_and_is_named() {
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

#[test]
fn an_absent_required_variable_is_named() {
    assert_eq!(
        ProbeEnvelope::read(&Variables::default()),
        Err(EnvelopeError::Missing {
            variable: "PROBE_SERVICE_NAME".to_owned()
        })
    );
}

#[test]
fn durations_take_a_unit() {
    /// Koperta z czasem.
    #[derive(Debug, PartialEq, Eq, korea::Envelope)]
    #[envelope(kind = "probe_timer")]
    struct TimerEnvelope {
        /// Czas.
        #[field(default = "10s")]
        wait: Duration,
    }
    let read = |text: &str| {
        TimerEnvelope::read(&Variables::from_pairs([("PROBE_TIMER_WAIT", text)]))
            .map(|envelope| envelope.wait)
    };

    assert_eq!(TimerEnvelope::FIELDS[0].kind, FieldKind::Duration);
    assert_eq!(
        TimerEnvelope::read(&Variables::default()).map(|envelope| envelope.wait),
        Ok(Duration::from_secs(10))
    );
    assert_eq!(read("250ms"), Ok(Duration::from_millis(250)));
    assert_eq!(read("2m"), Ok(Duration::from_secs(120)));
    assert_eq!(read("0s"), Ok(Duration::ZERO));
    for invalid in ["10", "s", "1.5s", "10h", "-1s"] {
        assert!(
            matches!(read(invalid), Err(EnvelopeError::Invalid { .. })),
            "{invalid} is refused"
        );
    }
}

#[cfg(unix)]
#[test]
fn names_that_are_not_utf8_are_skipped_and_values_that_are_not_utf8_are_invalid() {
    use std::ffi::OsString;
    use std::os::unix::ffi::OsStringExt;
    let not_utf8 = || OsString::from_vec(vec![0x66, 0x6f, 0x80]);

    let unreadable_name = Variables::from_os_pairs([
        (OsString::from("PROBE_SERVICE_NAME"), OsString::from("echo")),
        (not_utf8(), OsString::from("anything")),
    ]);
    assert_eq!(
        ProbeEnvelope::read(&unreadable_name).map(|envelope| envelope.name),
        Ok("echo".to_owned())
    );

    let unreadable_value = Variables::from_os_pairs([
        (OsString::from("PROBE_SERVICE_NAME"), OsString::from("echo")),
        (OsString::from("PROBE_SERVICE_DATA_DIR"), not_utf8()),
    ]);
    assert_eq!(
        ProbeEnvelope::read(&unreadable_value),
        Err(EnvelopeError::Invalid {
            variable: "PROBE_SERVICE_DATA_DIR".to_owned(),
            reason: "the value is not UTF-8".to_owned(),
        })
    );
}

#[test]
fn debug_shows_names_and_never_values() {
    let variables = Variables::from_pairs([("PROBE_SERVICE_NAME", "do-not-print")]);

    let shown = format!("{variables:?}");
    assert!(shown.contains("PROBE_SERVICE_NAME"));
    assert!(!shown.contains("do-not-print"));
}

/// Zmienne z przedrostkiem koperty, które nie są jej polami: literówka, pole, którego nie ma,
/// i nic spoza przedrostka.
#[test]
fn unknown_names_the_variables_of_the_prefix_that_are_no_field() {
    let variables = Variables::from_pairs([
        ("PROBE_SERVICE_NAME", "echo"),
        ("PROBE_SERVICE_DRY_RUN", "true"),
        ("PROBE_SERVICE_DRYRUN", "true"),
        ("PROBE_SERVICE_STATE_KEY", "00"),
        ("PROBE_SERVICES_NAME", "other"),
        ("PATH", "/bin"),
    ]);
    assert_eq!(
        ProbeEnvelope::unknown(&variables),
        ["PROBE_SERVICE_DRYRUN", "PROBE_SERVICE_STATE_KEY"]
    );
    assert!(
        ProbeEnvelope::unknown(&Variables::from_pairs([("PROBE_SERVICE_NAME", "echo")])).is_empty()
    );
}

/// Pary podają każdą zmienną rosnąco po nazwie, z wartością bez przycinania (skrót konfiguracji
/// liczy się z tego, co przyszło).
#[test]
fn pairs_give_every_variable_by_name_with_its_value_as_given() {
    let variables = Variables::from_pairs([("B", " two "), ("A", "one"), ("C", "")]);
    let pairs: Vec<(&str, &str)> = variables
        .pairs()
        .map(|(name, value)| (name, value.to_str().unwrap()))
        .collect();
    assert_eq!(pairs, [("A", "one"), ("B", " two "), ("C", "")]);
}
