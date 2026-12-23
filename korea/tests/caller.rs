//! Dzwoniący z nagłówków `Aura-Caller-*`, które pisze strażnik (FW-184).

#![cfg(not(target_arch = "wasm32"))]

use std::os::unix::fs::PermissionsExt;
use std::path::Path;
use std::sync::LazyLock;

use http::{HeaderMap, HeaderValue};
use korea::caller::{
    self, Caller, CallerEnvelope, CallerError, Delegation, GuardToken, GuardTokenFile,
};
use korea::envelope::{Envelope, Variables};

/// Bajty tokenu tylko do testów i ich zapis.
const BYTES: [u8; 32] = [
    0x0f, 0x1e, 0x2d, 0x3c, 0x4b, 0x5a, 0x69, 0x78, 0x87, 0x96, 0xa5, 0xb4, 0xc3, 0xd2, 0xe1, 0xf0,
    0x0f, 0x1e, 0x2d, 0x3c, 0x4b, 0x5a, 0x69, 0x78, 0x87, 0x96, 0xa5, 0xb4, 0xc3, 0xd2, 0xe1, 0xf0,
];
const TOKEN: &str = "0f1e2d3c4b5a69788796a5b4c3d2e1f00f1e2d3c4b5a69788796a5b4c3d2e1f0";

/// Katalog z plikiem tokenu, który zapisał strażnik.
static WRITTEN: LazyLock<tempfile::TempDir> = LazyLock::new(|| {
    let dir = tempfile::tempdir().unwrap();
    GuardToken::from_bytes(&BYTES)
        .write(&dir.path().join("guard-token"))
        .unwrap();
    dir
});

fn token() -> GuardTokenFile {
    GuardTokenFile::new(WRITTEN.path().join("guard-token"))
}

fn guard() -> GuardToken {
    GuardToken::from_bytes(&BYTES)
}

fn headers(pairs: &[(&str, &str)]) -> HeaderMap {
    let mut map = HeaderMap::new();
    for (name, value) in pairs {
        map.append(
            http::HeaderName::from_bytes(name.as_bytes()).unwrap(),
            HeaderValue::from_str(value).unwrap(),
        );
    }
    map
}

fn complete(identity: &str, namespace: &str) -> HeaderMap {
    headers(&[
        ("aura-caller-identity", identity),
        ("aura-caller-number", "42"),
        ("aura-caller-namespace", namespace),
        ("aura-caller-delegation", "CLIENT"),
        ("aura-catalog-version", "3"),
        ("aura-guard-token", TOKEN),
    ])
}

#[test]
fn a_caller_reads_its_five_headers() {
    let caller = Caller::from_headers(&complete("mania/ala", "mania"), &token()).unwrap();
    assert_eq!(caller.identity(), "mania/ala");
    assert_eq!(caller.number(), 42);
    assert_eq!(caller.namespace(), "mania");
    assert_eq!(caller.delegation(), Delegation::Client);
    assert_eq!(caller.catalog_version(), 3);

    let top = Caller::from_headers(&complete("mania", "mania"), &token()).unwrap();
    assert_eq!(top.namespace(), "mania");
}

#[test]
fn the_guard_writes_what_a_service_reads() {
    let caller = Caller::new("mania/ala", 42, Delegation::Client, 3).unwrap();
    assert_eq!(caller.namespace(), "mania");

    let mut map = headers(&[("content-type", "application/proto")]);
    caller.write(&mut map, &guard());
    assert_eq!(Caller::from_headers(&map, &token()), Ok(caller));
    assert_eq!(map.len(), 7);
}

#[test]
fn writing_replaces_headers_of_the_same_names() {
    let mut map = complete("other", "other");
    map.append("aura-caller-identity", HeaderValue::from_static("more"));

    let caller = Caller::new("mania", u64::MAX, Delegation::Client, u64::MAX).unwrap();
    caller.write(&mut map, &guard());
    assert_eq!(Caller::from_headers(&map, &token()), Ok(caller));
}

#[test]
fn new_refuses_a_name_that_is_not_an_identity_name_and_a_number_or_a_version_0() {
    for name in [
        "",
        "Mania",
        "mania/",
        "/ala",
        "mania/ala/kot",
        "ma nia",
        "mania/Ala",
    ] {
        assert_eq!(
            Caller::new(name, 42, Delegation::Client, 3),
            Err(CallerError::Invalid {
                header: caller::IDENTITY_HEADER
            }),
            "{name:?}"
        );
    }
    assert_eq!(
        Caller::new("mania", 0, Delegation::Client, 3),
        Err(CallerError::Invalid {
            header: caller::NUMBER_HEADER
        })
    );
    assert_eq!(
        Caller::new("mania", 42, Delegation::Client, 0),
        Err(CallerError::Invalid {
            header: caller::CATALOG_VERSION_HEADER
        })
    );
}

/// Usługa za strażnikiem odróżnia klucz urządzenia od klucza działającej usługi.
#[test]
fn both_kinds_of_a_delegation_are_written_and_read() {
    for (delegation, text) in [
        (Delegation::Client, "CLIENT"),
        (Delegation::Service, "SERVICE"),
    ] {
        let caller = Caller::new("mania/echo", 42, delegation, 3).unwrap();
        let mut map = HeaderMap::new();
        caller.write(&mut map, &guard());
        assert_eq!(map[caller::DELEGATION_HEADER], text);
        assert_eq!(Caller::from_headers(&map, &token()), Ok(caller));
    }
}

/// Numer dzwoniącego i wersja katalogu mają jeden zapis: inny tekst tej samej liczby też odpada.
#[test]
fn a_number_is_read_only_in_the_form_the_guard_writes() {
    type Field = fn(&Caller) -> u64;
    let fields: [(&str, Field); 2] = [
        (caller::NUMBER_HEADER, Caller::number),
        (caller::CATALOG_VERSION_HEADER, Caller::catalog_version),
    ];
    for (header, field) in fields {
        let read = |number: &str| {
            let mut map = complete("mania", "mania");
            map.insert(header, HeaderValue::from_str(number).unwrap());
            Caller::from_headers(&map, &token()).map(|caller| field(&caller))
        };
        assert_eq!(read("1"), Ok(1));
        assert_eq!(read("18446744073709551615"), Ok(u64::MAX));
        for bad in [
            "",
            "0",
            "042",
            "+42",
            "-42",
            " 42",
            "42 ",
            "4 2",
            "4_2",
            "0x2a",
            "42.0",
            "18446744073709551616",
            "mania",
        ] {
            assert_eq!(
                read(bad),
                Err(CallerError::Invalid { header }),
                "{header} {bad:?}"
            );
        }
    }
}

#[test]
fn a_request_without_a_caller_is_refused_by_the_first_missing_header() {
    assert_eq!(
        Caller::from_headers(&HeaderMap::new(), &token()),
        Err(CallerError::Missing {
            header: caller::TOKEN_HEADER
        })
    );

    let mut map = complete("mania", "mania");
    map.remove("aura-caller-identity");
    assert_eq!(
        Caller::from_headers(&map, &token()),
        Err(CallerError::Missing {
            header: caller::IDENTITY_HEADER
        })
    );

    let mut map = complete("mania", "mania");
    map.remove("aura-caller-number");
    assert_eq!(
        Caller::from_headers(&map, &token()),
        Err(CallerError::Missing {
            header: caller::NUMBER_HEADER
        })
    );

    let mut map = complete("mania", "mania");
    map.remove("aura-caller-namespace");
    assert_eq!(
        Caller::from_headers(&map, &token()),
        Err(CallerError::Missing {
            header: caller::NAMESPACE_HEADER
        })
    );

    let mut map = complete("mania", "mania");
    map.remove("aura-caller-delegation");
    assert_eq!(
        Caller::from_headers(&map, &token()),
        Err(CallerError::Missing {
            header: caller::DELEGATION_HEADER
        })
    );

    let mut map = complete("mania", "mania");
    map.remove("aura-catalog-version");
    assert_eq!(
        Caller::from_headers(&map, &token()),
        Err(CallerError::Missing {
            header: caller::CATALOG_VERSION_HEADER
        })
    );
}

#[test]
fn a_header_given_twice_is_refused() {
    for header in caller::HEADERS {
        let mut map = complete("mania", "mania");
        let value = map.get(header).unwrap().clone();
        map.append(header, value);
        assert_eq!(
            Caller::from_headers(&map, &token()),
            Err(CallerError::Repeated { header }),
            "{header}"
        );
    }
}

#[test]
fn a_value_of_the_wrong_form_is_refused_by_its_header() {
    for (identity, namespace, delegation, header) in [
        ("Mania", "Mania", "CLIENT", caller::IDENTITY_HEADER),
        ("mania/ala/kot", "mania", "CLIENT", caller::IDENTITY_HEADER),
        ("mania/ala", "ala", "CLIENT", caller::NAMESPACE_HEADER),
        ("mania/ala", "mania/ala", "CLIENT", caller::NAMESPACE_HEADER),
        ("mania", "mania", "client", caller::DELEGATION_HEADER),
        ("mania", "mania", "service", caller::DELEGATION_HEADER),
        ("mania", "mania", "DEVICE", caller::DELEGATION_HEADER),
        ("mania", "mania", "", caller::DELEGATION_HEADER),
    ] {
        let map = headers(&[
            ("aura-caller-identity", identity),
            ("aura-caller-number", "42"),
            ("aura-caller-namespace", namespace),
            ("aura-caller-delegation", delegation),
            ("aura-catalog-version", "3"),
            ("aura-guard-token", TOKEN),
        ]);
        assert_eq!(
            Caller::from_headers(&map, &token()),
            Err(CallerError::Invalid { header }),
            "{identity} {namespace} {delegation}"
        );
    }
}

#[test]
fn a_value_that_is_not_text_is_refused_by_its_header() {
    let mut map = complete("mania", "mania");
    map.insert(
        "aura-caller-identity",
        HeaderValue::from_bytes(b"mani\xc4\x85").unwrap(),
    );
    assert_eq!(
        Caller::from_headers(&map, &token()),
        Err(CallerError::Invalid {
            header: caller::IDENTITY_HEADER
        })
    );
}

#[test]
fn an_error_names_the_header_and_never_its_value() {
    let map = complete("mania/sekret", "inna");
    let error = Caller::from_headers(&map, &token()).unwrap_err();
    let text = error.to_string();
    assert!(text.contains("Aura-Caller-Namespace"), "{text}");
    assert!(!text.contains("sekret") && !text.contains("inna"), "{text}");
}

#[test]
fn only_the_guard_token_lets_caller_headers_through() {
    let other = "1f1e2d3c4b5a69788796a5b4c3d2e1f00f1e2d3c4b5a69788796a5b4c3d2e1f0";
    let mut map = complete("mania", "mania");
    map.insert("aura-guard-token", HeaderValue::from_static(other));
    let error = Caller::from_headers(&map, &token()).unwrap_err();
    assert_eq!(
        error,
        CallerError::Invalid {
            header: caller::TOKEN_HEADER
        }
    );
    assert!(error.to_string().contains("Aura-Guard-Token"), "{error}");
    assert!(!error.to_string().contains(other), "{error}");

    let mut map = complete("mania", "mania");
    map.append("aura-guard-token", HeaderValue::from_static(TOKEN));
    assert_eq!(
        Caller::from_headers(&map, &token()),
        Err(CallerError::Repeated {
            header: caller::TOKEN_HEADER
        })
    );

    let mut map = complete("mania", "mania");
    map.insert("aura-guard-token", HeaderValue::from_static("short"));
    assert_eq!(
        Caller::from_headers(&map, &token()),
        Err(CallerError::Invalid {
            header: caller::TOKEN_HEADER
        })
    );
}

/// Plik tokenu ma dokładnie 64 małe litery szesnastkowe; inny plik to nazwana odmowa, której
/// tekst nie pokazuje ani tokenu, ani zawartości pliku.
#[test]
fn a_guard_token_file_holds_64_lowercase_hex_characters_and_never_shows_them() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("guard-token");
    let map = complete("mania", "mania");
    for bad in [
        String::new(),
        TOKEN[..63].to_owned(),
        format!("{TOKEN}0"),
        format!("{TOKEN}\n"),
        TOKEN.to_uppercase(),
        format!("{}g", &TOKEN[..63]),
    ] {
        std::fs::write(&path, &bad).unwrap();
        let error = Caller::from_headers(&map, &GuardTokenFile::new(&path)).unwrap_err();
        assert_eq!(error, CallerError::BadGuardToken, "{bad:?}");
        assert!(!error.to_string().contains(&TOKEN[..8]), "{error}");
    }

    assert_eq!(
        Caller::from_headers(&map, &GuardTokenFile::new(dir.path().join("none"))),
        Err(CallerError::NoGuardToken)
    );
    assert_eq!(
        CallerEnvelope::read(&Variables::from_pairs([(
            "KOREA_CALLER_GUARD_TOKEN_FILE",
            "/run/guard/token",
        )])),
        Ok(CallerEnvelope {
            guard_token_file: "/run/guard/token".into()
        })
    );
    assert!(CallerEnvelope::read(&Variables::from_pairs(std::iter::empty())).is_err());

    for shown in [format!("{:?}", guard()), format!("{:?}", token())] {
        assert!(!shown.contains(&TOKEN[..8]), "{shown}");
    }
}

/// Usługa nie idzie za dowiązaniem i czyta najwyżej token i jeden bajt: dowiązanie na
/// `/dev/zero` czy na prawdziwy token, sam `/dev/zero`, FIFO albo wielki plik to brak tokenu, nie
/// nieskończony odczyt ani zawieszenie (L2 przeglądu S3).
#[test]
fn a_guard_token_file_is_a_regular_file_read_without_links() {
    let dir = tempfile::tempdir().unwrap();
    let map = complete("mania", "mania");
    let real = dir.path().join("real");
    std::fs::write(&real, TOKEN).unwrap();
    assert!(Caller::from_headers(&map, &GuardTokenFile::new(&real)).is_ok());

    for (name, target) in [("zero", std::path::Path::new("/dev/zero")), ("link", &real)] {
        let link = dir.path().join(name);
        std::os::unix::fs::symlink(target, &link).unwrap();
        assert_eq!(
            Caller::from_headers(&map, &GuardTokenFile::new(&link)),
            Err(CallerError::NoGuardToken),
            "{name}"
        );
    }

    assert_eq!(
        Caller::from_headers(&map, &GuardTokenFile::new("/dev/zero")),
        Err(CallerError::BadGuardToken)
    );

    let fifo = dir.path().join("fifo");
    let made = std::process::Command::new("mkfifo")
        .arg(&fifo)
        .status()
        .unwrap();
    assert!(made.success());
    assert_eq!(
        Caller::from_headers(&map, &GuardTokenFile::new(&fifo)),
        Err(CallerError::BadGuardToken)
    );

    let big = dir.path().join("big");
    std::fs::write(&big, TOKEN.repeat(1 << 14)).unwrap();
    assert_eq!(
        Caller::from_headers(&map, &GuardTokenFile::new(&big)),
        Err(CallerError::BadGuardToken)
    );
}

#[test]
fn the_guard_token_is_a_caller_header_the_guard_writes() {
    let caller = Caller::new("mania", u64::MAX, Delegation::Client, u64::MAX).unwrap();
    let mut map = HeaderMap::new();
    caller.write(&mut map, &guard());
    assert_eq!(map.get(caller::TOKEN_HEADER).unwrap(), TOKEN);
}

/// Strażnik zapisuje token atomowo, tylko do odczytu; po jego restarcie usługa przyjmuje nowy
/// token bez restartu, a stary już nie.
#[test]
fn a_service_takes_the_token_of_a_restarted_guard() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("guard-token");
    let file = GuardTokenFile::new(&path);
    let with = |token: &GuardToken| {
        let mut map = HeaderMap::new();
        Caller::new("mania", u64::MAX, Delegation::Client, u64::MAX)
            .unwrap()
            .write(&mut map, token);
        map
    };
    let first = GuardToken::from_bytes(&[1; 32]);
    let second = GuardToken::from_bytes(&[2; 32]);

    // Usługa przed strażnikiem: tokenu jeszcze nie ma.
    assert_eq!(
        Caller::from_headers(&with(&first), &file),
        Err(CallerError::NoGuardToken)
    );

    first.write(&path).unwrap();
    assert!(Caller::from_headers(&with(&first), &file).is_ok());
    assert_eq!(mode(&path), 0o444);

    second.write(&path).unwrap();
    assert!(Caller::from_headers(&with(&second), &file).is_ok());
    assert_eq!(
        Caller::from_headers(&with(&first), &file),
        Err(CallerError::Invalid {
            header: caller::TOKEN_HEADER
        })
    );
    let names: Vec<_> = std::fs::read_dir(dir.path())
        .unwrap()
        .map(|entry| entry.unwrap().file_name())
        .collect();
    assert_eq!(names, ["guard-token"], "no file of a half write is left");
}

fn mode(path: &Path) -> u32 {
    std::fs::metadata(path).unwrap().permissions().mode() & 0o777
}
