//! Dzwoniący z nagłówków `Aura-Caller-*`, które pisze strażnik (FW-184).

use http::{HeaderMap, HeaderValue};
use korea::caller::{self, Caller, CallerEnvelope, CallerError, Delegation, GuardToken};
use korea::envelope::{Envelope, Variables};

/// Token tylko do testów.
const TOKEN: &str = "0f1e2d3c4b5a69788796a5b4c3d2e1f00f1e2d3c4b5a69788796a5b4c3d2e1f0";

fn token() -> GuardToken {
    CallerEnvelope::read(&Variables::from_pairs([(
        "KOREA_CALLER_GUARD_TOKEN",
        TOKEN,
    )]))
    .unwrap()
    .guard_token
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
        ("aura-caller-namespace", namespace),
        ("aura-caller-delegation", "CLIENT"),
        ("aura-guard-token", TOKEN),
    ])
}

#[test]
fn a_caller_reads_its_three_headers() {
    let caller = Caller::from_headers(&complete("mania/ala", "mania"), &token()).unwrap();
    assert_eq!(caller.identity(), "mania/ala");
    assert_eq!(caller.namespace(), "mania");
    assert_eq!(caller.delegation(), Delegation::Client);

    let top = Caller::from_headers(&complete("mania", "mania"), &token()).unwrap();
    assert_eq!(top.namespace(), "mania");
}

#[test]
fn the_guard_writes_what_a_service_reads() {
    let caller = Caller::new("mania/ala", Delegation::Client).unwrap();
    assert_eq!(caller.namespace(), "mania");

    let mut map = headers(&[("content-type", "application/proto")]);
    caller.write(&mut map, &token());
    assert_eq!(Caller::from_headers(&map, &token()), Ok(caller));
    assert_eq!(map.len(), 5);
}

#[test]
fn writing_replaces_headers_of_the_same_names() {
    let mut map = complete("other", "other");
    map.append("aura-caller-identity", HeaderValue::from_static("more"));

    let caller = Caller::new("mania", Delegation::Client).unwrap();
    caller.write(&mut map, &token());
    assert_eq!(Caller::from_headers(&map, &token()), Ok(caller));
}

#[test]
fn new_refuses_a_name_that_is_not_an_identity_name() {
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
            Caller::new(name, Delegation::Client),
            Err(CallerError::Invalid {
                header: caller::IDENTITY_HEADER
            }),
            "{name:?}"
        );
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
        ("mania", "mania", "SERVICE", caller::DELEGATION_HEADER),
        ("mania", "mania", "", caller::DELEGATION_HEADER),
    ] {
        let map = headers(&[
            ("aura-caller-identity", identity),
            ("aura-caller-namespace", namespace),
            ("aura-caller-delegation", delegation),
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

#[test]
fn a_guard_token_is_64_lowercase_hex_characters_and_never_shown() {
    let read = |value: &str| {
        CallerEnvelope::read(&Variables::from_pairs([(
            "KOREA_CALLER_GUARD_TOKEN",
            value,
        )]))
    };
    for bad in [
        "",
        &TOKEN[..63],
        &format!("{TOKEN}0"),
        &TOKEN.to_uppercase(),
        &format!("{}g", &TOKEN[..63]),
    ] {
        assert!(read(bad).is_err(), "{bad:?}");
    }
    assert!(CallerEnvelope::read(&Variables::from_pairs(std::iter::empty())).is_err());

    let shown = format!("{:?}", token());
    assert!(
        !shown.contains(TOKEN) && !shown.contains(&TOKEN[..8]),
        "{shown}"
    );
}

#[test]
fn the_guard_token_is_a_caller_header_the_guard_writes() {
    let caller = Caller::new("mania", Delegation::Client).unwrap();
    let mut map = HeaderMap::new();
    caller.write(&mut map, &token());
    assert_eq!(map.get(caller::TOKEN_HEADER).unwrap(), TOKEN);
}
