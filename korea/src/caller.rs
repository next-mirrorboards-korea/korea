//! Dzwoniący z nagłówków `Aura-Caller-*` (FW-184).
//!
//! Strażnik sprawdza dzwoniącego (podpis wywołania i delegację, FW-181), usuwa każdy nagłówek
//! `Aura-Caller-*`, który przysłał klient, i dopisuje trzy swoje:
//!
//! - `Aura-Caller-Identity`: pełna nazwa tożsamości, np. `mania/ala`;
//! - `Aura-Caller-Namespace`: nazwa jej przestrzeni, czyli tożsamości najwyższego poziomu,
//!   np. `mania`;
//! - `Aura-Caller-Delegation`: rodzaj delegacji, np. `CLIENT`.
//!
//! Nagłówkom wierzy się tylko z tokenem strażnika (`Aura-Guard-Token`, [`GuardToken`]): wspólnym
//! sekretem strażnika i usługi za nim, który oba procesy biorą z koperty `korea_caller`
//! (`KOREA_CALLER_GUARD_TOKEN`). Ktoś, kto dojdzie do usługi z pominięciem strażnika, nie zna
//! tokenu, więc jego nagłówki `Aura-Caller-*` nie przejdą. Strażnik usuwa też token przysłany
//! przez klienta, jak każdy nagłówek `Aura-*`.
//!
//! Usługa za strażnikiem czyta je przez [`Caller::from_headers`], a strażnik pisze przez
//! [`Caller::write`]: obie strony mają jedne nazwy i jedną postać. Token porównuje tylko
//! `from_headers`, w stałym czasie. Odczyt jest ścisły: brak
//! nagłówka, nagłówek dwa razy albo wartość w złej postaci to błąd, który nazywa nagłówek,
//! nigdy jego wartość. Postać nazwy sprawdzana tu to sam kształt (etykiety z `a-z`, `0-9`
//! i `-`, najwyżej jeden `/`); pełne reguły nazw (FW-101) stosuje łańcuch, z którego strażnik
//! bierze tożsamość.

use http::{HeaderMap, HeaderName, HeaderValue};
use subtle::ConstantTimeEq;

use crate::envelope::{FieldKind, Value};

/// Nagłówek z pełną nazwą tożsamości dzwoniącego.
pub const IDENTITY_HEADER: &str = "aura-caller-identity";
/// Nagłówek z przestrzenią dzwoniącego.
pub const NAMESPACE_HEADER: &str = "aura-caller-namespace";
/// Nagłówek z rodzajem delegacji dzwoniącego.
pub const DELEGATION_HEADER: &str = "aura-caller-delegation";
/// Wszystkie nagłówki dzwoniącego, w kolejności odczytu po tokenie.
pub const HEADERS: [&str; 3] = [IDENTITY_HEADER, NAMESPACE_HEADER, DELEGATION_HEADER];
/// Nagłówek z tokenem strażnika.
pub const TOKEN_HEADER: &str = "aura-guard-token";

/// Długość tokenu strażnika w znakach: 32 bajty jako małe litery szesnastkowe.
pub const TOKEN_LENGTH: usize = 64;

/// Koperta dzwoniącego: wspólna dla strażnika, który pisze nagłówki, i usługi, która je czyta.
#[derive(Debug, Clone, PartialEq, Eq, crate::Envelope)]
#[envelope(kind = "korea_caller")]
pub struct CallerEnvelope {
    /// Token strażnika: 64 małe litery szesnastkowe (32 losowe bajty), ten sam w strażniku
    /// i w usłudze za nim.
    pub guard_token: GuardToken,
}

/// Token strażnika: wspólny sekret strażnika i usługi za nim. `Debug` go nie pokazuje.
#[derive(Clone, PartialEq, Eq)]
pub struct GuardToken(String);

impl std::fmt::Debug for GuardToken {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("GuardToken(..)")
    }
}

impl GuardToken {
    /// Czy `value` to ten token; porównanie w stałym czasie.
    fn matches(&self, value: &[u8]) -> bool {
        bool::from(self.0.as_bytes().ct_eq(value))
    }
}

impl Value for GuardToken {
    const KIND: FieldKind = FieldKind::String;

    fn parse(text: &str) -> Result<Self, String> {
        if text.len() == TOKEN_LENGTH
            && text
                .bytes()
                .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
        {
            Ok(Self(text.to_owned()))
        } else {
            Err(format!(
                "expected {TOKEN_LENGTH} lowercase hexadecimal characters"
            ))
        }
    }
}

/// Rodzaj delegacji, którą podpisał dzwoniący.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Delegation {
    /// Klucz urządzenia, którym podpisuje `x` (`CLIENT`).
    Client,
}

impl Delegation {
    /// Wartość nagłówka.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Client => "CLIENT",
        }
    }

    fn parse(value: &str) -> Option<Self> {
        match value {
            "CLIENT" => Some(Self::Client),
            _ => None,
        }
    }
}

/// Dzwoniący sprawdzony przez strażnika.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Caller {
    identity: String,
    namespace_length: usize,
    delegation: Delegation,
}

impl Caller {
    /// Dzwoniący o pełnej nazwie `identity`; przestrzeń to jej pierwsza część.
    pub fn new(identity: &str, delegation: Delegation) -> Result<Self, CallerError> {
        let namespace = namespace(identity).ok_or(CallerError::Invalid {
            header: IDENTITY_HEADER,
        })?;
        Ok(Self {
            identity: identity.to_owned(),
            namespace_length: namespace.len(),
            delegation,
        })
    }

    /// Dzwoniący z nagłówków, które napisał strażnik o tokenie `token`.
    pub fn from_headers(headers: &HeaderMap, token: &GuardToken) -> Result<Self, CallerError> {
        let mut tokens = headers.get_all(TOKEN_HEADER).iter();
        let given = tokens.next().ok_or(CallerError::Missing {
            header: TOKEN_HEADER,
        })?;
        if tokens.next().is_some() {
            return Err(CallerError::Repeated {
                header: TOKEN_HEADER,
            });
        }
        if !token.matches(given.as_bytes()) {
            return Err(CallerError::Invalid {
                header: TOKEN_HEADER,
            });
        }

        let identity = single(headers, IDENTITY_HEADER)?;
        let namespace_value = single(headers, NAMESPACE_HEADER)?;
        let delegation = single(headers, DELEGATION_HEADER)?;

        let caller = Self::new(
            identity,
            Delegation::parse(delegation).ok_or(CallerError::Invalid {
                header: DELEGATION_HEADER,
            })?,
        )?;

        if caller.namespace() != namespace_value {
            return Err(CallerError::Invalid {
                header: NAMESPACE_HEADER,
            });
        }

        Ok(caller)
    }

    /// Pełna nazwa tożsamości, np. `mania/ala`.
    pub fn identity(&self) -> &str {
        &self.identity
    }

    /// Przestrzeń, np. `mania`.
    pub fn namespace(&self) -> &str {
        &self.identity[..self.namespace_length]
    }

    /// Rodzaj delegacji.
    pub fn delegation(&self) -> Delegation {
        self.delegation
    }

    /// Zapisuje trzy nagłówki dzwoniącego i token strażnika `token` w miejsce nagłówków o tych
    /// nazwach.
    pub fn write(&self, headers: &mut HeaderMap, token: &GuardToken) {
        let value = HeaderValue::from_str(&token.0).expect("a guard token is a header value");
        headers.insert(HeaderName::from_static(TOKEN_HEADER), value);

        for (name, value) in [
            (IDENTITY_HEADER, self.identity()),
            (NAMESPACE_HEADER, self.namespace()),
            (DELEGATION_HEADER, self.delegation.as_str()),
        ] {
            // Wartości mają postać nazwy albo rodzaju, więc są poprawnym nagłówkiem.
            let value = HeaderValue::from_str(value).expect("a caller value is a header value");
            headers.insert(HeaderName::from_static(name), value);
        }
    }
}

/// Odmowa odczytu dzwoniącego; nazywa nagłówek, nigdy jego wartości.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum CallerError {
    /// Nagłówka nie ma.
    #[error("{} is missing", display(header))]
    Missing { header: &'static str },
    /// Nagłówek jest więcej niż raz.
    #[error("{} is given more than once", display(header))]
    Repeated { header: &'static str },
    /// Wartość nagłówka ma złą postać.
    #[error("{} has the wrong form", display(header))]
    Invalid { header: &'static str },
}

fn single<'a>(headers: &'a HeaderMap, header: &'static str) -> Result<&'a str, CallerError> {
    let mut values = headers.get_all(header).iter();
    let value = values.next().ok_or(CallerError::Missing { header })?;
    if values.next().is_some() {
        return Err(CallerError::Repeated { header });
    }
    value.to_str().map_err(|_| CallerError::Invalid { header })
}

/// Przestrzeń nazwy `identity`: `mania` albo `mania/ala` daje `mania`; dla napisu, który nie ma
/// kształtu nazwy, `None`.
fn namespace(identity: &str) -> Option<&str> {
    let (namespace, label) = match identity.split_once('/') {
        Some((namespace, label)) => (namespace, Some(label)),
        None => (identity, None),
    };
    let part = |part: &str| {
        !part.is_empty()
            && part
                .bytes()
                .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'-')
    };
    (part(namespace) && label.is_none_or(part)).then_some(namespace)
}

/// Nazwa nagłówka w zapisie z wielkimi literami, np. `Aura-Caller-Identity`.
fn display(header: &str) -> String {
    header
        .split('-')
        .map(|word| {
            let mut chars = word.chars();
            chars.next().map_or_else(String::new, |first| {
                first.to_ascii_uppercase().to_string() + chars.as_str()
            })
        })
        .collect::<Vec<_>>()
        .join("-")
}
