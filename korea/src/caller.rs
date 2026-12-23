//! Dzwoniący z nagłówków `Aura-Caller-*` (FW-184).
//!
//! Strażnik sprawdza dzwoniącego (podpis wywołania i delegację, FW-181), usuwa każdy nagłówek
//! `Aura-*`, który przysłał klient, i dopisuje pięć swoich:
//!
//! - `Aura-Caller-Identity`: pełna nazwa tożsamości, np. `mania/ala`;
//! - `Aura-Caller-Number`: numer tożsamości na łańcuchu Mirrorboards, dziesiętnie, od 1, np. `42`;
//!   nazwa mówi, jak dzwoniący się nazywa, a numerem usługa zapisuje, kim jest;
//! - `Aura-Caller-Namespace`: nazwa jej przestrzeni, czyli tożsamości najwyższego poziomu,
//!   np. `mania`;
//! - `Aura-Caller-Delegation`: rodzaj delegacji: `CLIENT` (klucz urządzenia) albo `SERVICE` (klucz
//!   działającej usługi);
//! - `Aura-Catalog-Version`: wersja wpisu katalogu, w której strażnik sprawdził wywołanie,
//!   dziesiętnie, od 1, np. `3`; innej strażnik nie przepuszcza, więc usługa nie ma jej skąd brać
//!   indziej.
//!
//! Nagłówkom wierzy się tylko z tokenem strażnika (`Aura-Guard-Token`, [`GuardToken`]): wspólnym
//! sekretem strażnika i usługi za nim. Strażnik losuje go przy każdym starcie i zapisuje
//! ([`GuardToken::write`]) do pliku z koperty `korea_caller` (`KOREA_CALLER_GUARD_TOKEN_FILE`),
//! a usługa czyta go z tego pliku ([`GuardTokenFile`]). Ktoś, kto dojdzie do usługi z pominięciem
//! strażnika, nie zna tokenu, więc jego nagłówki nie przejdą. Strażnik usuwa też
//! token przysłany przez klienta, jak każdy nagłówek `Aura-*`. Token nigdy nie leży
//! w zmiennej środowiska: tę dziedziczy każdy proces potomny i widać ją w `/proc`.
//!
//! Usługa za strażnikiem czyta je przez [`Caller::from_headers`], a strażnik pisze przez
//! [`Caller::write`]: obie strony mają jedne nazwy i jedną postać. Token porównuje tylko
//! `from_headers`, w stałym czasie; przy niezgodności usługa czyta plik ponownie, gdy się
//! zmienił (strażnik po restarcie ma nowy token). Odczyt jest ścisły: brak
//! nagłówka, nagłówek dwa razy albo wartość w złej postaci to błąd, który nazywa nagłówek,
//! nigdy jego wartość. Postać nazwy sprawdzana tu to sam kształt (etykiety z `a-z`, `0-9`
//! i `-`, najwyżej jeden `/`); pełne reguły nazw (FW-101) stosuje łańcuch, z którego strażnik
//! bierze tożsamość.

use std::num::NonZeroU64;

use http::{HeaderMap, HeaderName, HeaderValue};
#[cfg(not(target_arch = "wasm32"))]
use subtle::ConstantTimeEq;

/// Nagłówek z pełną nazwą tożsamości dzwoniącego.
pub const IDENTITY_HEADER: &str = "aura-caller-identity";
/// Nagłówek z numerem tożsamości dzwoniącego.
pub const NUMBER_HEADER: &str = "aura-caller-number";
/// Nagłówek z przestrzenią dzwoniącego.
pub const NAMESPACE_HEADER: &str = "aura-caller-namespace";
/// Nagłówek z rodzajem delegacji dzwoniącego.
pub const DELEGATION_HEADER: &str = "aura-caller-delegation";
/// Nagłówek z wersją katalogu, w której strażnik sprawdził wywołanie.
pub const CATALOG_VERSION_HEADER: &str = "aura-catalog-version";
/// Wszystkie nagłówki dzwoniącego, w kolejności odczytu po tokenie.
pub const HEADERS: [&str; 5] = [
    IDENTITY_HEADER,
    NUMBER_HEADER,
    NAMESPACE_HEADER,
    DELEGATION_HEADER,
    CATALOG_VERSION_HEADER,
];
/// Nagłówek z tokenem strażnika.
pub const TOKEN_HEADER: &str = "aura-guard-token";

/// Długość tokenu strażnika w znakach: 32 bajty jako małe litery szesnastkowe.
pub const TOKEN_LENGTH: usize = 64;

/// Koperta dzwoniącego: wspólna dla strażnika, który pisze nagłówki, i usługi, która je czyta.
#[cfg(not(target_arch = "wasm32"))]
#[derive(Debug, Clone, PartialEq, Eq, crate::Envelope)]
#[envelope(kind = "korea_caller")]
pub struct CallerEnvelope {
    /// Plik tokenu strażnika: strażnik go pisze, usługa za nim czyta.
    pub guard_token_file: std::path::PathBuf,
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
    /// Token z 32 losowych bajtów `bytes`, jako 64 małe litery szesnastkowe.
    pub fn from_bytes(bytes: &[u8; 32]) -> Self {
        const DIGITS: &[u8; 16] = b"0123456789abcdef";
        let text = bytes
            .iter()
            .flat_map(|byte| {
                [
                    DIGITS[usize::from(byte >> 4)],
                    DIGITS[usize::from(byte & 0xf)],
                ]
            })
            .map(char::from)
            .collect();
        Self(text)
    }

    /// Token z pliku: dokładnie 64 małe litery szesnastkowe, bez końca linii.
    #[cfg(not(target_arch = "wasm32"))]
    fn parse(text: &[u8]) -> Option<Self> {
        (text.len() == TOKEN_LENGTH
            && text
                .iter()
                .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(byte)))
        .then(|| Self(String::from_utf8_lossy(text).into_owned()))
    }

    /// Czy `value` to ten token; porównanie w stałym czasie.
    #[cfg(not(target_arch = "wasm32"))]
    fn matches(&self, value: &[u8]) -> bool {
        bool::from(self.0.as_bytes().ct_eq(value))
    }

    /// Zapisuje token do `path` atomowo: najpierw do pliku obok (`.<nazwa>.new`, tylko do
    /// odczytu, 0444), potem `rename`. Czytający widzi stary token albo nowy, nigdy część.
    #[cfg(not(target_arch = "wasm32"))]
    pub fn write(&self, path: &std::path::Path) -> std::io::Result<()> {
        use std::io::Write;
        use std::os::unix::fs::OpenOptionsExt;

        let name = path.file_name().ok_or_else(|| {
            std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "the token file has no file name",
            )
        })?;
        let mut next_name = std::ffi::OsString::from(".");
        next_name.push(name);
        next_name.push(".new");
        let next = path.with_file_name(next_name);
        match std::fs::remove_file(&next) {
            Err(error) if error.kind() != std::io::ErrorKind::NotFound => return Err(error),
            _ => {}
        }
        let mut file = std::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o444)
            .open(&next)?;
        file.write_all(self.0.as_bytes())?;
        file.sync_all()?;
        std::fs::rename(&next, path)
    }
}

/// Plik tokenu strażnika po stronie usługi. Token czyta przy pierwszym wywołaniu, a ponownie,
/// gdy podany token się nie zgadza i plik się od tego czasu zmienił (inny i-węzeł, rozmiar albo
/// czas zmiany): strażnik po restarcie zapisuje nowy. Pliku może jeszcze nie być, gdy usługa
/// startuje przed strażnikiem. Czyta bez dowiązań symbolicznych, bez czekania, z jednego
/// deskryptora i najwyżej token i jeden bajt: `/dev/zero` albo FIFO w miejscu pliku to brak
/// tokenu, a nie nieskończony odczyt.
#[cfg(not(target_arch = "wasm32"))]
#[derive(Debug)]
pub struct GuardTokenFile {
    path: std::path::PathBuf,
    read: std::sync::Mutex<Option<Read>>,
}

/// Ostatni odczyt pliku: jego tożsamość i token (albo powód, dla którego go nie ma).
#[cfg(not(target_arch = "wasm32"))]
#[derive(Debug)]
struct Read {
    identity: Identity,
    token: Result<GuardToken, CallerError>,
}

#[cfg(not(target_arch = "wasm32"))]
impl GuardTokenFile {
    /// Plik tokenu pod `path`.
    pub fn new(path: impl Into<std::path::PathBuf>) -> Self {
        Self {
            path: path.into(),
            read: std::sync::Mutex::new(None),
        }
    }

    /// Plik tokenu z koperty `korea_caller`.
    pub fn from_envelope(envelope: &CallerEnvelope) -> Self {
        Self::new(envelope.guard_token_file.clone())
    }

    /// Czy `given` to bieżący token strażnika.
    fn check(&self, given: &[u8]) -> Result<(), CallerError> {
        let mut read = self
            .read
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if let Some(Read {
            token: Ok(token), ..
        }) = read.as_ref()
            && token.matches(given)
        {
            return Ok(());
        }

        let (file, identity) = match open(&self.path) {
            Ok(opened) => opened,
            Err(_) => {
                *read = None;
                return Err(CallerError::NoGuardToken);
            }
        };
        if read.as_ref().is_none_or(|read| read.identity != identity) {
            *read = Some(Read {
                identity,
                token: read_token(file),
            });
        }
        match read.as_ref().map(|read| &read.token) {
            Some(Ok(token)) if token.matches(given) => Ok(()),
            Some(Ok(_)) => Err(CallerError::Invalid {
                header: TOKEN_HEADER,
            }),
            Some(Err(error)) => Err(*error),
            None => Err(CallerError::NoGuardToken),
        }
    }
}

/// Tożsamość pliku: urządzenie, i-węzeł, rozmiar i czas zmiany. Strażnik zapisuje token przez
/// `rename`, więc nowy token to nowy i-węzeł.
#[cfg(not(target_arch = "wasm32"))]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Identity {
    device: u64,
    inode: u64,
    size: i64,
    modified: (i64, i64),
}

/// Plik `path` otwarty do odczytu bez podążania za dowiązaniem i bez czekania na FIFO, z jego
/// tożsamością z tego samego deskryptora.
#[cfg(not(target_arch = "wasm32"))]
fn open(path: &std::path::Path) -> std::io::Result<(std::fs::File, Identity)> {
    use rustix::fs::{Mode, OFlags};
    let fd = rustix::fs::open(
        path,
        OFlags::RDONLY | OFlags::NOFOLLOW | OFlags::NONBLOCK | OFlags::CLOEXEC,
        Mode::empty(),
    )?;
    let stat = rustix::fs::fstat(&fd)?;
    #[allow(clippy::useless_conversion, clippy::unnecessary_cast)]
    let identity = Identity {
        device: stat.st_dev as u64,
        inode: stat.st_ino as u64,
        size: stat.st_size as i64,
        modified: (stat.st_mtime as i64, stat.st_mtime_nsec as i64),
    };
    Ok((std::fs::File::from(fd), identity))
}

/// Token z otwartego pliku `file`: odczyt nie bierze więcej niż token i jeden bajt.
#[cfg(not(target_arch = "wasm32"))]
fn read_token(file: std::fs::File) -> Result<GuardToken, CallerError> {
    use std::io::Read as _;
    let mut text = Vec::with_capacity(TOKEN_LENGTH + 1);
    file.take(TOKEN_LENGTH as u64 + 1)
        .read_to_end(&mut text)
        .map_err(|_| CallerError::NoGuardToken)?;
    GuardToken::parse(&text).ok_or(CallerError::BadGuardToken)
}

/// Rodzaj delegacji, którą podpisał dzwoniący.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Delegation {
    /// Klucz urządzenia, którym podpisuje `x` (`CLIENT`).
    Client,
    /// Klucz działającej usługi (`SERVICE`): dzwoni usługa tej tożsamości, a nie osoba ani narzędzie.
    Service,
}

impl Delegation {
    /// Wartość nagłówka.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Client => "CLIENT",
            Self::Service => "SERVICE",
        }
    }

    #[cfg(not(target_arch = "wasm32"))]
    fn parse(value: &str) -> Option<Self> {
        match value {
            "CLIENT" => Some(Self::Client),
            "SERVICE" => Some(Self::Service),
            _ => None,
        }
    }
}

/// Dzwoniący sprawdzony przez strażnika.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Caller {
    identity: String,
    number: NonZeroU64,
    namespace_length: usize,
    delegation: Delegation,
    catalog_version: NonZeroU64,
}

impl Caller {
    /// Dzwoniący o pełnej nazwie `identity` i numerze `number`, od 1, sprawdzony w wersji katalogu
    /// `catalog_version`, od 1; przestrzeń to pierwsza część nazwy.
    pub fn new(
        identity: &str,
        number: u64,
        delegation: Delegation,
        catalog_version: u64,
    ) -> Result<Self, CallerError> {
        let namespace = namespace(identity).ok_or(CallerError::Invalid {
            header: IDENTITY_HEADER,
        })?;
        let number = NonZeroU64::new(number).ok_or(CallerError::Invalid {
            header: NUMBER_HEADER,
        })?;
        let catalog_version = NonZeroU64::new(catalog_version).ok_or(CallerError::Invalid {
            header: CATALOG_VERSION_HEADER,
        })?;
        Ok(Self {
            identity: identity.to_owned(),
            number,
            namespace_length: namespace.len(),
            delegation,
            catalog_version,
        })
    }

    /// Dzwoniący z nagłówków, które napisał strażnik o tokenie z pliku `token`.
    #[cfg(not(target_arch = "wasm32"))]
    pub fn from_headers(headers: &HeaderMap, token: &GuardTokenFile) -> Result<Self, CallerError> {
        let mut tokens = headers.get_all(TOKEN_HEADER).iter();
        let given = tokens.next().ok_or(CallerError::Missing {
            header: TOKEN_HEADER,
        })?;
        if tokens.next().is_some() {
            return Err(CallerError::Repeated {
                header: TOKEN_HEADER,
            });
        }
        token.check(given.as_bytes())?;

        let identity = single(headers, IDENTITY_HEADER)?;
        let number = single(headers, NUMBER_HEADER)?;
        let namespace_value = single(headers, NAMESPACE_HEADER)?;
        let delegation = single(headers, DELEGATION_HEADER)?;
        let catalog_version = single(headers, CATALOG_VERSION_HEADER)?;

        let caller = Self::new(
            identity,
            decimal(number).ok_or(CallerError::Invalid {
                header: NUMBER_HEADER,
            })?,
            Delegation::parse(delegation).ok_or(CallerError::Invalid {
                header: DELEGATION_HEADER,
            })?,
            decimal(catalog_version).ok_or(CallerError::Invalid {
                header: CATALOG_VERSION_HEADER,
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

    /// Numer tożsamości, od 1: tym numerem usługa zapisuje, czyje są dane i kto ma rolę.
    pub fn number(&self) -> u64 {
        self.number.get()
    }

    /// Przestrzeń, np. `mania`.
    pub fn namespace(&self) -> &str {
        &self.identity[..self.namespace_length]
    }

    /// Rodzaj delegacji.
    pub fn delegation(&self) -> Delegation {
        self.delegation
    }

    /// Wersja wpisu katalogu, w której strażnik sprawdził wywołanie, od 1: jedyna, którą usługa
    /// obsługuje.
    pub fn catalog_version(&self) -> u64 {
        self.catalog_version.get()
    }

    /// Zapisuje pięć nagłówków dzwoniącego i token strażnika `token` w miejsce nagłówków o tych
    /// nazwach.
    pub fn write(&self, headers: &mut HeaderMap, token: &GuardToken) {
        let value = HeaderValue::from_str(&token.0).expect("a guard token is a header value");
        headers.insert(HeaderName::from_static(TOKEN_HEADER), value);

        let number = self.number.to_string();
        let catalog_version = self.catalog_version.to_string();
        for (name, value) in [
            (IDENTITY_HEADER, self.identity()),
            (NUMBER_HEADER, &number),
            (NAMESPACE_HEADER, self.namespace()),
            (DELEGATION_HEADER, self.delegation.as_str()),
            (CATALOG_VERSION_HEADER, &catalog_version),
        ] {
            // Wartości mają postać nazwy, liczby albo rodzaju, więc są poprawnym nagłówkiem.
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
    /// Strażnik nie zapisał jeszcze tokenu: pliku nie ma albo nie da się go przeczytać.
    #[error("the guard has not written its token")]
    NoGuardToken,
    /// Plik tokenu nie ma postaci tokenu (64 małe litery szesnastkowe).
    #[error("the guard token file does not hold a token")]
    BadGuardToken,
}

#[cfg(not(target_arch = "wasm32"))]
fn single<'a>(headers: &'a HeaderMap, header: &'static str) -> Result<&'a str, CallerError> {
    let mut values = headers.get_all(header).iter();
    let value = values.next().ok_or(CallerError::Missing { header })?;
    if values.next().is_some() {
        return Err(CallerError::Repeated { header });
    }
    value.to_str().map_err(|_| CallerError::Invalid { header })
}

/// Liczba dziesiętna w jedynym zapisie, który pisze strażnik: same cyfry, bez zera na początku.
#[cfg(not(target_arch = "wasm32"))]
fn decimal(text: &str) -> Option<u64> {
    let first = *text.as_bytes().first()?;
    // Pierwsza cyfra od 1 odrzuca znak i zero wiodące; `parse` każdy inny znak.
    (b'1'..=b'9')
        .contains(&first)
        .then(|| text.parse().ok())
        .flatten()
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
