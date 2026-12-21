//! Koperta konfiguracji (FW-56…FW-59).
//!
//! Koperta to typowana konfiguracja komponentu: struktura w Rust z
//! `#[derive(korea::Envelope)]` jest jedynym źródłem jej typu (FW-57). Proces czyta
//! konfigurację tylko przez kopertę (FW-58). Rodzaj koperty wyznacza przedrostek zmiennych:
//! koperta `korea_server` czyta pole `listen` ze zmiennej `KOREA_SERVER_LISTEN`.
//!
//! Sekrety nie mają tu typu wartości: sekret w kopercie jest zawsze odwołaniem (FW-59),
//! a typ odwołania przychodzi razem z usługą kluczy.

use std::collections::BTreeMap;
use std::ffi::OsString;
use std::net::SocketAddr;
use std::num::NonZeroU32;
use std::path::PathBuf;
use std::time::Duration;

/// Koperta: konfiguracja czytana w całości albo wcale.
pub trait Envelope: Sized {
    /// Rodzaj w snake_case; wielkimi literami z `_` na końcu daje przedrostek zmiennych.
    const KIND: &'static str;

    /// Pola w kolejności deklaracji, z metadanymi do schematu koperty.
    const FIELDS: &'static [Field];

    /// Czyta kopertę ze zmiennych.
    fn read(variables: &Variables) -> Result<Self, EnvelopeError>;

    /// Czyta kopertę ze zmiennych środowiska procesu.
    fn from_env() -> Result<Self, EnvelopeError> {
        Self::read(&Variables::from_env())
    }

    /// Zmienne z przedrostkiem tej koperty, które nie są żadnym jej polem, rosnąco po nazwie.
    /// Proces, którego konfigurację wiąże skrót podanych zmiennych, odrzuca każdą taką: nie
    /// zmieniłaby jego zachowania, a zmieniłaby skrót, albo to literówka w nazwie pola.
    fn unknown(variables: &Variables) -> Vec<String> {
        let prefix = format!("{}_", Self::KIND.to_uppercase());
        variables
            .names()
            .filter(|name| name.starts_with(&prefix))
            .filter(|name| {
                !Self::FIELDS
                    .iter()
                    .any(|field| field.variable(Self::KIND) == *name)
            })
            .map(str::to_owned)
            .collect()
    }
}

/// Pole koperty.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Field {
    /// Końcówka nazwy zmiennej, np. `LISTEN`.
    pub suffix: &'static str,
    /// Rodzaj wartości.
    pub kind: FieldKind,
    /// Pole typu `Option<_>`: brak zmiennej daje `None`.
    pub optional: bool,
    /// Wartość, gdy zmiennej nie ma.
    pub default: Option<&'static str>,
    /// Opis z komentarza dokumentacyjnego pola.
    pub description: &'static str,
}

impl Field {
    /// Pełna nazwa zmiennej pola w kopercie rodzaju `kind`.
    pub fn variable(&self, kind: &str) -> String {
        format!("{}_{}", kind.to_uppercase(), self.suffix)
    }
}

/// Rodzaj wartości pola.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FieldKind {
    /// Tekst.
    String,
    /// Liczba całkowita bez znaku.
    Integer,
    /// `true` albo `false`.
    Boolean,
    /// Adres gniazda, np. `127.0.0.1:8080`.
    SocketAddress,
    /// Ścieżka w systemie plików.
    Path,
    /// Czas: liczba z jednostką `ms`, `s` albo `m`, np. `500ms`, `10s`.
    Duration,
}

/// Typ pola koperty: rodzaj i parser.
pub trait Value: Sized {
    /// Rodzaj wartości w schemacie.
    const KIND: FieldKind;
    /// `true` tylko dla `Option<_>`.
    const OPTIONAL: bool = false;

    /// Wartość z tekstu zmiennej.
    fn parse(text: &str) -> Result<Self, String>;

    /// Wartość, gdy zmiennej nie ma i pole nie ma wartości domyślnej.
    fn missing() -> Option<Self> {
        None
    }
}

impl Value for String {
    const KIND: FieldKind = FieldKind::String;

    fn parse(text: &str) -> Result<Self, String> {
        Ok(text.to_owned())
    }
}

impl Value for u16 {
    const KIND: FieldKind = FieldKind::Integer;

    fn parse(text: &str) -> Result<Self, String> {
        text.parse().map_err(|error| format!("{error}"))
    }
}

impl Value for u32 {
    const KIND: FieldKind = FieldKind::Integer;

    fn parse(text: &str) -> Result<Self, String> {
        text.parse().map_err(|error| format!("{error}"))
    }
}

impl Value for NonZeroU32 {
    const KIND: FieldKind = FieldKind::Integer;

    fn parse(text: &str) -> Result<Self, String> {
        let number: u32 = text.parse().map_err(|error| format!("{error}"))?;
        NonZeroU32::new(number).ok_or_else(|| "must be greater than zero".to_owned())
    }
}

impl Value for u64 {
    const KIND: FieldKind = FieldKind::Integer;

    fn parse(text: &str) -> Result<Self, String> {
        text.parse().map_err(|error| format!("{error}"))
    }
}

impl Value for bool {
    const KIND: FieldKind = FieldKind::Boolean;

    fn parse(text: &str) -> Result<Self, String> {
        match text {
            "true" => Ok(true),
            "false" => Ok(false),
            _ => Err("expected true or false".to_owned()),
        }
    }
}

impl Value for SocketAddr {
    const KIND: FieldKind = FieldKind::SocketAddress;

    fn parse(text: &str) -> Result<Self, String> {
        text.parse().map_err(|error| format!("{error}"))
    }
}

impl Value for PathBuf {
    const KIND: FieldKind = FieldKind::Path;

    fn parse(text: &str) -> Result<Self, String> {
        Ok(PathBuf::from(text))
    }
}

impl Value for Duration {
    const KIND: FieldKind = FieldKind::Duration;

    fn parse(text: &str) -> Result<Self, String> {
        let unit_at = text
            .find(|character: char| !character.is_ascii_digit())
            .ok_or("expected a unit: ms, s or m")?;
        let (number, unit) = text.split_at(unit_at);
        let number: u64 = number
            .parse()
            .map_err(|_| "expected a whole number before the unit".to_owned())?;
        match unit {
            "ms" => Ok(Duration::from_millis(number)),
            "s" => Ok(Duration::from_secs(number)),
            "m" => number
                .checked_mul(60)
                .map(Duration::from_secs)
                .ok_or_else(|| "too long".to_owned()),
            _ => Err("expected a unit: ms, s or m".to_owned()),
        }
    }
}

/// Czas większy od zera, np. odstęp pingów albo pauza, która musi trwać.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct NonZeroDuration(Duration);

impl NonZeroDuration {
    /// Czas, jeśli jest większy od zera.
    pub fn new(duration: Duration) -> Option<Self> {
        (!duration.is_zero()).then_some(Self(duration))
    }

    /// Sam czas.
    pub fn get(self) -> Duration {
        self.0
    }
}

impl Value for NonZeroDuration {
    const KIND: FieldKind = FieldKind::Duration;

    fn parse(text: &str) -> Result<Self, String> {
        Self::new(Duration::parse(text)?).ok_or_else(|| "must be greater than zero".to_owned())
    }
}

impl<T: Value> Value for Option<T> {
    const KIND: FieldKind = T::KIND;
    const OPTIONAL: bool = true;

    fn parse(text: &str) -> Result<Self, String> {
        T::parse(text).map(Some)
    }

    fn missing() -> Option<Self> {
        Some(None)
    }
}

/// Zmienne, z których czyta się koperty: środowisko procesu albo mapa w teście.
#[derive(Clone, Default, PartialEq, Eq)]
pub struct Variables {
    values: BTreeMap<String, OsString>,
}

impl Variables {
    /// Zmienne środowiska procesu, przez [`Variables::from_os_pairs`].
    pub fn from_env() -> Self {
        Self::from_os_pairs(std::env::vars_os())
    }

    /// Zmienne z par systemowych. Zmienną, której nazwa nie jest UTF-8, pomija: żadne pole
    /// koperty jej nie przeczyta. Wartość spoza UTF-8 zostaje: pole, które ją czyta, kończy się
    /// [`EnvelopeError::Invalid`] z nazwą zmiennej.
    pub fn from_os_pairs(pairs: impl IntoIterator<Item = (OsString, OsString)>) -> Self {
        Self {
            values: pairs
                .into_iter()
                .filter_map(|(name, value)| Some((name.into_string().ok()?, value)))
                .collect(),
        }
    }

    /// Zmienne z par nazwa–wartość.
    pub fn from_pairs<'a>(pairs: impl IntoIterator<Item = (&'a str, &'a str)>) -> Self {
        Self {
            values: pairs
                .into_iter()
                .map(|(name, value)| (name.to_owned(), OsString::from(value)))
                .collect(),
        }
    }

    /// Nazwy zmiennych rosnąco.
    pub fn names(&self) -> impl Iterator<Item = &str> {
        self.values.keys().map(String::as_str)
    }

    /// Zmienne rosnąco po nazwie, z wartościami takimi, jak przyszły (bez przycinania), np. do
    /// skrótu jawnej konfiguracji, który ktoś liczy z tych samych zmiennych poza procesem.
    pub fn pairs(&self) -> impl Iterator<Item = (&str, &std::ffi::OsStr)> {
        self.values
            .iter()
            .map(|(name, value)| (name.as_str(), value.as_os_str()))
    }

    /// Wartość pola `field` koperty rodzaju `kind`. Tekst bez spacji na brzegach; pusta
    /// zmienna liczy się jak brak zmiennej.
    pub fn value<T: Value>(&self, kind: &str, field: &Field) -> Result<T, EnvelopeError> {
        let variable = field.variable(kind);
        let set = match self.values.get(&variable).map(|value| value.to_str()) {
            None => None,
            Some(Some(text)) => Some(text.trim()),
            Some(None) => {
                return Err(EnvelopeError::Invalid {
                    variable,
                    reason: "the value is not UTF-8".to_owned(),
                });
            }
        };
        let text = set.filter(|text| !text.is_empty()).or(field.default);

        match text {
            Some(text) => {
                T::parse(text).map_err(|reason| EnvelopeError::Invalid { variable, reason })
            }
            None => T::missing().ok_or(EnvelopeError::Missing { variable }),
        }
    }
}

/// Same nazwy: wartości środowiska nie trafiają do dziennika.
impl std::fmt::Debug for Variables {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("Variables")
            .field("names", &self.values.keys().collect::<Vec<_>>())
            .finish()
    }
}

/// Błąd odczytu koperty.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum EnvelopeError {
    /// Wymagana zmienna nie jest ustawiona.
    #[error("{variable} is required")]
    Missing { variable: String },
    /// Zmienna ma wartość, której typ pola nie przyjmuje.
    #[error("{variable} is invalid: {reason}")]
    Invalid { variable: String, reason: String },
}
