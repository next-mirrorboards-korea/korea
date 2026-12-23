//! Generowanie kodu usług z proto w `build.rs` (FW-225).
//!
//! Crate z kodem z proto trzyma w katalogu `descriptors/` gotowy zbiór opisów swoich plików
//! proto (AF-Q278): `files` (pliki crate'a ścieżką w grafie, po jednym w linii, `#` to
//! komentarz), `set.binpb` (`FileDescriptorSet` tych plików z importami i komentarzami) i `sums`
//! (źródło i SHA-256 każdego pliku zbioru). Zbiór pisze generator
//! `toolkit/toolkit-proto/proto-toolchain/tool descriptors` z jednego grafu buf workspace'u
//! (FW-231, AF-Q150), więc crate buduje się samym cargo, bez Go, buf i sieci. Test crate'a
//! [`check`] łapie zbiór zapomniany po zmianie proto, a heavy wymaga równości co do bajtu.
//!
//! `connectrpc-build` robi ze zbioru typy `buffa`, trait serwera i klienta; wygenerowany kod
//! włącza się makrem `connectrpc::include_generated!()`.
//!
//! [`compile_messages`] generuje same typy wiadomości `buffa` (z widokami i JSON, jak przy
//! usługach), bez traitów usług, klientów i impli `connectrpc`: dla crate'ów, które mają
//! budować się bez stosu RPC (np. do przeglądarki, FW-293). Wynik ma te same ścieżki modułów
//! i ten sam plik dołączany, więc crate wybiera tryb w `build.rs`, a włącza kod jednym
//! `include!(concat!(env!("OUT_DIR"), "/_connectrpc.rs"))`.
//!
//! ```ignore
//! // build.rs
//! fn main() {
//!     korea_build::compile();
//! }
//!
//! // tests/descriptors.rs
//! #[test]
//! fn the_descriptors_are_of_the_proto_sources() {
//!     korea_build::check(env!("CARGO_MANIFEST_DIR")).unwrap();
//! }
//! ```
//!
//! Kit wtyczek używa obu kroków osobno: [`Graph::load`] i [`Graph::generate`].

use std::path::{Path, PathBuf};

use buffa::Message as _;
use buffa_descriptor::generated::descriptor::FileDescriptorSet;
use sha2::{Digest as _, Sha256};

/// Plik, który wygenerowany kod dołącza do crate'a; czyta go `include_generated!()`.
const INCLUDE_FILE: &str = "_connectrpc.rs";

/// Katalog zbioru w crate.
const DIRECTORY: &str = "descriptors";

/// Generator zbiorów, wywoływany z korzenia workspace'u.
const GENERATOR: &str = "toolkit/toolkit-proto/proto-toolchain/tool descriptors";

/// Generuje kod dla plików z `descriptors/files` crate'a. Każdy błąd przerywa budowanie
/// z opisem.
pub fn compile() {
    let generated = Graph::load().and_then(|graph| graph.generate(&graph.files()));
    if let Err(error) = generated {
        panic!("korea-build: {error}");
    }
}

/// Generuje same typy wiadomości dla plików z `descriptors/files` crate'a, bez usług
/// (zob. [`Graph::generate_messages`]). Każdy błąd przerywa budowanie z opisem.
pub fn compile_messages() {
    let generated = Graph::load().and_then(|graph| graph.generate_messages(&graph.files()));
    if let Err(error) = generated {
        panic!("korea-build: {error}");
    }
}

/// Zbiór opisów proto crate'a, który się buduje.
#[derive(Debug, Clone)]
pub struct Graph {
    descriptors: PathBuf,
    files: Vec<String>,
}

impl Graph {
    /// Czyta `descriptors/` crate'a z `CARGO_MANIFEST_DIR` i każe Cargo budować od nowa, gdy
    /// zbiór albo lista plików się zmieni.
    pub fn load() -> Result<Self, BuildError> {
        let manifest_dir = PathBuf::from(env("CARGO_MANIFEST_DIR")?);
        let graph = Self::of(&manifest_dir)?;
        for path in [
            &graph.descriptors,
            &manifest_dir.join(DIRECTORY).join("files"),
        ] {
            println!("cargo:rerun-if-changed={}", path.display());
        }
        Ok(graph)
    }

    fn of(manifest_dir: &Path) -> Result<Self, BuildError> {
        let directory = manifest_dir.join(DIRECTORY);
        Ok(Self {
            descriptors: directory.join("set.binpb"),
            files: files(&directory.join("files"))?,
        })
    }

    /// Ścieżka `FileDescriptorSet` crate'a.
    pub fn descriptors(&self) -> &Path {
        &self.descriptors
    }

    /// Pliki proto crate'a z `descriptors/files`, w kolejności listy.
    pub fn files(&self) -> Vec<&str> {
        self.files.iter().map(String::as_str).collect()
    }

    /// Generuje kod `connectrpc` i `buffa` dla `files` ze zbioru do `OUT_DIR`.
    pub fn generate(&self, files: &[&str]) -> Result<(), BuildError> {
        self.generate_in(files, &out_dir()?)
    }

    /// Jak [`Graph::generate`], ale do katalogu `dir`: wywołujący, który składa kod z kilku
    /// przebiegów, trzyma każdy osobno.
    pub fn generate_in(&self, files: &[&str], dir: &Path) -> Result<(), BuildError> {
        connectrpc_build::Config::new()
            .descriptor_set(&self.descriptors)
            .files(files)
            .generate_json(JSON)
            .include_file(INCLUDE_FILE)
            .out_dir(dir)
            .emit_rerun_directives(false)
            .compile()
            .map_err(|error| BuildError(format!("code generation failed: {error:#}")))
    }

    /// Generuje same typy `buffa` dla `files` ze zbioru: wiadomości z tymi samymi ustawieniami
    /// ([`VIEWS`], [`JSON`]), z którymi [`Graph::generate`] generuje je obok usług, do tego
    /// samego pliku dołączanego.
    pub fn generate_messages(&self, files: &[&str]) -> Result<(), BuildError> {
        self.generate_messages_in(files, &out_dir()?)
    }

    /// Jak [`Graph::generate_messages`], ale do katalogu `dir`.
    pub fn generate_messages_in(&self, files: &[&str], dir: &Path) -> Result<(), BuildError> {
        buffa_build::Config::new()
            .descriptor_set(&self.descriptors)
            .files(files)
            .generate_views(VIEWS)
            .generate_json(JSON)
            .include_file(INCLUDE_FILE)
            .out_dir(dir)
            .compile()
            .map_err(|error| BuildError(format!("code generation failed: {error}")))
    }
}

/// Widoki wiadomości: connectrpc wymusza je przy usługach, więc [`Graph::generate_messages`]
/// włącza je też, żeby typy wiadomości w obu trybach były te same.
const VIEWS: bool = true;
/// JSON wiadomości: connectrpc włącza go domyślnie (kodek JSON Connect), więc oba tryby
/// ustawiają go jawnie tą stałą. Każde inne ustawienie typów wiadomości idzie tak samo do obu
/// trybów.
const JSON: bool = true;

/// Sprawdza w workspace'ie, że zbiór crate'a z `manifest_dir` jest zbiorem jego źródeł proto:
/// każdy plik z listy jest w zbiorze, `sums` wymienia pliki zbioru w jego kolejności, a pliki
/// z modułów workspace'u mają te sumy co dziś. Zbiór zapomniany po zmianie proto albo listy
/// to błąd z poleceniem generatora; pełną równość bajtów sprawdza heavy. Działa tylko
/// w workspace'ie (`buf.yaml` i `go.work` nad crate'em, AF-Q150).
pub fn check(manifest_dir: impl AsRef<Path>) -> Result<(), BuildError> {
    checked(manifest_dir.as_ref()).map(drop)
}

/// [`check`] dla crate'a, którego lista to cały pakiet proto (produkt kitu, FW-77): dodatkowo
/// każdy plik `.proto` z katalogu pliku z listy w module workspace'u jest na liście. Nowy plik
/// pakietu dopisany tylko do katalogu to błąd, a nie usługa po cichu pominięta w kodzie i we
/// wpisie do katalogu.
pub fn check_package(manifest_dir: impl AsRef<Path>) -> Result<(), BuildError> {
    let manifest_dir = manifest_dir.as_ref();
    let graph = Graph::of(manifest_dir)?;
    for (file, path) in checked(manifest_dir)? {
        let Some(directory) = path.parent() else {
            continue;
        };
        let prefix = Path::new(&file).parent().unwrap_or(Path::new(""));
        let entries = std::fs::read_dir(directory)
            .map_err(|error| BuildError(format!("cannot read {}: {error}", directory.display())))?;
        for entry in entries {
            let entry = entry.map_err(|error| BuildError(error.to_string()))?;
            let name = entry.file_name();
            let Some(name) = name.to_str().filter(|name| name.ends_with(".proto")) else {
                continue;
            };
            let listed = prefix.join(name);
            if !graph.files.iter().any(|file| Path::new(file) == listed) {
                return Err(BuildError(format!(
                    "{} is in the package but not in {DIRECTORY}/files; list it and run {GENERATOR}",
                    listed.display()
                )));
            }
        }
    }
    Ok(())
}

/// [`check`], który oddaje pliki z listy z ich ścieżką w workspace'ie.
fn checked(manifest_dir: &Path) -> Result<Vec<(String, PathBuf)>, BuildError> {
    let stale = |what: String| BuildError(format!("{what}; run {GENERATOR}"));
    let graph = Graph::of(manifest_dir)?;
    let root = workspace_root(manifest_dir)?;

    let bytes = read(&graph.descriptors)?;
    let set = FileDescriptorSet::decode_from_slice(&bytes).map_err(|error| {
        stale(format!(
            "{} is no FileDescriptorSet: {error}",
            graph.descriptors.display()
        ))
    })?;
    let names: Vec<&str> = set
        .file
        .iter()
        .map(|file| file.name.as_deref().unwrap_or_default())
        .collect();
    for file in &graph.files {
        if !names.contains(&file.as_str()) {
            return Err(stale(format!("the descriptors lack {file}")));
        }
    }

    let sums_path = manifest_dir.join(DIRECTORY).join("sums");
    let sums = String::from_utf8(read(&sums_path)?)
        .map_err(|_| stale(format!("{} is not UTF-8", sums_path.display())))?;
    let mut summed = Vec::new();
    let mut listed = Vec::new();
    for line in sums.lines().filter(|line| !line.starts_with('#')) {
        let fields: Vec<&str> = line.split(' ').collect();
        let [sum, source, name] = fields[..] else {
            return Err(stale(format!("{}: {line:?}", sums_path.display())));
        };
        summed.push(name);
        // Źródło w workspace'ie to katalog modułu; źródła spoza niego (moduł Go z wersją, BSR
        // z commitem) mają `@` albo `:`, a ich pliki sprawdza heavy.
        if source.contains(['@', ':']) {
            continue;
        }
        let path = root.join(source).join(name);
        let source = std::fs::read(&path)
            .map_err(|error| stale(format!("cannot read {}: {error}", path.display())))?;
        if hex(&Sha256::digest(source)) != sum {
            return Err(stale(format!(
                "{} changed after its descriptors",
                path.display()
            )));
        }
        if graph.files.iter().any(|file| file == name) {
            listed.push((name.to_owned(), path));
        }
    }
    if summed != names {
        return Err(stale(format!(
            "{} names other files than the descriptors",
            sums_path.display()
        )));
    }
    Ok(listed)
}

/// Pliki z listy crate'a: bez pustych linii i komentarzy, każdy raz.
fn files(path: &Path) -> Result<Vec<String>, BuildError> {
    let list = String::from_utf8(read(path)?)
        .map_err(|_| BuildError(format!("{} is not UTF-8", path.display())))?;
    let mut files: Vec<String> = Vec::new();
    for line in list.lines().map(str::trim) {
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        if !line.ends_with(".proto") || files.iter().any(|file| file == line) {
            return Err(BuildError(format!(
                "{}: {line:?} is not one more proto file",
                path.display()
            )));
        }
        files.push(line.to_owned());
    }
    if files.is_empty() {
        return Err(BuildError(format!(
            "{} names no proto file",
            path.display()
        )));
    }
    Ok(files)
}

fn read(path: &Path) -> Result<Vec<u8>, BuildError> {
    std::fs::read(path)
        .map_err(|error| BuildError(format!("cannot read {}: {error}", path.display())))
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

/// Korzeń workspace'u: najbliższy katalog w górę z `buf.yaml` i `go.work`.
fn workspace_root(start: &Path) -> Result<PathBuf, BuildError> {
    start
        .ancestors()
        .find(|dir| dir.join("buf.yaml").is_file() && dir.join("go.work").is_file())
        .map(Path::to_path_buf)
        .ok_or_else(|| {
            BuildError(format!(
                "no workspace root with buf.yaml and go.work above {}",
                start.display()
            ))
        })
}

/// Katalog wyjścia `build.rs`.
fn out_dir() -> Result<PathBuf, BuildError> {
    env("OUT_DIR").map(PathBuf::from)
}

fn env(name: &str) -> Result<String, BuildError> {
    std::env::var(name).map_err(|_| BuildError(format!("{name} is not set; run from build.rs")))
}

/// Błąd budowania kodu z proto, z opisem dla człowieka.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BuildError(pub String);

impl std::fmt::Display for BuildError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(&self.0)
    }
}

impl std::error::Error for BuildError {}

#[cfg(test)]
mod tests {
    use super::{check, check_package, files};

    #[test]
    fn the_list_names_each_proto_file_once() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("files");
        std::fs::write(&path, "# pliki\n\na/v1/a.proto\n  b/v1/b.proto  \n").unwrap();
        assert_eq!(files(&path).unwrap(), ["a/v1/a.proto", "b/v1/b.proto"]);

        for list in [
            "",
            "# nic\n",
            "a/v1/a.proto\na/v1/a.proto\n",
            "a/v1/a.txt\n",
        ] {
            std::fs::write(&path, list).unwrap();
            assert!(files(&path).is_err(), "{list:?}");
        }
    }

    /// Crate w atrapie workspace'u: plik proto `source` w module `proto`, zbiór z nim i sumy
    /// `sums` od sumy pliku `syntax = "proto3";`, z którego zbiór powstał.
    fn crate_with(source: &[u8], sums: impl Fn(&str) -> String) -> tempfile::TempDir {
        use buffa::Message as _;
        use buffa_descriptor::generated::descriptor::{FileDescriptorProto, FileDescriptorSet};
        use sha2::Digest as _;

        let root = tempfile::tempdir().unwrap();
        for file in ["buf.yaml", "go.work"] {
            std::fs::write(root.path().join(file), "").unwrap();
        }
        std::fs::create_dir_all(root.path().join("proto/a/v1")).unwrap();
        std::fs::write(root.path().join("proto/a/v1/a.proto"), source).unwrap();
        let descriptors = root.path().join("crate/descriptors");
        std::fs::create_dir_all(&descriptors).unwrap();
        std::fs::write(descriptors.join("files"), "a/v1/a.proto\n").unwrap();
        let set = FileDescriptorSet {
            file: vec![FileDescriptorProto {
                name: Some("a/v1/a.proto".to_owned()),
                ..Default::default()
            }],
            ..Default::default()
        };
        std::fs::write(descriptors.join("set.binpb"), set.encode_to_vec()).unwrap();
        let sum = super::hex(&sha2::Sha256::digest(b"syntax = \"proto3\";\n"));
        std::fs::write(descriptors.join("sums"), sums(&sum)).unwrap();
        root
    }

    #[test]
    fn the_descriptors_are_checked_against_their_sources() {
        let source = b"syntax = \"proto3\";\n";
        let fresh = crate_with(source, |sum| {
            format!("# github.com/bufbuild/buf@v1.0.0\n{sum} proto a/v1/a.proto\n")
        });
        check(fresh.path().join("crate")).unwrap();

        // Źródło spoza workspace'u ma sumę, której test nie liczy.
        let outside = crate_with(source, |_| {
            format!("{} buf.build/x/y:1 a/v1/a.proto\n", "0".repeat(64))
        });
        check(outside.path().join("crate")).unwrap();

        let edited = crate_with(b"syntax = \"proto3\";\npackage a.v1;\n", |sum| {
            format!("{sum} proto a/v1/a.proto\n")
        });
        let error = check(edited.path().join("crate")).unwrap_err();
        assert!(error.0.contains("changed after its descriptors"), "{error}");
        assert!(
            error.0.contains("proto-toolchain/tool descriptors"),
            "{error}"
        );

        let empty = crate_with(source, |_| String::new());
        assert!(check(empty.path().join("crate")).is_err());
        let other = crate_with(source, |sum| format!("{sum} proto b/v1/b.proto\n"));
        assert!(check(other.path().join("crate")).is_err());
        let malformed = crate_with(source, |_| "proto a/v1/a.proto\n".to_owned());
        assert!(check(malformed.path().join("crate")).is_err());

        let unlisted = crate_with(source, |sum| format!("{sum} proto a/v1/a.proto\n"));
        std::fs::write(
            unlisted.path().join("crate/descriptors/files"),
            "a/v1/a.proto\nb/v1/b.proto\n",
        )
        .unwrap();
        let error = check(unlisted.path().join("crate")).unwrap_err();
        assert!(error.0.contains("lack b/v1/b.proto"), "{error}");
    }

    #[test]
    fn a_package_lists_every_file_of_its_directory() {
        let source = b"syntax = \"proto3\";\n";
        let product = crate_with(source, |sum| format!("{sum} proto a/v1/a.proto\n"));
        check_package(product.path().join("crate")).unwrap();

        std::fs::write(product.path().join("proto/a/v1/b.proto"), source).unwrap();
        check(product.path().join("crate")).unwrap();
        let error = check_package(product.path().join("crate")).unwrap_err();
        assert!(
            error.0.contains("a/v1/b.proto is in the package"),
            "{error}"
        );
    }
}
