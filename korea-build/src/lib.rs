//! Generowanie kodu usług z proto w `build.rs` (FW-225).
//!
//! Deskryptory buduje przypięty `buf` z jednego grafu proto workspace'u (skrypt
//! `toolkit/toolkit-proto/proto-toolchain/tool`, FW-231, AF-Q150), a `connectrpc-build` robi z nich typy `buffa`, trait serwera i klienta.
//! Wygenerowany kod włącza się makrem `connectrpc::include_generated!()`.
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
//!     korea_build::compile(&["xboards/echo/v1/echo.proto"]);
//! }
//! ```
//!
//! Kit wtyczek używa obu kroków osobno: [`Graph::build`] i [`Graph::generate`].

use std::path::{Path, PathBuf};
use std::process::Command;

/// Plik, który wygenerowany kod dołącza do crate'a; czyta go `include_generated!()`.
const INCLUDE_FILE: &str = "_connectrpc.rs";

/// Generuje kod dla plików proto podanych ścieżką w grafie (np. `xboards/echo/v1/echo.proto`).
/// Każdy błąd przerywa budowanie z opisem.
pub fn compile(files: &[&str]) {
    let generated = Graph::build().and_then(|graph| graph.generate(files));
    if let Err(error) = generated {
        panic!("korea-build: {error}");
    }
}

/// Generuje same typy wiadomości dla plików proto podanych ścieżką w grafie, bez usług
/// (zob. [`Graph::generate_messages`]). Każdy błąd przerywa budowanie z opisem.
pub fn compile_messages(files: &[&str]) {
    let generated = Graph::build().and_then(|graph| graph.generate_messages(files));
    if let Err(error) = generated {
        panic!("korea-build: {error}");
    }
}

/// Graf proto workspace'u zbudowany do `OUT_DIR` crate'a, który się buduje.
#[derive(Debug, Clone)]
pub struct Graph {
    descriptors: PathBuf,
}

impl Graph {
    /// Buduje cały graf naraz (importy rozwiązuje buf) jako `FileDescriptorSet` z importami
    /// i komentarzami (`SourceCodeInfo`) i każe Cargo budować od nowa, gdy graf się zmieni.
    pub fn build() -> Result<Self, BuildError> {
        let manifest_dir = PathBuf::from(env("CARGO_MANIFEST_DIR")?);
        let out_dir = PathBuf::from(env("OUT_DIR")?);
        let root = workspace_root(&manifest_dir)?;

        // buf pisze obok, a deskryptory podmienia się tylko przy innej treści: buffa-build każe
        // Cargo budować od nowa po zmianie pliku deskryptorów (rerun-if-changed), więc plik
        // przepisany bez zmian budowałby crate przy każdym buildzie.
        let descriptors = out_dir.join("descriptors.binpb");
        let fresh = out_dir.join("descriptors.binpb.new");
        let fresh_arg = fresh.display().to_string();
        buf(
            &root,
            &["build", "--as-file-descriptor-set", "-o", &fresh_arg],
        )?;
        replace_if_changed(&fresh, &descriptors)?;

        // Zmiana grafu, wersji narzędzi albo czegokolwiek w katalogu modułu (także nowy plik
        // proto) buduje kod od nowa: Cargo sprawdza katalog razem z zawartością.
        for path in [
            "buf.yaml",
            "go.work",
            "toolkit/toolkit-proto/proto-toolchain/go.mod",
            TOOL,
        ] {
            println!("cargo:rerun-if-changed={}", root.join(path).display());
        }
        for path in buf(&root, &["config", "ls-modules"])?.lines() {
            println!("cargo:rerun-if-changed={}", root.join(path).display());
        }
        Ok(Self { descriptors })
    }

    /// Ścieżka zbudowanego `FileDescriptorSet`.
    pub fn descriptors(&self) -> &Path {
        &self.descriptors
    }

    /// Generuje kod `connectrpc` i `buffa` dla `files` z grafu.
    pub fn generate(&self, files: &[&str]) -> Result<(), BuildError> {
        connectrpc_build::Config::new()
            .descriptor_set(&self.descriptors)
            .files(files)
            .generate_json(JSON)
            .include_file(INCLUDE_FILE)
            .emit_rerun_directives(false)
            .compile()
            .map_err(|error| BuildError(format!("code generation failed: {error:#}")))
    }

    /// Generuje same typy `buffa` dla `files` z grafu: wiadomości z tymi samymi ustawieniami
    /// ([`VIEWS`], [`JSON`]), z którymi [`Graph::generate`] generuje je obok usług, do tego
    /// samego pliku dołączanego.
    pub fn generate_messages(&self, files: &[&str]) -> Result<(), BuildError> {
        buffa_build::Config::new()
            .descriptor_set(&self.descriptors)
            .files(files)
            .generate_views(VIEWS)
            .generate_json(JSON)
            .include_file(INCLUDE_FILE)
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

/// Podmienia `target` plikiem `fresh`, gdy ich treść się różni, a inaczej usuwa `fresh`; czas
/// zmiany `target` bez zmiany treści zostaje.
fn replace_if_changed(fresh: &Path, target: &Path) -> Result<(), BuildError> {
    let io = |what: &str, path: &Path, error: std::io::Error| {
        BuildError(format!("cannot {what} {}: {error}", path.display()))
    };
    let new = std::fs::read(fresh).map_err(|error| io("read", fresh, error))?;
    let same = match std::fs::read(target) {
        Ok(old) => old == new,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => false,
        Err(error) => return Err(io("read", target, error)),
    };
    if same {
        std::fs::remove_file(fresh).map_err(|error| io("remove", fresh, error))
    } else {
        std::fs::rename(fresh, target).map_err(|error| io("replace", target, error))
    }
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

/// Skrypt, który uruchamia przypięte narzędzia proto poza `go.work` (FW-231).
const TOOL: &str = "toolkit/toolkit-proto/proto-toolchain/tool";

/// Przypięty `buf` uruchomiony w korzeniu workspace'u; zwraca standardowe wyjście.
fn buf(root: &Path, args: &[&str]) -> Result<String, BuildError> {
    let output = Command::new(root.join(TOOL))
        .current_dir(root)
        .arg("buf")
        .args(args)
        .output()
        .map_err(|error| BuildError(format!("cannot run {TOOL} buf: {error}")))?;
    if !output.status.success() {
        return Err(BuildError(format!(
            "{TOOL} buf {} failed: {}",
            args.join(" "),
            String::from_utf8_lossy(&output.stderr)
        )));
    }
    String::from_utf8(output.stdout)
        .map_err(|error| BuildError(format!("buf wrote no UTF-8: {error}")))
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

fn env(name: &str) -> Result<String, BuildError> {
    std::env::var(name).map_err(|_| BuildError(format!("{name} is not set; run from build.rs")))
}

#[cfg(test)]
mod tests {
    use super::replace_if_changed;

    #[test]
    fn the_descriptors_change_only_with_their_content() {
        let directory = tempfile::tempdir().unwrap();
        let target = directory.path().join("descriptors.binpb");
        let fresh = directory.path().join("descriptors.binpb.new");

        std::fs::write(&fresh, b"one").unwrap();
        replace_if_changed(&fresh, &target).unwrap();
        assert_eq!(std::fs::read(&target).unwrap(), b"one");
        assert!(!fresh.exists());

        let written = std::fs::metadata(&target).unwrap().modified().unwrap();
        std::thread::sleep(std::time::Duration::from_millis(20));
        std::fs::write(&fresh, b"one").unwrap();
        replace_if_changed(&fresh, &target).unwrap();
        assert_eq!(
            std::fs::metadata(&target).unwrap().modified().unwrap(),
            written
        );
        assert!(!fresh.exists());

        std::fs::write(&fresh, b"two").unwrap();
        replace_if_changed(&fresh, &target).unwrap();
        assert_eq!(std::fs::read(&target).unwrap(), b"two");
        assert!(!fresh.exists());
    }
}
