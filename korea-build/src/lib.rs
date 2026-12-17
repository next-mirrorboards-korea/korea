//! Generowanie kodu usług z proto w `build.rs` (FW-225).
//!
//! Deskryptory buduje przypięty `buf` z jednego grafu proto workspace'u (skrypt
//! `toolkit/toolkit-proto/proto-toolchain/tool`, FW-231, AF-Q150), a `connectrpc-build` robi z nich typy `buffa`, trait serwera i klienta.
//! Wygenerowany kod włącza się makrem `connectrpc::include_generated!()`.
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

        let descriptors = out_dir.join("descriptors.binpb");
        let descriptors_arg = descriptors.display().to_string();
        buf(
            &root,
            &["build", "--as-file-descriptor-set", "-o", &descriptors_arg],
        )?;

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
            .include_file(INCLUDE_FILE)
            .emit_rerun_directives(false)
            .compile()
            .map_err(|error| BuildError(format!("code generation failed: {error:#}")))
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
