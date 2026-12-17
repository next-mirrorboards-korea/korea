//! Generowanie kodu usług z proto w `build.rs` (FW-225).
//!
//! Deskryptory buduje przypięty `buf` z jednego grafu proto workspace'u (`go tool buf build`,
//! FW-231, AF-Q150), a `connectrpc-build` robi z nich typy `buffa`, trait serwera i klienta.
//! Wygenerowany kod włącza się makrem `connectrpc::include_generated!()`.
//!
//! ```ignore
//! // build.rs
//! fn main() {
//!     korea_build::compile(&["xboards/echo/v1/echo.proto"]);
//! }
//! ```

use std::path::{Path, PathBuf};
use std::process::Command;

/// Plik, który wygenerowany kod dołącza do crate'a; czyta go `include_generated!()`.
const INCLUDE_FILE: &str = "_connectrpc.rs";

/// Generuje kod dla plików proto podanych ścieżką w grafie (np. `xboards/echo/v1/echo.proto`).
/// Każdy błąd przerywa budowanie z opisem.
pub fn compile(files: &[&str]) {
    if let Err(error) = try_compile(files) {
        panic!("korea-build: {error}");
    }
}

fn try_compile(files: &[&str]) -> Result<(), String> {
    let manifest_dir = PathBuf::from(env("CARGO_MANIFEST_DIR")?);
    let out_dir = PathBuf::from(env("OUT_DIR")?);
    let root = workspace_root(&manifest_dir)?;

    // Cały graf naraz: importy rozwiązuje buf, a generator wybiera z niego `files`.
    let descriptors = out_dir.join("descriptors.binpb");
    let descriptors_arg = descriptors.display().to_string();
    buf(
        &root,
        &["build", "--as-file-descriptor-set", "-o", &descriptors_arg],
    )?;

    // Zmiana grafu, wersji narzędzi albo czegokolwiek w katalogu modułu (także nowy plik proto)
    // buduje kod od nowa: Cargo sprawdza katalog razem z zawartością.
    for path in [
        "buf.yaml",
        "go.work",
        "toolkit/toolkit-proto/proto-toolchain/go.mod",
    ] {
        println!("cargo:rerun-if-changed={}", root.join(path).display());
    }
    for path in buf(&root, &["config", "ls-modules"])?.lines() {
        println!("cargo:rerun-if-changed={}", root.join(path).display());
    }

    connectrpc_build::Config::new()
        .descriptor_set(&descriptors)
        .files(files)
        .include_file(INCLUDE_FILE)
        .emit_rerun_directives(false)
        .compile()
        .map_err(|error| format!("code generation failed: {error:#}"))
}

/// Przypięty `buf` uruchomiony w korzeniu workspace'u; zwraca standardowe wyjście.
fn buf(root: &Path, args: &[&str]) -> Result<String, String> {
    let output = Command::new("go")
        .current_dir(root)
        .args(["tool", "buf"])
        .args(args)
        .output()
        .map_err(|error| format!("cannot run go tool buf: {error}"))?;
    if !output.status.success() {
        return Err(format!(
            "go tool buf {} failed: {}",
            args.join(" "),
            String::from_utf8_lossy(&output.stderr)
        ));
    }
    String::from_utf8(output.stdout).map_err(|error| format!("buf wrote no UTF-8: {error}"))
}

/// Korzeń workspace'u: najbliższy katalog w górę z `buf.yaml` i `go.work`.
fn workspace_root(start: &Path) -> Result<PathBuf, String> {
    start
        .ancestors()
        .find(|dir| dir.join("buf.yaml").is_file() && dir.join("go.work").is_file())
        .map(Path::to_path_buf)
        .ok_or_else(|| {
            format!(
                "no workspace root with buf.yaml and go.work above {}",
                start.display()
            )
        })
}

fn env(name: &str) -> Result<String, String> {
    std::env::var(name).map_err(|_| format!("{name} is not set; run from build.rs"))
}
