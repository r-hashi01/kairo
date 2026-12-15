#![allow(dead_code)] // each test binary uses what it needs of it
//! What the tests share: kairo.wasm, from KAIRO_WASM or built from this
//! repository with go (as the TypeScript and Python SDKs' tests do).

use std::path::PathBuf;
use std::process::Command;
use std::sync::OnceLock;

/// The repository's root.
pub fn repo() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../..")
}

/// kairo.wasm: KAIRO_WASM, or built once into the tests' directory.
pub fn wasm() -> PathBuf {
    static WASM: OnceLock<PathBuf> = OnceLock::new();
    WASM.get_or_init(|| {
        if let Ok(p) = std::env::var("KAIRO_WASM") {
            return PathBuf::from(p);
        }
        let out = PathBuf::from(env!("CARGO_TARGET_TMPDIR")).join("kairo.wasm");
        let status = Command::new("go")
            .args(["build", "-buildmode=c-shared", "-o"])
            .arg(&out)
            .arg("./cmd/kairo-wasm")
            .env("GOOS", "wasip1")
            .env("GOARCH", "wasm")
            .current_dir(repo())
            .status()
            .expect("go, to build kairo.wasm (or set KAIRO_WASM)");
        assert!(status.success(), "building kairo.wasm");
        out
    })
    .clone()
}
