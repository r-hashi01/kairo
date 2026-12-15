# kairo-sdk (Rust)

The Rust SDK of [kairo](https://github.com/r-hashi01/kairo): code workflows on an embedded runtime, with the same domain contract, tables and call ids as the Go, TypeScript and Python SDKs (ADR 0098).

It is being built in stages (ADR 0098). This stage has the core: `kairo.wasm` loaded with wasmtime and its ABI checked (`kairo_sdk::core`), and call ids (`kairo_sdk::canonical`).

```sh
cargo test   # builds kairo.wasm with go, or uses KAIRO_WASM
```
