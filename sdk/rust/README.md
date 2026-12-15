# kairo-sdk (Rust)

The Rust SDK of [kairo](https://github.com/r-hashi01/kairo): code workflows on an embedded runtime, with the same domain contract, tables and call ids as the Go, TypeScript and Python SDKs (ADR 0098).

It is being built in stages (ADR 0098). Stage 1 has the core: `kairo.wasm` loaded with wasmtime and its ABI checked (`kairo_sdk::core`), call ids (`kairo_sdk::canonical`) and the request digests that check a resubmission (`kairo_sdk::digest`, ADR 0099). Stage 2 has the embedded runtime on an in-memory store (`MemStore`): actions, workflows driven in wait and suspend modes, generations, leases and recovery, timers, signals, cancellation, child workflows, divergence and replay, with the Go SDK's semantics. A run keeps the request it started with (ADR 0099): it is driven with its own input, and a submission, or a replay reaching a call or a child, is checked with it by the digest its row keeps (`input_digest_version`, `input_digest`); one refused changes nothing (`Error::RequestMismatch`, `Error::RequestUnverifiable`). `kairo.wasm` is not bundled yet: set `Options::wasm` or `KAIRO_WASM`.

```sh
cargo test   # builds kairo.wasm with go, or uses KAIRO_WASM
```
