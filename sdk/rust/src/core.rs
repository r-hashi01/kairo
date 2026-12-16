//! The pure core (ADR 0051), the same `kairo.wasm` the TypeScript and Python
//! SDKs load (ADR 0098, decision 2), run in this process by wasmtime as a
//! WASI preview1 module.
//!
//! The host calls `_initialize` once, then passes bytes through memory it
//! gets from `kairo_alloc`. Every call that answers bytes writes them to one
//! result buffer (read at `kairo_result`, valid until the next call) and
//! returns their length; a negative length -n means an error, whose message
//! is the n bytes there (cmd/kairo-wasm).

use serde::{Deserialize, Serialize};
use serde_json::value::RawValue;
use std::collections::BTreeMap;
use std::path::Path;
use wasmtime::{Engine, Instance, Linker, Memory, Module, Store, TypedFunc};
use wasmtime_wasi::p1::{self, WasiP1Ctx};
use wasmtime_wasi::WasiCtxBuilder;

/// The ABI this SDK speaks: a kairo.wasm of another is refused.
pub const ABI_VERSION: i32 = 1;

/// Exports added within ABI_VERSION that this SDK calls, with the version
/// that added them: a kairo.wasm of that version or later has them; an older
/// one of the same ABI is refused when it is loaded.
pub const ADDED_EXPORTS: &[(&str, &str)] = &[("kairo_inspect_run", "0.6.1")];

/// What went wrong loading or calling the core.
#[derive(Debug)]
pub struct CoreError(pub String);

impl std::fmt::Display for CoreError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for CoreError {}

impl From<wasmtime::Error> for CoreError {
    fn from(e: wasmtime::Error) -> Self {
        CoreError(format!("kairo.wasm: {e:#}"))
    }
}

impl From<serde_json::Error> for CoreError {
    fn from(e: serde_json::Error) -> Self {
        CoreError(format!("kairo.wasm: {e}"))
    }
}

/// An event of a run (wasmcore.Event).
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct Event {
    pub kind: String,
    /// Unix ms.
    pub at: i64,
    #[serde(default, skip_serializing_if = "is_zero_u32")]
    pub act: u32,
    #[serde(default, skip_serializing_if = "is_zero_i32")]
    pub attempt: i32,
    #[serde(default, skip_serializing_if = "is_zero_u32")]
    pub timer: u32,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub data: Option<Box<RawValue>>,
    #[serde(rename = "error", default, skip_serializing_if = "String::is_empty")]
    pub err: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub error_type: String,
    #[serde(default, skip_serializing_if = "is_false")]
    pub retryable: bool,
    #[serde(default, skip_serializing_if = "is_false")]
    pub unknown: bool,
    #[serde(
        rename = "retry_after_ms",
        default,
        skip_serializing_if = "is_zero_i64"
    )]
    pub retry_after: i64,
    #[serde(default, skip_serializing_if = "is_zero_i32")]
    pub max_steps: i32,
    #[serde(default, skip_serializing_if = "is_zero_i64")]
    pub deadline: i64,
    #[serde(default, skip_serializing_if = "is_zero_i32")]
    pub depth: i32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub vars: Option<Box<RawValue>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub meta: Option<Box<RawValue>>,
}

/// A command the core gives its host (wasmcore.Command).
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct Command {
    pub kind: String,
    #[serde(default)]
    pub act: u32,
    #[serde(default)]
    pub node: String,
    #[serde(default)]
    pub action: String,
    #[serde(default)]
    pub effect: String,
    #[serde(default)]
    pub attempt: i32,
    #[serde(default)]
    pub timer: u32,
    #[serde(default)]
    pub at: i64,
    #[serde(default)]
    pub step_id: String,
    #[serde(rename = "idempotency_key", default)]
    pub idem_key: String,
    #[serde(default)]
    pub input: Option<Box<RawValue>>,
    #[serde(default)]
    pub destination: String,
}

/// What applying an event did (wasmcore.Result).
#[derive(Debug, Clone, Default, Deserialize)]
pub struct CoreResult {
    /// The event did not apply (a stale or duplicate one): the state is
    /// unchanged and the event is not recorded (invariant 3).
    #[serde(default)]
    pub ignored: bool,
    #[serde(default)]
    pub commands: Vec<Command>,
    #[serde(default)]
    pub traces: Option<Box<RawValue>>,
    pub status: String,
    #[serde(default)]
    pub output: Option<Box<RawValue>>,
    #[serde(default)]
    pub error: String,
    /// Nothing is in flight: the run only waits.
    #[serde(default)]
    pub quiescent: bool,
}

/// A compiled plan (wasmcore.Compiled).
#[derive(Debug, Clone, Deserialize)]
pub struct Compiled {
    pub plan: i32,
    pub name: String,
    pub hash: String,
    pub has_real: bool,
    #[serde(default)]
    pub effects: BTreeMap<String, String>,
    /// The actions declared idempotent_retry (ADR 0060).
    #[serde(default)]
    pub idempotent: BTreeMap<String, bool>,
}

/// What a run's state tells its host (wasmcore.Inspection, ADR 0060).
#[derive(Debug, Clone, Default, Deserialize)]
pub struct Inspection {
    pub intent_durable: bool,
    #[serde(default)]
    pub review: Vec<u32>,
    #[serde(default)]
    pub intents: Vec<u32>,
    #[serde(default)]
    pub dispatched: Vec<u32>,
    /// Only inspect_run fills it (ADR 0085).
    #[serde(default)]
    pub waiting: Vec<u32>,
}

/// kairo_apply's parameters: plan, run id, state and event (each as
/// pointer and length), traced.
type ApplyParams = (i32, u32, u32, u32, u32, u32, u32, i32);

/// The core, one instance of kairo.wasm. Its calls are short and pure; it is
/// not shared between threads at once (wrap it in a lock to share it).
pub struct Core {
    store: Store<WasiP1Ctx>,
    memory: Memory,
    alloc: TypedFunc<u32, u32>,
    free: TypedFunc<u32, ()>,
    result: TypedFunc<(), u32>,
    register: TypedFunc<(u32, u32), i32>,
    compile: TypedFunc<(u32, u32), i32>,
    inspect: TypedFunc<(u32, u32), i32>,
    inspect_run: TypedFunc<(i32, u32, u32), i32>,
    apply: TypedFunc<ApplyParams, i32>,
}

impl Core {
    /// Loads kairo.wasm from `path`.
    pub fn load(path: impl AsRef<Path>) -> Result<Core, CoreError> {
        let bytes = std::fs::read(path.as_ref())
            .map_err(|e| CoreError(format!("kairo.wasm: {}: {e}", path.as_ref().display())))?;
        Core::from_bytes(&bytes)
    }

    /// Loads kairo.wasm from its bytes: checks its ABI version and the
    /// exports this SDK calls, then initializes it.
    pub fn from_bytes(bytes: &[u8]) -> Result<Core, CoreError> {
        let (engine, module) = compiled(bytes)?;
        let mut linker: Linker<WasiP1Ctx> = Linker::new(&engine);
        p1::add_to_linker_sync(&mut linker, |t| t)?;
        let mut store = Store::new(&engine, WasiCtxBuilder::new().build_p1());
        let instance = linker.instantiate(&mut store, &module)?;
        if let Some(init) = instance.get_func(&mut store, "_initialize") {
            init.typed::<(), ()>(&store)?.call(&mut store, ())?;
        }
        let version: TypedFunc<(), i32> = instance
            .get_typed_func(&mut store, "kairo_abi_version")
            .map_err(|_| {
                CoreError("kairo.wasm has no kairo_abi_version: it is not kairo's core".into())
            })?;
        let v = version.call(&mut store, ())?;
        if v != ABI_VERSION {
            return Err(CoreError(format!(
                "kairo.wasm speaks ABI {v}, this SDK {ABI_VERSION}"
            )));
        }
        for (name, since) in ADDED_EXPORTS {
            if instance.get_func(&mut store, name).is_none() {
                return Err(CoreError(format!(
                    "kairo.wasm has no {name}: it predates {since}; this SDK needs the kairo.wasm of {since} or later"
                )));
            }
        }
        fn f<P: wasmtime::WasmParams, R: wasmtime::WasmResults>(
            instance: &Instance,
            store: &mut Store<WasiP1Ctx>,
            name: &str,
        ) -> Result<TypedFunc<P, R>, CoreError> {
            instance
                .get_typed_func::<P, R>(&mut *store, name)
                .map_err(|e| CoreError(format!("kairo.wasm: {name}: {e:#}")))
        }
        let memory = instance
            .get_memory(&mut store, "memory")
            .ok_or_else(|| CoreError("kairo.wasm exports no memory".into()))?;
        Ok(Core {
            alloc: f(&instance, &mut store, "kairo_alloc")?,
            free: f(&instance, &mut store, "kairo_free")?,
            result: f(&instance, &mut store, "kairo_result")?,
            register: f(&instance, &mut store, "kairo_register")?,
            compile: f(&instance, &mut store, "kairo_compile")?,
            inspect: f(&instance, &mut store, "kairo_inspect")?,
            inspect_run: f(&instance, &mut store, "kairo_inspect_run")?,
            apply: f(&instance, &mut store, "kairo_apply")?,
            memory,
            store,
        })
    }

    /// Copies `b` into the module's memory: its pointer and length ((0, 0)
    /// for none).
    fn put(&mut self, b: &[u8]) -> Result<(u32, u32), CoreError> {
        if b.is_empty() {
            return Ok((0, 0));
        }
        let p = self.alloc.call(&mut self.store, b.len() as u32)?;
        self.memory
            .write(&mut self.store, p as usize, b)
            .map_err(|e| CoreError(format!("kairo.wasm: writing memory: {e}")))?;
        Ok((p, b.len() as u32))
    }

    fn release(&mut self, ptrs: &[u32]) {
        for &p in ptrs {
            if p != 0 {
                // A failure to free leaks only within the module.
                let _ = self.free.call(&mut self.store, p);
            }
        }
    }

    /// The result buffer after a call that returned n.
    fn result(&mut self, n: i32) -> Result<Vec<u8>, CoreError> {
        let p = self.result.call(&mut self.store, ())? as usize;
        let len = n.unsigned_abs() as usize;
        let mut b = vec![0u8; len];
        if len > 0 {
            self.memory
                .read(&self.store, p, &mut b)
                .map_err(|e| CoreError(format!("kairo.wasm: reading memory: {e}")))?;
        }
        if n < 0 {
            return Err(CoreError(String::from_utf8_lossy(&b).into_owned()));
        }
        Ok(b)
    }

    /// Calls `f` with `b` as (pointer, length).
    fn call2(&mut self, f: TypedFunc<(u32, u32), i32>, b: &[u8]) -> Result<Vec<u8>, CoreError> {
        let (p, n) = self.put(b)?;
        let r = f.call(&mut self.store, (p, n)).map_err(CoreError::from);
        self.release(&[p]);
        let n = r?;
        self.result(n)
    }

    /// Registers node specs (ir.NodeSpec), a JSON array.
    pub fn register(&mut self, specs: &serde_json::Value) -> Result<(), CoreError> {
        let b = serde_json::to_vec(specs)?;
        let f = self.register.clone();
        self.call2(f, &b)?;
        Ok(())
    }

    /// Compiles a workflow definition (ir.Definition).
    pub fn compile(&mut self, definition: &serde_json::Value) -> Result<Compiled, CoreError> {
        let b = serde_json::to_vec(definition)?;
        let f = self.compile.clone();
        let out = self.call2(f, &b)?;
        Ok(serde_json::from_slice(&out)?)
    }

    /// Reads a run's state (ADR 0060).
    pub fn inspect(&mut self, state: &[u8]) -> Result<Inspection, CoreError> {
        let f = self.inspect.clone();
        let out = self.call2(f, state)?;
        Ok(serde_json::from_slice(&out)?)
    }

    /// Reads the state of a run of `plan`, with what its plan tells
    /// (waiting).
    pub fn inspect_run(&mut self, plan: i32, state: &[u8]) -> Result<Inspection, CoreError> {
        let (sp, sn) = self.put(state)?;
        let r = self
            .inspect_run
            .call(&mut self.store, (plan, sp, sn))
            .map_err(CoreError::from);
        self.release(&[sp]);
        let n = r?;
        let out = self.result(n)?;
        Ok(serde_json::from_slice(&out)?)
    }

    /// Applies `event` to a run's state (empty for a new run, whose id is
    /// `run_id`): the new state and what it did. With `traced`, the result
    /// carries the transition's traces (ADR 0034).
    pub fn apply(
        &mut self,
        plan: i32,
        run_id: &str,
        state: &[u8],
        event: &Event,
        traced: bool,
    ) -> Result<(Vec<u8>, CoreResult), CoreError> {
        let e = serde_json::to_vec(event)?;
        let (rp, rn) = self.put(run_id.as_bytes())?;
        let (sp, sn) = match self.put(state) {
            Ok(x) => x,
            Err(err) => {
                self.release(&[rp]);
                return Err(err);
            }
        };
        let (ep, en) = match self.put(&e) {
            Ok(x) => x,
            Err(err) => {
                self.release(&[rp, sp]);
                return Err(err);
            }
        };
        let r = self
            .apply
            .call(
                &mut self.store,
                (plan, rp, rn, sp, sn, ep, en, traced as i32),
            )
            .map_err(CoreError::from);
        self.release(&[rp, sp, ep]);
        let b = self.result(r?)?;
        if b.len() < 4 {
            return Err(CoreError("kairo.wasm: apply: short result".into()));
        }
        let n = u32::from_le_bytes([b[0], b[1], b[2], b[3]]) as usize;
        if b.len() < 4 + n {
            return Err(CoreError("kairo.wasm: apply: short state".into()));
        }
        let state = b[4..4 + n].to_vec();
        let result = serde_json::from_slice(&b[4 + n..])?;
        Ok((state, result))
    }
}

/// The module of `bytes`, compiled once per process: each runtime opened
/// on the same kairo.wasm instantiates it again, without compiling it again.
fn compiled(bytes: &[u8]) -> Result<(Engine, Module), CoreError> {
    use sha2::{Digest, Sha256};
    use std::collections::HashMap;
    use std::sync::{Mutex, OnceLock};
    type Modules = Mutex<HashMap<Vec<u8>, (Engine, Module)>>;
    static MODULES: OnceLock<Modules> = OnceLock::new();
    let key = Sha256::digest(bytes).to_vec();
    // Held while it compiles: runtimes opened at once compile it once.
    let mut modules = MODULES
        .get_or_init(|| Mutex::new(HashMap::new()))
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    if let Some(m) = modules.get(&key) {
        return Ok(m.clone());
    }
    let engine = Engine::default();
    let module = Module::new(&engine, bytes)?;
    modules.insert(key, (engine.clone(), module.clone()));
    Ok((engine, module))
}

fn is_zero_u32(v: &u32) -> bool {
    *v == 0
}
fn is_zero_i32(v: &i32) -> bool {
    *v == 0
}
fn is_zero_i64(v: &i64) -> bool {
    *v == 0
}
fn is_false(v: &bool) -> bool {
    !*v
}
