//! The core on a thread of its own. wasmtime-wasi's synchronous WASI calls
//! (the Go runtime's clock and random) block on tokio when they are made on
//! a thread that is in a tokio runtime, which tokio refuses: the runtime's
//! tasks call the core here, on a thread outside it, one call at a time
//! (the core's calls are short and pure).

use crate::core::{Compiled, Core, CoreError, CoreResult, Event, Inspection};
use std::sync::mpsc::{channel, sync_channel, Sender};
use std::sync::Mutex;

type Job = Box<dyn FnOnce(&mut Core) + Send>;

pub(crate) struct CoreThread(Mutex<Sender<Job>>);

/// Where the core is loaded from.
pub(crate) enum Source {
    Path(std::path::PathBuf),
    Bytes(Vec<u8>),
}

impl CoreThread {
    /// Loads the core on its thread; the thread ends with the handle.
    pub(crate) fn start(src: Source) -> Result<CoreThread, CoreError> {
        let (tx, rx) = channel::<Job>();
        let (ready_tx, ready_rx) = sync_channel::<Result<(), CoreError>>(1);
        std::thread::Builder::new()
            .name("kairo-core".into())
            .spawn(move || {
                let core = match src {
                    Source::Path(p) => Core::load(p),
                    Source::Bytes(b) => Core::from_bytes(&b),
                };
                let mut core = match core {
                    Ok(c) => {
                        let _ = ready_tx.send(Ok(()));
                        c
                    }
                    Err(e) => {
                        let _ = ready_tx.send(Err(e));
                        return;
                    }
                };
                while let Ok(job) = rx.recv() {
                    job(&mut core);
                }
            })
            .map_err(|e| CoreError(format!("kairo.wasm: starting its thread: {e}")))?;
        ready_rx
            .recv()
            .map_err(|_| CoreError("kairo.wasm: its thread stopped".into()))??;
        Ok(CoreThread(Mutex::new(tx)))
    }

    fn call<R: Send + 'static>(
        &self,
        f: impl FnOnce(&mut Core) -> Result<R, CoreError> + Send + 'static,
    ) -> Result<R, CoreError> {
        let (rtx, rrx) = sync_channel(1);
        let job: Job = Box::new(move |c| {
            let _ = rtx.send(f(c));
        });
        self.0
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .send(job)
            .map_err(|_| CoreError("kairo.wasm: its thread stopped".into()))?;
        rrx.recv()
            .map_err(|_| CoreError("kairo.wasm: its thread stopped".into()))?
    }

    pub(crate) fn register(&self, specs: &serde_json::Value) -> Result<(), CoreError> {
        let specs = specs.clone();
        self.call(move |c| c.register(&specs))
    }

    pub(crate) fn compile(&self, def: &serde_json::Value) -> Result<Compiled, CoreError> {
        let def = def.clone();
        self.call(move |c| c.compile(&def))
    }

    pub(crate) fn inspect(&self, state: &[u8]) -> Result<Inspection, CoreError> {
        let state = state.to_vec();
        self.call(move |c| c.inspect(&state))
    }

    pub(crate) fn inspect_run(&self, plan: i32, state: &[u8]) -> Result<Inspection, CoreError> {
        let state = state.to_vec();
        self.call(move |c| c.inspect_run(plan, &state))
    }

    pub(crate) fn apply(
        &self,
        plan: i32,
        run_id: &str,
        state: &[u8],
        event: &Event,
        traced: bool,
    ) -> Result<(Vec<u8>, CoreResult), CoreError> {
        let (run_id, state, event) = (run_id.to_string(), state.to_vec(), event.clone());
        self.call(move |c| c.apply(plan, &run_id, &state, &event, traced))
    }
}
