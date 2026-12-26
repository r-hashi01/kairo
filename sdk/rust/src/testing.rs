//! The runtime's internals, for the SDK's tests and the replay of the
//! domain models' traces (ADR 0098, decision 7): what the Go SDK's tests
//! reach inside the package (k.rt.tick, k.rt.fire, k.drive, ...). Not for
//! applications.

use crate::error::Error;
use crate::kairo::{json_obj, Inner, PLAN_CALL};
use crate::runtime::{RunSpec, StepResult};
use crate::store::{LeaseRow, TimerRow};
use crate::sync::CancelToken;
use std::sync::Arc;

#[doc(hidden)]
#[derive(Clone)]
pub struct Hooks(pub(crate) Arc<Inner>);

#[doc(hidden)]
impl Hooks {
    /// The sweep (runtime.tick): expired leases, due timers, finished trees.
    pub async fn sweep(&self) -> Result<(), Error> {
        self.0.sweep().await
    }

    /// Spawns f as one of the runtime's tasks: with the feature
    /// `qualification`, counted from now, as the runtime's own are (a test's
    /// task that calls the runtime, whose work the replays wait for).
    pub fn spawn<F>(&self, f: F) -> tokio::task::JoinHandle<F::Output>
    where
        F: std::future::Future + Send + 'static,
        F::Output: Send + 'static,
    {
        self.0.active.spawn(f)
    }

    /// The runtime's tasks ready or running now (feature `qualification`).
    #[cfg(feature = "qualification")]
    pub fn active(&self) -> i64 {
        self.0.active.count()
    }

    /// Returns once none of the runtime's tasks is ready or running: each
    /// waits for what only the outside can give (feature `qualification`).
    #[cfg(feature = "qualification")]
    pub async fn at_rest(&self) {
        self.0.active.at_rest().await
    }

    /// Fires timer t (as a process that armed it).
    pub async fn fire(&self, t: &TimerRow) -> Result<(), Error> {
        self.0.fire(t).await
    }

    /// Takes up lease l (as a sweep that read it expired).
    pub async fn recover(&self, l: &LeaseRow) -> Result<(), Error> {
        self.0.recover(l).await
    }

    /// Applies the output of a step that ran elsewhere, to the run of
    /// generation gen only (runtime.complete; "": to none).
    pub async fn complete(
        &self,
        run_id: &str,
        act: u32,
        attempt: i32,
        gen: &str,
        output: &str,
    ) -> Result<(), Error> {
        let res = StepResult {
            output: Some(output.to_string()),
            ..Default::default()
        };
        self.0.complete(run_id, act, attempt, gen, &res).await
    }

    /// Applies signal name to the run of id of generation gen.
    pub async fn signal_gen(
        &self,
        id: &str,
        gen: &str,
        name: &str,
        payload: &str,
    ) -> Result<(), Error> {
        self.0
            .signal_data(id, gen, name, payload.to_string(), None)
            .await
            .map(|_| ())
    }

    /// Cancels the run of id of generation gen.
    pub async fn cancel_gen(&self, id: &str, gen: &str) -> Result<(), Error> {
        self.0.cancel_run(id, crate::runtime::or_any(gen)).await
    }

    /// Makes call run_id of action under parent, for the parent run of
    /// generation parent_gen (as that run's drive would).
    pub async fn make_call(
        &self,
        action: &str,
        input: &str,
        run_id: &str,
        parent: &str,
        parent_gen: &str,
    ) -> Result<bool, Error> {
        let plan = format!("{PLAN_CALL}{action}");
        let spec = RunSpec {
            parent: parent.to_string(),
            parent_gen: parent_gen.to_string(),
            request: Some(Arc::new(crate::identity::call_request(&plan, input, None)?)),
            ..Default::default()
        };
        let input = json_obj(vec![("in", input.to_string())]);
        Ok(self.0.run(&plan, input, run_id, spec).await?.0)
    }

    /// The digest of a request (ADR 0099): kind "workflow", "action" or
    /// "wait", its name, and its input's JSON text.
    pub fn request_digest(kind: &str, name: &str, input: &str) -> Result<String, Error> {
        Ok(crate::identity::new_request(kind, name, None, input)?.digest)
    }

    /// What run gives in wait mode, of the run of id of generation gen
    /// (Kairo::run's result, once its start made or joined that run).
    pub async fn run_result(&self, id: &str, gen: &str) -> Result<String, Error> {
        self.0.run_result(id, gen).await
    }

    /// Starts workflow name as run and submit do (the submission and its
    /// check, one transaction), and drives it in the background in wait mode,
    /// without waiting for its result: the run's generation.
    pub async fn start<I: serde::Serialize + ?Sized>(
        &self,
        name: &str,
        input: &I,
        id: &str,
    ) -> Result<String, Error> {
        self.0.start_and_drive(name, input, id).await
    }

    /// Makes call run_id of plan (an action's, or a wait's: kairo.wait/<name>)
    /// with input (its JSON text), as a drive of workflow run `workflow` of
    /// generation gen does (Context::call), and returns its output.
    pub async fn call_in(
        &self,
        workflow: &str,
        gen: &str,
        plan: &str,
        input: &str,
        run_id: &str,
    ) -> Result<Option<String>, Error> {
        let ctx = crate::context::Context::new(
            self.0.clone(),
            workflow.to_string(),
            gen.to_string(),
            CancelToken::new(),
            Arc::new(|| false),
            None,
            Default::default(),
            Default::default(),
        );
        let root = plan
            .strip_prefix(crate::kairo::PLAN_WAIT)
            .map(|w| crate::kairo::wait_root(w, 0));
        ctx.call_run(plan, root, input.to_string(), run_id.to_string())
            .await
    }

    /// Whether a replay of the parent run of generation parent_gen reached
    /// child run_id (ADR 0062).
    pub fn reached_by(&self, run_id: &str, parent_gen: &str) -> bool {
        self.0.reached_by(run_id, parent_gen)
    }

    /// Whether the recovery of run run_id may go on now (ADR 0062): Ok(true),
    /// or an error that its parent's replay has not reached it.
    pub async fn may_advance(&self, run_id: &str) -> Result<bool, Error> {
        self.0.may_advance(run_id, false).await
    }

    /// Settles the tree of the run of id of generation gen.
    pub async fn settle_descendants(&self, id: &str, gen: &str) -> Result<(), Error> {
        self.0
            .settle_descendants(&CancelToken::new(), id, gen)
            .await
    }

    /// Drives the run of id of generation gen (a drive begun with its start
    /// holds its lease's token; 0: claims it).
    pub async fn drive(
        &self,
        id: &str,
        gen: &str,
        name: &str,
        input: &str,
        parent: &str,
        token: i32,
    ) -> Result<String, Error> {
        let h = &self.0;
        h.drive(
            &CancelToken::new(),
            id,
            gen.to_string(),
            name,
            input,
            parent,
            token,
        )
        .await
    }

    /// The attempts dispatched by run run_id of plan, as its recorded events
    /// give them, applied again through the core from the start (replay
    /// determinism): (act, attempt), in order.
    pub fn dispatches(
        &self,
        plan: &str,
        run_id: &str,
        events: &[Vec<u8>],
    ) -> Result<Vec<(u32, i32)>, Error> {
        let p = self
            .0
            .plan(plan)
            .ok_or_else(|| Error::Other(format!("no plan {plan} here")))?;
        let mut state = Vec::new();
        let mut out = Vec::new();
        for e in events {
            let ev: crate::core::Event = serde_json::from_slice(e)?;
            let (s, r) = self.0.core().apply(p.plan, run_id, &state, &ev, false)?;
            if r.ignored {
                continue;
            }
            state = s;
            out.extend(
                r.commands
                    .iter()
                    .filter(|c| c.kind == "dispatch")
                    .map(|c| (c.act, c.attempt)),
            );
        }
        Ok(out)
    }

    /// The activations of a run's state with an attempt out.
    pub fn dispatched(&self, state: &[u8]) -> Result<Vec<u32>, Error> {
        Ok(self.0.inspect(state)?.dispatched)
    }
}
