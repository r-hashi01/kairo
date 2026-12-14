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
        let spec = RunSpec {
            parent: parent.to_string(),
            parent_gen: parent_gen.to_string(),
            ..Default::default()
        };
        let input = json_obj(vec![("in", input.to_string())]);
        Ok(self
            .0
            .run(&format!("{PLAN_CALL}{action}"), input, run_id, spec)
            .await?
            .0)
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
        self.0
            .drive(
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
}
