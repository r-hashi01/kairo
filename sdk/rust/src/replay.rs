//! A read-only diagnostic evaluation of a workflow from its saved records
//! (sdk/go/replay.go). It does not claim a drive, make or resume runs, run
//! actions or child workflows, or advance waits.

use crate::context::Context;
use crate::error::{CallError, Error};
use crate::kairo::{called_action, done, workflow_of, Kairo, PLAN_CALL, PLAN_WAIT, PLAN_WORKFLOW};
use crate::runtime::RunInfo;
use crate::sync::{CancelToken, CatchUnwind};
use std::sync::{Arc, Mutex};

/// How the evaluation ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReplayOutcome {
    /// The workflow function returned normally.
    Completed,
    /// It returned an error or panicked.
    Failed,
    /// It reached a call its saved records cannot reproduce.
    Boundary,
}

/// One call reached while replaying saved records.
#[derive(Debug, Clone, PartialEq)]
pub struct ReplayCall {
    pub run_id: String,
    /// "call", "wait" or "workflow".
    pub kind: String,
    pub name: String,
    pub status: String,
    pub input: Option<String>,
    pub output: Option<String>,
    pub error: String,
}

/// A diagnostic evaluation. `run` is the durable root and stays
/// authoritative; output and err are only the local evaluation.
#[derive(Debug, Clone)]
pub struct ReplayResult {
    pub run: RunInfo,
    pub calls: Vec<ReplayCall>,
    pub outcome: ReplayOutcome,
    pub output: Option<String>,
    pub err: Option<Error>,
    pub boundary: Option<ReplayCall>,
}

#[derive(Default)]
struct State {
    calls: Vec<ReplayCall>,
    boundary: Option<ReplayCall>,
    fatal: Option<Error>,
}

pub(crate) struct ReplayDrive {
    root: String,
    st: Mutex<State>,
}

pub(crate) fn replay_call_kind(plan: &str) -> (&'static str, String) {
    if let Some(a) = plan.strip_prefix(PLAN_CALL) {
        return ("call", a.to_string());
    }
    if let Some(w) = plan.strip_prefix(PLAN_WAIT) {
        return ("wait", w.split('@').next().unwrap_or(w).to_string());
    }
    ("call", plan.to_string())
}

impl ReplayDrive {
    fn lock(&self) -> std::sync::MutexGuard<'_, State> {
        self.st.lock().unwrap_or_else(|e| e.into_inner())
    }

    fn stop(&self, call: ReplayCall) -> Error {
        let mut s = self.lock();
        s.calls.push(call.clone());
        if s.boundary.is_none() {
            s.boundary = Some(call.clone());
        }
        Error::ReplayBoundary(Box::new(call))
    }

    pub(crate) async fn call(
        &self,
        c: &Context,
        id: &str,
        kind: &str,
        name: &str,
        input: &str,
    ) -> Result<Option<String>, Error> {
        if let Some(b) = self.lock().boundary.clone() {
            return Err(Error::ReplayBoundary(Box::new(b)));
        }
        let mut call = ReplayCall {
            run_id: id.to_string(),
            kind: kind.to_string(),
            name: name.to_string(),
            status: "missing".into(),
            input: Some(input.to_string()),
            output: None,
            error: String::new(),
        };
        let ri = match c.inner().get_info(id).await {
            Ok(ri) => ri,
            Err(e) if e.is_unknown_run() => return Err(self.stop(call)),
            Err(e) => {
                let mut s = self.lock();
                if s.fatal.is_none() {
                    s.fatal = Some(e.clone());
                }
                return Err(e);
            }
        };
        if ri.parent != self.root {
            return Err(self.stop(call));
        }
        call.status = ri.status.clone();
        call.output = ri.output.clone();
        call.error = ri.error.clone();
        if !ri.finished() {
            return Err(self.stop(call));
        }
        self.lock().calls.push(call);
        if kind == "workflow" {
            return done(id, &ri).map(Some);
        }
        if ri.status != "completed" {
            return Err(Error::Call(CallError {
                run_id: id.to_string(),
                action: called_action(&ri.plan),
                status: ri.status,
                message: ri.error,
            }));
        }
        Ok(ri.output)
    }
}

impl Kairo {
    /// Evaluates an existing workflow from its saved terminal call records.
    pub async fn replay(&self, id: &str) -> Result<ReplayResult, Error> {
        let inner = &self.inner;
        let ri = inner.get_info(id).await?;
        if ri.plan != PLAN_WORKFLOW {
            return Err(Error::Other(format!(
                "kairo: run {id} is not a code workflow"
            )));
        }
        let Some((name, version, input)) = workflow_of(ri.input.as_deref()) else {
            return Err(Error::Other(format!(
                "kairo: workflow {id} has no saved workflow input"
            )));
        };
        let Some(f) = inner.fn_for_replay(&name, &version) else {
            return Err(Error::unknown_plan(format!(
                "workflow {name} version {version:?}"
            )));
        };
        let drive = Arc::new(ReplayDrive {
            root: id.to_string(),
            st: Mutex::default(),
        });
        let ctx = Context::new(
            inner.clone(),
            id.to_string(),
            ri.generation.clone(),
            CancelToken::new(),
            Arc::new(|| false),
            Some(drive.clone()),
            Default::default(),
        );
        let local = match CatchUnwind(Box::pin(f(ctx, input))).await {
            Ok(r) => r,
            Err(p) => Err(Error::Other(format!("workflow {id} panicked: {p}"))),
        };
        let s = std::mem::take(&mut *drive.lock());
        if let Some(e) = s.fatal {
            return Err(e);
        }
        let mut result = ReplayResult {
            run: ri,
            calls: s.calls,
            outcome: ReplayOutcome::Completed,
            output: None,
            err: None,
            boundary: None,
        };
        if let Some(b) = s.boundary {
            result.outcome = ReplayOutcome::Boundary;
            result.err = Some(Error::ReplayBoundary(Box::new(b.clone())));
            result.boundary = Some(b);
            return Ok(result);
        }
        match local {
            Ok(out) => result.output = Some(out),
            Err(e) => {
                result.outcome = ReplayOutcome::Failed;
                result.err = Some(e);
            }
        }
        Ok(result)
    }
}
