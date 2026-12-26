//! A read-only diagnostic evaluation of a workflow from its saved records
//! (sdk/go/replay.go). It does not claim a drive, make or resume runs, run
//! actions or child workflows, or advance waits.

use crate::context::Context;
use crate::error::{CallError, CallIdRuleError, Error};
use crate::identity::{verify_request, Request};
use crate::kairo::{called_action, done, workflow_of, Kairo, PLAN_CALL, PLAN_WAIT, PLAN_WORKFLOW};
use crate::runtime::{info, RunInfo};
use crate::store::Store;
use crate::sync::{CancelToken, CatchUnwind};
use std::sync::atomic::Ordering;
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

/// One call reached while replaying saved records. `status` is the record's,
/// or why the replay stopped at it: "missing", or (ADR 0099) "mismatch" (it
/// was made for another request) and "unverifiable" (its request cannot be
/// checked).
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
    /// Why it stopped at boundary, if refused (ADR 0099).
    cause: Option<Box<Error>>,
    fatal: Option<Error>,
}

pub(crate) struct ReplayDrive {
    root: String,
    /// The generation of the run of root read first: the records used are
    /// of that run only, not of one of the id made since (ADR 0097, 0099).
    root_gen: String,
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
    /// Whether the evaluation has stopped at a call.
    pub(crate) fn stopped(&self) -> bool {
        self.lock().boundary.is_some()
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, State> {
        self.st.lock().unwrap_or_else(|e| e.into_inner())
    }

    fn stop(&self, call: ReplayCall, cause: Option<Error>) -> Error {
        let cause = cause.map(Box::new);
        let mut s = self.lock();
        s.calls.push(call.clone());
        if s.boundary.is_none() {
            s.boundary = Some(call.clone());
            s.cause = cause.clone();
        }
        Error::ReplayBoundary(Box::new(call), cause)
    }

    /// Reaches the record of call id, made for request q with input (its
    /// JSON text). A record made for another request, or that cannot be
    /// checked, is not used: the evaluation stops at it (ADR 0099). Nothing
    /// is written.
    pub(crate) async fn call(
        &self,
        c: &Context,
        id: &str,
        kind: &str,
        name: &str,
        q: &Request,
        input: &str,
    ) -> Result<Option<String>, Error> {
        // A branch of parallel that began before the evaluation stopped reads
        // its first call, however its branches were polled: the calls reached
        // in parallel are all in the outcome, not only those read before a
        // branch beside them stopped.
        let pass =
            c.0.replay_pass
                .as_ref()
                .is_some_and(|p| p.swap(false, Ordering::SeqCst));
        {
            let s = self.lock();
            if let Some(b) = &s.boundary {
                if !pass {
                    return Err(Error::ReplayBoundary(Box::new(b.clone()), s.cause.clone()));
                }
            }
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
        let row = match c.inner().store.get(id).await {
            Ok(Some(row)) => row,
            Ok(None) => return Err(self.stop(call, None)),
            Err(e) => {
                let mut s = self.lock();
                if s.fatal.is_none() {
                    s.fatal = Some(e.clone());
                }
                return Err(e);
            }
        };
        let ri = info(&row);
        if ri.parent != self.root || row.parent_generation != self.root_gen {
            // Not a record of the run replayed: of another parent, or made
            // under another run of its id (one made again since it was
            // read).
            return Err(self.stop(call, None));
        }
        if let Err(e) = verify_request(id, &row, q) {
            call.status = if e.is_request_unverifiable() {
                "unverifiable".into()
            } else {
                "mismatch".into()
            };
            call.error = e.to_string();
            return Err(self.stop(call, Some(e)));
        }
        call.status = ri.status.clone();
        call.output = ri.output.clone();
        call.error = ri.error.clone();
        if !ri.finished() {
            return Err(self.stop(call, None));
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
        if let Err(e) = crate::callrule::check(id, ri.input.as_deref()) {
            // Its call ids are of a rule not known here (ADR 0101): nothing
            // is evaluated; the replay stops at its start.
            let b = ReplayCall {
                run_id: id.to_string(),
                kind: "workflow".into(),
                name,
                status: CallIdRuleError::KIND.into(),
                input: Some(input),
                output: ri.output.clone(),
                error: e.to_string(),
            };
            return Ok(ReplayResult {
                run: ri,
                calls: vec![b.clone()],
                outcome: ReplayOutcome::Boundary,
                output: None,
                err: Some(Error::ReplayBoundary(
                    Box::new(b.clone()),
                    Some(Box::new(e)),
                )),
                boundary: Some(b),
            });
        }
        let Some(f) = inner.fn_for_replay(&name, &version) else {
            return Err(Error::unknown_plan(format!(
                "workflow {name} version {version:?}"
            )));
        };
        let drive = Arc::new(ReplayDrive {
            root: id.to_string(),
            root_gen: ri.generation.clone(),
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
            result.err = Some(Error::ReplayBoundary(Box::new(b.clone()), s.cause));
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
