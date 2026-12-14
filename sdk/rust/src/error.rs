//! What goes wrong, as the Go SDK names it (sdk/go/kairo.go, store.go,
//! runtime.go, divergence.go): the same conditions, told apart by variant
//! instead of errors.Is.

use std::fmt;

/// An error of the runtime, of a workflow or of a call.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub enum Error {
    /// The workflow, or the call, was cancelled. A workflow function that
    /// returns an error that is cancelled (a cancelled call, wait or child
    /// workflow it did not handle) ends cancelled, not failed (ADR 0089).
    Cancelled(String),
    /// In suspend mode, the workflow waits (a timer, a signal); Tick or
    /// Signal drives it on later.
    Suspended(String),
    /// The caller stopped waiting, or the process is closing. The workflow is
    /// not cancelled: it goes on (ADR 0059).
    Stopped(String),
    /// No such run.
    UnknownRun(String),
    /// The run finished, but its result is no longer kept.
    ResultLost(String),
    /// A wait's timeout came before its signal.
    TimedOut(String),
    /// Cancel did not change the workflow: it had already completed or
    /// failed (ADR 0061).
    RunSettled(String),
    /// SendSignal was asked not to send ahead, and the workflow had no wait
    /// for the signal (ADR 0064).
    NotWaiting(String),
    /// A call's action is no longer real while a real attempt of it is out
    /// (ADR 0060).
    EffectWeakened(String),
    /// A run cannot be added to the requested parent's tree (ADR 0065).
    ParentUnavailable(String),
    /// A workflow that failed.
    Workflow(WorkflowError),
    /// A call that did not complete.
    Call(CallError),
    /// A workflow's replay left its record (ADR 0084).
    Diverged(DivergedError),
    /// A diagnostic replay reached a call its records cannot reproduce.
    ReplayBoundary(Box<crate::replay::ReplayCall>),
    /// Asks the workflow's drive to stop without recording an outcome, to be
    /// replayed later (ADR 0063). Not a step's retry (see `retryable`).
    Retry(Box<Error>),
    /// A store's operation failed.
    Store(String),
    /// The core (kairo.wasm) failed.
    Core(String),
    /// A value could not be encoded or decoded as JSON.
    Json(String),
    /// Anything else: an application's error, a wrong argument.
    Other(String),
    #[doc(hidden)]
    Internal(InternalError),
}

/// Errors the runtime keeps to itself (not matched by applications).
#[derive(Debug, Clone)]
pub struct InternalError(pub(crate) Internal);

#[derive(Debug, Clone)]
pub(crate) enum Internal {
    /// Work for an earlier run of an id, the id since used again by another
    /// run (ADR 0097). It changes nothing of the current run.
    StaleRun(String),
    /// A run whose plan (or workflow version) this process does not have.
    UnknownPlan(String),
    /// Children changed while the workflow was settling (ADR 0065).
    ChildrenUnsettled,
    /// The parent replay has not reached this child (ADR 0062).
    ParentNotReached,
    /// Another process holds the workflow's drive lease.
    DrivenElsewhere,
    /// The store's creation order is exhausted (ADR 0083).
    CreationOrderExhausted,
}

/// A call that did not complete: it failed (its action's failure, after its
/// retries) or was cancelled.
#[derive(Debug, Clone)]
pub struct CallError {
    /// The call's run.
    pub run_id: String,
    /// The action called ("" for a wait).
    pub action: String,
    /// "failed" or "cancelled".
    pub status: String,
    pub message: String,
}

/// A workflow that failed: its function returned an error (`err`, when it
/// failed in this process) or panicked. `message` is what is recorded.
#[derive(Debug, Clone)]
pub struct WorkflowError {
    pub id: String,
    pub message: String,
    pub err: Option<Box<Error>>,
}

/// Where a replay left its record (ADR 0084).
#[derive(Debug, Clone)]
pub struct DivergedError {
    /// The workflow's run id.
    pub workflow: String,
    /// The call it was about to make.
    pub new: String,
    /// Recorded calls it did not reach first.
    pub unreached: Vec<String>,
}

fn prefixed(f: &mut fmt::Formatter<'_>, what: &str, base: &str) -> fmt::Result {
    if what.is_empty() {
        f.write_str(base)
    } else {
        write!(f, "{what}: {base}")
    }
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Error::Cancelled(w) => prefixed(f, w, "kairo: cancelled"),
            Error::Suspended(w) => prefixed(f, w, "kairo: the workflow waits"),
            Error::Stopped(w) => prefixed(f, w, "kairo: stopped waiting for the workflow"),
            Error::UnknownRun(id) => write!(f, "kairo: no such run: {id}"),
            Error::ResultLost(w) => prefixed(f, w, "kairo: the run's result is no longer kept"),
            Error::TimedOut(w) => prefixed(f, w, "kairo: the wait timed out"),
            Error::RunSettled(w) => prefixed(f, w, "kairo: the workflow had already settled"),
            Error::NotWaiting(w) => prefixed(f, w, "kairo: workflow is not waiting for the signal"),
            Error::EffectWeakened(w) => prefixed(
                f,
                w,
                "kairo: a real attempt is out and its action is no longer real",
            ),
            Error::ParentUnavailable(w) => {
                write!(f, "kairo: parent workflow is unavailable: {w}")
            }
            Error::Workflow(e) => write!(f, "workflow {} failed: {}", e.id, e.message),
            Error::Call(e) => {
                let mut what = e.run_id.clone();
                if !e.action.is_empty() {
                    what += &format!(" ({})", e.action);
                }
                if e.message.is_empty() {
                    write!(f, "call {what} {}", e.status)
                } else {
                    write!(f, "call {what} {}: {}", e.status, e.message)
                }
            }
            Error::Diverged(e) => write!(
                f,
                "kairo: workflow {} left its record: it was about to make {}, but has not reached {} (ADR 0084)",
                e.workflow,
                e.new,
                e.unreached.join(", ")
            ),
            Error::ReplayBoundary(c) => write!(
                f,
                "record-only replay stopped at {} ({}: {})",
                c.run_id, c.kind, c.status
            ),
            Error::Retry(e) => e.fmt(f),
            Error::Store(m) => write!(f, "kairo: store: {m}"),
            Error::Core(m) | Error::Json(m) | Error::Other(m) => f.write_str(m),
            Error::Internal(InternalError(i)) => match i {
                Internal::StaleRun(id) => write!(
                    f,
                    "kairo: the work is for an earlier run of the same id: {id}"
                ),
                Internal::UnknownPlan(w) => write!(f, "kairo: plan not registered here: {w}"),
                Internal::ChildrenUnsettled => {
                    f.write_str("kairo: children changed while settling the workflow")
                }
                Internal::ParentNotReached => {
                    f.write_str("kairo: the parent replay has not reached this child")
                }
                Internal::DrivenElsewhere => {
                    f.write_str("kairo: the workflow is driven by another process")
                }
                Internal::CreationOrderExhausted => f.write_str("kairo: creation order exhausted"),
            },
        }
    }
}

impl std::error::Error for Error {}

impl From<serde_json::Error> for Error {
    fn from(e: serde_json::Error) -> Self {
        Error::Json(e.to_string())
    }
}

impl From<crate::core::CoreError> for Error {
    fn from(e: crate::core::CoreError) -> Self {
        Error::Core(e.0)
    }
}

impl Error {
    /// An application's error with message `m`.
    pub fn msg(m: impl fmt::Display) -> Error {
        Error::Other(m.to_string())
    }

    /// Marks `err` as a transient reason to replay the workflow later
    /// without recording success or failure (ADR 0063).
    pub fn retry_workflow(err: Error) -> Error {
        if err.is_retry() {
            return err;
        }
        Error::Retry(Box::new(err))
    }

    pub(crate) fn internal(i: Internal) -> Error {
        Error::Internal(InternalError(i))
    }

    pub(crate) fn stale(id: impl fmt::Display) -> Error {
        Error::internal(Internal::StaleRun(id.to_string()))
    }

    pub(crate) fn unknown_plan(what: impl fmt::Display) -> Error {
        Error::internal(Internal::UnknownPlan(what.to_string()))
    }

    /// self and what it wraps (as errors.Is walks them).
    fn chain(&self) -> Vec<&Error> {
        let mut out = vec![self];
        let mut cur = self;
        loop {
            match cur {
                Error::Retry(e) => cur = e,
                Error::Workflow(WorkflowError { err: Some(e), .. }) => cur = e,
                _ => return out,
            }
            out.push(cur);
        }
    }

    /// Whether this is, or wraps, a cancellation (a cancelled call too).
    pub fn is_cancelled(&self) -> bool {
        self.chain().iter().any(|e| match e {
            Error::Cancelled(_) => true,
            Error::Call(c) => c.status == "cancelled",
            _ => false,
        })
    }

    pub fn is_suspended(&self) -> bool {
        self.chain()
            .iter()
            .any(|e| matches!(e, Error::Suspended(_)))
    }

    pub fn is_stopped(&self) -> bool {
        self.chain().iter().any(|e| matches!(e, Error::Stopped(_)))
    }

    pub fn is_unknown_run(&self) -> bool {
        self.chain()
            .iter()
            .any(|e| matches!(e, Error::UnknownRun(_)))
    }

    pub fn is_diverged(&self) -> bool {
        self.chain().iter().any(|e| matches!(e, Error::Diverged(_)))
    }

    pub fn is_parent_unavailable(&self) -> bool {
        self.chain()
            .iter()
            .any(|e| matches!(e, Error::ParentUnavailable(_)))
    }

    pub fn is_effect_weakened(&self) -> bool {
        self.chain()
            .iter()
            .any(|e| matches!(e, Error::EffectWeakened(_)))
    }

    /// Whether the workflow's drive is to be retried (RetryWorkflow).
    pub fn is_retry(&self) -> bool {
        self.chain().iter().any(|e| matches!(e, Error::Retry(_)))
    }

    /// The call error this is or wraps.
    pub fn call_error(&self) -> Option<&CallError> {
        self.chain().into_iter().find_map(|e| match e {
            Error::Call(c) => Some(c),
            _ => None,
        })
    }

    fn has_internal(&self, f: impl Fn(&Internal) -> bool) -> bool {
        self.chain().iter().any(|e| match e {
            Error::Internal(InternalError(i)) => f(i),
            _ => false,
        })
    }

    #[doc(hidden)]
    pub fn is_stale_run(&self) -> bool {
        self.has_internal(|i| matches!(i, Internal::StaleRun(_)))
    }

    pub(crate) fn is_unknown_plan(&self) -> bool {
        self.has_internal(|i| matches!(i, Internal::UnknownPlan(_)))
    }

    pub(crate) fn is_children_unsettled(&self) -> bool {
        self.has_internal(|i| matches!(i, Internal::ChildrenUnsettled))
    }

    pub(crate) fn is_parent_not_reached(&self) -> bool {
        self.has_internal(|i| matches!(i, Internal::ParentNotReached))
    }

    pub(crate) fn is_driven_elsewhere(&self) -> bool {
        self.has_internal(|i| matches!(i, Internal::DrivenElsewhere))
    }
}

/// How an action's failure is to be taken: by default a definite failure,
/// not retried. `retryable` (it did not take effect) and `unknown` (it may
/// have) mark it otherwise.
#[derive(Debug, Clone)]
pub struct StepError {
    pub message: String,
    pub retryable: bool,
    pub unknown: bool,
}

impl StepError {
    /// A definite failure.
    pub fn new(message: impl fmt::Display) -> StepError {
        StepError {
            message: message.to_string(),
            retryable: false,
            unknown: false,
        }
    }
}

impl fmt::Display for StepError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message)
    }
}

impl<E: std::error::Error> From<E> for StepError {
    fn from(e: E) -> Self {
        StepError::new(e)
    }
}

/// Marks an action's failure as one that may be retried: it did not take
/// effect.
pub fn retryable(err: impl fmt::Display) -> StepError {
    StepError {
        message: err.to_string(),
        retryable: true,
        unknown: false,
    }
}

/// Marks an action's failure as an unknown outcome: it may have taken
/// effect, and is never taken as success (invariant 5).
pub fn unknown(err: impl fmt::Display) -> StepError {
    StepError {
        message: err.to_string(),
        retryable: true,
        unknown: true,
    }
}
