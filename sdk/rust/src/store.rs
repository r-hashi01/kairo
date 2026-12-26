//! Where the embedded runtime keeps runs (ADR 0051): per run its state (the
//! core's encoding), its input and its events (appended only), the timers
//! armed and the leases of the steps running. The rows are the other SDKs'
//! (sdk/go/store.go, sdk/ts/src/store.ts): processes of any of them may
//! share one database (ADR 0098, decision 4).

use crate::error::{Error, Internal};
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::AtomicBool;
use std::sync::Arc;

/// A boxed future, as the store's methods return (the trait is used as
/// `dyn Store`).
pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// A run as stored.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct RunRow {
    pub id: String,
    pub plan: String,
    pub hash: String,
    pub state: Vec<u8>,
    /// JSON; None: NULL.
    pub input: Option<String>,
    pub status: String,
    /// JSON; None: NULL.
    pub output: Option<String>,
    pub error: String,
    /// Events recorded so far.
    pub seq: i64,
    /// The store-local ordinal Children orders by (ADR 0083). Zero: a
    /// legacy row.
    pub creation_order: i64,
    pub created_at: i64,
    pub updated_at: i64,
    /// The run that made this one (a workflow, of its calls): kept and
    /// removed with it (ADR 0054). Empty: none.
    pub parent: String,
    /// The workflow of a workflow run (empty for a call), and what the
    /// application gave it when it started (ADR 0059).
    pub workflow: String,
    pub meta: Option<String>,
    /// Tells this run apart from earlier runs of the same id (ADR 0097):
    /// random, set when the run is made. Empty: a run made before
    /// generations, given one before it goes on.
    pub generation: String,
    /// Parent's generation when this run was made under it (empty: no
    /// parent, or made before generations).
    pub parent_generation: String,
    /// The form of `input_digest` (ADR 0099): 1, the digest of the request
    /// the run was made for (its kind, name and input), 64 lowercase hex
    /// digits; 0, a row of the form before it (written by an SDK that knows
    /// neither column), with no digest, checked by the input it keeps. Both
    /// are set when the run is made and never changed: a row's later writes
    /// keep them, and nothing writes them back. The other SDKs' columns
    /// `input_digest_version` and `input_digest`.
    pub input_digest_version: i64,
    /// None: NULL.
    pub input_digest: Option<String>,
}

pub(crate) const MAX_CREATION_ORDER: i64 = (1 << 53) - 1;

/// An armed timer.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct TimerRow {
    pub run: String,
    pub timer: u32,
    pub act: u32,
    pub at: i64,
    /// The generation of the run that armed it (ADR 0097).
    pub generation: String,
}

/// A step held by a process while it runs (ADR 0051). Act 0 (no step has
/// it) is a workflow's drive lease (ADR 0059): the process that runs the
/// workflow's function, with a token in `attempt`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct LeaseRow {
    pub run: String,
    pub act: u32,
    pub attempt: i32,
    pub owner: String,
    /// Unix ms: past it, the owner is taken to have stopped.
    pub until: i64,
    /// The generation of the run the lease is for (ADR 0097).
    pub generation: String,
}

/// What a transaction on a run writes, computed from the row as read.
#[derive(Debug, Clone, Default)]
pub struct Changes {
    /// Events appended, each the core's JSON.
    pub events: Vec<Vec<u8>>,
    pub row: Option<RunRow>,
    /// Requires this run to be an unfinished workflow before a new child
    /// row is written (ADR 0065).
    pub guard_parent: String,
    /// Requires the new child's parent (row.parent) to be the run of this
    /// generation (ADR 0097): a workflow driven for an earlier run of its id
    /// makes no child of the current one.
    pub guard_parent_generation: String,
    /// Requires every descendant to be finished before this workflow's
    /// terminal state is written (ADR 0062, 0065).
    pub guard_tree_settled: bool,
    pub set_timers: Vec<TimerRow>,
    /// Timers of `generation` that are removed.
    pub delete_timers: Vec<u32>,
    /// Drops every timer and lease of the run (it ended).
    pub clear: bool,
    /// `row` gives a run made before generations its generation (ADR 0097).
    /// Its timers and leases, and its children's parent_generation, that
    /// have none take it in the same transaction.
    pub adopt_generation: bool,
    /// Written over the leases there, of the same generation. The drive
    /// lease (act 0) of another run than the one changed is different: the
    /// run settled, and its parent is to be driven on (ADR 0107). If anyone
    /// holds that lease (its `owner` is not empty), expired or not, only its
    /// `attempt` changes, to this one's: its drive, as it ends, sees that a
    /// run settled meanwhile (`Store::end_drive`). Otherwise it is written
    /// with no owner, attempt 0 and the earlier `until` of the two: driven by
    /// nobody yet (`Store::claim_drive`). The attempt changes, too, of each
    /// drive lease anyone holds on a workflow above that parent, whose replay
    /// drives the parent within its own. A store that locks rows locks these
    /// one after another from the parent up, the parent's even if it has to
    /// make it first, and `Store::renew_leases` waits for none while it has
    /// others locked: transactions would wait for each other otherwise.
    pub set_leases: Vec<LeaseRow>,
    /// If set, the drive lease (run, generation, owner) of a replay that is
    /// sure to read that the run settled. If that owner still holds it, read
    /// in this transaction once the run's row is locked, the parent's lease
    /// in `set_leases` is left out, and `read` set (ADR 0107): only the
    /// attempt of every other drive lease held, on that parent or above it,
    /// changes as in `set_leases`, as its replay may have missed that the run
    /// settled. A store that knows nothing of it writes the lease each time.
    /// The replay of a
    /// process that took the lease over finds the run by `with_run`, and so
    /// waits for the transactions on it that did not see the lease move.
    pub read_by: Option<LeaseRow>,
    /// Set by the store: `read_by` was found held.
    pub read: Arc<AtomicBool>,
    /// Steps (acts) whose leases end; their outcome is in. Only leases of
    /// `generation` end (ADR 0097).
    pub end_leases: Vec<u32>,
    /// The generation of the run the changes are for.
    pub generation: String,
    /// The run settled; tell the listeners at commit.
    pub notify: bool,
}

/// A transaction's function: computes the changes from the row as read
/// (None: no such run). It may be called again if the store retries the
/// transaction.
pub type RunFn<'a> = dyn FnMut(Option<&RunRow>) -> Result<Option<Changes>, Error> + Send + 'a;

/// Keeps runs. `with_run` locks a run's row, lets `f` compute the changes
/// and writes them, in one transaction; the guards of Changes are part of
/// that transaction's contract (ADR 0065, 0097). Implementations must be
/// safe for concurrent use. Errors returned by `f` are returned as they are.
pub trait Store: Send + Sync {
    fn init(&self) -> BoxFuture<'_, Result<(), Error>>;
    fn with_run<'a>(
        &'a self,
        id: &'a str,
        f: &'a mut RunFn<'_>,
    ) -> BoxFuture<'a, Result<(), Error>>;
    /// None: no such run.
    fn get<'a>(&'a self, id: &'a str) -> BoxFuture<'a, Result<Option<RunRow>, Error>>;
    /// The runs made by `parent` (ADR 0054), in creation order (ADR 0083).
    fn children<'a>(&'a self, parent: &'a str) -> BoxFuture<'a, Result<Vec<RunRow>, Error>>;
    fn due_timers(&self, now: i64, limit: usize) -> BoxFuture<'_, Result<Vec<TimerRow>, Error>>;
    fn expired_leases(&self, now: i64, limit: usize)
        -> BoxFuture<'_, Result<Vec<LeaseRow>, Error>>;
    /// This run's expired step leases and due timers. A parent replay calls
    /// it when it reaches the same child again (ADR 0062).
    #[allow(clippy::type_complexity)]
    fn recoverable<'a>(
        &'a self,
        run: &'a str,
        now: i64,
    ) -> BoxFuture<'a, Result<(Vec<LeaseRow>, Vec<TimerRow>), Error>>;
    /// Has owner hold its leases until `until`: its steps', and the drive
    /// leases (act 0) of the workflows `drives`, those it drives now.
    /// Another drive lease in its name nobody drives under (its claim's or
    /// its end's answer was lost, or it is an earlier process's of the same
    /// name): it expires, for a tick to take up (ADR 0107).
    fn renew_leases<'a>(
        &'a self,
        owner: &'a str,
        until: i64,
        drives: &'a [String],
    ) -> BoxFuture<'a, Result<(), Error>>;
    /// Ends owner's leases now (a process that knows its earlier self
    /// stopped).
    fn expire_leases<'a>(&'a self, owner: &'a str, now: i64) -> BoxFuture<'a, Result<(), Error>>;
    /// Gives a step's lease to l.owner until l.until (ADR 0052); nothing if
    /// the lease is gone, of another attempt, or of another generation than
    /// l.generation (ADR 0097).
    fn hand_over(&self, l: LeaseRow) -> BoxFuture<'_, Result<(), Error>>;
    /// When something is next to do: the earliest timer or lease expiry
    /// (ADR 0053); None if neither.
    fn next_wake(&self) -> BoxFuture<'_, Result<Option<i64>, Error>>;
    /// Removes finished trees of runs (ADR 0054); at most limit; how many.
    fn remove_finished(&self, cutoff: i64, limit: usize) -> BoxFuture<'_, Result<usize, Error>>;
    /// Sets the drive lease l (act 0) unless another owner holds it
    /// unexpired at now; whether it did (ADR 0059). One with no owner and
    /// attempt 0 is held by nobody: a run settled, and its workflow is to be
    /// driven on (`Changes::set_leases`, ADR 0107). Only for the run of
    /// l.generation, checked in the same statement (ADR 0097).
    fn claim_drive(&self, l: LeaseRow, now: i64) -> BoxFuture<'_, Result<bool, Error>>;
    /// Ends the drive lease l (run, owner, attempt: its token, and
    /// generation, all as held): removed, or (resume) left expired at now,
    /// owned by none, for a tick to take up. If the owner holds it with
    /// another attempt, a run settled during the drive
    /// (`Changes::set_leases`): it is left expired in either case, with
    /// attempt 0 (ADR 0107).
    fn end_drive(&self, l: LeaseRow, now: i64, resume: bool) -> BoxFuture<'_, Result<(), Error>>;
    fn close(&self) -> BoxFuture<'_, Result<(), Error>>;
}

pub(crate) fn done_status(s: &str) -> bool {
    matches!(s, "completed" | "failed" | "cancelled")
}

/// A run that will not go on by itself (finished, or stopped for review).
pub(crate) fn settled_status(s: &str) -> bool {
    done_status(s) || s == "blocked"
}

/// A child made for the parent run of generation `gen` (ADR 0097).
pub fn check_parent_generation(
    parent: Option<&RunRow>,
    parent_id: &str,
    gen: &str,
) -> Result<(), Error> {
    if gen.is_empty() || parent.is_some_and(|p| p.generation == gen) {
        return Ok(());
    }
    Err(Error::stale(parent_id))
}

/// A child may be added under `parent` (ADR 0065).
pub fn check_parent(parent: Option<&RunRow>, parent_id: &str, child_id: &str) -> Result<(), Error> {
    let reason = if parent_id == child_id {
        "a run cannot be its own parent"
    } else {
        match parent {
            None => "it does not exist",
            Some(p) if p.plan != crate::kairo::PLAN_WORKFLOW || p.workflow.is_empty() => {
                "it is not a workflow"
            }
            Some(p) if done_status(&p.status) => "it has finished",
            Some(_) => return Ok(()),
        }
    };
    Err(Error::ParentUnavailable(format!("{parent_id}: {reason}")))
}

pub(crate) fn children_unsettled() -> Error {
    Error::internal(Internal::ChildrenUnsettled)
}

pub(crate) fn creation_order_exhausted() -> Error {
    Error::internal(Internal::CreationOrderExhausted)
}

/// Orders runs by creation (ADR 0083): legacy rows (no ordinal) first, by
/// when they were made, then by id.
pub(crate) fn run_row_before(a: &RunRow, b: &RunRow) -> std::cmp::Ordering {
    if a.creation_order == 0 || b.creation_order == 0 {
        if a.creation_order != b.creation_order {
            return if a.creation_order == 0 {
                std::cmp::Ordering::Less
            } else {
                std::cmp::Ordering::Greater
            };
        }
        return a
            .created_at
            .cmp(&b.created_at)
            .then_with(|| a.id.cmp(&b.id));
    }
    a.creation_order.cmp(&b.creation_order)
}

/// Marks failures of Store operations for workflow replay (ADR 0063).
/// Errors returned by `with_run`'s function are the runtime's own, not the
/// store's, and pass through unchanged.
pub(crate) struct RetryStore(pub(crate) Arc<dyn Store>);

pub(crate) fn store_retry(err: Error) -> Error {
    if err.is_parent_unavailable()
        || err.is_children_unsettled()
        || err.is_stale_run()
        || err.is_refused()
        || err.is_retry()
    {
        return err;
    }
    match err {
        Error::Store(_) => Error::Retry(Box::new(err)),
        other => Error::Retry(Box::new(Error::Store(other.to_string()))),
    }
}

fn r<T>(x: Result<T, Error>) -> Result<T, Error> {
    x.map_err(store_retry)
}

impl Store for RetryStore {
    fn init(&self) -> BoxFuture<'_, Result<(), Error>> {
        Box::pin(async move { r(self.0.init().await) })
    }
    fn with_run<'a>(
        &'a self,
        id: &'a str,
        f: &'a mut RunFn<'_>,
    ) -> BoxFuture<'a, Result<(), Error>> {
        Box::pin(async move {
            let mut from_fn = false;
            let res = {
                let mut g = |row: Option<&RunRow>| {
                    let out = f(row);
                    from_fn = out.is_err();
                    out
                };
                self.0.with_run(id, &mut g).await
            };
            if from_fn {
                return res;
            }
            r(res)
        })
    }
    fn get<'a>(&'a self, id: &'a str) -> BoxFuture<'a, Result<Option<RunRow>, Error>> {
        Box::pin(async move { r(self.0.get(id).await) })
    }
    fn children<'a>(&'a self, parent: &'a str) -> BoxFuture<'a, Result<Vec<RunRow>, Error>> {
        Box::pin(async move { r(self.0.children(parent).await) })
    }
    fn due_timers(&self, now: i64, limit: usize) -> BoxFuture<'_, Result<Vec<TimerRow>, Error>> {
        Box::pin(async move { r(self.0.due_timers(now, limit).await) })
    }
    fn expired_leases(
        &self,
        now: i64,
        limit: usize,
    ) -> BoxFuture<'_, Result<Vec<LeaseRow>, Error>> {
        Box::pin(async move { r(self.0.expired_leases(now, limit).await) })
    }
    fn recoverable<'a>(
        &'a self,
        run: &'a str,
        now: i64,
    ) -> BoxFuture<'a, Result<(Vec<LeaseRow>, Vec<TimerRow>), Error>> {
        Box::pin(async move { r(self.0.recoverable(run, now).await) })
    }
    fn renew_leases<'a>(
        &'a self,
        owner: &'a str,
        until: i64,
        drives: &'a [String],
    ) -> BoxFuture<'a, Result<(), Error>> {
        Box::pin(async move { r(self.0.renew_leases(owner, until, drives).await) })
    }
    fn expire_leases<'a>(&'a self, owner: &'a str, now: i64) -> BoxFuture<'a, Result<(), Error>> {
        Box::pin(async move { r(self.0.expire_leases(owner, now).await) })
    }
    fn hand_over(&self, l: LeaseRow) -> BoxFuture<'_, Result<(), Error>> {
        Box::pin(async move { r(self.0.hand_over(l).await) })
    }
    fn next_wake(&self) -> BoxFuture<'_, Result<Option<i64>, Error>> {
        Box::pin(async move { r(self.0.next_wake().await) })
    }
    fn remove_finished(&self, cutoff: i64, limit: usize) -> BoxFuture<'_, Result<usize, Error>> {
        Box::pin(async move { r(self.0.remove_finished(cutoff, limit).await) })
    }
    fn claim_drive(&self, l: LeaseRow, now: i64) -> BoxFuture<'_, Result<bool, Error>> {
        Box::pin(async move { r(self.0.claim_drive(l, now).await) })
    }
    fn end_drive(&self, l: LeaseRow, now: i64, resume: bool) -> BoxFuture<'_, Result<(), Error>> {
        Box::pin(async move { r(self.0.end_drive(l, now, resume).await) })
    }
    fn close(&self) -> BoxFuture<'_, Result<(), Error>> {
        Box::pin(async move { r(self.0.close().await) })
    }
}
