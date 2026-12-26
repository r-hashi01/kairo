//! The embedded runtime (ADR 0051), as the Go SDK has it (sdk/go/runtime.go),
//! with the core run from kairo.wasm (ADR 0098, decision 2). Each event is
//! one transaction: lock the run, apply the event, append it, replace the
//! state, arm or disarm timers and leases. Commands are carried out after the
//! commit; a real step only once its intent was committed with it
//! (invariant 4).

use crate::core::{Command, Compiled, Event, Inspection};
use crate::error::{Error, Internal};
use crate::identity::{verify_request, Request, INPUT_DIGEST_VERSION};
use crate::kairo::{
    externally_attached, workflow_of, Inner, Mode, PLAN_CALL, PLAN_WAIT, PLAN_WORKFLOW,
};
use crate::store::{done_status, settled_status, Changes, LeaseRow, RunRow, Store, TimerRow};
use crate::sync::{Busy, BusyGuard, CancelToken, CatchUnwind};
use serde_json::value::RawValue;
use std::collections::{HashMap, HashSet};
use std::future::Future;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::mpsc;

/// The generation work is for when it is addressed to whichever run has
/// the id now (the application's signal, cancel), not begun for a run
/// (ADR 0097).
pub(crate) const ANY_RUN: &str = "\x00any";

const REMOVE_PER_TICK: usize = 100;

/// Describes a run.
#[derive(Debug, Clone, Default)]
pub struct RunInfo {
    pub run_id: String,
    pub plan: String,
    pub status: String,
    /// JSON.
    pub input: Option<String>,
    /// JSON.
    pub output: Option<String>,
    pub error: String,
    pub parent: String,
    /// A workflow run's workflow, version and meta (ADR 0059, 0060).
    pub workflow: String,
    pub version: String,
    pub meta: Option<String>,
    /// Unix ms: when the run started and last changed.
    pub created_at: i64,
    pub updated_at: i64,
    pub(crate) generation: String,
    pub(crate) parent_generation: String,
    /// Settled in this process, a replay here being sure to read it: its
    /// workflow is not to be driven on for it (Changes::read).
    pub(crate) read: bool,
}

impl RunInfo {
    /// Whether the run is over (completed, failed or cancelled).
    pub fn finished(&self) -> bool {
        done_status(&self.status)
    }

    /// The run's generation (ADR 0097).
    #[doc(hidden)]
    pub fn generation(&self) -> &str {
        &self.generation
    }

    /// Its parent's generation when it was made (ADR 0097).
    #[doc(hidden)]
    pub fn parent_generation(&self) -> &str {
        &self.parent_generation
    }
}

pub(crate) fn info(row: &RunRow) -> RunInfo {
    let mut version = String::new();
    if row.plan == PLAN_WORKFLOW {
        if let Some((_, v, _)) = workflow_of(row.input.as_deref()) {
            version = v;
        }
    }
    RunInfo {
        run_id: row.id.clone(),
        plan: row.plan.clone(),
        status: row.status.clone(),
        input: row.input.clone(),
        output: row.output.clone(),
        error: row.error.clone(),
        parent: row.parent.clone(),
        workflow: row.workflow.clone(),
        version,
        meta: row.meta.clone(),
        created_at: row.created_at,
        updated_at: row.updated_at,
        generation: row.generation.clone(),
        parent_generation: row.parent_generation.clone(),
        read: false,
    }
}

/// A dispatched step, as an action handler gets it.
#[derive(Debug, Clone)]
pub(crate) struct Task {
    pub(crate) run_id: String,
    pub(crate) step_id: String,
    pub(crate) action: String,
    pub(crate) idem_key: String,
    pub(crate) attempt: i32,
    pub(crate) input: Option<String>,
}

/// A step's outcome.
#[derive(Debug, Clone, Default)]
pub(crate) struct StepResult {
    pub(crate) output: Option<String>,
    pub(crate) err: String,
    pub(crate) err_type: String,
    pub(crate) retryable: bool,
    pub(crate) unknown: bool,
    /// A wait (the builtin sleep): until when, unix ms.
    pub(crate) wait_until: Option<i64>,
}

/// What a new run starts with, besides its plan and input.
#[derive(Clone, Default)]
pub(crate) struct RunSpec {
    pub(crate) vars: Option<String>,
    pub(crate) parent: String,
    /// Requires parent to be an unfinished workflow when this run is first
    /// created (ADR 0065).
    pub(crate) guard_parent: bool,
    /// For a run a workflow's drive makes: the generation of the parent run
    /// it drives. The run is made only under that run (ADR 0097).
    pub(crate) parent_gen: String,
    /// The run of this generation is found, and none is made (ADR 0097).
    /// Gone, or made again since: stale, checked in the transaction that
    /// would make it. For a drive of a run of the id.
    pub(crate) existing_gen: String,
    pub(crate) workflow: String,
    pub(crate) meta: Option<String>,
    /// For a workflow run: its drive lease, set with its start (token; 0:
    /// none).
    pub(crate) drive: i32,
    /// Events applied in the start's transaction (a signal received before
    /// the wait was reached, ADR 0059).
    pub(crate) then: Vec<Event>,
    /// What the run is made for (ADR 0099): a new run's row keeps its
    /// digest. With check, a run of the id found is checked with it, in the
    /// transaction that finds it: one made for another request (or that
    /// cannot be checked) is refused, and nothing changes.
    pub(crate) request: Option<Arc<Request>>,
    pub(crate) check: bool,
    /// If set, the reach of this run by its parent's replay (ADR 0062):
    /// published once the transaction that checked the run with request, or
    /// made it, has committed; not before, and not if it did not. In that
    /// transaction the start itself says the parent's replay reached it.
    pub(crate) reach: Option<Arc<ReachMark>>,
    /// A submission from outside a drive (run, submit). A run it finds is
    /// refused, before anything of it is written, if it is under another
    /// parent than `parent` (when one is given); and a run made before
    /// generations it joins is given one only if its parent, while it runs,
    /// can still have it (guard_parent): every refusal of the submission
    /// leaves it as it was (ADR 0065, 0099).
    pub(crate) submitted: bool,
    /// The parent has no generation yet: a run is not made under it here
    /// (Internal::ParentGenNeeded), but one there is checked.
    pub(crate) need_parent_gen: bool,
}

/// A reach a start publishes after its transaction committed
/// (RunSpec::reach): of the child run by a replay of the parent run of
/// generation gen; on, once it did.
#[derive(Debug, Default)]
pub(crate) struct ReachMark {
    pub(crate) gen: String,
    pub(crate) on: AtomicBool,
    root: Arc<RootDrive>,
    /// The replay settles the run itself, and then reads it (ADR 0107).
    settles: AtomicBool,
    /// The run settled, or was about to, with this replay named as its
    /// reader (Inner::reader_of), and the replay has not read it.
    unread: AtomicBool,
}

impl ReachMark {
    pub(crate) fn new(gen: &str, root: &Arc<RootDrive>) -> Arc<ReachMark> {
        Arc::new(ReachMark {
            gen: gen.to_string(),
            root: root.clone(),
            ..Default::default()
        })
    }

    /// The replay read how the run settled.
    pub(crate) fn read(&self) {
        self.unread.store(false, Ordering::SeqCst);
    }
}

/// The drive a replay runs under, by its drive lease (run, generation): of
/// the workflow, or, driven within a replay of its parent, of that one's.
#[derive(Debug, Default)]
pub(crate) struct RootDrive {
    pub(crate) run: String,
    pub(crate) gen: String,
    /// A call was stopped, or the application dropped one (tokio::select!,
    /// tokio::try_join!) that was to read how its run settled: even if the
    /// function's result is that it waits, the workflow is to go on (ADR
    /// 0107).
    pub(crate) missed: AtomicBool,
    /// So it is, later, as a call ended for a transient error: this one.
    pub(crate) failed: Mutex<Option<Error>>,
}

impl RootDrive {
    /// Notes err, that a call or child workflow of the replay ended with, if
    /// it is neither its outcome nor that it waits: the function may return
    /// what a call beside it did (Context::parallel).
    pub(crate) fn note(&self, err: &Error) {
        // Of a version not here: put off as a transient error is (ADR 0060).
        if err.is_retry() || err.is_unknown_plan() {
            let mut failed = self.failed.lock().unwrap_or_else(|e| e.into_inner());
            *failed = Some(Error::retry_workflow(err.clone()));
        } else if err.is_stopped() {
            self.missed.store(true, Ordering::SeqCst);
        }
    }
}

/// Unpublishes, when dropped, a reach its start published.
pub(crate) struct ReachGuard(
    pub(crate) Arc<Inner>,
    pub(crate) String,
    pub(crate) Arc<ReachMark>,
);

impl Drop for ReachGuard {
    fn drop(&mut self) {
        unread(&mut self.0.rt(), &self.1, &self.2);
        if self.2.unread.load(Ordering::SeqCst) {
            self.2.root.missed.store(true, Ordering::SeqCst);
        }
        if self.2.on.load(Ordering::SeqCst) {
            self.0.reach(&self.1, &self.2.gen, false);
        }
    }
}

/// Work of a run started here (Inner::track), until dropped.
struct UnderWay(Arc<Inner>, String, Arc<Busy>);

impl Drop for UnderWay {
    fn drop(&mut self) {
        let mut st = self.0.rt();
        self.2.done();
        if self.2.count() == 0 {
            st.under_way.remove(&self.1);
        }
    }
}

/// Ends Inner::reads.
fn unread(st: &mut RtState, run_id: &str, reach: &Arc<ReachMark>) {
    let key = reach_key(run_id, &reach.gen);
    if let Some(ms) = st.readers.get_mut(&key) {
        ms.retain(|m| !Arc::ptr_eq(m, reach));
        if ms.is_empty() {
            st.readers.remove(&key);
        }
    }
}

pub(crate) struct StartInfo {
    plan: Compiled,
    at: i64,
    spec: RunSpec,
}

#[derive(Debug, Default, Clone)]
pub(crate) struct ProcessReport {
    pub(crate) existing: bool,
    pub(crate) applied: bool,
    /// For a start: the generation of the run made or found ("" for one
    /// made before generations).
    pub(crate) gen: String,
}

pub(crate) type When<'a> = &'a (dyn Fn(Option<&RunRow>) -> bool + Send + Sync);

pub(crate) fn raw(json: String) -> Option<Box<RawValue>> {
    RawValue::from_string(json).ok()
}

fn is_outcome(e: &Event) -> bool {
    matches!(e.kind.as_str(), "step_ok" | "step_err" | "step_wait")
}

/// `gen`, or ANY_RUN for a run read without one (made before generations:
/// given one as the work applies).
pub(crate) fn or_any(gen: &str) -> &str {
    if gen.is_empty() {
        ANY_RUN
    } else {
        gen
    }
}

/// `row` given generation `gen` (ADR 0097): written as it is, with
/// Changes::adopt_generation.
fn adopted(row: &RunRow, gen: &str) -> RunRow {
    let mut a = row.clone();
    a.generation = gen.to_string();
    a
}

/// The key of child `run_id`'s reach by a replay of the parent run of
/// generation `parent_gen` (ADR 0097).
fn reach_key(run_id: &str, parent_gen: &str) -> String {
    format!("{run_id}\x00{parent_gen}")
}

/// Every action of `plan` is real and not retried on an unknown outcome.
fn strictly_real(plan: &Compiled) -> bool {
    !plan.effects.is_empty()
        && plan
            .effects
            .iter()
            .all(|(a, e)| e == "real" && !plan.idempotent.get(a).copied().unwrap_or(false))
}

pub(crate) fn skip_unknown_plan(r: Result<(), Error>) -> Result<(), Error> {
    match r {
        Err(e) if e.is_unknown_plan() => Ok(()),
        other => other,
    }
}

fn outcome(res: &StepResult, act: u32, attempt: i32, at: i64) -> Event {
    let mut ev = Event {
        at,
        act,
        attempt,
        ..Default::default()
    };
    if !res.err.is_empty() || res.unknown {
        ev.kind = "step_err".into();
        ev.err = if res.err.is_empty() {
            "outcome unknown".into()
        } else {
            res.err.clone()
        };
        ev.retryable = res.retryable;
        ev.unknown = res.unknown;
        ev.error_type = res.err_type.clone();
        return ev;
    }
    let data = |o: &Option<String>| raw(o.clone().unwrap_or_else(|| "null".into()));
    if let Some(until) = res.wait_until {
        ev.kind = "step_wait".into();
        ev.deadline = until;
        ev.data = raw("null".into());
        return ev;
    }
    ev.kind = "step_ok".into();
    ev.data = data(&res.output);
    ev
}

/// What process_if's transaction found and did, read after it commits.
#[derive(Default)]
struct Txn {
    existing: bool,
    settled: bool,
    applied: bool,
    stale: bool,
    commands: Vec<Command>,
    new_row: Option<RunRow>,
    run_gen: String,
    gen_out: String,
    /// The start is checked, or made: its reach is published once committed.
    reached: bool,
    /// Changes::read of what it wrote.
    read: Arc<AtomicBool>,
}

/// The events applied so far in one transaction.
struct Applying {
    state: Vec<u8>,
    status: String,
    output: Option<String>,
    err: String,
    recorded: Vec<Vec<u8>>,
    applied_outcome: HashSet<u32>,
    commands: Vec<Command>,
}

impl Inner {
    pub(crate) fn now(&self) -> i64 {
        (self.now_fn)()
    }

    pub(crate) fn warn(&self, msg: String) {
        match &self.logger {
            Some(l) => l(&msg),
            None => eprintln!("{msg}"),
        }
    }

    /// Runs `f` as work started here: `idle` waits for it, and `quiet` if it
    /// is of the run it waits for ("": of none).
    pub(crate) fn track<F>(self: &Arc<Self>, run_id: &str, f: F)
    where
        F: Future<Output = ()> + Send + 'static,
    {
        self.busy.add();
        let of_run = {
            let mut st = self.rt();
            let b = st.under_way.entry(run_id.to_string()).or_default();
            b.add();
            UnderWay(self.clone(), run_id.to_string(), b.clone())
        };
        let inner = self.clone();
        self.active.spawn(async move {
            let _g = BusyGuard(&inner.busy);
            let _of_run = of_run;
            f.await;
        });
    }

    /// Returns once the work started here (steps, timers that fired) is
    /// done, including work that work started.
    pub(crate) async fn idle(&self) {
        self.busy.idle().await;
    }

    /// idle, of the work of run run_id only, for a replay that reads it next:
    /// what settles it from now on it may miss (ADR 0107). It does not wait
    /// for other runs' work: it holds its workflow's drive lease meanwhile,
    /// and a busy process may never be idle.
    pub(crate) async fn quiet(&self, run_id: &str, reach: &Arc<ReachMark>) {
        loop {
            let under_way = {
                let mut st = self.rt();
                // In one step with reader_of: a step whose outcome names this
                // replay as its reader is counted until that has committed.
                match st.under_way.get(run_id) {
                    Some(b) => b.clone(),
                    None => return unread(&mut st, run_id, reach),
                }
            };
            under_way.idle().await;
        }
    }

    /// Notes that the replay of reach is yet to read how child run run_id
    /// settles, if a step this process runs settles it; or (settles) if the
    /// replay does itself, a child workflow it drives.
    pub(crate) fn reads(&self, run_id: &str, reach: &Arc<ReachMark>, settles: bool) {
        if self.mode != Mode::Suspend {
            return;
        }
        let mut st = self.rt();
        reach.settles.store(settles, Ordering::SeqCst);
        st.readers
            .entry(reach_key(run_id, &reach.gen))
            .or_default()
            .push(reach.clone());
    }

    /// The drive lease of a replay sure to read that child run run_id, made
    /// under the parent run of generation parent_gen, settles now. own: by
    /// the outcome of a step this process runs.
    fn reader_of(&self, run_id: &str, parent_gen: &str, own: bool) -> Option<LeaseRow> {
        let st = self.rt();
        let m = st
            .readers
            .get(&reach_key(run_id, parent_gen))?
            .iter()
            .find(|m| own || m.settles.load(Ordering::SeqCst))?;
        m.unread.store(true, Ordering::SeqCst);
        Some(LeaseRow {
            run: m.root.run.clone(),
            generation: m.root.gen.clone(),
            owner: self.owner.clone(),
            ..Default::default()
        })
    }

    pub(crate) fn plan(&self, name: &str) -> Option<Compiled> {
        if let Some(c) = self.rt().plans.get(name) {
            return Some(c.clone());
        }
        if !self.missing_plan(name) {
            return None;
        }
        self.rt().plans.get(name).cloned()
    }

    pub(crate) fn register_plan(&self, def: &serde_json::Value) -> Result<Compiled, Error> {
        let c = self.core().compile(def)?;
        self.rt().plans.insert(c.name.clone(), c.clone());
        Ok(c)
    }

    pub(crate) fn inspect(&self, state: &[u8]) -> Result<Inspection, Error> {
        Ok(self.core().inspect(state)?)
    }

    /// Starts a run of `plan` with `input` (JSON), or finds it: a run id is
    /// an idempotency key. Whether it existed, and its generation.
    pub(crate) async fn run(
        self: &Arc<Self>,
        plan: &str,
        input: String,
        run_id: &str,
        spec: RunSpec,
    ) -> Result<(bool, String), Error> {
        let p = self.plan(plan).ok_or_else(|| Error::unknown_plan(plan))?;
        let at = self.now();
        let ev = Event {
            kind: "start".into(),
            at,
            data: raw(input),
            vars: spec.vars.clone().and_then(raw),
            ..Default::default()
        };
        let mut events = vec![ev];
        events.extend(spec.then.iter().cloned());
        let start = StartInfo { plan: p, at, spec };
        match self
            .process_if(run_id, ANY_RUN, events.clone(), Some(&start), None)
            .await
        {
            Ok(r) => Ok((r.existing, r.gen)),
            Err(e) if !e.is_stale_run() && !e.is_refused() => {
                // Two processes starting one id at once: the one that lost
                // finds it, in a transaction of its own, where it is checked
                // with the run it finds (ADR 0099), not taken as its own.
                if let Ok(Some(_)) = self.store.get(run_id).await {
                    let r = self
                        .process_if(run_id, ANY_RUN, events, Some(&start), None)
                        .await?;
                    return Ok((r.existing, r.gen));
                }
                Err(e)
            }
            Err(e) => Err(e),
        }
    }

    pub(crate) async fn get_info(&self, run_id: &str) -> Result<RunInfo, Error> {
        match self.store.get(run_id).await? {
            Some(row) => Ok(info(&row)),
            None => Err(Error::UnknownRun(run_id.to_string())),
        }
    }

    /// Returns once the run has finished or stopped for review.
    pub(crate) async fn wait(
        self: &Arc<Self>,
        run_id: &str,
        stop: &CancelToken,
    ) -> Result<RunInfo, Error> {
        self.wait_until(run_id, "", settled_status, stop).await
    }

    /// Returns once the run has finished: a run stopped for review is waited
    /// for until it is resolved.
    pub(crate) async fn wait_done(
        self: &Arc<Self>,
        run_id: &str,
        stop: &CancelToken,
    ) -> Result<RunInfo, Error> {
        self.wait_until(run_id, "", done_status, stop).await
    }

    /// wait and wait_done of the run of run_id of generation gen, the one a
    /// request was checked with or made (ADR 0097, 0099): another run of the
    /// id there (or none) is not it, and its outcome is not this run's:
    /// stale. gen "": the run of run_id now.
    pub(crate) async fn wait_gen(
        self: &Arc<Self>,
        run_id: &str,
        gen: &str,
        stop: &CancelToken,
    ) -> Result<RunInfo, Error> {
        self.wait_until(run_id, gen, settled_status, stop).await
    }

    pub(crate) async fn wait_done_gen(
        self: &Arc<Self>,
        run_id: &str,
        gen: &str,
        stop: &CancelToken,
    ) -> Result<RunInfo, Error> {
        self.wait_until(run_id, gen, done_status, stop).await
    }

    /// get_info of the run of run_id of generation gen (stale if the run
    /// there is another, or there is none). gen "": the run of run_id now.
    pub(crate) async fn get_gen(&self, run_id: &str, gen: &str) -> Result<RunInfo, Error> {
        match self.get_info(run_id).await {
            Err(e) if e.is_unknown_run() && !gen.is_empty() => Err(Error::stale(run_id)),
            Ok(ri) if !gen.is_empty() && ri.generation != gen => Err(Error::stale(run_id)),
            r => r,
        }
    }

    /// Waits for run_id's status to be ok; Stopped when `stop` is cancelled
    /// first. With gen, of the run of that generation only.
    async fn wait_until(
        self: &Arc<Self>,
        run_id: &str,
        gen: &str,
        ok: fn(&str) -> bool,
        stop: &CancelToken,
    ) -> Result<RunInfo, Error> {
        let (tx, mut rx) = mpsc::channel(4);
        let n = {
            let mut st = self.rt();
            let n = st.next_waiter;
            st.next_waiter += 1;
            st.waiters
                .entry(run_id.to_string())
                .or_default()
                .insert(n, tx);
            n
        };
        struct Unwait<'a>(&'a Inner, &'a str, u64);
        impl Drop for Unwait<'_> {
            fn drop(&mut self) {
                let mut st = self.0.rt();
                if let Some(w) = st.waiters.get_mut(self.1) {
                    w.remove(&self.2);
                    if w.is_empty() {
                        st.waiters.remove(self.1);
                    }
                }
            }
        }
        let _unwait = Unwait(self, run_id, n);
        // Registered first, then read: an end between the two still wakes us.
        let now = self.get_gen(run_id, gen).await?;
        if ok(&now.status) {
            return Ok(now);
        }
        loop {
            tokio::select! {
                ri = rx.recv() => {
                    if let Some(ri) = ri {
                        if !gen.is_empty() && ri.generation != gen {
                            // Another run of the id settled: the one waited
                            // for is gone.
                            return Err(Error::stale(run_id));
                        }
                        if ok(&ri.status) {
                            return Ok(ri);
                        }
                    }
                }
                _ = stop.cancelled() => return Err(Error::Stopped(String::new())),
            }
        }
    }

    /// Tells the waiters of a run that settled; in suspend mode, drives on
    /// the workflow whose call it is (its id is the workflow's, "/", the
    /// call's key).
    pub(crate) fn wake(self: &Arc<Self>, ri: &RunInfo) {
        let chs: Vec<mpsc::Sender<RunInfo>> = self
            .rt()
            .waiters
            .get(&ri.run_id)
            .map(|w| w.values().cloned().collect())
            .unwrap_or_default();
        for ch in chs {
            let _ = ch.try_send(ri.clone());
        }
        if self.settle_hook.load(Ordering::SeqCst) && !ri.read {
            if let Some(i) = ri.run_id.rfind('/') {
                if i > 0 {
                    self.redrive(ri.run_id[..i].to_string());
                }
            }
        }
    }

    /// Applies signal `name` (payload `data`, JSON) to the run of run_id of
    /// generation gen; meta, if any, is kept in the wait's outcome as
    /// "_kairo_signal" (ADR 0071). Whether it applied.
    pub(crate) async fn signal_data(
        self: &Arc<Self>,
        run_id: &str,
        gen: &str,
        name: &str,
        data: String,
        meta: Option<String>,
    ) -> Result<bool, Error> {
        let ev = Event {
            kind: "signal".into(),
            at: self.now(),
            name: name.to_string(),
            data: raw(data),
            meta: meta.and_then(raw),
            ..Default::default()
        };
        Ok(self
            .process_if(run_id, gen, vec![ev], None, None)
            .await?
            .applied)
    }

    fn cancel_event(&self) -> Event {
        Event {
            kind: "cancel".into(),
            at: self.now(),
            err: "cancelled".into(),
            ..Default::default()
        }
    }

    /// Cancels the run of run_id of generation gen (ANY_RUN: whichever run
    /// has the id).
    pub(crate) async fn cancel_run(self: &Arc<Self>, run_id: &str, gen: &str) -> Result<(), Error> {
        self.process_if(run_id, gen, vec![self.cancel_event()], None, None)
            .await
            .map(|_| ())
    }

    /// Cancels run run_id if it is a child of the parent run of generation
    /// parent_gen (ADR 0097): one made for an earlier run of the parent's
    /// id is not this parent's. parent_gen "": any.
    pub(crate) async fn cancel_child(
        self: &Arc<Self>,
        run_id: &str,
        parent_gen: &str,
    ) -> Result<(), Error> {
        if parent_gen.is_empty() {
            return self.cancel_run(run_id, ANY_RUN).await;
        }
        let pg = parent_gen.to_string();
        let when = move |row: Option<&RunRow>| row.is_some_and(|r| r.parent_generation == pg);
        self.process_if(
            run_id,
            ANY_RUN,
            vec![self.cancel_event()],
            None,
            Some(&when),
        )
        .await
        .map(|_| ())
    }

    /// Takes up what no process is doing: steps whose lease expired, timers
    /// that are due, and finished trees past the time they are kept.
    pub(crate) async fn sweep(self: &Arc<Self>) -> Result<(), Error> {
        self.last_sweep.store(self.now(), Ordering::SeqCst);
        let mut leases = self.store.expired_leases(self.now(), 1000).await?;
        let runs: Vec<String> = leases
            .iter()
            .filter(|l| l.generation.is_empty())
            .map(|l| l.run.clone())
            .collect();
        if self.adopt_runs(&runs).await? {
            leases = self.store.expired_leases(self.now(), 1000).await?;
        }
        self.rt().unreached.clear();
        // One run that cannot go on does not stop the others (ADR 0060): it
        // is logged, and put off a lease period, so that it does not stay
        // first of what each tick takes up.
        for l in leases {
            if self.bg.is_cancelled() {
                return Err(Error::Stopped(String::new()));
            }
            let res = if l.act == 0 {
                // A workflow's driver stopped (ADR 0059).
                // Noted before what may reach it is driven.
                self.rt().unreached.insert(l.run.clone(), l.clone());
                match self.may_advance(&l.run, true).await {
                    Ok(true) => {
                        self.take_unreached(&l.run);
                        skip_unknown_plan(self.lost_drive(&l).await)
                    }
                    Ok(false) => Ok(()),
                    Err(e) => Err(e),
                }
            } else {
                skip_unknown_plan(self.recover(&l).await)
            };
            match res {
                Err(e) if e.is_parent_not_reached() => continue,
                Err(e) => {
                    if !e.is_stale_run() {
                        self.stuck(&l.run, &e);
                    }
                    let mut l = l;
                    l.owner.clear();
                    l.until = self.now() + self.lease_ms;
                    let run = l.run.clone();
                    if let Err(he) = self.store.hand_over(l).await {
                        self.warn(format!("kairo: putting off a lease run={run} err={he}"));
                    }
                }
                Ok(()) => {}
            }
        }
        let mut timers = self.store.due_timers(self.now(), 1000).await?;
        let runs: Vec<String> = timers
            .iter()
            .filter(|t| t.generation.is_empty())
            .map(|t| t.run.clone())
            .collect();
        if self.adopt_runs(&runs).await? {
            timers = self.store.due_timers(self.now(), 1000).await?;
        }
        for t in timers {
            if self.bg.is_cancelled() {
                return Err(Error::Stopped(String::new()));
            }
            if let Err(e) = skip_unknown_plan(self.fire(&t).await) {
                if e.is_parent_not_reached() {
                    continue;
                }
                if !e.is_stale_run() {
                    self.stuck(&t.run, &e);
                }
                self.put_off(t).await;
            }
        }
        if self.keep_ms >= 0 {
            self.store
                .remove_finished(self.now() - self.keep_ms, REMOVE_PER_TICK)
                .await?;
        }
        Ok(())
    }

    /// Gives runs made before generations theirs, with their leases and
    /// timers (ADR 0097); true: some were, so what was read of them is to
    /// be read again.
    async fn adopt_runs(&self, runs: &[String]) -> Result<bool, Error> {
        let mut seen = HashSet::new();
        let mut again = false;
        for id in runs {
            if !seen.insert(id.clone()) {
                continue;
            }
            self.ensure_generation(id).await?;
            again = true;
        }
        Ok(again)
    }

    /// Arms due timer t a lease period later: a run that cannot go on does
    /// not stay first of what each tick takes up. A timer of an earlier run
    /// of the id (ADR 0097) is removed instead.
    async fn put_off(&self, mut t: TimerRow) {
        t.at = self.now() + self.lease_ms;
        let run = t.run.clone();
        let mut f = |row: Option<&RunRow>| -> Result<Option<Changes>, Error> {
            let Some(row) = row else { return Ok(None) };
            if row.generation != t.generation {
                return Ok(Some(Changes {
                    generation: t.generation.clone(),
                    delete_timers: vec![t.timer],
                    ..Default::default()
                }));
            }
            Ok(Some(Changes {
                generation: t.generation.clone(),
                set_timers: vec![t.clone()],
                ..Default::default()
            }))
        };
        if let Err(e) = self.store.with_run(&run, &mut f).await {
            self.warn(format!("kairo: putting off a timer run={run} err={e}"));
        }
    }

    /// Reads the runs waited for here (ADR 0059, 0079).
    pub(crate) async fn recheck(self: &Arc<Self>) {
        let ids: Vec<String> = self.rt().waiters.keys().cloned().collect();
        for id in ids {
            if let Ok(ri) = self.get_info(&id).await {
                if settled_status(&ri.status) {
                    self.wake(&ri);
                }
            }
        }
    }

    /// Counts a workflow driven here (its lease renewed) while it is.
    pub(crate) fn driving(self: &Arc<Self>, on: bool) {
        {
            let mut st = self.rt();
            if on {
                st.drives += 1;
            } else {
                st.drives -= 1;
            }
        }
        self.renew();
    }

    /// Logs a run that could not go on now.
    pub(crate) fn stuck(&self, run_id: &str, err: &Error) {
        self.warn(format!("kairo: a run cannot go on run={run_id} err={err}"));
    }

    /// Whether run `row`, which started under another version of `plan`,
    /// may go on under the current one (ADR 0060).
    fn adoptable(&self, plan: &Compiled, row: &RunRow, events: &[Event]) -> Result<(), Error> {
        if plan.name != PLAN_WORKFLOW
            && !plan.name.starts_with(PLAN_CALL)
            && !plan.name.starts_with(PLAN_WAIT)
        {
            return Err(Error::Other(format!(
                "plan {} changed since it started",
                row.plan
            )));
        }
        // Events that cannot make a retry of an outcome unknown: a cancel, a
        // resolve, an attempt's definite success or wait.
        let settles = !events.is_empty()
            && events.iter().all(|e| {
                matches!(
                    e.kind.as_str(),
                    "cancel" | "resolve" | "step_ok" | "step_wait"
                )
            });
        if settles || strictly_real(plan) {
            return Ok(());
        }
        if self.inspect(&row.state)?.intent_durable {
            return Err(Error::EffectWeakened(row.plan.clone()));
        }
        Ok(())
    }

    /// The process that ran l's step stopped; its outcome is unknown.
    pub(crate) async fn recover(self: &Arc<Self>, l: &LeaseRow) -> Result<(), Error> {
        if !self.may_advance(&l.run, false).await? {
            return Ok(());
        }
        // A real step whose intent was recorded may have acted: its outcome
        // is unknown. One without its intent was still waiting to pass its
        // limits and never acted (ADR 0085): the core's recovery dispatches
        // it again, once no step of its run is still out elsewhere. Any
        // other step records no intent and may have acted: its attempt's
        // outcome is unknown too. That waits for its backoff, and a second
        // recovery of the same attempt finds it stale (issue #192).
        if let Some(row) = self.store.get(&l.run).await? {
            let ins = self.inspect_run(&row)?;
            if ins.waiting.contains(&l.act) {
                let (leases, _) = self.store.recoverable(&l.run, self.now()).await?;
                let lost: HashSet<u32> = leases.iter().map(|x| x.act).collect();
                if ins.dispatched.iter().any(|a| !lost.contains(a)) {
                    return Ok(()); // another step of the run is still out: later
                }
                // Steps of the run that may have acted (all but those
                // waiting) are settled as unknown first; then the rest go
                // again.
                for x in &leases {
                    if x.act != 0 && !ins.waiting.contains(&x.act) {
                        self.unknown_outcome(x).await?;
                    }
                }
                // Still never acted: another recovery may have dispatched it
                // again meanwhile, its intent recorded; that one is not
                // recovered twice.
                let me = self.clone();
                let act = l.act;
                let when = move |row: Option<&RunRow>| {
                    row.is_some_and(|r| {
                        me.inspect_run(r)
                            .map(|i| i.waiting.contains(&act))
                            .unwrap_or(false)
                    })
                };
                let ev = Event {
                    kind: "recover".into(),
                    at: self.now(),
                    ..Default::default()
                };
                return self
                    .process_if(&l.run, &l.generation, vec![ev], None, Some(&when))
                    .await
                    .map(|_| ());
            }
        }
        self.unknown_outcome(l).await
    }

    /// Inspects `row` with what its plan tells, if the plan here is the one
    /// the run goes on under (same hash); else the state alone.
    fn inspect_run(&self, row: &RunRow) -> Result<Inspection, Error> {
        match self.plan(&row.plan) {
            Some(p) if p.hash == row.hash => Ok(self.core().inspect_run(p.plan, &row.state)?),
            _ => self.inspect(&row.state),
        }
    }

    /// Of the steps `acts` whose outcomes came, those whose leases end. An
    /// outcome the core applied ends its attempt's lease; a stale one
    /// (ignored) ends it only if no attempt of its step is out in state.
    fn ended_leases(
        &self,
        acts: &[u32],
        applied: &HashSet<u32>,
        state: &[u8],
    ) -> Result<Vec<u32>, Error> {
        let mut out = Vec::new();
        let mut ins: Option<Inspection> = None;
        for &a in acts {
            if !applied.contains(&a) && ins.is_none() {
                ins = Some(self.inspect(state)?);
            }
            if applied.contains(&a) || !ins.as_ref().is_some_and(|i| i.dispatched.contains(&a)) {
                out.push(a);
            }
        }
        Ok(out)
    }

    async fn unknown_outcome(self: &Arc<Self>, l: &LeaseRow) -> Result<(), Error> {
        let ev = Event {
            kind: "step_err".into(),
            at: self.now(),
            act: l.act,
            attempt: l.attempt,
            unknown: true,
            retryable: true,
            err: "the process running the step stopped".into(),
            error_type: "process_lost".into(),
            ..Default::default()
        };
        self.process_if(&l.run, &l.generation, vec![ev], None, None)
            .await
            .map(|_| ())
    }

    pub(crate) async fn fire(self: &Arc<Self>, t: &TimerRow) -> Result<(), Error> {
        if !self.may_advance(&t.run, false).await? {
            return Ok(());
        }
        let ev = Event {
            kind: "timer".into(),
            at: self.now(),
            act: t.act,
            timer: t.timer,
            ..Default::default()
        };
        self.process_if(&t.run, &t.generation, vec![ev], None, None)
            .await
            .map(|_| ())
    }

    /// Processes only the recovery work of run_id. The parent calls it after
    /// its replay has opened the same child again (ADR 0062). parent_gen is
    /// the generation of the parent run whose replay reached it, and gen the
    /// child run's (ADR 0097): a run of the id made under another parent run
    /// is not resumed, and only what is of the child run checked is. gen "":
    /// read with the check.
    pub(crate) async fn resume_reached(
        self: &Arc<Self>,
        run_id: &str,
        parent_gen: &str,
        gen: &str,
    ) -> Result<(), Error> {
        let mut gen = gen.to_string();
        if gen.is_empty() || !parent_gen.is_empty() {
            let Some(row) = self.store.get(run_id).await? else {
                return Ok(());
            };
            if !parent_gen.is_empty() && row.parent_generation != parent_gen {
                return Err(Error::stale(format!(
                    "{run_id} is not a child of this run of {}",
                    row.parent
                )));
            }
            if !gen.is_empty() && row.generation != gen {
                return Err(Error::stale(run_id));
            }
            gen = row.generation.clone();
            if gen.is_empty() {
                // Made before generations: given one first.
                gen = self.ensure_generation(run_id).await?;
            }
        }
        let (mut leases, mut timers) = self.store.recoverable(run_id, self.now()).await?;
        leases.retain(|l| l.generation == gen);
        timers.retain(|t| t.generation == gen);
        for l in leases {
            if let Err(e) = skip_unknown_plan(self.recover(&l).await) {
                self.stuck(run_id, &e);
                let mut l = l;
                l.owner.clear();
                l.until = self.now() + self.lease_ms;
                if let Err(he) = self.store.hand_over(l).await {
                    self.warn(format!("kairo: putting off a lease run={run_id} err={he}"));
                }
                return Err(e);
            }
        }
        for t in timers {
            if let Err(e) = skip_unknown_plan(self.fire(&t).await) {
                self.stuck(run_id, &e);
                self.put_off(t).await;
                return Err(e);
            }
        }
        Ok(())
    }

    /// Marks (on) or unmarks the reach of child run_id by a replay of the
    /// parent run of generation parent_gen.
    pub(crate) fn reach(&self, run_id: &str, parent_gen: &str, on: bool) {
        let key = reach_key(run_id, parent_gen);
        let mut st = self.rt();
        if on {
            *st.reached.entry(key).or_insert(0) += 1;
        } else if st.reached.get(&key).copied().unwrap_or(0) <= 1 {
            st.reached.remove(&key);
        } else if let Some(n) = st.reached.get_mut(&key) {
            *n -= 1;
        }
    }

    /// Whether a replay of the parent run of generation parent_gen reached
    /// child run_id.
    pub(crate) fn reached_by(&self, run_id: &str, parent_gen: &str) -> bool {
        self.rt()
            .reached
            .get(&reach_key(run_id, parent_gen))
            .is_some_and(|n| *n > 0)
    }

    /// The lease the last sweep left of child workflow id, as no replay had
    /// reached it, once.
    pub(crate) fn take_unreached(&self, id: &str) -> Option<LeaseRow> {
        self.rt().unreached.remove(id)
    }

    /// Gates recovery of a child run on its parent's current replay.
    /// drive: for its own drive lease. A child started from outside, that no
    /// replay of its parent reaches, does not wait for one then: lost_drive
    /// says what becomes of it (ADR 0065).
    pub(crate) async fn may_advance(
        self: &Arc<Self>,
        run_id: &str,
        drive: bool,
    ) -> Result<bool, Error> {
        let row = match self.store.get(run_id).await? {
            Some(r) if !r.parent.is_empty() => r,
            _ => return Ok(true),
        };
        let mut root = row.parent.clone();
        let mut parent = row.parent.clone();
        let mut parent_gen = row.parent_generation.clone();
        while !parent.is_empty() {
            let p = self.store.get(&parent).await?;
            // Gone, finished, or made again since (ADR 0097): the run each
            // one was made under is gone.
            let gone = match &p {
                None => true,
                Some(p) => {
                    done_status(&p.status)
                        || (!parent_gen.is_empty()
                            && !p.generation.is_empty()
                            && p.generation != parent_gen)
                }
            };
            if gone {
                self.cancel_run(run_id, or_any(&row.generation)).await?;
                return Ok(false);
            }
            let p = p.expect("checked");
            root = parent;
            parent = p.parent;
            parent_gen = p.parent_generation;
        }
        // Reached by a replay of the parent run it was made under, not of an
        // earlier run of the parent's id (ADR 0097).
        if !self.reached_by(run_id, &row.parent_generation)
            && !(drive && externally_attached(row.input.as_deref()))
        {
            self.wake_tree(&row.parent, &root);
            return Err(Error::internal(Internal::ParentNotReached));
        }
        Ok(true)
    }

    /// Keeps one task renewing this process's leases while it runs steps or
    /// drives workflows.
    pub(crate) fn renew(self: &Arc<Self>) {
        let mut st = self.rt();
        if (!st.running.is_empty() || st.drives > 0) && !st.closed {
            if st.renew_stop.is_none() {
                let stop = CancelToken::new();
                st.renew_stop = Some(stop.clone());
                let every = Duration::from_millis((self.lease_ms / 3).max(10) as u64);
                let inner = self.clone();
                self.active.spawn(async move {
                    let mut t =
                        tokio::time::interval_at(tokio::time::Instant::now() + every, every);
                    loop {
                        tokio::select! {
                            _ = stop.cancelled() => return,
                            _ = t.tick() => {
                                let until = inner.now() + inner.lease_ms;
                                if let Err(e) = inner.store.renew_leases(&inner.owner, until, &inner.drives()).await {
                                    inner.warn(format!("kairo: renewing leases err={e}"));
                                }
                            }
                        }
                    }
                });
            }
            return;
        }
        if let Some(s) = st.renew_stop.take() {
            s.cancel();
        }
    }

    /// Stops as a process that stops: no new step starts, timers are
    /// dropped (they stay in the store), steps running here are cancelled.
    pub(crate) async fn close_runtime(self: &Arc<Self>) -> Result<(), Error> {
        {
            let mut st = self.rt();
            st.closed = true;
            for (_, t) in st.timers.drain() {
                t.abort();
            }
            for (_, c) in st.running.drain() {
                c.cancel();
            }
        }
        self.closed_tok.cancel();
        self.renew();
        self.idle().await;
        self.store.close().await
    }

    pub(crate) fn is_closed(&self) -> bool {
        self.rt().closed
    }

    /// The generation of run run_id ("" if there is no such run), giving one
    /// first to a run made before generations (ADR 0097).
    pub(crate) async fn ensure_generation(&self, run_id: &str) -> Result<String, Error> {
        let mut gen = String::new();
        let mut f = |row: Option<&RunRow>| -> Result<Option<Changes>, Error> {
            gen.clear();
            let Some(row) = row else { return Ok(None) };
            if !row.generation.is_empty() {
                gen = row.generation.clone();
                return Ok(None);
            }
            let g = self.random.generation()?;
            gen = g.clone();
            Ok(Some(Changes {
                row: Some(adopted(row, &g)),
                adopt_generation: true,
                generation: g,
                ..Default::default()
            }))
        };
        self.store.with_run(run_id, &mut f).await?;
        Ok(gen)
    }

    /// Applies the outcome of a step. own: of one this process ran. Until
    /// this returns that step is counted as under way (track): a replay that
    /// waits for it has not begun to read (quiet).
    async fn process_outcome(
        self: &Arc<Self>,
        run_id: &str,
        gen: &str,
        ev: Event,
        own: bool,
    ) -> Result<ProcessReport, Error> {
        Box::pin(self.process_if_now(run_id, gen, vec![ev], None, None, own)).await
    }

    /// Applies events to run run_id in one transaction, then carries out the
    /// commands, only if `when` (read in the same transaction) says the run
    /// is still as it was seen. With start, a new run of that plan (or the
    /// existing one). gen is the generation of the run the events are for
    /// (ADR 0097): they apply to that run only, checked in the same
    /// transaction; ANY_RUN for whichever run has the id; "" (work that
    /// carries none) for no run. Work for another run changes nothing of it,
    /// and is stale.
    pub(crate) fn process_if<'a>(
        self: &'a Arc<Self>,
        run_id: &'a str,
        gen: &'a str,
        events: Vec<Event>,
        start: Option<&'a StartInfo>,
        when: Option<When<'a>>,
    ) -> crate::store::BoxFuture<'a, Result<ProcessReport, Error>> {
        Box::pin(self.process_if_now(run_id, gen, events, start, when, false))
    }

    async fn process_if_now(
        self: &Arc<Self>,
        run_id: &str,
        gen: &str,
        events: Vec<Event>,
        start: Option<&StartInfo>,
        when: Option<When<'_>>,
        own: bool,
    ) -> Result<ProcessReport, Error> {
        let mut t = Txn::default();
        let res = {
            let mut f = |row: Option<&RunRow>| {
                self.transaction(run_id, gen, &events, start, when, own, row, &mut t)
            };
            self.store.with_run(run_id, &mut f).await
        };
        let closed = self.is_closed();
        res?;
        if !t.stale && t.reached {
            if let Some(m) = start.and_then(|s| s.spec.reach.as_ref()) {
                if !m.on.swap(true, Ordering::SeqCst) {
                    // Committed: the reach is published, before what the run
                    // does next (its step, carried out below) can settle it
                    // or be recovered.
                    self.reach(run_id, &m.gen, true);
                    if start.is_some_and(|s| s.spec.workflow.is_empty()) {
                        self.reads(run_id, m, false);
                    }
                }
            }
        }
        let report = ProcessReport {
            existing: t.existing,
            applied: t.applied,
            gen: t.gen_out.clone(),
        };
        if t.stale {
            self.warn(format!(
                "kairo: work for an earlier run of the id changed nothing (ADR 0097) run={run_id}"
            ));
            return Err(Error::stale(run_id));
        }
        if closed {
            return Ok(report);
        }
        for c in t.commands {
            self.carry_out(run_id, &t.run_gen, c);
        }
        // Settled by this transaction (not a run found settled already).
        if t.settled {
            if let Some(row) = &t.new_row {
                let mut ri = info(row);
                ri.read = t.read.load(Ordering::SeqCst);
                self.wake(&ri);
            }
        }
        // Along the way: what no process is doing (at most once a lease
        // period).
        if self.now() - self.last_sweep.load(Ordering::SeqCst) >= self.lease_ms {
            self.last_sweep.store(self.now(), Ordering::SeqCst);
            let inner = self.clone();
            self.track("", async move {
                if let Err(e) = inner.sweep().await {
                    inner.warn(format!("kairo: sweeping err={e}"));
                }
            });
        }
        Ok(report)
    }

    /// process_if's transaction: the changes of `events` to `row`.
    #[allow(clippy::too_many_arguments)]
    fn transaction(
        &self,
        run_id: &str,
        gen: &str,
        events: &[Event],
        start: Option<&StartInfo>,
        when: Option<When<'_>>,
        own: bool,
        row: Option<&RunRow>,
        t: &mut Txn,
    ) -> Result<Option<Changes>, Error> {
        *t = Txn::default();
        // A step's outcome ends its lease; a stale one only if no attempt of
        // its step is out now, as the lease then is a newer attempt's (issue
        // #192 review).
        let end_leases: Vec<u32> = events
            .iter()
            .filter(|e| is_outcome(e))
            .map(|e| e.act)
            .collect();
        if let Some(s) = start {
            if !s.spec.existing_gen.is_empty()
                && row.is_none_or(|r| r.generation != s.spec.existing_gen)
            {
                t.stale = true; // the run driven is gone: no other is made for it
                return Ok(None);
            }
            if let Some(r) = row {
                let mut ch = None;
                let mut found = r.generation.clone();
                if s.spec.check {
                    // The run found was made for this request, or nothing of
                    // it changes (ADR 0099).
                    let q = s.spec.request.as_ref().ok_or_else(|| {
                        Error::Other(format!("kairo: run {run_id} checked without a request"))
                    })?;
                    verify_request(run_id, r, q)?;
                    if s.spec.submitted && !s.spec.parent.is_empty() && r.parent != s.spec.parent {
                        // Under another parent: refused as the request is,
                        // before anything is written (ADR 0065, 0099).
                        return Err(Error::ParentUnavailable(format!(
                            "{}: run {run_id} already belongs to parent {:?}",
                            s.spec.parent, r.parent
                        )));
                    }
                    if found.is_empty() {
                        // Joined, a run made before generations is given its
                        // own in the same transaction (ADR 0097): what the
                        // request goes on with is this run, not one of the id
                        // made after (ADR 0099).
                        let g = self.random.generation()?;
                        found = g.clone();
                        let mut c = Changes {
                            row: Some(adopted(r, &g)),
                            adopt_generation: true,
                            generation: g,
                            ..Default::default()
                        };
                        if s.spec.submitted && !r.parent.is_empty() && !done_status(&r.status) {
                            // Only if its parent can still have it: the
                            // submission is refused otherwise (ADR 0065), and
                            // this is not written.
                            c.guard_parent = r.parent.clone();
                        }
                        ch = Some(c);
                    }
                }
                t.existing = true;
                t.gen_out = found;
                t.reached = true;
                return Ok(ch);
            }
            if s.spec.request.is_none() {
                // Every run is made with its request's digest (ADR 0099).
                return Err(Error::Other(format!(
                    "kairo: run {run_id} made without its request"
                )));
            }
            if s.spec.need_parent_gen {
                return Err(Error::internal(Internal::ParentGenNeeded));
            }
        }
        // The run's generation; a run made before them is given one now.
        let mut adopt = false;
        if let Some(r) = row {
            t.run_gen = r.generation.clone();
            if t.run_gen.is_empty() {
                t.run_gen = self.random.generation()?;
                adopt = true;
            }
        } else if start.is_some() {
            t.run_gen = self.random.generation()?;
        }
        if row.is_none() && start.is_none() && gen == ANY_RUN {
            return Ok(None); // no run of the id
        }
        if gen != ANY_RUN
            && ((row.is_none() && start.is_none()) || (row.is_some() && gen != t.run_gen))
        {
            // For an earlier run of the id (or for none known): nothing of
            // this run changes. The leases of its own generation, if any are
            // left, are that earlier run's, and end.
            t.stale = true;
            let mut ch = Changes::default();
            if !gen.is_empty() || row.is_none() {
                // No run of the id: leases left without generation are of
                // none, and end too (a run made since has its own).
                ch.generation = gen.to_string();
                ch.end_leases = end_leases;
            }
            if adopt {
                ch.row = row.map(|r| adopted(r, &t.run_gen));
                ch.adopt_generation = true;
            }
            return Ok(Some(ch));
        }
        if let Some(w) = when {
            if !w(row) {
                if adopt {
                    return Ok(Some(Changes {
                        row: row.map(|r| adopted(r, &t.run_gen)),
                        adopt_generation: true,
                        generation: t.run_gen.clone(),
                        ..Default::default()
                    }));
                }
                return Ok(None);
            }
        }
        let plan = match (start, row) {
            (Some(s), _) => s.plan.clone(),
            (None, Some(r)) => self
                .plan(&r.plan)
                .ok_or_else(|| Error::unknown_plan(format!("run {run_id}, plan {}", r.plan)))?,
            (None, None) => unreachable!("no run and no start returned above"),
        };
        if let Some(r) = row {
            if r.hash != plan.hash {
                // Goes on under the current plan (ADR 0060).
                self.adoptable(&plan, r, events).map_err(|e| match e {
                    Error::EffectWeakened(m) => {
                        Error::EffectWeakened(format!("kairo: run {run_id}: {m}"))
                    }
                    Error::Other(m) => Error::Other(format!("kairo: run {run_id}: {m}")),
                    e => e,
                })?;
            }
        }
        let mut a = Applying {
            state: Vec::new(),
            status: "running".into(),
            output: None,
            err: String::new(),
            recorded: Vec::new(),
            applied_outcome: HashSet::new(),
            commands: Vec::new(),
        };
        if let Some(r) = row {
            a.state = r.state.clone();
            a.status = r.status.clone();
            a.output = r.output.clone();
            a.err = r.error.clone();
        }
        for ev in events {
            self.apply_event(&plan, run_id, ev, &mut a)?;
        }
        let end_leases = self.ended_leases(&end_leases, &a.applied_outcome, &a.state)?;
        t.commands = std::mem::take(&mut a.commands);
        if a.recorded.is_empty() {
            let mut ch = Changes {
                end_leases,
                generation: t.run_gen.clone(),
                ..Default::default()
            };
            if adopt {
                ch.row = row.map(|r| adopted(r, &t.run_gen));
                ch.adopt_generation = true;
            }
            return Ok(Some(ch));
        }
        t.applied = true;
        let at = start.map_or_else(|| self.now(), |s| s.at);
        let mut next = RunRow {
            id: run_id.to_string(),
            plan: plan.name.clone(),
            hash: plan.hash.clone(),
            state: a.state,
            status: a.status.clone(),
            output: a.output,
            error: a.err,
            updated_at: at,
            generation: t.run_gen.clone(),
            ..Default::default()
        };
        match (row, start) {
            (Some(r), _) => {
                next.input = r.input.clone();
                next.created_at = r.created_at;
                next.parent = r.parent.clone();
                next.workflow = r.workflow.clone();
                next.meta = r.meta.clone();
                next.parent_generation = r.parent_generation.clone();
                next.input_digest_version = r.input_digest_version;
                next.input_digest = r.input_digest.clone();
            }
            (None, Some(s)) => {
                next.input = Some(
                    events[0]
                        .data
                        .as_ref()
                        .map_or_else(|| "null".to_string(), |d| d.get().to_string()),
                );
                next.created_at = at;
                next.parent = s.spec.parent.clone();
                next.workflow = s.spec.workflow.clone();
                next.meta = s.spec.meta.clone();
                next.parent_generation = s.spec.parent_gen.clone();
                next.input_digest_version = INPUT_DIGEST_VERSION;
                next.input_digest = s.spec.request.as_ref().map(|q| q.digest.clone());
            }
            (None, None) => unreachable!("no run and no start returned above"),
        }
        let mut ch = Changes {
            events: a.recorded,
            row: Some(next.clone()),
            end_leases,
            clear: done_status(&a.status),
            generation: t.run_gen.clone(),
            adopt_generation: adopt,
            ..Default::default()
        };
        if let (None, Some(s)) = (row, start) {
            if s.spec.guard_parent {
                ch.guard_parent = s.spec.parent.clone();
            }
            if !s.spec.parent_gen.is_empty() {
                ch.guard_parent_generation = s.spec.parent_gen.clone();
            }
        }
        if !next.workflow.is_empty() && done_status(&a.status) {
            ch.guard_tree_settled = true;
        }
        if let (None, Some(s)) = (row, start) {
            if s.spec.drive != 0 && !ch.clear {
                // Driven by this process from its start (ADR 0059).
                ch.set_leases.push(LeaseRow {
                    run: run_id.to_string(),
                    act: 0,
                    attempt: s.spec.drive,
                    owner: self.owner.clone(),
                    until: at + self.lease_ms,
                    generation: t.run_gen.clone(),
                });
            }
        }
        for c in &t.commands {
            match c.kind.as_str() {
                "timer" => ch.set_timers.push(TimerRow {
                    run: run_id.to_string(),
                    timer: c.timer,
                    act: c.act,
                    at: c.at,
                    generation: t.run_gen.clone(),
                }),
                "cancel_timer" => ch.delete_timers.push(c.timer),
                // Dispatched to this process: leased to it while it runs.
                "dispatch" => ch.set_leases.push(LeaseRow {
                    run: run_id.to_string(),
                    act: c.act,
                    attempt: c.attempt,
                    owner: self.owner.clone(),
                    until: at + self.lease_ms,
                    generation: t.run_gen.clone(),
                }),
                _ => {}
            }
        }
        let was = row.map_or("", |r| r.status.as_str());
        t.settled = settled_status(&a.status) && a.status != was;
        ch.notify = t.settled;
        if start.is_some() {
            t.reached = true; // made: reached by the replay that made it
        }
        if t.settled && !next.parent.is_empty() && self.mode == Mode::Suspend {
            // Its workflow is to be driven on: by this process, or, if it
            // does not, by whichever takes the lease up (ADR 0059): it is
            // nobody's until claimed. Left out only if a replay here is sure
            // to read it, under a drive lease that is still this process's
            // (ADR 0107).
            ch.read_by = self.reader_of(run_id, &next.parent_generation, own);
            t.read = ch.read.clone();
            let token = self.random.token()?;
            ch.set_leases.push(LeaseRow {
                run: next.parent.clone(),
                act: 0,
                attempt: token,
                owner: String::new(),
                until: at + self.lease_ms,
                generation: next.parent_generation.clone(),
            });
        }
        t.new_row = Some(next);
        if start.is_some() {
            t.gen_out = t.run_gen.clone();
        }
        Ok(Some(ch))
    }

    /// Applies one event in a transaction; a real step it dispatches has its
    /// intent applied with it (ADR 0085: no limits here, so each passes at
    /// once).
    fn apply_event(
        &self,
        plan: &Compiled,
        run_id: &str,
        ev: &Event,
        a: &mut Applying,
    ) -> Result<(), Error> {
        let ev_json = serde_json::to_vec(ev)?;
        let (s, res) = self.core().apply(plan.plan, run_id, &a.state, ev, false)?;
        if res.ignored {
            return Ok(());
        }
        if is_outcome(ev) {
            a.applied_outcome.insert(ev.act);
        }
        a.state = s;
        a.recorded.push(ev_json);
        a.status = res.status;
        a.output = res.output.map(|o| o.get().to_string());
        a.err = res.error;
        for c in res.commands {
            let real = c.kind == "dispatch" && c.effect == "real";
            let (act, attempt) = (c.act, c.attempt);
            a.commands.push(c);
            if real {
                // A real step's intent, committed with what dispatched it
                // (invariant 4).
                let intent = Event {
                    kind: "intent".into(),
                    at: ev.at,
                    act,
                    attempt,
                    ..Default::default()
                };
                self.apply_event(plan, run_id, &intent, a)?;
            }
        }
        Ok(())
    }

    /// Carries out command c of the run of run_id of generation gen. What
    /// this process keeps of it is keyed by both: a run of the id made again
    /// is another (ADR 0097).
    fn carry_out(self: &Arc<Self>, run_id: &str, gen: &str, c: Command) {
        match c.kind.as_str() {
            "dispatch" => {
                let inner = self.clone();
                let (id, gen) = (run_id.to_string(), gen.to_string());
                self.track(run_id, async move { inner.dispatch(id, gen, c).await });
            }
            "timer" => {
                if self.manual_timers {
                    return; // fired by Tick only, or by another process
                }
                let key = format!("{run_id}\x00{gen}\x00t{}", c.timer);
                let t = TimerRow {
                    run: run_id.to_string(),
                    timer: c.timer,
                    act: c.act,
                    at: c.at,
                    generation: gen.to_string(),
                };
                let delay = Duration::from_millis((c.at - self.now()).max(0) as u64);
                let inner = self.clone();
                let k2 = key.clone();
                let mut st = self.rt();
                if let Some(old) = st.timers.remove(&key) {
                    old.abort();
                }
                let h = self.active.spawn(async move {
                    tokio::time::sleep(delay).await;
                    let closed = {
                        let mut st = inner.rt();
                        st.timers.remove(&k2);
                        st.closed
                    };
                    if !closed {
                        let (me, run_id) = (inner.clone(), t.run.clone());
                        inner.track(&run_id, async move {
                            let r = skip_unknown_plan(me.fire(&t).await);
                            if let Err(e) = r {
                                if !e.is_parent_not_reached() {
                                    me.warn(format!("kairo: firing a timer run={} err={e}", t.run));
                                }
                            }
                        });
                    }
                });
                st.timers.insert(key, h.abort_handle());
            }
            "cancel_timer" => {
                let key = format!("{run_id}\x00{gen}\x00t{}", c.timer);
                if let Some(t) = self.rt().timers.remove(&key) {
                    t.abort();
                }
            }
            "abort" => {
                let key = format!("{run_id}\x00{gen}\x00{}", c.act);
                if let Some(t) = self.rt().running.get(&key) {
                    t.cancel();
                }
            }
            _ => {}
        }
    }

    /// Runs a dispatched step here and applies its outcome.
    async fn dispatch(self: Arc<Self>, run_id: String, gen: String, c: Command) {
        let key = format!("{run_id}\x00{gen}\x00{}", c.act);
        let token = {
            let mut st = self.rt();
            if !st.started || st.closed {
                return;
            }
            let token = CancelToken::new();
            st.running.insert(key.clone(), token.clone());
            token
        };
        self.renew();
        let t = Task {
            run_id: run_id.clone(),
            step_id: c.step_id.clone(),
            action: c.action.clone(),
            idem_key: c.idem_key.clone(),
            attempt: c.attempt,
            input: c.input.as_ref().map(|i| i.get().to_string()),
        };
        // A panic is the step's definite failure.
        let res = match CatchUnwind(Box::pin(self.serve(&token, &t))).await {
            Ok(r) => r,
            Err(p) => StepResult {
                err: p,
                err_type: "panic".into(),
                ..Default::default()
            },
        };
        let ev = outcome(&res, c.act, c.attempt, self.now());
        let mut delay = Duration::from_millis(100);
        while !self.is_closed() {
            match self.process_outcome(&run_id, &gen, ev.clone(), true).await {
                Ok(_) => break,
                Err(e) if e.is_stale_run() => break,
                Err(e) if !e.is_retry() => {
                    self.warn(format!(
                        "kairo: applying a step's outcome run={run_id} err={e}"
                    ));
                    break;
                }
                Err(e) => {
                    self.warn(format!(
                        "kairo: retrying a step's outcome run={run_id} err={e}"
                    ));
                }
            }
            tokio::select! {
                _ = tokio::time::sleep(delay) => {}
                _ = self.closed_tok.cancelled() => {}
            }
            delay = (delay * 2).min(Duration::from_secs(5));
        }
        self.rt().running.remove(&key);
        token.cancel();
        self.renew();
    }

    /// Applies the outcome of a step that ran elsewhere (ADR 0052), to the
    /// run of generation gen only (ADR 0097; "": to none).
    pub(crate) async fn complete(
        self: &Arc<Self>,
        run_id: &str,
        act: u32,
        attempt: i32,
        gen: &str,
        res: &StepResult,
    ) -> Result<(), Error> {
        let ev = outcome(res, act, attempt, self.now());
        self.process_outcome(run_id, gen, ev, false)
            .await
            .map(|_| ())
    }

    pub(crate) async fn next_wake(&self) -> Result<Option<i64>, Error> {
        self.store.next_wake().await
    }
}

/// What the runtime keeps in this process, under one lock (runtime.mu).
#[derive(Default)]
pub(crate) struct RtState {
    pub(crate) plans: HashMap<String, Compiled>,
    /// Start has registered the actions: steps are served.
    pub(crate) started: bool,
    pub(crate) waiters: HashMap<String, HashMap<u64, mpsc::Sender<RunInfo>>>,
    pub(crate) next_waiter: u64,
    pub(crate) timers: HashMap<String, tokio::task::AbortHandle>,
    pub(crate) running: HashMap<String, CancelToken>,
    /// Child runs reached by workflow functions here, by (run, parent
    /// generation) (ADR 0062, 0097).
    pub(crate) reached: HashMap<String, usize>,
    /// The work started here, by the run it is of (Inner::track).
    under_way: HashMap<String, Arc<Busy>>,
    /// The replays here yet to read how a child run settles, by the run
    /// (reach_key). In suspend mode only (ADR 0107).
    readers: HashMap<String, Vec<Arc<ReachMark>>>,
    /// Expired drive leases of child workflows the last sweep left, as no
    /// replay had reached them, by workflow id. The replay that reaches one
    /// ends its lease: it reads what settled before (ADR 0107).
    unreached: HashMap<String, LeaseRow>,
    pub(crate) closed: bool,
    pub(crate) renew_stop: Option<CancelToken>,
    pub(crate) drives: i64,
}
