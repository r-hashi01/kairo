//! What a workflow function calls (sdk/go/context.go).

use crate::canonical::{call_id, canonical_text};
use crate::divergence::Divergence;
use crate::error::{CallError, Error, ResultLostError};
use crate::identity::{call_request, new_request, REQUEST_WORKFLOW};
use crate::kairo::{
    call_result, called_action, decode, json_obj, wait_root, CancelledFn, Inner, Mode, BUILTIN_NOW,
    BUILTIN_RAND, BUILTIN_SLEEP, PLAN_CALL, PLAN_WAIT,
};
use crate::replay::{replay_call_kind, ReplayDrive};
use crate::runtime::{ReachGuard, ReachMark, RootDrive, RunSpec};
use crate::store::BoxFuture;
use crate::sync::{Call, Calls, CancelToken, JoinAll};
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use serde_json::json;
use serde_json::value::RawValue;
use std::collections::{BTreeMap, HashMap};
use std::future::Future;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

/// What a workflow function calls. It is done (`done`) when the workflow is
/// cancelled, and when it stops being driven here (the process closes).
/// Only a cancel in kairo cancels its calls.
///
/// A workflow must take the same path each time it runs again: read the
/// clock and randomness through `now` and `random`, do I/O in actions, run
/// calls at once only through `parallel` (not with tasks of its own, such
/// as `tokio::spawn`), and wait only through the Context (ADR 0098,
/// decision 3).
#[derive(Clone)]
pub struct Context(pub(crate) Arc<Ctx>);

pub(crate) struct Ctx {
    pub(crate) k: Arc<Inner>,
    pub(crate) id: String,
    /// The generation of the run of id driven (ADR 0097).
    pub(crate) gen: String,
    /// The drive the replay is part of.
    root_drive: Arc<RootDrive>,
    pub(crate) replay: Option<Arc<ReplayDrive>>,
    /// Names a branch of parallel: its calls' ids carry it, so that branches
    /// running at once number their calls without racing.
    pub(crate) lane: String,
    /// Shared by the Contexts made with with_value from this one: they number
    /// the same workflow's calls.
    seen: Arc<Mutex<HashMap<String, usize>>>,
    /// The parallel calls made with this context: each call's branches have
    /// lanes of their own.
    parallels: Arc<AtomicUsize>,
    /// Values of the drive (Go's context values): kept in this process only,
    /// never recorded; a child workflow this Context calls starts with them.
    values: Values,
    /// The workflow's own Context (None: this one): waits are numbered across
    /// the workflow, not by lane, so that Signal finds them.
    root: Option<Context>,
    /// Whether the workflow (or one above it) was cancelled in kairo.
    pub(crate) cancelled: CancelledFn,
    /// Checks that this drive's replay keeps to its record before a call
    /// with an effect is made (ADR 0084); None in a diagnostic replay.
    div: Option<Arc<Divergence>>,
    /// The calls of the workflow under way here.
    calls: Arc<Calls>,
    token: CancelToken,
    /// This branch of parallel began in a Replay before it had stopped, so
    /// its first call is read even if a branch beside it stopped the
    /// evaluation first (see ReplayDrive::call). Shared with with_value.
    /// None outside a Replay: a drive does not pay for it (ADR 0041).
    pub(crate) replay_pass: Option<Arc<AtomicBool>>,
}

/// Values a Context carries (Context::with_value).
pub(crate) type Values = Arc<BTreeMap<String, String>>;

/// A branch of `parallel`: a function of its own Context.
pub type Branch<'a> = Box<dyn FnOnce(Context) -> BoxFuture<'a, Result<(), Error>> + Send + 'a>;

/// A branch of `parallel`, from a closure.
pub fn branch<'a, F, Fut>(f: F) -> Branch<'a>
where
    F: FnOnce(Context) -> Fut + Send + 'a,
    Fut: Future<Output = Result<(), Error>> + Send + 'a,
{
    Box::new(move |c| Box::pin(f(c)))
}

impl Context {
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn new(
        k: Arc<Inner>,
        id: String,
        gen: String,
        token: CancelToken,
        cancelled: CancelledFn,
        replay: Option<Arc<ReplayDrive>>,
        root_drive: Arc<RootDrive>,
        values: Values,
    ) -> Context {
        let div = replay.is_none().then(|| Arc::new(Divergence::new()));
        Context(Arc::new(Ctx {
            k,
            id,
            gen,
            root_drive,
            replay,
            lane: String::new(),
            seen: Arc::default(),
            parallels: Arc::default(),
            values,
            root: None,
            cancelled,
            div,
            calls: Arc::default(),
            token,
            replay_pass: None,
        }))
    }

    /// This Context with value `v` for `key`, as Go's context.WithValue: the
    /// calls made with it are the workflow's, numbered as with this one, and
    /// a child workflow it calls starts with its values. Values stay in this
    /// process: they are not recorded, and a replay elsewhere does not have
    /// them.
    pub fn with_value(&self, key: &str, v: &str) -> Context {
        let c = &self.0;
        let mut values = (*c.values).clone();
        values.insert(key.to_string(), v.to_string());
        Context(Arc::new(Ctx {
            k: c.k.clone(),
            id: c.id.clone(),
            gen: c.gen.clone(),
            root_drive: c.root_drive.clone(),
            replay: c.replay.clone(),
            lane: c.lane.clone(),
            seen: c.seen.clone(),
            parallels: c.parallels.clone(),
            values: Arc::new(values),
            root: c.root.clone(),
            cancelled: c.cancelled.clone(),
            div: c.div.clone(),
            calls: c.calls.clone(),
            token: c.token.clone(),
            replay_pass: c.replay_pass.clone(),
        }))
    }

    /// The value for `key` (with_value), if any.
    pub fn value(&self, key: &str) -> Option<&str> {
        self.0.values.get(key).map(String::as_str)
    }

    pub(crate) fn divergence(&self) -> Option<Arc<Divergence>> {
        self.0.div.clone()
    }

    /// The workflow's run id.
    pub fn id(&self) -> &str {
        &self.0.id
    }

    /// The generation of the workflow's run driven (ADR 0097): tests, and the
    /// models' replay.
    #[doc(hidden)]
    pub fn generation(&self) -> &str {
        &self.0.gen
    }

    pub(crate) fn lane(&self) -> &str {
        &self.0.lane
    }

    pub(crate) fn inner(&self) -> &Arc<Inner> {
        &self.0.k
    }

    /// Whether the workflow was cancelled, or is no longer driven here.
    pub fn is_done(&self) -> bool {
        self.0.token.is_cancelled()
    }

    /// Returns once the workflow is cancelled, or is no longer driven here.
    pub async fn done(&self) {
        self.0.token.cancelled().await
    }

    /// The run id of the next call of `kind` with input `canon` (canonical
    /// JSON): the other SDKs' rule (ADR 0049), with the lane inside
    /// parallel.
    fn next(&self, kind: &str, canon: &str) -> String {
        if let Some(root) = &self.0.root {
            if kind.starts_with(PLAN_WAIT) {
                // A wait, in a branch: numbered with the workflow's other
                // waits, in the order the workflow reaches them, as Signal
                // numbers them.
                return root.next(kind, canon);
            }
        }
        let key = format!("{kind}\x00{canon}");
        let n = {
            let mut seen = self.0.seen.lock().unwrap_or_else(|e| e.into_inner());
            let n = seen.get(&key).copied().unwrap_or(0);
            seen.insert(key, n + 1);
            n
        };
        let id = call_id(&self.0.id, kind, canon, n);
        if self.0.lane.is_empty() {
            return id;
        }
        // <workflow>/<hash>.<lane>.<n>
        let ns = n.to_string();
        format!("{}{}.{ns}", &id[..id.len() - ns.len()], self.0.lane)
    }

    /// Notes that the drive makes call id, and, for a call with an effect,
    /// checks first that the replay has not left its record (ADR 0084).
    /// Once it has, every call reports it.
    async fn keeps_to_record(&self, id: &str, effect: bool) -> Result<(), Error> {
        let Some(div) = &self.0.div else {
            return Ok(());
        };
        div.diverged()?;
        div.reach(id);
        if !effect {
            return Ok(());
        }
        div.check(self, id).await
    }

    /// Fixes err to the drive: a call or child workflow its replay reached
    /// was made for another request, or cannot be checked (ADR 0099). As a
    /// replay that left its record (ADR 0084), every later call, and the
    /// drive's end, report it, even if the workflow caught it: nothing more
    /// is made, and no outcome is recorded.
    fn refuse(&self, err: Error) -> Error {
        match &self.0.div {
            Some(d) => d.fix(err),
            None => err,
        }
    }

    /// err, of call run_id (an action's call, a wait or a child workflow),
    /// as this drive takes it. The call's run gone, or another run of its
    /// id in its place (a stale run), is the call's result lost, unless the
    /// workflow's own run is gone too (its drive is then of an earlier run:
    /// err). The call is not made again, and the workflow is not failed for
    /// it: the drive stops, as one that left its record (ADR 0084, 0099).
    async fn lost_call(&self, run_id: &str, err: Error) -> Error {
        if !err.is_stale_run() || err.is_retry() {
            return err;
        }
        let c = &self.0;
        match c.k.get_gen(&c.id, &c.gen).await {
            Ok(_) => {}
            Err(e) if e.is_stale_run() => return err, // the workflow's own run is gone
            Err(e) => return e,
        }
        self.refuse(Error::ResultLost(ResultLostError {
            workflow: c.id.clone(),
            call: Some(run_id.to_string()),
            reason: "the call's run is gone, or another run of its id took its place".into(),
        }))
    }

    /// res, of a call or child workflow, once the drive has noted it.
    fn ended<T>(&self, res: Result<T, Error>) -> Result<T, Error> {
        if let Err(e) = &res {
            self.0.root_drive.note(e);
        }
        res
    }

    /// Returns, for call, that is to suspend, once no other call of the
    /// workflow goes on here: the function may end with it
    /// (tokio::try_join!), and what a call beside it goes on to would be
    /// done by no one. At once if the drive is stopped.
    async fn last(&self, call: &Arc<Call>) {
        tokio::select! {
            _ = self.0.token.cancelled() => {}
            _ = self.0.calls.others(call) => {}
        }
    }

    /// Runs action with `input`, once, however often the workflow runs
    /// again.
    pub async fn call<O, I>(&self, action: &str, input: &I) -> Result<O, Error>
    where
        O: DeserializeOwned,
        I: Serialize + ?Sized,
    {
        // The input is made JSON once: its id, digest, row and handler all
        // have this text (ADR 0099).
        let data = crate::json::to_text(input)?;
        let canon = canonical_text(&data)?;
        let plan = format!("{PLAN_CALL}{action}");
        let id = self.next(&plan, &canon);
        let out = self.call_run(&plan, None, data, id).await?;
        decode(out.as_deref())
    }

    /// Waits for signal `name` (Kairo::signal) and returns its payload.
    pub async fn wait_for<P: DeserializeOwned>(&self, name: &str) -> Result<P, Error> {
        self.wait_for_timeout(name, None).await
    }

    /// wait_for that ends with TimedOut if no signal comes within `timeout`
    /// (ADR 0059). It is kept in kairo: the process may stop meanwhile.
    pub async fn wait_for_timeout<P: DeserializeOwned>(
        &self,
        name: &str,
        timeout: Option<Duration>,
    ) -> Result<P, Error> {
        // The timeout is the plan's, not the call's: its id is the same with
        // or without one, so a signal sent ahead finds it (ADR 0059).
        let mut plan = format!("{PLAN_WAIT}{name}");
        let mut root = wait_root(name, 0);
        let ms = timeout.map_or(0, |d| d.as_millis() as i64);
        if ms > 0 {
            plan = format!("{plan}@{ms}");
            root = wait_root(name, ms);
        }
        let id = self.next(&format!("{PLAN_WAIT}{name}"), "null");
        let out = self.call_run(&plan, Some(root), "null".into(), id).await?;
        #[derive(Deserialize)]
        struct W {
            #[serde(default)]
            timed_out: bool,
            #[serde(default)]
            payload: Option<Box<RawValue>>,
        }
        let w: W = serde_json::from_str(out.as_deref().unwrap_or("null"))?;
        if w.timed_out {
            return Err(Error::TimedOut(format!("wait for {name}")));
        }
        decode(w.payload.as_ref().map(|p| p.get()))
    }

    /// Waits `d`, in kairo: the process may stop meanwhile.
    pub async fn sleep(&self, d: Duration) -> Result<(), Error> {
        let _: serde_json::Value = self
            .call(BUILTIN_SLEEP, &json!({"ms": d.as_millis() as i64}))
            .await?;
        Ok(())
    }

    /// The time (unix ms), the same each time the workflow runs again.
    pub async fn now(&self) -> Result<i64, Error> {
        self.call(BUILTIN_NOW, &()).await
    }

    /// A number in [0, 1), the same each time the workflow runs again.
    pub async fn random(&self) -> Result<f64, Error> {
        self.call(BUILTIN_RAND, &()).await
    }

    /// Runs workflow `name` as a child of this one: cancelled with it, kept
    /// and removed with it (ADR 0054).
    pub async fn child<O, I>(&self, name: &str, input: &I) -> Result<O, Error>
    where
        O: DeserializeOwned,
        I: Serialize + ?Sized,
    {
        let data = crate::json::to_text(input)?;
        let canon = canonical_text(&data)?; // of the text made once (ADR 0099)
        let id = self.next(&format!("kairo.workflow/{name}"), &canon);
        let out = if let Some(r) = &self.0.replay {
            let q = new_request(REQUEST_WORKFLOW, name, None, &data)?;
            r.call(self, &id, "workflow", name, &q, &data).await?
        } else {
            let run = |call| self.child_run(call, name, data, id);
            Some(self.ended(self.0.calls.run(run).await)?)
        };
        decode(out.as_deref())
    }

    async fn child_run(
        &self,
        call: Arc<Call>,
        name: &str,
        data: String,
        id: String,
    ) -> Result<String, Error> {
        self.keeps_to_record(&id, true).await?;
        let c = &self.0;
        match c
            .k
            .run_as(
                c.token.clone(),
                name.to_string(),
                data,
                id.clone(),
                c.id.clone(),
                Some(c.cancelled.clone()),
                String::new(),
                c.gen.clone(),
                c.root_drive.clone(),
                c.values.clone(),
            )
            .await
        {
            // The child reached was started for another request (ADR
            // 0099), or keeps a call-id rule not known here (ADR 0101);
            // one its own drive refused comes as a retry of it, and is
            // its.
            Err(e) if e.stops_drive() && !e.is_retry() => Err(self.refuse(e)),
            Err(e) if e.is_suspended() => {
                self.last(&call).await;
                Err(e)
            }
            Err(e) => Err(self.lost_call(&id, e).await),
            Ok(r) => Ok(r),
        }
    }

    /// Runs `branches` at once and returns once all are done, with the first
    /// error (by position). Each branch gets a Context of its own: use it for
    /// the calls the branch makes.
    pub async fn parallel(&self, branches: Vec<Branch<'_>>) -> Result<(), Error> {
        // The branches of each parallel call have lanes of their own: p<i>
        // for the first, p<i>@<k> for the k-th after it.
        let k = self.0.parallels.fetch_add(1, Ordering::SeqCst);
        let root = self.0.root.clone().unwrap_or_else(|| self.clone());
        // Whether a Replay had stopped when this parallel began, decided once:
        // every branch began before it stopped, even one made after an
        // earlier branch stopped it.
        let replay_pass = self.0.replay.as_ref().is_some_and(|r| !r.stopped());
        let mut futs = Vec::with_capacity(branches.len());
        for (i, b) in branches.into_iter().enumerate() {
            let mut lane = format!("p{i}");
            if k > 0 {
                lane = format!("{lane}@{k}");
            }
            if !self.0.lane.is_empty() {
                lane = format!("{}.{lane}", self.0.lane);
            }
            let c = &self.0;
            let ctx = Context(Arc::new(Ctx {
                k: c.k.clone(),
                id: c.id.clone(),
                gen: c.gen.clone(),
                root_drive: c.root_drive.clone(),
                replay: c.replay.clone(),
                lane,
                seen: Arc::default(),
                parallels: Arc::default(),
                values: c.values.clone(),
                root: Some(root.clone()),
                cancelled: c.cancelled.clone(),
                div: c.div.clone(),
                calls: c.calls.clone(),
                token: c.token.clone(),
                replay_pass: c
                    .replay
                    .as_ref()
                    .map(|_| Arc::new(AtomicBool::new(replay_pass))),
            }));
            futs.push(b(ctx));
        }
        for (i, r) in JoinAll::new(futs).await.into_iter().enumerate() {
            match r {
                Err(p) => return Err(Error::Other(format!("kairo: parallel branch {i}: {p}"))),
                Ok(Err(e)) => return Err(e),
                Ok(Ok(())) => {}
            }
        }
        Ok(())
    }

    /// Runs one call: a run of its own, found again by its id. Its output
    /// (JSON).
    pub(crate) async fn call_run(
        &self,
        plan: &str,
        root: Option<serde_json::Value>,
        input: String,
        run_id: String,
    ) -> Result<Option<String>, Error> {
        let c = &self.0;
        if let Some(r) = &c.replay {
            let (kind, name) = replay_call_kind(plan);
            let q = call_request(plan, &input, None)?;
            return r.call(self, &run_id, kind, &name, &q, &input).await;
        }
        let run = |call| self.call_run_now(call, plan, root, input, run_id);
        self.ended(c.calls.run(run).await)
    }

    async fn call_run_now(
        &self,
        call: Arc<Call>,
        plan: &str,
        root: Option<serde_json::Value>,
        input: String,
        run_id: String,
    ) -> Result<Option<String>, Error> {
        let c = &self.0;
        let k = &c.k;
        let action = plan.strip_prefix(PLAN_CALL);
        self.keeps_to_record(&run_id, action.is_some_and(|a| k.action_has_effect(a)))
            .await?;
        if let Some(root) = root {
            k.k_plan(plan, root, None)?;
        }
        // Made for this request, or found and checked with it: call ids do
        // not tell all inputs apart (ADR 0099). Reached by this replay once
        // it is checked, or made: not before, so that a call made for another
        // request is not recovered (ADR 0062, 0099).
        let q = Arc::new(call_request(plan, &input, None)?);
        let reach = ReachMark::new(&c.gen, &c.root_drive);
        let _unreach = ReachGuard(k.clone(), run_id.clone(), reach.clone());
        // Kept and removed with the workflow that makes it (ADR 0054).
        let run_input = json_obj(vec![("in", input)]);
        let spec = RunSpec {
            parent: c.id.clone(),
            parent_gen: c.gen.clone(),
            request: Some(q),
            check: true,
            reach: Some(reach.clone()),
            ..Default::default()
        };
        let (existing, made) = match k.run(plan, run_input, &run_id, spec).await {
            // A call this replay reached was made for another request:
            // neither it goes on nor its result is used, and the drive stops
            // with it, as one that left its record (ADR 0084, 0099).
            Err(e) if e.is_refused() => return Err(self.refuse(e)),
            r => r?,
        };
        // One made before is resumed only if made under this run; and only
        // what is of the run checked (ADR 0097).
        let parent_gen = if existing { c.gen.as_str() } else { "" };
        if let Err(e) = k.resume_reached(&run_id, parent_gen, &made).await {
            return Err(self.lost_call(&run_id, e).await);
        }
        // The outcome of the call made or checked, not of another run of its
        // id (ADR 0097, 0099).
        let r = if k.mode == Mode::Suspend {
            // Once nothing is under way here for the call, one still going
            // waits for a timer or a signal.
            k.quiet(&run_id, &reach).await;
            let r = match k.get_gen(&run_id, &made).await {
                Ok(r) => r,
                Err(e) => return Err(self.lost_call(&run_id, e).await),
            };
            if !r.finished() {
                // Waiting, or stopped for review until it is resolved.
                self.last(&call).await;
                return Err(Error::Suspended(String::new()));
            }
            reach.read();
            r
        } else {
            match k.wait_done_gen(&run_id, &made, &c.token).await {
                Ok(r) => r,
                Err(e) => {
                    if c.token.is_cancelled() {
                        // The workflow was cancelled in kairo: so is the
                        // call. If not, the workflow is only no longer
                        // driven here: the call goes on.
                        if (c.cancelled)() {
                            let _ = k.cancel_child(&run_id, &c.gen).await;
                            return Err(Error::Call(CallError {
                                run_id,
                                action: called_action(plan),
                                status: "cancelled".into(),
                                message: String::new(),
                            }));
                        }
                        return Err(Error::Stopped(format!("call {run_id}")));
                    }
                    return Err(self.lost_call(&run_id, e).await);
                }
            }
        };
        call_result(&run_id, plan, &r)
    }
}
