//! Workflows written as code, run by the runtime embedded in this process
//! (ADR 0051, 0098), with the Go SDK's semantics (sdk/go/kairo.go): its
//! rows, call ids, plans (`kairo.call/<action>`, `kairo.workflow`,
//! `kairo.wait/<signal>`) and contracts, so processes of any SDK may share
//! one database.

use crate::callrule;
use crate::canonical::call_id;
use crate::context::{Context, Values};
use crate::core::Event;
use crate::corethread::{CoreThread, Source};
use crate::error::{Error, Internal, ResultLostError, StepError, WorkflowError};
use crate::identity::{call_request, new_request, REQUEST_WORKFLOW};
use crate::random::{RandomFn, RandomSource, GENERATED_ID_ATTEMPTS};
use crate::runtime::{
    info, or_any, raw, ReachGuard, ReachMark, RootDrive, RtState, RunInfo, RunSpec, StepResult,
    Task, ANY_RUN,
};
use crate::store::{LeaseRow, RetryStore, Store};
use crate::sync::{Active, Busy, BusyGuard, CancelToken};
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use serde_json::value::RawValue;
use serde_json::{json, Value};
use std::collections::{HashMap, HashSet};
use std::future::Future;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicI64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

pub(crate) const PLAN_CALL: &str = "kairo.call/";
pub(crate) const PLAN_WAIT: &str = "kairo.wait/";
pub(crate) const PLAN_WORKFLOW: &str = "kairo.workflow";
pub(crate) const BUILTIN_NOW: &str = "kairo.now";
pub(crate) const BUILTIN_RAND: &str = "kairo.random";
pub(crate) const BUILTIN_SLEEP: &str = "kairo.sleep";

pub(crate) type BoxFuture<'a, T> = crate::store::BoxFuture<'a, T>;

/// What an action does to the world (ADR 0049).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Effect {
    /// May run again (an LLM call, a read).
    Unprotected,
    /// Acts on the world (a payment, a write): recorded before it runs,
    /// never run twice, stopped for review when its outcome is unknown.
    Real,
}

impl Effect {
    fn as_str(self) -> &'static str {
        match self {
            Effect::Unprotected => "unprotected",
            Effect::Real => "real",
        }
    }
}

/// How calls that wait behave.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum Mode {
    /// A call waits in this process (a resident process).
    #[default]
    Wait,
    /// A call that waits makes the workflow return Suspended; Tick and
    /// Signal drive it on (serverless, ADR 0051).
    Suspend,
}

/// Where kairo.wasm is.
#[derive(Debug, Clone)]
pub enum Wasm {
    Path(PathBuf),
    Bytes(Vec<u8>),
}

/// The clock: unix ms.
pub type NowFn = Arc<dyn Fn() -> i64 + Send + Sync>;
/// Takes what goes wrong in the runtime's background work.
pub type LoggerFn = Arc<dyn Fn(&str) + Send + Sync>;
/// Told, in suspend mode, when something is next to do (unix ms).
pub type WakeFn = Arc<dyn Fn(i64) -> Result<(), Error> + Send + Sync>;

/// Keeps finished runs for ever (Options::keep_finished).
pub const FOREVER: Duration = Duration::MAX;

/// Configures Kairo::open.
#[derive(Clone)]
pub struct Options {
    /// Keeps the runs.
    pub store: Arc<dyn Store>,
    pub mode: Mode,
    /// Names this process in the leases (default: random). A process with
    /// the name its earlier self had takes that self's steps as stopped
    /// when it opens.
    pub owner: Option<String>,
    /// How long a step is leased to this process without renewal (default
    /// 30s).
    pub lease: Duration,
    /// How long a finished tree of runs is kept (ADR 0054). Default:
    /// KAIRO_KEEP_FINISHED ("30m", "24h", "7d", "forever"), or 24h.
    pub keep_finished: Option<Duration>,
    /// Suspend mode: told when something is next to do (ADR 0053).
    pub wake: Option<WakeFn>,
    /// Default: eprintln.
    pub logger: Option<LoggerFn>,
    /// The clock (tests). Default: the system's.
    pub now: Option<NowFn>,
    /// Random bytes for ids, generations and tokens (tests). Default: the
    /// operating system's.
    pub random: Option<RandomFn>,
    /// kairo.wasm. Default: the file KAIRO_WASM names.
    pub wasm: Option<Wasm>,
    /// Timers are kept in the store but not armed here: only Tick fires
    /// them.
    pub manual_timers: bool,
}

impl Options {
    pub fn new(store: Arc<dyn Store>) -> Options {
        Options {
            store,
            mode: Mode::Wait,
            owner: None,
            lease: Duration::ZERO,
            keep_finished: None,
            wake: None,
            logger: None,
            now: None,
            random: None,
            wasm: None,
            manual_timers: false,
        }
    }
}

/// Configures an action.
#[derive(Debug, Clone, Default)]
pub struct ActionOptions {
    /// A step is tried at most this many times when it fails retryably
    /// (default 3, or 1 for a Real action without idempotent_retry).
    pub max_attempts: Option<u32>,
    /// The wait before a step's second attempt, doubled for each one after
    /// (default 200ms).
    pub backoff: Option<Duration>,
    /// How long a step may run before its outcome is unknown.
    pub timeout: Option<Duration>,
    /// A real action may run again with the same idempotency key when its
    /// outcome is unknown.
    pub idempotent_retry: bool,
}

/// Configures a workflow.
#[derive(Debug, Clone, Default)]
pub struct WorkflowOptions {
    /// This function's version of the workflow (ADR 0060). A run is driven
    /// by the version it started with, to its end.
    pub version: String,
    /// This version only finishes the runs that started with it.
    pub draining: bool,
}

/// Configures Run and Submit.
#[derive(Debug, Clone, Default)]
pub struct RunOptions {
    /// The run's id (an idempotency key): running it again resumes it, or
    /// returns its result. Default: random.
    pub id: Option<String>,
    /// Kept with the run (RunInfo::meta).
    pub meta: Option<Value>,
    /// Keeps this externally started workflow in parent's tree (ADR 0065).
    pub parent: Option<String>,
}

/// Configures SendSignal.
#[derive(Debug, Clone, Default)]
pub struct SignalOptions {
    /// Not kept for a future wait: NotWaiting instead (ADR 0064).
    pub only_if_waiting: bool,
    /// One logical signal's identity, reused after an ambiguous response
    /// (ADR 0071).
    pub id: Option<String>,
}

/// The wait that accepted a signal: the index-th WaitFor of its name; early:
/// this send made the wait before the workflow reached it.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SignalReceipt {
    pub run_id: String,
    pub index: usize,
    pub early: bool,
}

/// What an action's handler gets: cancelled when the step is (its workflow
/// cancelled, the process closing).
#[derive(Clone)]
pub struct TaskContext {
    pub run_id: String,
    pub step_id: String,
    pub idempotency_key: String,
    pub attempt: i32,
    token: CancelToken,
}

impl TaskContext {
    /// Returns once the step is cancelled.
    pub async fn cancelled(&self) {
        self.token.cancelled().await
    }

    pub fn is_cancelled(&self) -> bool {
        self.token.is_cancelled()
    }
}

pub(crate) enum HandlerErr {
    Step(StepError),
    Output(String),
}

type Handler = Arc<
    dyn Fn(TaskContext, String) -> BoxFuture<'static, Result<String, HandlerErr>> + Send + Sync,
>;
pub(crate) type WorkflowFn =
    Arc<dyn Fn(Context, String) -> BoxFuture<'static, Result<String, Error>> + Send + Sync>;
pub(crate) type CancelledFn = Arc<dyn Fn() -> bool + Send + Sync>;

pub(crate) struct ActionDef {
    spec: Value,
    effect: Effect,
    handler: Handler,
}

#[derive(Default)]
struct WorkflowDef {
    versions: HashMap<String, WorkflowFn>,
    current: String,
    currents: usize,
}

struct DriveEntry {
    id: String,
    token: CancelToken,
    cancel_req: Option<Arc<CancelRequest>>,
}

#[derive(Default)]
struct CancelRequest {
    done: CancelToken,
    ok: AtomicBool,
}

/// What Kairo keeps in this process, under one lock (Kairo.mu).
#[derive(Default)]
pub(crate) struct KState {
    actions: HashMap<String, Arc<ActionDef>>,
    workflows: HashMap<String, WorkflowDef>,
    planned: HashSet<String>,
    driving: HashMap<u64, DriveEntry>,
    next_drive: u64,
    /// How many drives of each run are here, by (id, generation) (ADR 0097).
    driving_ids: HashMap<String, usize>,
    cancel_reqs: HashMap<String, Arc<CancelRequest>>,
    tree_cancels: HashMap<String, usize>,
    redriving: HashSet<String>,
    again: HashSet<String>,
    /// Wait mode: workflows driven in the background here, by (id,
    /// generation).
    owned: HashSet<String>,
    /// Roots wake_root is reading, by id.
    waking: HashSet<String>,
}

/// The runtime and what declares and drives workflows on it: one value,
/// shared by the tasks that run its work.
pub(crate) struct Inner {
    core: CoreThread,
    pub(crate) store: RetryStore,
    pub(crate) now_fn: NowFn,
    pub(crate) owner: String,
    pub(crate) lease_ms: i64,
    pub(crate) keep_ms: i64,
    pub(crate) random: RandomSource,
    pub(crate) logger: Option<LoggerFn>,
    pub(crate) manual_timers: bool,
    rt: Mutex<RtState>,
    pub(crate) busy: Busy,
    /// The runtime's work in progress (the models' replays wait on it).
    pub(crate) active: Active,
    pub(crate) last_sweep: AtomicI64,
    /// Suspend mode, started: a call that settles drives its workflow on.
    pub(crate) settle_hook: AtomicBool,
    pub(crate) closed_tok: CancelToken,
    pub(crate) mode: Mode,
    wake_fn: Option<WakeFn>,
    closing: AtomicBool,
    k: Mutex<KState>,
    redrives: Busy,
    /// The process's background work (bgCtx), and what waits for it
    /// (bgWG).
    pub(crate) bg: CancelToken,
    bg_tasks: Busy,
    sweep_stop: CancelToken,
    tick_slot: tokio::sync::Mutex<()>,
    /// Where work goes on that a future the application dropped leaves,
    /// wherever it is dropped.
    tokio: tokio::runtime::Handle,
}

fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(|e| e.into_inner())
}

/// A JSON object of `pairs` (each value JSON), keys sorted as Go writes a
/// map.
pub(crate) fn json_obj(mut pairs: Vec<(&str, String)>) -> String {
    pairs.sort_by(|a, b| a.0.cmp(b.0));
    let mut s = String::from("{");
    for (i, (k, v)) in pairs.iter().enumerate() {
        if i > 0 {
            s.push(',');
        }
        s.push_str(&serde_json::to_string(k).expect("a string"));
        s.push(':');
        s.push_str(v);
    }
    s.push('}');
    s
}

/// A workflow run's input, its start record: the workflow, its version
/// (when it has one), the input it was given, and the call-id rule it
/// starts with (ADR 0101), whatever makes it.
fn workflow_input(name: &str, version: &str, input: &str, external_parent: bool) -> String {
    let mut pairs = vec![
        ("workflow", serde_json::to_string(name).expect("a string")),
        ("input", input.to_string()),
        (callrule::KEY, callrule::VERSION.to_string()),
    ];
    if !version.is_empty() {
        pairs.push(("version", serde_json::to_string(version).expect("a string")));
    }
    if external_parent {
        pairs.push(("external_parent", "true".into()));
    }
    json_obj(pairs)
}

/// A workflow run's input, its start record, read: its workflow, version and
/// input (JSON). Every start record holds its input, null when there is
/// none: one without is not read (ADR 0102, decision 4). A version missing
/// is none.
pub(crate) fn workflow_of(input: Option<&str>) -> Option<(String, String, String)> {
    #[derive(Deserialize)]
    struct W {
        #[serde(default)]
        workflow: String,
        #[serde(default)]
        version: String,
        input: Box<RawValue>, // null kept as "null"; missing: not read
    }
    let w: W = serde_json::from_str(input?).ok()?;
    if w.workflow.is_empty() {
        return None;
    }
    Some((w.workflow, w.version, w.input.get().to_string()))
}

/// Whether this workflow was started from outside another workflow with a
/// parent (ADR 0065).
pub(crate) fn externally_attached(input: Option<&str>) -> bool {
    #[derive(Deserialize)]
    struct W {
        #[serde(default)]
        external_parent: bool,
    }
    input
        .and_then(|i| serde_json::from_str::<W>(i).ok())
        .is_some_and(|w| w.external_parent)
}

/// A workflow run whose version this process does not have (another
/// process's to drive).
fn not_here(name: &str, version: &str) -> Error {
    Error::unknown_plan(format!("workflow {name} version {version:?}"))
}

/// A wait for signal `name`, with a timeout (ms; 0: none).
pub(crate) fn wait_root(name: &str, timeout_ms: i64) -> Value {
    let mut root = json!({"kind": "wait", "id": "w", "signal": name});
    if timeout_ms > 0 {
        root["timeout"] = Value::String(format!("{timeout_ms}ms"));
    }
    root
}

/// A JSON value, decoded; null decodes as T reads null.
pub(crate) fn decode<T: DeserializeOwned>(raw: Option<&str>) -> Result<T, Error> {
    let s = match raw {
        Some(s) if !s.is_empty() => s,
        _ => "null",
    };
    Ok(serde_json::from_str(s)?)
}

/// The result of a finished workflow run.
pub(crate) fn done(id: &str, ri: &RunInfo) -> Result<String, Error> {
    if ri.status == "cancelled" {
        return Err(Error::Cancelled(format!("workflow {id}")));
    }
    #[derive(Deserialize)]
    struct Payload {
        #[serde(default)]
        ok: bool,
        #[serde(default)]
        value: Option<Box<RawValue>>,
        #[serde(default)]
        error: String,
    }
    #[derive(Deserialize)]
    struct Out {
        #[serde(default)]
        payload: Option<Payload>,
    }
    let out: Option<Out> = ri
        .output
        .as_deref()
        .and_then(|o| serde_json::from_str(o).ok());
    let Some(p) = out.and_then(|o| o.payload) else {
        return Err(Error::Workflow(WorkflowError {
            id: id.to_string(),
            message: format!("{}: {}", ri.status, ri.error),
            err: None,
        }));
    };
    if !p.ok {
        return Err(Error::Workflow(WorkflowError {
            id: id.to_string(),
            message: p.error,
            err: None,
        }));
    }
    Ok(p.value
        .map_or_else(|| "null".to_string(), |v| v.get().to_string()))
}

/// err, unless it says that the run a request made or was checked with (the
/// run `run` went on with) is no longer the run of its id: it finished, and
/// its tree was removed. Its result is then lost: no other run's is returned
/// for it (ADR 0099).
pub(crate) fn lost_run(id: &str, err: Error) -> Error {
    if err.is_stale_run() {
        return Error::ResultLost(ResultLostError {
            workflow: id.to_string(),
            call: None,
            reason: "the run finished and was removed (another run of its id may be there now)"
                .into(),
        });
    }
    err
}

/// What a finished call returns.
pub(crate) fn call_result(run_id: &str, plan: &str, r: &RunInfo) -> Result<Option<String>, Error> {
    if r.status != "completed" {
        return Err(Error::Call(crate::error::CallError {
            run_id: run_id.to_string(),
            action: called_action(plan),
            status: r.status.clone(),
            message: r.error.clone(),
        }));
    }
    Ok(r.output.clone())
}

/// The action a call's plan calls ("" for a wait).
pub(crate) fn called_action(plan: &str) -> String {
    plan.strip_prefix(PLAN_CALL).unwrap_or("").to_string()
}

/// Keys what this process keeps of a drive of the run of id of generation
/// gen (ADR 0097): a run of the id made again is another.
fn drive_key(id: &str, gen: &str) -> String {
    format!("{id}\x00{gen}")
}

/// The "_kairo_signal" a wait's outcome keeps (ADR 0071).
fn signal_meta(id: &str, early: bool, only_if_waiting: bool) -> String {
    format!(
        "{{\"id\":{},\"early\":{early},\"only_if_waiting\":{only_if_waiting}}}",
        serde_json::to_string(id).expect("a string")
    )
}

fn keep_finished(opt: Option<Duration>, env: Option<String>) -> Result<i64, Error> {
    let keep = match (opt, env.as_deref()) {
        (Some(d), _) => d,
        (None, None | Some("")) => Duration::from_secs(24 * 3600),
        (None, Some("forever")) => FOREVER,
        (None, Some(e)) => {
            let bad = || {
                Error::Other(format!(
                    "KAIRO_KEEP_FINISHED={e}: a duration such as 30m, 24h, 7d, or forever"
                ))
            };
            let split = e.find(|c: char| c.is_ascii_alphabetic()).ok_or_else(bad)?;
            let (n, unit) = e.split_at(split);
            let ms = match unit {
                "ms" => 1.0,
                "s" => 1e3,
                "m" => 60e3,
                "h" => 3600e3,
                "d" => 86400e3,
                _ => return Err(bad()),
            };
            if n.is_empty() || !n.chars().all(|c| c.is_ascii_digit() || c == '.') {
                return Err(bad());
            }
            let n: f64 = n.parse().map_err(|_| bad())?;
            Duration::from_millis((n * ms) as u64)
        }
    };
    if keep == FOREVER {
        return Ok(-1);
    }
    Ok(keep.as_millis() as i64)
}

/// Unmarks, when dropped, what a drive marked.
struct Unmark<F: FnMut()>(F);
impl<F: FnMut()> Drop for Unmark<F> {
    fn drop(&mut self) {
        (self.0)()
    }
}

/// Counts a drive of a run here while it is: a request to drive the run on
/// meanwhile is kept for its end (ADR 0107).
struct HeldDrive {
    k: Arc<Inner>,
    id: String,
    key: String,
    root: Option<Arc<RootDrive>>,
}

impl Drop for HeldDrive {
    fn drop(&mut self) {
        let asked = {
            let mut k = self.k.k();
            let missed = |r: &Arc<RootDrive>| r.missed.load(Ordering::SeqCst);
            if self.root.as_ref().is_some_and(missed) {
                // What settled asked for no redrive, and was not read.
                k.again.insert(self.id.clone());
            }
            match k.driving_ids.get_mut(&self.key) {
                Some(n) if *n > 1 => {
                    *n -= 1;
                    false
                }
                _ => {
                    k.driving_ids.remove(&self.key);
                    // Of a redrive that goes on by itself, or asked during
                    // this drive.
                    k.again.contains(&self.id) && !k.redriving.contains(&self.id)
                }
            }
        };
        if asked {
            self.k.redrive(self.id.clone());
        }
    }
}

/// Declares actions and workflows and drives them.
#[derive(Clone)]
pub struct Kairo {
    pub(crate) inner: Arc<Inner>,
}

impl Kairo {
    /// Opens the runtime on opts.store. Declare actions and workflows, then
    /// start.
    pub async fn open(opts: Options) -> Result<Kairo, Error> {
        let lease = if opts.lease.is_zero() {
            Duration::from_secs(30)
        } else {
            opts.lease
        };
        let keep_ms = keep_finished(
            opts.keep_finished,
            std::env::var("KAIRO_KEEP_FINISHED").ok(),
        )?;
        let random = RandomSource::new(opts.random.clone());
        let named = opts.owner.is_some();
        let owner = match opts.owner.clone() {
            Some(o) => o,
            None => random.id()?,
        };
        let src = match &opts.wasm {
            Some(Wasm::Path(p)) => Source::Path(p.clone()),
            Some(Wasm::Bytes(b)) => Source::Bytes(b.clone()),
            None => match std::env::var("KAIRO_WASM") {
                Ok(p) if !p.is_empty() => Source::Path(p.into()),
                _ => {
                    return Err(Error::Other(
                        "kairo: no kairo.wasm: set Options::wasm or KAIRO_WASM".into(),
                    ))
                }
            },
        };
        let core = CoreThread::start(src)?;
        let now_fn: NowFn = opts.now.clone().unwrap_or_else(|| {
            Arc::new(|| {
                SystemTime::now()
                    .duration_since(UNIX_EPOCH)
                    .map_or(0, |d| d.as_millis() as i64)
            })
        });
        let inner = Arc::new(Inner {
            core,
            store: RetryStore(opts.store.clone()),
            now_fn,
            owner,
            lease_ms: lease.as_millis() as i64,
            keep_ms,
            random,
            logger: opts.logger.clone(),
            manual_timers: opts.manual_timers,
            rt: Mutex::new(RtState::default()),
            busy: Busy::default(),
            active: Active::default(),
            last_sweep: AtomicI64::new(0),
            settle_hook: AtomicBool::new(false),
            closed_tok: CancelToken::new(),
            mode: opts.mode,
            wake_fn: opts.wake.clone(),
            closing: AtomicBool::new(false),
            k: Mutex::new(KState::default()),
            redrives: Busy::default(),
            bg: CancelToken::new(),
            bg_tasks: Busy::default(),
            sweep_stop: CancelToken::new(),
            tick_slot: tokio::sync::Mutex::new(()),
            tokio: tokio::runtime::Handle::current(),
        });
        inner.store.init().await?;
        if named {
            // A process of the same name that stopped: its steps are not
            // running.
            inner.store.expire_leases(&inner.owner, inner.now()).await?;
        }
        Ok(Kairo { inner })
    }

    /// Declares an action; its handler runs the steps of it here.
    pub fn action<I, O, F, Fut>(&self, name: &str, effect: Effect, handler: F, opts: ActionOptions)
    where
        I: DeserializeOwned + Send + 'static,
        O: Serialize + Send + 'static,
        F: Fn(TaskContext, I) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<O, StepError>> + Send + 'static,
    {
        assert!(
            !name.starts_with("kairo."),
            "kairo: action {name}: names beginning with \"kairo.\" are kairo's"
        );
        let mut spec = json!({"action": name, "effect": effect.as_str(), "destination_from": "$kairo_destination"});
        if let Some(n) = opts.max_attempts {
            spec["max_attempts"] = json!(n);
        }
        if let Some(d) = opts.backoff {
            spec["backoff"] = json!(format!("{}ms", d.as_millis()));
        }
        if let Some(d) = opts.timeout {
            spec["timeout"] = json!(format!("{}ms", d.as_millis()));
        }
        if opts.idempotent_retry {
            spec["idempotent_retry"] = json!(true);
        }
        let handler = Arc::new(handler);
        let action = name.to_string();
        let h: Handler = Arc::new(move |tc: TaskContext, input: String| {
            let handler = handler.clone();
            let action = action.clone();
            Box::pin(async move {
                let i: I = serde_json::from_str(&input).map_err(|e| {
                    HandlerErr::Step(StepError::new(format!("action {action}: its input: {e}")))
                })?;
                let o = handler(tc, i).await.map_err(HandlerErr::Step)?;
                serde_json::to_string(&o)
                    .map_err(|e| HandlerErr::Output(format!("action {action}: its output: {e}")))
            })
        });
        lock(&self.inner.k).actions.insert(
            name.to_string(),
            Arc::new(ActionDef {
                spec,
                effect,
                handler: h,
            }),
        );
    }

    /// Declares a workflow, or one of its versions.
    pub fn workflow<I, O, F, Fut>(&self, name: &str, f: F, opts: WorkflowOptions)
    where
        I: DeserializeOwned + Send + 'static,
        O: Serialize + Send + 'static,
        F: Fn(Context, I) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<O, Error>> + Send + 'static,
    {
        let f = Arc::new(f);
        let wname = name.to_string();
        let wf: WorkflowFn = Arc::new(move |ctx: Context, input: String| {
            let f = f.clone();
            let wname = wname.clone();
            Box::pin(async move {
                let i: I = serde_json::from_str(&input)
                    .map_err(|e| Error::Other(format!("workflow {wname}: its input: {e}")))?;
                let o = f(ctx, i).await?;
                Ok(serde_json::to_string(&o)?)
            })
        });
        let mut k = lock(&self.inner.k);
        let d = k.workflows.entry(name.to_string()).or_default();
        if !opts.draining {
            d.current = opts.version.clone();
            d.currents += 1;
        }
        d.versions.insert(opts.version, wf);
    }

    /// Registers the actions and their plans, and starts running the
    /// actions' steps.
    pub async fn start(&self) -> Result<(), Error> {
        let inner = &self.inner;
        let mut specs: Vec<Value> = Vec::new();
        {
            let k = lock(&inner.k);
            for (name, d) in &k.workflows {
                if d.currents != 1 {
                    return Err(Error::Other(format!(
                        "kairo: workflow {name}: {} current versions (one, the others draining)",
                        d.currents
                    )));
                }
            }
            let mut names: Vec<&String> = k.actions.keys().collect();
            names.sort();
            for n in names {
                specs.push(k.actions[n].spec.clone());
            }
        }
        for b in [BUILTIN_NOW, BUILTIN_RAND, BUILTIN_SLEEP] {
            specs.push(json!({"action": b, "effect": "unprotected"}));
        }
        inner.core().register(&Value::Array(specs.clone()))?;
        lock(&inner.rt).started = true;
        for s in &specs {
            let a = s["action"].as_str().unwrap_or_default();
            let root = json!({"kind": "step", "id": "call", "action": a,
                "input": {"in": "$input.in", "$kairo_destination": "$input.destination"}});
            inner.k_plan(&format!("{PLAN_CALL}{a}"), root, None)?;
        }
        inner.plan_workflow()?;
        if inner.mode == Mode::Suspend {
            inner.settle_hook.store(true, Ordering::SeqCst);
            return Ok(());
        }
        // Wait mode: a resident process takes up, once a lease period, what
        // processes that stopped left (ADR 0059). One task for the process,
        // not one for each run.
        inner.bg_tasks.add();
        let me = inner.clone();
        inner.active.spawn(async move {
            let _g = BusyGuard(&me.bg_tasks);
            let every = Duration::from_millis(me.lease_ms.max(1) as u64);
            let mut t = tokio::time::interval_at(tokio::time::Instant::now() + every, every);
            loop {
                if let Err(e) = me.sweep().await {
                    if !me.bg.is_cancelled() {
                        me.warn(format!("kairo: sweeping err={e}"));
                    }
                }
                me.recheck().await;
                tokio::select! {
                    _ = me.sweep_stop.cancelled() => return,
                    _ = t.tick() => {}
                }
            }
        });
        Ok(())
    }

    /// Runs workflow `name`, or resumes it, and returns its result: calls
    /// that finished return their recorded results. In wait mode the
    /// workflow is driven in the background (by this process, or by
    /// whichever process holds it); dropping the returned future stops
    /// waiting, and the workflow goes on. In suspend mode it is driven here
    /// until it waits: Suspended.
    pub async fn run<O, I>(&self, name: &str, input: &I, opts: RunOptions) -> Result<O, Error>
    where
        O: DeserializeOwned,
        I: Serialize + ?Sized,
    {
        let inner = &self.inner;
        let s = inner.start_run(name, input, &opts).await?;
        let res = if inner.mode == Mode::Suspend {
            let mut r = inner
                .drive(
                    &CancelToken::new(),
                    &s.id,
                    s.gen,
                    name,
                    &s.raw,
                    &s.parent,
                    s.token,
                )
                .await;
            if let Err(e) = &r {
                if e.is_driven_elsewhere() {
                    r = Err(Error::Suspended(String::new()));
                }
            }
            let w = inner.wake_up().await;
            match (r, w) {
                (Ok(_), Err(w)) => Err(w),
                (r, _) => r,
            }
        } else {
            let gen = s.gen.clone();
            inner.drive_background(
                s.id.clone(),
                s.gen,
                name.to_string(),
                s.raw,
                s.parent,
                s.token,
            );
            inner.run_result(&s.id, &gen).await
        }
        .map_err(|e| lost_run(&s.id, e))?;
        decode(Some(&res))
    }

    /// Starts workflow `name` and returns its id once the start is recorded,
    /// without waiting for it (ADR 0059). In wait mode it is driven in the
    /// background; in suspend mode it is driven here until it waits.
    pub async fn submit<I: Serialize + ?Sized>(
        &self,
        name: &str,
        input: &I,
        opts: RunOptions,
    ) -> Result<String, Error> {
        let inner = &self.inner;
        let s = inner.start_run(name, input, &opts).await?;
        if inner.mode == Mode::Wait {
            inner.drive_background(
                s.id.clone(),
                s.gen,
                name.to_string(),
                s.raw,
                s.parent,
                s.token,
            );
            return Ok(s.id);
        }
        // Its outcome (suspended, failed, ...) is recorded: await_ reads it.
        let _ = inner
            .drive(
                &CancelToken::new(),
                &s.id,
                s.gen,
                name,
                &s.raw,
                &s.parent,
                s.token,
            )
            .await;
        inner.wake_up().await?;
        Ok(s.id)
    }

    /// Workflow id's result once it has finished. In wait mode it waits; in
    /// suspend mode it does not: Suspended while it has not finished.
    pub async fn await_<O: DeserializeOwned>(&self, id: &str) -> Result<O, Error> {
        let res = self.inner.await_raw(id).await?;
        decode(Some(&res))
    }

    /// Sends a signal to the first wait for it in workflow id that has not
    /// received one. A wait the workflow has not reached yet receives it
    /// when it does (ADR 0059).
    pub async fn signal<P: Serialize + ?Sized>(
        &self,
        id: &str,
        name: &str,
        payload: &P,
    ) -> Result<(), Error> {
        self.send_signal(id, name, payload, SignalOptions::default())
            .await
            .map(|_| ())
    }

    /// Sends to the first wait for `name` and reports which one accepted it
    /// (ADR 0064, 0071).
    pub async fn send_signal<P: Serialize + ?Sized>(
        &self,
        id: &str,
        name: &str,
        payload: &P,
        opts: SignalOptions,
    ) -> Result<SignalReceipt, Error> {
        let data = serde_json::to_string(payload)?;
        self.inner.send_signal(id, name, data, opts).await
    }

    /// Cancels workflow id: the calls it waits for are cancelled with it. It
    /// returns once the durable outcome is known. A workflow already
    /// cancelled is a success; one already completed or failed RunSettled
    /// (ADR 0061).
    pub async fn cancel(&self, id: &str) -> Result<(), Error> {
        let inner = &self.inner;
        // Stop this process's replay first, so a child cancellation cannot
        // make the function record a failure before the durable parent
        // cancellation.
        let (req, created) = {
            let mut k = lock(&inner.k);
            let (req, created) = match k.cancel_reqs.get(id) {
                Some(r) => (r.clone(), false),
                None => {
                    let r = Arc::new(CancelRequest::default());
                    k.cancel_reqs.insert(id.to_string(), r.clone());
                    (r, true)
                }
            };
            if let Some(d) = k.driving.values_mut().find(|d| d.id == id) {
                d.cancel_req = Some(req.clone());
                d.token.cancel();
            }
            (req, created)
        };
        let _done = created.then(|| {
            let inner = inner.clone();
            let req = req.clone();
            let id = id.to_string();
            Unmark(move || {
                req.done.cancel();
                let mut k = lock(&inner.k);
                if k.cancel_reqs.get(&id).is_some_and(|r| Arc::ptr_eq(r, &req)) {
                    k.cancel_reqs.remove(&id);
                }
            })
        });
        let never = CancelToken::new();
        inner.cancel_tree(&never, id, "").await?;
        let ri = inner.wait(id, &never).await?;
        req.ok.store(true, Ordering::SeqCst);
        if ri.status == "cancelled" {
            return Ok(());
        }
        Err(Error::RunSettled(format!("workflow {id} is {}", ri.status)))
    }

    /// Describes run id (a workflow or a call).
    pub async fn get(&self, id: &str) -> Result<RunInfo, Error> {
        self.inner.get_info(id).await
    }

    /// The runs made by run id: a workflow's calls and child workflows.
    pub async fn children(&self, id: &str) -> Result<Vec<RunInfo>, Error> {
        self.inner.children_info(id).await
    }

    /// Takes up due timers and steps whose process stopped, drives on the
    /// workflows whose calls settle, and returns once that is done, with
    /// when something is next to do (unix ms; None: nothing).
    pub async fn tick(&self) -> Result<Option<i64>, Error> {
        let inner = &self.inner;
        let _slot = inner.tick_slot.lock().await;
        inner.sweep().await?;
        inner.settle().await;
        let Some(at) = inner.next_wake().await? else {
            return Ok(None);
        };
        if inner.mode == Mode::Suspend {
            if let Some(w) = &inner.wake_fn {
                w(at)?;
            }
        }
        Ok(Some(at))
    }

    /// Stops serving actions and driving workflows, as a process that stops
    /// does: the workflows it drove stay unfinished, to be resumed; the
    /// drive leases it held are left expired.
    pub async fn close(&self) -> Result<(), Error> {
        let inner = &self.inner;
        inner.closing.store(true, Ordering::SeqCst);
        inner.settle_hook.store(false, Ordering::SeqCst);
        inner.sweep_stop.cancel();
        inner.bg.cancel();
        for d in lock(&inner.k).driving.values() {
            d.token.cancel();
        }
        inner.bg_tasks.idle().await;
        inner.close_runtime().await
    }

    /// The runtime's internals, for the SDK's tests and the models' replay
    /// (not for applications).
    #[doc(hidden)]
    pub fn hooks(&self) -> crate::testing::Hooks {
        crate::testing::Hooks(self.inner.clone())
    }
}

/// What start_run made or found.
pub(crate) struct Started {
    id: String,
    token: i32,
    raw: String,
    parent: String,
    gen: String,
}

impl Inner {
    pub(crate) fn core(&self) -> &CoreThread {
        &self.core
    }

    pub(crate) fn rt(&self) -> MutexGuard<'_, RtState> {
        lock(&self.rt)
    }

    fn k(&self) -> MutexGuard<'_, KState> {
        lock(&self.k)
    }

    fn closing(&self) -> bool {
        self.closing.load(Ordering::SeqCst)
    }

    /// Workflow name's function at version (None: not here).
    pub(crate) fn fn_for_replay(&self, name: &str, version: &str) -> Option<WorkflowFn> {
        self.fn_for(name, version)
    }

    fn fn_for(&self, name: &str, version: &str) -> Option<WorkflowFn> {
        self.k()
            .workflows
            .get(name)
            .and_then(|d| d.versions.get(version).cloned())
    }

    /// The version new runs of workflow name start with.
    fn current_version(&self, name: &str) -> Option<String> {
        let k = self.k();
        let d = k.workflows.get(name)?;
        (d.currents > 0).then(|| d.current.clone())
    }

    /// Registers a plan that this process has not used yet but another one
    /// made a run of: a wait, with its timeout (ADR 0059).
    pub(crate) fn missing_plan(&self, name: &str) -> bool {
        let Some(rest) = name.strip_prefix(PLAN_WAIT) else {
            return false;
        };
        let (mut signal, mut ms) = (rest, 0i64);
        if let Some(i) = rest.rfind('@') {
            if let Ok(n) = rest[i + 1..].parse::<i64>() {
                if n > 0 {
                    signal = &rest[..i];
                    ms = n;
                }
            }
        }
        self.k_plan(name, wait_root(signal, ms), None).is_ok()
    }

    pub(crate) fn plan_workflow(&self) -> Result<(), Error> {
        self.k_plan(
            PLAN_WORKFLOW,
            json!({"kind": "wait", "id": "done", "signal": "done"}),
            Some(json!({"started_at": {"type": "integer", "value": 0}})),
        )
    }

    pub(crate) fn k_plan(&self, name: &str, root: Value, vars: Option<Value>) -> Result<(), Error> {
        if self.k().planned.contains(name) {
            return Ok(());
        }
        let mut def = json!({"name": name, "root": root});
        if let Some(v) = vars {
            def["vars"] = v;
        }
        self.register_plan(&def)?;
        self.k().planned.insert(name.to_string());
        Ok(())
    }

    /// Runs a dispatched step: a builtin, or a declared action.
    pub(crate) async fn serve(&self, token: &CancelToken, t: &Task) -> StepResult {
        #[derive(Deserialize)]
        struct In {
            #[serde(default)]
            r#in: Option<Box<RawValue>>,
        }
        let input = t
            .input
            .as_deref()
            .and_then(|i| serde_json::from_str::<In>(i).ok())
            .and_then(|i| i.r#in)
            .map_or_else(|| "null".to_string(), |r| r.get().to_string());
        let now = self.now();
        match t.action.as_str() {
            BUILTIN_NOW => {
                return StepResult {
                    output: Some(now.to_string()),
                    ..Default::default()
                }
            }
            BUILTIN_RAND => {
                return match self.random.float() {
                    Ok(f) => StepResult {
                        output: serde_json::to_string(&f).ok(),
                        ..Default::default()
                    },
                    Err(e) => StepResult {
                        err: e.to_string(),
                        err_type: "error".into(),
                        retryable: true,
                        ..Default::default()
                    },
                }
            }
            BUILTIN_SLEEP => {
                // Waits in kairo, not here (ADR 0045).
                #[derive(Deserialize)]
                struct S {
                    #[serde(default)]
                    ms: f64,
                }
                let ms = serde_json::from_str::<S>(&input).map_or(0.0, |s| s.ms);
                return StepResult {
                    wait_until: Some(now + ms.round() as i64),
                    ..Default::default()
                };
            }
            _ => {}
        }
        let Some(a) = self.k().actions.get(&t.action).cloned() else {
            return StepResult {
                err: format!("no action {} here", t.action),
                ..Default::default()
            };
        };
        let tc = TaskContext {
            run_id: t.run_id.clone(),
            step_id: t.step_id.clone(),
            idempotency_key: t.idem_key.clone(),
            attempt: t.attempt,
            token: token.clone(),
        };
        match (a.handler)(tc, input).await {
            Ok(out) => StepResult {
                output: Some(out),
                ..Default::default()
            },
            Err(HandlerErr::Step(se)) => StepResult {
                err: se.message,
                retryable: se.retryable,
                unknown: se.unknown,
                err_type: "error".into(),
                ..Default::default()
            },
            Err(HandlerErr::Output(m)) => StepResult {
                err: m,
                ..Default::default()
            },
        }
    }

    /// Whether `action` is not unprotected, or not declared here (ADR 0084).
    pub(crate) fn action_has_effect(&self, action: &str) -> bool {
        if matches!(action, BUILTIN_NOW | BUILTIN_RAND | BUILTIN_SLEEP) {
            return false;
        }
        self.k()
            .actions
            .get(action)
            .is_none_or(|a| a.effect != Effect::Unprotected)
    }

    /// Whether recorded run r is a call with an effect: a child workflow,
    /// or a call of an action that is not unprotected (or not declared
    /// here). Waits and sleeps are not (ADR 0084, decision 4).
    pub(crate) fn has_effect(&self, r: &RunInfo) -> bool {
        if r.plan == PLAN_WORKFLOW {
            return !externally_attached(r.input.as_deref());
        }
        match r.plan.strip_prefix(PLAN_CALL) {
            Some(action) => self.action_has_effect(action),
            None => false,
        }
    }

    pub(crate) async fn children_info(&self, id: &str) -> Result<Vec<RunInfo>, Error> {
        Ok(self.store.children(id).await?.iter().map(info).collect())
    }

    /// The generation of the run of id now ("": none), given one first if it
    /// was made before generations (ADR 0097).
    async fn current_gen(&self, id: &str) -> Result<String, Error> {
        match self.store.get(id).await? {
            None => Ok(String::new()),
            Some(r) if !r.generation.is_empty() => Ok(r.generation),
            Some(_) => self.ensure_generation(id).await,
        }
    }

    /// Makes workflow name's run (or finds it). A new one is leased to this
    /// process to drive in the same transaction: token (0: it existed). One
    /// found is checked with this request first, in the transaction that
    /// finds it (ADR 0099): refused, nothing of it changes. A run is driven
    /// with its own input, not raw (run_as reads it from its row).
    async fn start_run<I: Serialize + ?Sized>(
        self: &Arc<Self>,
        name: &str,
        input: &I,
        o: &RunOptions,
    ) -> Result<Started, Error> {
        let generated = o.id.is_none();
        let version = self
            .current_version(name)
            .ok_or_else(|| Error::Other(format!("kairo: no workflow {name}")))?;
        let raw = crate::json::to_text(input)?;
        // The request a run of the id was started for is checked with this
        // one (ADR 0099): with the JSON text the run's input keeps, not the
        // call ids' rounded form. An input with no canonical form is not
        // submitted.
        let q = Arc::new(new_request(REQUEST_WORKFLOW, name, None, &raw)?);
        let meta = o.meta.as_ref().map(serde_json::to_string).transpose()?;
        self.plan_workflow()?;
        let o_parent = o.parent.clone().unwrap_or_default();
        let workflow_in = workflow_input(name, &version, &raw, !o_parent.is_empty());
        let mut parent_gen = String::new();
        let mut need_parent_gen = false;
        if !o_parent.is_empty() {
            // Made under the parent run of now (ADR 0097): its generation
            // also goes on the drive lease the parent gets when this one
            // settles. Read only: a parent made before generations is given
            // one only if a run is to be made under it, not for a request a
            // run there now refuses (ADR 0099).
            if let Some(row) = self.store.get(&o_parent).await? {
                need_parent_gen = row.generation.is_empty();
                parent_gen = row.generation;
            }
        }
        let attempts = if generated { GENERATED_ID_ATTEMPTS } else { 1 };
        let mut id = o.id.clone().unwrap_or_default();
        for _ in 0..attempts {
            if generated {
                id = self.random.id()?;
            }
            let mut token = self.random.token()?;
            // A generated id found taken is another's: tried again, not
            // checked.
            let mut spec = RunSpec {
                vars: Some(format!("{{\"started_at\":{}}}", self.now())),
                parent: o_parent.clone(),
                guard_parent: !o_parent.is_empty(),
                parent_gen: parent_gen.clone(),
                workflow: name.to_string(),
                meta: meta.clone(),
                drive: token,
                request: Some(q.clone()),
                check: !generated,
                need_parent_gen,
                submitted: true,
                ..Default::default()
            };
            let mut res = self
                .run(PLAN_WORKFLOW, workflow_in.clone(), &id, spec.clone())
                .await;
            if matches!(&res, Err(e) if e.is_parent_gen_needed()) {
                // No run of the id: the parent is given its generation, and
                // the run made under it.
                res = match self.ensure_generation(&o_parent).await {
                    Ok(g) => {
                        spec.parent_gen = g;
                        spec.need_parent_gen = false;
                        self.run(PLAN_WORKFLOW, workflow_in.clone(), &id, spec)
                            .await
                    }
                    Err(e) => Err(e),
                };
            }
            let (existing, gen) = match res {
                Err(e) if e.is_stale_run() && !o_parent.is_empty() => {
                    // The parent's id was used again meanwhile.
                    return Err(Error::ParentUnavailable(format!(
                        "{o_parent}: it was started again"
                    )));
                }
                r => r?,
            };
            if generated && existing {
                continue;
            }
            let mut parent = o_parent.clone();
            if existing {
                token = 0;
                let ri = self
                    .get_gen(&id, &gen)
                    .await
                    .map_err(|e| lost_run(&id, e))?;
                if !ri.finished() {
                    // Not driven here, by the rule it started with (ADR
                    // 0101): told now, not left to a drive that cannot be.
                    // Nothing of it was written.
                    callrule::check(&id, ri.input.as_deref())?;
                }
                parent = ri.parent.clone();
                if !o_parent.is_empty() && o_parent != parent {
                    return Err(Error::ParentUnavailable(format!(
                        "{o_parent}: run {id} already belongs to parent {parent:?}"
                    )));
                }
                if !parent.is_empty() && !ri.finished() {
                    let p = match self.get_info(&parent).await {
                        Err(e) if e.is_unknown_run() => {
                            return Err(Error::ParentUnavailable(format!(
                                "{parent}: it does not exist"
                            )))
                        }
                        r => r?,
                    };
                    if p.plan != PLAN_WORKFLOW || p.workflow.is_empty() {
                        return Err(Error::ParentUnavailable(format!(
                            "{parent}: it is not a workflow"
                        )));
                    }
                    if p.finished() {
                        return Err(Error::ParentUnavailable(format!(
                            "{parent}: it has finished"
                        )));
                    }
                }
            }
            return Ok(Started {
                id,
                token,
                raw,
                parent,
                gen,
            });
        }
        Err(Error::Other(format!(
            "kairo: generating id: {GENERATED_ID_ATTEMPTS} consecutive collisions"
        )))
    }

    /// What run does up to its result, in wait mode (tests): start_run, and
    /// the drive in the background. The generation of the run made or
    /// joined.
    pub(crate) async fn start_and_drive<I: Serialize + ?Sized>(
        self: &Arc<Self>,
        name: &str,
        input: &I,
        id: &str,
    ) -> Result<String, Error> {
        let o = RunOptions {
            id: Some(id.to_string()),
            ..Default::default()
        };
        let s = self.start_run(name, input, &o).await?;
        let gen = s.gen.clone();
        if self.mode == Mode::Wait {
            self.drive_background(s.id, s.gen, name.to_string(), s.raw, s.parent, s.token);
        }
        Ok(gen)
    }

    async fn await_raw(self: &Arc<Self>, id: &str) -> Result<String, Error> {
        self.await_gen(id, "").await
    }

    /// What run gives in wait mode, of the run its start made or checked the
    /// request with (gen): its result, not that of a run of the id made
    /// after it (ADR 0097, 0099).
    #[doc(hidden)]
    pub(crate) async fn run_result(self: &Arc<Self>, id: &str, gen: &str) -> Result<String, Error> {
        self.await_gen(id, gen).await.map_err(|e| lost_run(id, e))
    }

    /// await_raw of the run of id of generation gen ("": the run of id now).
    async fn await_gen(self: &Arc<Self>, id: &str, gen: &str) -> Result<String, Error> {
        if self.mode == Mode::Suspend {
            let ri = self.get_gen(id, gen).await?;
            if !ri.finished() {
                return Err(Error::Suspended(String::new()));
            }
            return done(id, &ri);
        }
        // Until it finishes, or the process closes.
        let stop = self.bg.child();
        match self.wait_done_gen(id, gen, &stop).await {
            Ok(ri) => done(id, &ri),
            Err(e) if e.is_stopped() => Err(Error::Stopped(format!("workflow {id}"))),
            Err(e) => Err(e),
        }
    }

    /// Runs workflow id's function here, holding its drive lease (ADR 0059):
    /// token is the lease set with its start, or 0 to claim it now. What it
    /// leaves: nothing when it finished (the lease ends with it), no lease
    /// when it waits (suspend mode), an expired lease when it stopped
    /// otherwise (a tick takes it up). gen is the generation of the run of
    /// id to drive ("": the run of id now; ADR 0097).
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn drive(
        self: &Arc<Self>,
        stop: &CancelToken,
        id: &str,
        gen: String,
        name: &str,
        input: &str,
        parent: &str,
        token: i32,
    ) -> Result<String, Error> {
        // The drive is of one run of id: what it changes, it changes of that
        // run only (ADR 0097). run_as checks it is the run of id now.
        let gen = if gen.is_empty() {
            self.current_gen(id).await?
        } else {
            gen
        };
        let root = Arc::new(RootDrive {
            run: id.to_string(),
            gen: gen.clone(),
            ..Default::default()
        });
        let _held = self.hold_drive(id, &gen, Some(root.clone()));
        // Started from outside: no replay of its parent drives it (ADR 0065).
        let mut external = !parent.is_empty() && self.mode == Mode::Suspend;
        let mut token = token;
        if token == 0 {
            // The run driven, not one of the id after it.
            let ri = self.get_gen(id, &gen).await?;
            if ri.finished() {
                return done(id, &ri);
            }
            if let Some((wname, version, _)) = workflow_of(ri.input.as_deref()) {
                if self.fn_for(&wname, &version).is_none() {
                    return Err(not_here(&wname, &version)); // not claimed: another process's
                }
            }
            // Not claimed, nothing written, if its call-id rule is not known
            // here (ADR 0101): every drive of a run found (a sweep's, one
            // woken by a call that settled or a signal) is claimed here; its
            // lease is left as it is, for a process that knows the rule, as
            // one of a version not here.
            callrule::check(id, ri.input.as_deref())?;
            external = external && externally_attached(ri.input.as_deref());
            token = self.random.token()?;
            let now = self.now();
            let l = LeaseRow {
                run: id.to_string(),
                act: 0,
                attempt: token,
                owner: self.owner.clone(),
                until: now + self.lease_ms,
                generation: gen.clone(),
            };
            match self.store.claim_drive(l, now).await {
                Ok(true) => {}
                Ok(false) => return Err(Error::internal(Internal::DrivenElsewhere)),
                Err(e) => {
                    if external {
                        self.retry_external(id);
                    }
                    return Err(e);
                }
            }
        }
        self.driving(true);
        let me = self.clone();
        let _undrive = Unmark(move || me.driving(false));
        let res = self
            .run_as(
                stop.clone(),
                name.to_string(),
                input.to_string(),
                id.to_string(),
                parent.to_string(),
                None,
                gen.clone(),
                String::new(),
                root.clone(),
                Default::default(),
            )
            .await;
        let res = match res {
            // What the function returned hides a call that did not wait.
            Err(e) if e.is_suspended() && !e.is_retry() => {
                Err(lock(&root.failed).take().unwrap_or(e))
            }
            r => r,
        };
        if !matches!(&res, Err(e) if e.is_suspended() && !e.is_retry()) {
            root.missed.store(false, Ordering::SeqCst); // finished, or goes on later
        }
        if let Err(err) = &res {
            if err.is_retry() {
                let retry_at = self.now() + self.lease_ms;
                // Renewals update every lease owned by this process. Hand
                // this one to nobody so unrelated work cannot keep it alive;
                // its ordinary expiry then drives the replay (ADR 0063).
                let l = LeaseRow {
                    run: id.to_string(),
                    act: 0,
                    attempt: token,
                    owner: String::new(),
                    until: retry_at,
                    generation: gen.clone(),
                };
                if let Err(e) = self.store.hand_over(l).await {
                    self.warn(format!(
                        "kairo: handing over a workflow for retry workflow={id} err={e}"
                    ));
                }
                if external && !err.stops_drive() && !err.is_diverged() && !err.is_unknown_plan() {
                    self.retry_external(id);
                }
                self.warn(format!(
                    "kairo: retrying a workflow after a transient error workflow={id} err={err} retry_at={retry_at}"
                ));
                if self.mode == Mode::Suspend {
                    if err.stops_drive() {
                        // Stopped at a call or child made for another
                        // request (ADR 0099), at a child of a call-id rule
                        // not known here (ADR 0101), or at a call whose
                        // result is lost: the caller can tell why.
                        let cause = match err {
                            Error::Retry(e) => (**e).clone(),
                            e => e.clone(),
                        };
                        return Err(Error::SuspendedBy(Box::new(cause)));
                    }
                    return Err(Error::Suspended(err.to_string()));
                }
                return res;
            }
            let missed = root.missed.load(Ordering::SeqCst);
            // The lease knows the token of the last drive that began here:
            // one still under way may miss what settled under this one.
            let another = self.k().driving_ids.get(&drive_key(id, &gen)) > Some(&1);
            let resume = missed || another || !err.is_suspended();
            self.end_drive(id, &gen, token, resume).await;
        }
        res
    }

    /// root: of the drive itself, not of one within a replay of its parent.
    fn hold_drive(
        self: &Arc<Self>,
        id: &str,
        gen: &str,
        root: Option<Arc<RootDrive>>,
    ) -> HeldDrive {
        let key = drive_key(id, gen);
        *self.k().driving_ids.entry(key.clone()).or_insert(0) += 1;
        HeldDrive {
            k: self.clone(),
            id: id.to_string(),
            key,
            root,
        }
    }

    /// The workflows driven here now (Store::renew_leases).
    pub(crate) fn drives(&self) -> Vec<String> {
        let id = |key: &String| key.rsplit_once('\0').map(|(id, _)| id.to_string());
        self.k().driving_ids.keys().filter_map(id).collect()
    }

    /// Ends this process's drive lease on workflow id (Store::end_drive).
    /// One the store did not end keeps other processes from driving the
    /// workflow on until it expires: it is ended later.
    fn end_drive<'a>(
        self: &'a Arc<Self>,
        id: &'a str,
        gen: &'a str,
        token: i32,
        resume: bool,
    ) -> BoxFuture<'a, ()> {
        Box::pin(async move {
            let l = LeaseRow {
                run: id.to_string(),
                owner: self.owner.clone(),
                attempt: token,
                generation: gen.to_string(),
                ..Default::default()
            };
            if let Err(e) = self.store.end_drive(l, self.now(), resume).await {
                self.warn(format!("kairo: ending a drive lease workflow={id} err={e}"));
                let (id, gen) = (id.to_string(), gen.to_string());
                self.later(self.lease_ms / 3, move |me| {
                    Box::pin(async move { me.end_drive(&id, &gen, token, resume).await })
                });
            }
        })
    }

    /// Drives child workflow id, started from outside, on again once the
    /// lease that a transient error left has expired: a tick only ends that
    /// (lost_drive).
    fn retry_external(self: &Arc<Self>, id: &str) {
        let id = id.to_string();
        self.later(self.lease_ms + 50, |me| {
            Box::pin(async move { me.redrive(id) })
        });
    }

    /// Does f ms from now, unless the process closes first.
    fn later(
        self: &Arc<Self>,
        ms: i64,
        f: impl FnOnce(Arc<Self>) -> BoxFuture<'static, ()> + Send + 'static,
    ) {
        {
            let _k = self.k(); // close waits for what is added before it takes this
            if self.closing() {
                return;
            }
            self.bg_tasks.add();
        }
        let _in = self.tokio.enter();
        let me = self.clone();
        self.active.spawn(async move {
            let _g = BusyGuard(&me.bg_tasks);
            let wait = Duration::from_millis(ms.max(10) as u64);
            tokio::select! {
                _ = me.bg.cancelled() => {}
                _ = tokio::time::sleep(wait) => f(me.clone()).await,
            }
        });
    }

    /// In wait mode, drives workflow id in the background, unless this
    /// process drives it already. gen: the generation of the run of id (ADR
    /// 0097): a drive here of an earlier run of the id does not keep it from
    /// being driven.
    fn drive_background(
        self: &Arc<Self>,
        id: String,
        gen: String,
        name: String,
        input: String,
        parent: String,
        token: i32,
    ) {
        let key = drive_key(&id, &gen);
        {
            let mut k = self.k();
            if k.owned.contains(&key) || self.closing() {
                return;
            }
            k.owned.insert(key.clone());
            self.bg_tasks.add();
        }
        let me = self.clone();
        self.active.spawn(async move {
            let _g = BusyGuard(&me.bg_tasks);
            let r = me
                .drive(&me.bg, &id, gen, &name, &input, &parent, token)
                .await;
            me.k().owned.remove(&key);
            me.log_drive(&id, r.err());
        });
    }

    /// Logs what stopped a background drive of workflow id, unless it is
    /// expected.
    fn log_drive(&self, id: &str, err: Option<Error>) {
        if let Some(e) = err {
            if !e.is_driven_elsewhere()
                && !e.is_unknown_plan()
                && !e.is_call_id_rule_unknown()
                && !e.is_retry()
                && !e.is_stopped()
                && !e.is_cancelled()
                && !self.bg.is_cancelled()
            {
                self.warn(format!("kairo: driving a workflow workflow={id} err={e}"));
            }
        }
    }

    /// Takes up workflow l.run, whose driver stopped (its drive lease
    /// expired, ADR 0059).
    pub(crate) async fn lost_drive(self: &Arc<Self>, l: &LeaseRow) -> Result<(), Error> {
        let ri = match self.get_info(&l.run).await {
            Err(e) if e.is_unknown_run() => {
                return self.store.end_drive(l.clone(), self.now(), false).await;
            }
            Err(e) => return Err(e),
            Ok(ri) => ri,
        };
        if ri.plan != PLAN_WORKFLOW || ri.finished() || ri.generation != l.generation {
            // Nothing left to drive; or the lease is an earlier run's of the
            // id (ADR 0097).
            return self.store.end_drive(l.clone(), self.now(), false).await;
        }
        let Some((name, version, input)) = workflow_of(ri.input.as_deref()) else {
            return Ok(());
        };
        if externally_attached(ri.input.as_deref()) && (!l.owner.is_empty() || l.attempt != 0) {
            // An external re-submission is this workflow's replay reach. A
            // drive lease expiring by itself must not invent that reach
            // (ADR 0065). One left as a drive ended, for a run that settled
            // during it, is not that: the process the run settled in would
            // have driven it on, had the drive ended before (ADR 0107).
            return self.store.end_drive(l.clone(), self.now(), false).await;
        }
        if self.fn_for(&name, &version).is_none() {
            return Err(not_here(&name, &version)); // another process's
        }
        if self.mode == Mode::Suspend {
            self.redrive(l.run.clone());
            return Ok(());
        }
        self.drive_background(
            l.run.clone(),
            l.generation.clone(),
            name,
            input,
            ri.parent,
            0,
        );
        Ok(())
    }

    /// Drives workflow id. parent_cancelled reports whether the workflow
    /// that made this one was cancelled in kairo (None for a top-level one).
    /// gen is the generation of the run of id to drive ("": the run of id
    /// now), and parent_gen that of the parent run driven, for a child
    /// workflow it reaches (ADR 0097). root is the drive it is part of.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn run_as(
        self: &Arc<Self>,
        stop: CancelToken,
        name: String,
        input: String,
        id: String,
        parent: String,
        parent_cancelled: Option<CancelledFn>,
        gen: String,
        parent_gen: String,
        root: Arc<RootDrive>,
        values: Values,
    ) -> BoxFuture<'static, Result<String, Error>> {
        let me = self.clone();
        Box::pin(async move {
            me.run_as_now(
                stop,
                name,
                input,
                id,
                parent,
                parent_cancelled,
                gen,
                parent_gen,
                root,
                values,
            )
            .await
        })
    }

    #[allow(clippy::too_many_arguments)]
    async fn run_as_now(
        self: Arc<Self>,
        stop: CancelToken,
        name: String,
        input: String,
        id: String,
        parent: String,
        parent_cancelled: Option<CancelledFn>,
        gen: String,
        parent_gen: String,
        root: Arc<RootDrive>,
        values: Values,
    ) -> Result<String, Error> {
        let current = self
            .current_version(&name)
            .ok_or_else(|| Error::Other(format!("kairo: no workflow {name}")))?;
        self.plan_workflow()?;
        // A new run starts with the current version; one that exists goes
        // on with the version it started with (ADR 0060). Of a run of the id
        // (gen given): found only if it is still there, as that run; none
        // is made for it (ADR 0097). A child workflow the parent's replay
        // reaches (gen not given) is made for this request, or found and
        // checked with it: one started for another is neither driven nor its
        // result used (ADR 0099).
        let mut q = None;
        let mut reach = None;
        let mut _unreach = None;
        if gen.is_empty() {
            q = Some(Arc::new(new_request(
                REQUEST_WORKFLOW,
                &name,
                None,
                &input,
            )?));
            if !parent.is_empty() {
                // Reached by the parent's replay once checked, or made (ADR
                // 0062, 0099).
                let m = ReachMark::new(&parent_gen, &root);
                _unreach = Some(ReachGuard(self.clone(), id.clone(), m.clone()));
                reach = Some(m);
            }
        }
        let spec = RunSpec {
            vars: Some(format!("{{\"started_at\":{}}}", self.now())),
            parent: parent.clone(),
            workflow: name.clone(),
            parent_gen: parent_gen.clone(),
            existing_gen: gen.clone(),
            check: q.is_some(),
            request: q,
            reach: reach.clone(),
            ..Default::default()
        };
        let (_, made) = self
            .run(
                PLAN_WORKFLOW,
                workflow_input(&name, &current, &input, false),
                &id,
                spec,
            )
            .await?;
        let mut gen = gen;
        if gen.is_empty() {
            gen = made;
            if gen.is_empty() {
                // Made before generations: given one first.
                gen = self.ensure_generation(&id).await?;
            }
        }
        let ri = self.get_info(&id).await?;
        if ri.generation != gen || (!parent_gen.is_empty() && ri.parent_generation != parent_gen) {
            return Err(Error::stale(format!("workflow {id}")));
        }
        if !ri.finished() {
            // Driven only by a rule known here, a child by its own start
            // record's (ADR 0101): nothing of it is run. Its result, once it
            // has one, is read below.
            callrule::check(&id, ri.input.as_deref())?;
        }
        let _unreach_drive = if !parent.is_empty() && reach.is_none() {
            // A drive of a child run: reached, as a child of the parent run
            // it was made under (ADR 0062, 0097). One the parent's replay
            // reached was published as it was checked.
            self.reach(&id, &ri.parent_generation, true);
            let (me, id, pg) = (self.clone(), id.clone(), ri.parent_generation.clone());
            Some(Unmark(move || me.reach(&id, &pg, false)))
        } else {
            None
        };
        if ri.finished() {
            return done(&id, &ri);
        }
        // Driven with the workflow, version and input it started with,
        // whoever drives it: not the input of a submission that found it
        // (ADR 0099, decision 1).
        let Some((name, version, input)) = workflow_of(ri.input.as_deref()) else {
            return Err(Error::Other(format!(
                "kairo: workflow {id} has no saved workflow input"
            )));
        };
        let Some(f) = self.fn_for(&name, &version) else {
            return Err(not_here(&name, &version));
        };
        let cctx = stop.child();
        let cancel_on_end = {
            let c = cctx.clone();
            Unmark(move || c.cancel())
        };
        let _held = self.hold_drive(&id, &gen, None);
        if reach.is_some() && self.mode == Mode::Suspend {
            // A drive lease of its own, expired, asked for a replay to reach
            // it: this one, which has read nothing yet (ADR 0107).
            if let Some(l) = self.take_unreached(&id) {
                self.store.end_drive(l, self.now(), false).await?;
            }
        }
        let (dn, cancelling) = {
            let mut k = self.k();
            let req = k.cancel_reqs.get(&id).cloned();
            let dn = k.next_drive;
            k.next_drive += 1;
            let cancelling = req.is_some() || k.tree_cancels.get(&id).is_some_and(|n| *n > 0);
            k.driving.insert(
                dn,
                DriveEntry {
                    id: id.clone(),
                    token: cctx.clone(),
                    cancel_req: req,
                },
            );
            (dn, cancelling)
        };
        if cancelling {
            cctx.cancel();
        }
        let _undrive = {
            let me = self.clone();
            Unmark(move || {
                me.k().driving.remove(&dn);
            })
        };
        // Cancelled in kairo (its run, or a workflow above it): only then
        // are its calls cancelled. A stop only stops the driving here.
        let self_cancelled = Arc::new(AtomicBool::new(false));
        let cancelled: CancelledFn = {
            let me = self.clone();
            let id = id.clone();
            let sc = self_cancelled.clone();
            Arc::new(move || {
                let requested = {
                    let k = me.k();
                    k.driving.get(&dn).is_some_and(|d| d.cancel_req.is_some())
                        || k.tree_cancels.get(&id).is_some_and(|n| *n > 0)
                };
                sc.load(Ordering::SeqCst)
                    || requested
                    || parent_cancelled.as_ref().is_some_and(|p| p())
            })
        };
        if self.mode == Mode::Wait {
            // The workflow's own run ends when it is cancelled: stop the
            // calls.
            let (me, id, c, sc) = (
                self.clone(),
                id.clone(),
                cctx.clone(),
                self_cancelled.clone(),
            );
            self.active.spawn(async move {
                if let Ok(r) = me.wait(&id, &c).await {
                    if r.status == "cancelled" {
                        sc.store(true, Ordering::SeqCst);
                        c.cancel();
                    }
                }
            });
        }
        let ctx = Context::new(
            self.clone(),
            id.clone(),
            gen.clone(),
            cctx.clone(),
            cancelled.clone(),
            None,
            root,
            values,
        );
        let div = ctx.divergence();
        let value = match crate::sync::CatchUnwind(Box::pin(f(ctx, input))).await {
            Ok(v) => v,
            Err(p) => Err(Error::Other(format!("workflow {id} panicked: {p}"))),
        };
        if let Some(d) = &div {
            if let Err(derr) = d.diverged() {
                // Left its record (ADR 0084): nothing more was made, and no
                // outcome is recorded, even if the workflow caught the error.
                // The drive is given up for a lease period, as for a
                // transient error (ADR 0063).
                cctx.cancel();
                self.stuck(&id, &derr);
                return Err(Error::retry_workflow(derr));
            }
        }
        let value = match value {
            Ok(v) => v,
            Err(err) => {
                let cancel_req = self.k().driving.get(&dn).and_then(|d| d.cancel_req.clone());
                if err.is_stale_run() {
                    // Driven for an earlier run of the id: it changes nothing
                    // of the run of the id now (ADR 0097).
                    return Err(err);
                }
                if err.is_suspended() {
                    return Err(Error::Suspended(String::new())); // goes on later
                }
                if err.is_unknown_plan() || err.is_effect_weakened() || err.is_retry() {
                    // A child workflow of a version not here (ADR 0060); a
                    // call left for an operator; a transient error leaves the
                    // workflow unfinished for the same run's replay (ADR
                    // 0063).
                    return Err(err);
                }
                if let Some(req) = cancel_req {
                    req.done.cancelled().await;
                    if req.ok.load(Ordering::SeqCst) {
                        return self.workflow_outcome(&stop, &id, &gen, None).await;
                    }
                    return Err(Error::Stopped(format!("workflow {id}")));
                }
                if cancelled() {
                    if !self_cancelled.load(Ordering::SeqCst) {
                        // Cancelled with the workflow above it: so is its run.
                        let _ = self.cancel_run(&id, or_any(&gen)).await;
                    }
                    return Err(Error::Cancelled(format!("workflow {id}")));
                }
                if cctx.is_cancelled() {
                    // Not driven here any more; the workflow stays, to go on
                    // later.
                    return Err(Error::Stopped(format!("workflow {id}")));
                }
                cctx.cancel(); // no branch left may start another child while the tree settles
                if err.is_cancelled() {
                    // A cancellation the function did not handle cancels the
                    // workflow, from whichever process it came (ADR 0089).
                    self.cancel_tree(&stop, &id, &gen).await?;
                    return self.workflow_outcome(&stop, &id, &gen, Some(err)).await;
                }
                let payload = json_obj(vec![
                    ("ok", "false".into()),
                    ("error", serde_json::to_string(&err.to_string())?),
                ]);
                return self
                    .finish_workflow(&stop, &id, &gen, reach.as_ref(), payload, Some(err))
                    .await;
            }
        };
        drop(cancel_on_end);
        cctx.cancel(); // no branch left may start another child while the tree settles
        let payload = json_obj(vec![("ok", "true".into()), ("value", value)]);
        self.finish_workflow(&stop, &id, &gen, reach.as_ref(), payload, None)
            .await
    }

    /// Closes the race between the last descendant scan and the terminal
    /// event: a child that entered first makes the store reject that event;
    /// settle it, then try again (ADR 0065). gen: the generation of the run
    /// of id driven (ADR 0097). reach: of the replay of its parent that
    /// drives it, and reads how it finished (None: driven on its own). cause:
    /// as workflow_outcome, which this returns.
    async fn finish_workflow(
        self: &Arc<Self>,
        stop: &CancelToken,
        id: &str,
        gen: &str,
        reach: Option<&Arc<ReachMark>>,
        payload: String,
        cause: Option<Error>,
    ) -> Result<String, Error> {
        if let Some(m) = reach {
            self.reads(id, m, true);
        }
        loop {
            self.settle_descendants(stop, id, gen).await?;
            match self
                .signal_data(id, gen, "done", payload.clone(), None)
                .await
            {
                Err(e) if e.is_children_unsettled() => continue,
                r => {
                    r?;
                    break;
                }
            }
        }
        let out = self.workflow_outcome(stop, id, gen, cause).await;
        if let (Some(m), Ok(_) | Err(Error::Workflow(_) | Error::Cancelled(_))) = (reach, &out) {
            m.read();
        }
        out
    }

    fn walk<'a>(
        self: &'a Arc<Self>,
        parent: String,
        parent_gen: String,
        rows: &'a mut Vec<(RunInfo, String)>,
    ) -> BoxFuture<'a, Result<(), Error>> {
        Box::pin(async move {
            for c in self.children_info(&parent).await? {
                if !parent_gen.is_empty() && c.parent_generation != parent_gen {
                    continue; // made under an earlier run of the parent's id
                }
                self.walk(c.run_id.clone(), c.generation.clone(), rows)
                    .await?;
                rows.push((c, parent_gen.clone()));
            }
            Ok(())
        })
    }

    /// Cancels every unfinished run under workflow id, deepest first, before
    /// the workflow records its own outcome (ADR 0062). With gen (the
    /// generation of the run of id driven), only the runs made under that
    /// run (ADR 0097).
    pub(crate) async fn settle_descendants(
        self: &Arc<Self>,
        stop: &CancelToken,
        id: &str,
        gen: &str,
    ) -> Result<(), Error> {
        let marked: Arc<Mutex<Vec<String>>> = Arc::default();
        let _unmark = {
            let (me, marked) = (self.clone(), marked.clone());
            Unmark(move || {
                let mut k = me.k();
                for child in lock(&marked).iter() {
                    if let Some(n) = k.tree_cancels.get_mut(child) {
                        *n -= 1;
                        if *n == 0 {
                            k.tree_cancels.remove(child);
                        }
                    }
                }
            })
        };
        loop {
            let mut rows = Vec::new();
            self.walk(id.to_string(), gen.to_string(), &mut rows)
                .await?;
            {
                let mut k = self.k();
                for (r, _) in rows.iter().filter(|(r, _)| !r.finished()) {
                    lock(&marked).push(r.run_id.clone());
                    *k.tree_cancels.entry(r.run_id.clone()).or_insert(0) += 1;
                    for d in k.driving.values().filter(|d| d.id == r.run_id) {
                        d.token.cancel();
                    }
                }
            }
            let mut unfinished = 0;
            for (r, pg) in &rows {
                if r.finished() {
                    continue;
                }
                unfinished += 1;
                match self.cancel_child(&r.run_id, pg).await {
                    Err(e) if e.is_children_unsettled() => continue,
                    Err(e) => return Err(e),
                    Ok(()) => {}
                }
                self.wait_done(&r.run_id, stop).await?;
            }
            if unfinished == 0 {
                return Ok(());
            }
        }
    }

    /// Only the durable outcome of id, never the local function's outcome
    /// when cancellation won the race (ADR 0061). cause is kept when this
    /// drive recorded the workflow's failure. gen is the generation of the
    /// run of id driven: its outcome, not that of a run of the id made after
    /// it (ADR 0097).
    async fn workflow_outcome(
        self: &Arc<Self>,
        stop: &CancelToken,
        id: &str,
        gen: &str,
        cause: Option<Error>,
    ) -> Result<String, Error> {
        let ri = self.wait_gen(id, gen, stop).await?;
        match done(id, &ri) {
            Err(Error::Workflow(mut we)) => {
                if let Some(c) = cause {
                    if we.message == c.to_string() {
                        we.err = Some(Box::new(c));
                    }
                }
                Err(Error::Workflow(we))
            }
            r => r,
        }
    }

    /// Cancels workflow id as a tree: its unfinished descendants deepest
    /// first, then it, then what was made meanwhile (ADR 0062). gen: the
    /// generation of the run of id driven ("": the run of id now).
    pub(crate) async fn cancel_tree(
        self: &Arc<Self>,
        stop: &CancelToken,
        id: &str,
        gen: &str,
    ) -> Result<(), Error> {
        loop {
            self.settle_descendants(stop, id, gen).await?;
            match self.cancel_run(id, or_any(gen)).await {
                Err(e) if e.is_children_unsettled() => continue,
                Err(e) => return Err(e),
                Ok(()) => break,
            }
        }
        self.settle_descendants(stop, id, gen).await
    }

    async fn send_signal(
        self: &Arc<Self>,
        id: &str,
        name: &str,
        data: String,
        o: SignalOptions,
    ) -> Result<SignalReceipt, Error> {
        let sid = match o.id {
            None => self.random.id()?,
            Some(s) if s.is_empty() || s.len() > 256 => {
                return Err(Error::Other(
                    "kairo: signal id must be non-empty and at most 256 bytes".into(),
                ))
            }
            Some(s) => s,
        };
        let only = o.only_if_waiting;
        let plan = format!("{PLAN_WAIT}{name}");
        self.k_plan(&plan, wait_root(name, 0), None)?;
        let meta = signal_meta(&sid, false, only);
        let mut n = 0usize;
        let receipt = loop {
            let run_id = call_id(id, &plan, "null", n);
            match self.get_info(&run_id).await {
                Err(e) if e.is_unknown_run() => {
                    // Linearize "not present now" with a no-op event
                    // transaction. If the workflow made the wait first, the
                    // signal is applied here.
                    if self
                        .signal_data(&run_id, ANY_RUN, name, data.clone(), Some(meta.clone()))
                        .await?
                    {
                        break SignalReceipt {
                            run_id,
                            index: n,
                            early: false,
                        };
                    }
                    if only {
                        return match self.get_info(id).await {
                            Err(e) if e.is_unknown_run() => {
                                Err(Error::Other(format!("kairo: no workflow {id}")))
                            }
                            Ok(wf) if wf.plan != PLAN_WORKFLOW => {
                                Err(Error::Other(format!("kairo: no workflow {id}")))
                            }
                            Err(e) => Err(e),
                            Ok(_) => Err(Error::NotWaiting(format!("workflow {id}: {name}"))),
                        };
                    }
                    if !self.signal_ahead(id, name, &run_id, &data, &sid).await? {
                        continue; // a concurrent wait or signal made this number; inspect it
                    }
                    break SignalReceipt {
                        run_id,
                        index: n,
                        early: true,
                    };
                }
                Err(e) => return Err(e),
                Ok(r) if r.finished() => {
                    if let Some(early) =
                        match_recorded_signal(r.output.as_deref(), &data, &sid, only)?
                    {
                        break SignalReceipt {
                            run_id,
                            index: n,
                            early,
                        };
                    }
                }
                Ok(_) => {
                    if self
                        .signal_data(&run_id, ANY_RUN, name, data.clone(), Some(meta.clone()))
                        .await?
                    {
                        break SignalReceipt {
                            run_id,
                            index: n,
                            early: false,
                        };
                    }
                    // A concurrent signal, timeout or cancellation won. Try
                    // the next wait.
                }
            }
            n += 1;
        };
        if self.mode == Mode::Suspend {
            self.settle().await;
            self.wake_up().await?;
        }
        Ok(receipt)
    }

    /// Makes wait run_id of workflow id, as the workflow will when it
    /// reaches it, with the signal applied in the same transaction.
    async fn signal_ahead(
        self: &Arc<Self>,
        id: &str,
        name: &str,
        run_id: &str,
        data: &str,
        sid: &str,
    ) -> Result<bool, Error> {
        let wf = match self.get_info(id).await {
            Err(e) if e.is_unknown_run() => {
                return Err(Error::Other(format!("kairo: no workflow {id}")))
            }
            r => r?,
        };
        if wf.plan != PLAN_WORKFLOW {
            return Err(Error::Other(format!("kairo: no workflow {id}")));
        }
        if wf.finished() {
            return Err(Error::Other(format!("kairo: workflow {id} has finished")));
        }
        // Made under the run of id now, and only under it (ADR 0097).
        let parent_gen = self.ensure_generation(id).await?;
        if parent_gen.is_empty() {
            return Err(Error::Other(format!("kairo: no workflow {id}"))); // removed meanwhile
        }
        let spec = RunSpec {
            parent: id.to_string(),
            parent_gen,
            // Made with the request the wait's own is (ADR 0099); one there
            // is the wait's to check when the workflow reaches it.
            request: Some(Arc::new(call_request(
                &format!("{PLAN_WAIT}{name}"),
                "null",
                None,
            )?)),
            then: vec![Event {
                kind: "signal".into(),
                at: self.now(),
                name: name.to_string(),
                data: raw(data.to_string()),
                meta: raw(signal_meta(sid, true, false)),
                ..Default::default()
            }],
            ..Default::default()
        };
        let (existing, _) = self
            .run(
                &format!("{PLAN_WAIT}{name}"),
                "{\"in\":null}".into(),
                run_id,
                spec,
            )
            .await?;
        Ok(!existing)
    }

    /// Wakes, for a child its parent's replay has not reached, the drive
    /// that can reach it (ADR 0062, decision 1). In wait mode that is the
    /// root's: driving the child's parent (or the child) on its own would
    /// mark the child reached without its parent's replay (issue #193). In
    /// suspend mode each workflow of the tree is driven on its own, and its
    /// parent is.
    pub(crate) fn wake_tree(self: &Arc<Self>, parent: &str, root: &str) {
        if self.mode == Mode::Suspend {
            self.redrive(parent.to_string());
            return;
        }
        self.wake_root(root.to_string());
    }

    /// In wait mode, drives root workflow id in the background, unless this
    /// process drives it already. Close stops it and waits for it.
    fn wake_root(self: &Arc<Self>, id: String) {
        {
            let mut k = self.k();
            if k.waking.contains(&id) || self.closing() {
                return;
            }
            k.waking.insert(id.clone());
            self.bg_tasks.add();
        }
        let me = self.clone();
        self.active.spawn(async move {
            let _g = BusyGuard(&me.bg_tasks);
            let _unwake = {
                let (me, id) = (me.clone(), id.clone());
                Unmark(move || {
                    me.k().waking.remove(&id);
                })
            };
            let ri = match me.get_info(&id).await {
                Ok(ri) if !me.bg.is_cancelled() && ri.plan == PLAN_WORKFLOW && !ri.finished() => ri,
                _ => return,
            };
            let mut gen = ri.generation.clone();
            if gen.is_empty() {
                match me.ensure_generation(&id).await {
                    Ok(g) => gen = g,
                    Err(_) => return,
                }
            }
            let Some((name, _, input)) = workflow_of(ri.input.as_deref()) else {
                return;
            };
            // Driven here already: by this run's drive, not an earlier run's
            // of the id (ADR 0097).
            let key = drive_key(&id, &gen);
            {
                let mut k = me.k();
                if k.owned.contains(&key) || k.driving_ids.contains_key(&key) || me.closing() {
                    return;
                }
                k.owned.insert(key.clone());
            }
            let _unown = {
                let (me, key) = (me.clone(), key.clone());
                Unmark(move || {
                    me.k().owned.remove(&key);
                })
            };
            let r = me
                .drive(&me.bg, &id, gen, &name, &input, &ri.parent, 0)
                .await;
            me.log_drive(&id, r.err());
        });
    }

    /// In suspend mode, drives workflow id on (again, if it is being driven
    /// now).
    pub(crate) fn redrive(self: &Arc<Self>, id: String) {
        if self.closing() {
            return; // nothing more is driven here (issue #116)
        }
        {
            let mut k = self.k();
            if k.redriving.contains(&id) {
                k.again.insert(id);
                return;
            }
            k.redriving.insert(id.clone());
        }
        self.redrives.add();
        let _in = self.tokio.enter();
        let me = self.clone();
        self.active.spawn(async move {
            let _done = {
                let (me, id) = (me.clone(), id.clone());
                Unmark(move || {
                    if std::thread::panicking() {
                        me.k().redriving.remove(&id);
                    }
                    me.redrives.done();
                })
            };
            loop {
                me.k().again.remove(&id);
                let driving = me.drive_on(&id).await;
                // Ended, or asked again meanwhile, in one step: no request
                // falls between (issue #286). Driven here already, it goes
                // on as that drive ends (HeldDrive).
                let mut k = me.k();
                let held = driving
                    .as_ref()
                    .is_some_and(|d| k.driving_ids.contains_key(d));
                if held {
                    k.again.insert(id.clone());
                }
                let more = driving.is_some() || k.again.contains(&id);
                if held || !more || me.closing() {
                    k.redriving.remove(&id);
                    return;
                }
            }
        });
    }

    /// Drives workflow id on, for redrive. If a drive of its run is here
    /// already, it does not: it returns that run's drive_key.
    async fn drive_on(self: &Arc<Self>, id: &str) -> Option<String> {
        let ri = match self.get_info(id).await {
            Ok(ri) if ri.plan == PLAN_WORKFLOW && !ri.finished() => ri,
            _ => return None,
        };
        let (name, _, input) = workflow_of(ri.input.as_deref())?;
        // Driven here already: by this run's drive, not an earlier run's of
        // the id (ADR 0097).
        let mut gen = ri.generation.clone();
        if gen.is_empty() {
            match self.ensure_generation(id).await {
                Ok(g) => gen = g,
                Err(_) => return None,
            }
        }
        let key = drive_key(id, &gen);
        if self.k().driving_ids.contains_key(&key) {
            return Some(key);
        }
        // Suspended again, failed (recorded), cancelled, driven elsewhere
        // (that process sees that a run settled, ADR 0107), of a version not
        // here, or not claimed as the store failed: the lease is a tick's to
        // take up then.
        let _ = self
            .drive(&CancelToken::new(), id, gen, &name, &input, &ri.parent, 0)
            .await;
        None
    }

    /// In suspend mode, tells the wake function when something is next to
    /// do.
    async fn wake_up(&self) -> Result<(), Error> {
        if self.mode != Mode::Suspend {
            return Ok(());
        }
        let Some(w) = &self.wake_fn else {
            return Ok(());
        };
        if let Some(at) = self.next_wake().await? {
            w(at)?;
        }
        Ok(())
    }

    /// Returns once the work started here and the workflows driven on are
    /// done.
    pub(crate) async fn settle(&self) {
        loop {
            self.idle().await;
            self.redrives.idle().await;
            if self.busy.count() == 0 {
                return;
            }
        }
    }
}

/// Whether a finished wait's recorded outcome is this logical signal
/// (Some(early)); an outcome of the same id with another payload is a
/// conflict.
fn match_recorded_signal(
    output: Option<&str>,
    data: &str,
    sid: &str,
    only: bool,
) -> Result<Option<bool>, Error> {
    #[derive(Deserialize)]
    struct Sig {
        #[serde(default)]
        id: String,
        #[serde(default)]
        early: bool,
        #[serde(default)]
        only_if_waiting: bool,
    }
    #[derive(Deserialize)]
    struct Out {
        #[serde(default)]
        payload: Option<Value>,
        #[serde(rename = "_kairo_signal", default)]
        signal: Option<Sig>,
    }
    let Some(out) = output.and_then(|o| serde_json::from_str::<Out>(o).ok()) else {
        return Ok(None);
    };
    let Some(sig) = out.signal else {
        return Ok(None);
    };
    if sig.id != sid {
        return Ok(None);
    }
    let want: Value = serde_json::from_str(data)?;
    if out.payload.unwrap_or(Value::Null) != want || sig.only_if_waiting != only {
        return Err(Error::Other(format!(
            "kairo: logical signal id {sid:?} conflicts with its recorded outcome"
        )));
    }
    Ok(Some(sig.early))
}

#[cfg(test)]
mod tests {
    use super::workflow_of;

    #[test]
    fn a_start_record_is_read_only_with_its_input() {
        let read = |s: &str| workflow_of(Some(s));
        assert_eq!(read(r#"{"workflow":"pay"}"#), None);
        assert_eq!(read(r#"{"workflow":"pay","version":"v1"}"#), None);
        assert_eq!(
            read(r#"{"workflow":"pay","input":null}"#),
            Some(("pay".into(), String::new(), "null".into()))
        );
        assert_eq!(
            read(r#"{"workflow":"pay","version":"v1","input":{"n":9007199254740993}}"#),
            Some((
                "pay".into(),
                "v1".into(),
                r#"{"n":9007199254740993}"#.into()
            ))
        );
    }
}
