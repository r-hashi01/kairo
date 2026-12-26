//! The run identity model (scripts/qualification/tla/SdkRunIdentity.tla,
//! ADR 0097 and 0099) on the embedded Rust runtime, as the Go SDK replays it
//! (sdk/go/identity_model_test.go, which says how each operation is applied
//! and where the embedded runtime refines the model): wait mode, one
//! MemStore shared by two processes, A (current version of W: v1) and B
//! (v2), each driving the other's runs too, its other version draining. W at
//! v1 waits for an approval when its input is big; then it calls P (a real
//! action, "pay") with its input, and completes with P's result. Its input
//! is a JSON number: big1 9007199254740992, big2 9007199254740993 (one call
//! id, two digests), small 1.
//!
//! The operations, as in Go:
//!
//!  - begin g, approve g, reach g, wait-p g: the drive of run g passes the
//!    test's gates (and the approval signal is sent to it)
//!  - complete h: the handler of the h-th P call row returns
//!  - submit s: s submits W with id "w" and its request through the process
//!    of its version (the submission and the check of the run it finds are
//!    one transaction), and the drive goes on in the background; check s
//!    records what it decided; return s takes its result as `run` does (of
//!    the run its start made or joined: `Hooks::run_result`)
//!  - foreign: another process makes P's call row under run 1 with big2
//!  - corrupt k: the finished P row in slot k loses its digest (form 1,
//!    NULL)
//!  - restart: both processes close and open again; resume g: A's sweep
//!    takes up the drive the closed process left
//!  - cancel: A cancels run 1; remove: its finished tree is removed
//!
//! After each step the four invariants (StartInfoKept,
//! ResubmissionConsistent, GenerationsApart, ConfirmedResultReused) are
//! checked on the facts observed in the store and at the SDK's edges, and
//! the SDK's state is checked to be the model's. A step is checked once the
//! processes settle (`settle`: no task ready or running, no handler running
//! but at its gate), not after a time: a result not given when every task
//! waits fails the replay at once.

use super::common;
use super::replay::{bubble, message, quiet, report, seeds, settle, Handlers, Rng};
use kairo_sdk::canonical::{call_id, canonical};
use kairo_sdk::testing::Hooks;
use kairo_sdk::*;
use serde_json::Value;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::atomic::AtomicI64;
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

const RUN: &str = "w";
const PAY: &str = "kairo.call/pay";

fn model_input(name: &str) -> u64 {
    match name {
        "big1" => 9007199254740992,
        "big2" => 9007199254740993,
        "small" => 1,
        _ => panic!("no input {name}"),
    }
}

/// The model's name of an SDK input.
fn model_in(sdk: &str) -> String {
    for n in ["big1", "big2", "small"] {
        if model_input(n).to_string() == sdk {
            return n.into();
        }
    }
    format!("?{sdk}")
}

fn model_canon(input: &str) -> &'static str {
    if input == "small" {
        "small"
    } else {
        "big"
    }
}

fn needs_approval(ver: &str, input: &str) -> bool {
    ver == "v1" && model_canon(input) == "big"
}

// ---- the model (SdkRunIdentity.tla, the decided rules, embedded) ----

#[derive(Clone, Debug, Default)]
struct MReq {
    ver: String,
    input: String,
}

#[derive(Clone, Debug, Default)]
struct MRun {
    gen: i64,
    status: String, // none running done cancelled
    ver: String,
    input: String,
}

#[derive(Clone, Debug, Default)]
struct MCall {
    cg: i64,
    pgen: i64,
    status: String, // none out done
    orig: String,
    dg: String, // the input it tells; "lost"; "" for a legacy row
    legacy: bool,
}

impl MCall {
    fn none() -> MCall {
        MCall {
            status: "none".into(),
            ..Default::default()
        }
    }

    /// The verdict of a replay of input reaching this record: the embedded
    /// runtime checks a legacy row by the input it keeps.
    fn verdict(&self, input: &str) -> &'static str {
        if self.dg == "lost" {
            "unverifiable"
        } else if self.legacy {
            if self.orig == input {
                "match"
            } else {
                "mismatch"
            }
        } else if self.dg == input {
            "match"
        } else {
            "mismatch"
        }
    }
}

#[derive(Clone, Debug, Default)]
struct MDrive {
    pc: String,
    ver: String,
    input: String,
}

#[derive(Clone, Debug, Default)]
struct MSub {
    st: String, // ready created submitted joined rejected returned lost
    verdict: String,
    seen: i64,
    ver: String,
}

#[derive(Clone, Debug)]
struct IdModel {
    w: MRun,
    calls: BTreeMap<String, MCall>,
    approved: HashSet<i64>,
    handlers: BTreeMap<i64, String>, // cg -> slot
    drives: BTreeMap<i64, MDrive>,
    subs: BTreeMap<String, MSub>,
    foreign: bool,
    corrupt: bool,
    restarted: bool,
    start_of: BTreeMap<i64, MReq>,
    last_gen: i64,
    next_cg: i64,
    reused: bool,
}

fn drive(pc: &str, ver: &str, input: &str) -> MDrive {
    MDrive {
        pc: pc.into(),
        ver: ver.into(),
        input: input.into(),
    }
}

fn sub(st: &str) -> MSub {
    MSub {
        st: st.into(),
        ..Default::default()
    }
}

impl IdModel {
    fn new(legacy: bool) -> IdModel {
        let mut m = IdModel {
            w: MRun {
                gen: 1,
                status: "running".into(),
                ver: "v1".into(),
                input: "big1".into(),
            },
            calls: [
                ("big".into(), MCall::none()),
                ("small".into(), MCall::none()),
            ]
            .into(),
            approved: HashSet::new(),
            handlers: BTreeMap::new(),
            drives: [
                (1, drive("begin", "v1", "big1")),
                (2, drive("none", "", "")),
            ]
            .into(),
            subs: [("s2".into(), sub("ready")), ("s3".into(), sub("ready"))].into(),
            foreign: false,
            corrupt: false,
            restarted: false,
            start_of: [(
                1,
                MReq {
                    ver: "v1".into(),
                    input: "big1".into(),
                },
            )]
            .into(),
            last_gen: 1,
            next_cg: 1,
            reused: false,
        };
        if legacy {
            m.calls.insert(
                "big".into(),
                MCall {
                    cg: 1,
                    pgen: 1,
                    status: "done".into(),
                    orig: "big1".into(),
                    dg: String::new(),
                    legacy: true,
                },
            );
            m.approved.insert(1);
            m.next_cg = 2;
            m.drives.insert(1, drive("idle", "v1", "big1"));
            m.restarted = true;
        }
        m
    }

    fn live(&self, g: i64) -> bool {
        self.w.gen == g && self.w.status == "running"
    }

    fn drive(&self, g: i64) -> MDrive {
        self.drives.get(&g).cloned().unwrap_or_default()
    }

    fn call(&self, k: &str) -> MCall {
        self.calls.get(k).cloned().unwrap_or_else(MCall::none)
    }

    fn sub(&self, s: &str) -> MSub {
        self.subs.get(s).cloned().unwrap_or_default()
    }

    /// Whether op is enabled in the model (and, for restart, in the SDK: no
    /// handler out).
    fn enabled(&self, op: &Op) -> bool {
        match op.name() {
            "begin" => self.live(op.gen()) && self.drive(op.gen()).pc == "begin",
            "approve" => self.live(op.gen()) && self.drive(op.gen()).pc == "approval",
            "reach" => self.live(op.gen()) && self.drive(op.gen()).pc == "at-p",
            "wait-p" => {
                let g = op.gen();
                let d = self.drive(g);
                self.live(g)
                    && d.pc == "waiting-p"
                    && self.call(model_canon(&d.input)).status == "done"
            }
            "resume" => self.live(op.gen()) && self.drive(op.gen()).pc == "idle",
            "complete" => self.handlers.contains_key(&op.gen()),
            "submit" => self.sub(op.arg(1)).st == "ready" && (self.w.gen != 0 || self.last_gen < 2),
            "check" => self.sub(op.arg(1)).st == "submitted",
            "return" => {
                let sb = self.sub(op.arg(1));
                (sb.st == "created" || sb.st == "joined")
                    && (self.w.status == "done"
                        || self.w.status == "cancelled"
                        || self.w.gen != sb.seen)
            }
            "foreign" => {
                !self.foreign && self.w.status == "running" && self.call("big").status == "none"
            }
            "corrupt" => {
                let c = self.call(op.arg(1));
                !self.corrupt && c.status == "done" && !c.legacy
            }
            "restart" => !self.restarted && self.handlers.is_empty(),
            "cancel" => self.w.gen == 1 && self.w.status == "running",
            "remove" => {
                self.w.gen != 0 && (self.w.status == "cancelled" || self.w.status == "done")
            }
            _ => false,
        }
    }
}

/// An operation of a trace: its name, then numbers or strings.
#[derive(Clone, Debug)]
struct Op(Vec<Value>);

impl Op {
    fn of(parts: &[&str]) -> Op {
        Op(parts
            .iter()
            .enumerate()
            .map(|(i, p)| match p.parse::<i64>() {
                Ok(n) if i > 0 => Value::from(n),
                _ => Value::from(*p),
            })
            .collect())
    }
    fn name(&self) -> &str {
        self.0[0].as_str().unwrap_or_default()
    }
    fn gen(&self) -> i64 {
        self.0.get(1).and_then(Value::as_i64).unwrap_or(-1)
    }
    fn arg(&self, i: usize) -> &str {
        self.0.get(i).and_then(Value::as_str).unwrap_or_default()
    }
    fn text(&self) -> String {
        self.0
            .iter()
            .map(|v| match v {
                Value::String(s) => s.clone(),
                v => v.to_string(),
            })
            .collect()
    }
}

// ---- the SDK ----

/// The shared MemStore, recording the generation each transaction on W's
/// row found ("": none).
struct IdStore {
    mem: Arc<MemStore>,
    found: Mutex<Vec<String>>,
}

fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(|e| e.into_inner())
}

impl Store for IdStore {
    fn init(&self) -> BoxFuture<'_, Result<(), Error>> {
        self.mem.init()
    }
    fn with_run<'a>(
        &'a self,
        id: &'a str,
        f: &'a mut RunFn<'_>,
    ) -> BoxFuture<'a, Result<(), Error>> {
        Box::pin(async move {
            let mut g = |row: Option<&RunRow>| {
                if id == RUN {
                    lock(&self.found).push(row.map_or_else(String::new, |r| r.generation.clone()));
                }
                f(row)
            };
            self.mem.with_run(id, &mut g).await
        })
    }
    fn get<'a>(&'a self, id: &'a str) -> BoxFuture<'a, Result<Option<RunRow>, Error>> {
        self.mem.get(id)
    }
    fn children<'a>(&'a self, parent: &'a str) -> BoxFuture<'a, Result<Vec<RunRow>, Error>> {
        self.mem.children(parent)
    }
    fn due_timers(&self, now: i64, limit: usize) -> BoxFuture<'_, Result<Vec<TimerRow>, Error>> {
        self.mem.due_timers(now, limit)
    }
    fn expired_leases(
        &self,
        now: i64,
        limit: usize,
    ) -> BoxFuture<'_, Result<Vec<LeaseRow>, Error>> {
        self.mem.expired_leases(now, limit)
    }
    fn recoverable<'a>(
        &'a self,
        run: &'a str,
        now: i64,
    ) -> BoxFuture<'a, Result<(Vec<LeaseRow>, Vec<TimerRow>), Error>> {
        self.mem.recoverable(run, now)
    }
    fn renew_leases<'a>(
        &'a self,
        owner: &'a str,
        until: i64,
        drives: &'a [String],
    ) -> BoxFuture<'a, Result<(), Error>> {
        self.mem.renew_leases(owner, until, drives)
    }
    fn expire_leases<'a>(&'a self, owner: &'a str, now: i64) -> BoxFuture<'a, Result<(), Error>> {
        self.mem.expire_leases(owner, now)
    }
    fn hand_over(&self, l: LeaseRow) -> BoxFuture<'_, Result<(), Error>> {
        self.mem.hand_over(l)
    }
    fn next_wake(&self) -> BoxFuture<'_, Result<Option<i64>, Error>> {
        self.mem.next_wake()
    }
    fn remove_finished(&self, cutoff: i64, limit: usize) -> BoxFuture<'_, Result<usize, Error>> {
        self.mem.remove_finished(cutoff, limit)
    }
    fn claim_drive(&self, l: LeaseRow, now: i64) -> BoxFuture<'_, Result<bool, Error>> {
        self.mem.claim_drive(l, now)
    }
    fn end_drive(&self, l: LeaseRow, now: i64, resume: bool) -> BoxFuture<'_, Result<(), Error>> {
        self.mem.end_drive(l, now, resume)
    }
    fn close(&self) -> BoxFuture<'_, Result<(), Error>> {
        Box::pin(async { Ok(()) })
    }
}

/// One drive of W: the function, from its start.
struct IdDrive {
    process: &'static str, // "a" or "b"
    gen: String,
    version: String,
    input: String,
    state: String, // begin approval at-p calling after-p done refused gone
    call_err: Option<Error>,
    gates: HashMap<&'static str, CancelToken>,
}

#[derive(Clone, Debug)]
struct IdPay {
    row: String,
    wgen: String,
    input: String,
    ver: String,
    approved: bool,
}

/// What the workflows and the handlers write, and the test reads.
#[derive(Default)]
struct Shared {
    drives: Vec<IdDrive>,
    handlers: HashMap<String, CancelToken>, // by call row generation
    pays: Vec<IdPay>,
    foreign: HashSet<String>,
}

#[derive(Clone, Debug)]
struct IdRead {
    g: i64,
    din: String,
    pgen: i64,
    tells: bool,
    legacy: bool,
    rin: String,
    orig: String,
    took: bool,
    changed: bool,
}

#[derive(Default)]
struct Facts {
    joins: Vec<(i64, i64, String)>,          // seen, checked, input
    refusals: Vec<(i64, i64, String, bool)>, // seen, checked, input, changed
    reads: Vec<IdRead>,
    applies: Vec<(i64, i64)>, // of, to
    returns: Vec<(i64, i64)>, // of, from
}

type Snapshot = BTreeMap<String, MemRun>;

struct World {
    store: Arc<IdStore>,
    mem: Arc<MemStore>,
    now: NowFn,
    a: Kairo,
    b: Kairo,
    sh: Arc<Mutex<Shared>>,
    handlers: Arc<Handlers>,
    m: IdModel,
    gen_of: HashMap<String, i64>,
    cg_gen: HashMap<i64, String>,
    sub_gen: HashMap<String, String>,
    regs_at: usize,
    facts: Facts,
}

/// The call id of P in slot k ("big" or "small").
fn slot(k: &str) -> String {
    let input = model_input(if k == "big" { "big1" } else { "small" });
    call_id(RUN, PAY, &canonical(&input).expect("canonical"), 0)
}

fn set(sh: &Mutex<Shared>, i: usize, state: &str) {
    lock(sh).drives[i].state = state.into();
}

/// Records a payment: P's call row, the generation of the run it is under,
/// and whether that run's approval had completed. Its gate.
async fn paying(sh: &Mutex<Shared>, mem: &MemStore, call_run: &str, input: u64) -> CancelToken {
    let row = match mem.get(call_run).await {
        Ok(Some(r)) => r,
        r => panic!("the pay row {call_run}: {r:?}"),
    };
    let kids = mem.children(RUN).await.unwrap_or_default();
    let approved = kids.iter().any(|r| {
        r.plan.starts_with("kairo.wait/approve")
            && r.parent_generation == row.parent_generation
            && r.status == "completed"
    });
    let mut s = lock(sh);
    let ver = s
        .drives
        .iter()
        .rev()
        .find(|d| d.gen == row.parent_generation)
        .map(|d| d.version.clone())
        .unwrap_or_default();
    s.pays.push(IdPay {
        row: row.generation.clone(),
        wgen: row.parent_generation.clone(),
        input: input.to_string(),
        ver,
        approved,
    });
    let gate = CancelToken::new();
    s.handlers.insert(row.generation, gate.clone());
    gate
}

/// Passes gate of drive i, in state: Err once the drive stops.
async fn pass(
    sh: &Mutex<Shared>,
    ctx: &Context,
    i: usize,
    gate: &str,
    state: &str,
) -> Result<(), Error> {
    set(sh, i, state);
    let g = lock(sh).drives[i].gates[gate].clone();
    tokio::select! {
        _ = g.cancelled() => Ok(()),
        _ = ctx.done() => {
            set(sh, i, "gone");
            Err(Error::msg("the drive stopped"))
        }
    }
}

async fn open(
    store: &Arc<IdStore>,
    now: &NowFn,
    sh: &Arc<Mutex<Shared>>,
    handlers: &Arc<Handlers>,
    owner: &'static str,
    current: &str,
) -> Kairo {
    let mut o = common::options(store.clone() as Arc<dyn Store>, now);
    o.owner = Some(owner.into());
    o.keep_finished = Some(Duration::from_secs(60));
    o.lease = Duration::from_secs(3600);
    let k = Kairo::open(o).await.expect("open");
    {
        let (sh, mem, h) = (sh.clone(), store.mem.clone(), handlers.clone());
        k.action(
            "pay",
            Effect::Real,
            move |tc: TaskContext, amount: u64| {
                let (sh, mem, h) = (sh.clone(), mem.clone(), h.clone());
                async move {
                    h.enter();
                    let gate = paying(&sh, &mem, &tc.run_id, amount).await;
                    // Its effect goes on: a close does not stop it.
                    h.at_gate(gate.cancelled()).await;
                    h.leave();
                    Ok::<_, StepError>(format!("paid {amount}"))
                }
            },
            ActionOptions::default(),
        );
    }
    for version in ["v1", "v2"] {
        let sh = sh.clone();
        k.workflow(
            "W",
            move |ctx: Context, input: u64| {
                let sh = sh.clone();
                async move { w_fn(sh, ctx, owner, version, input).await }
            },
            WorkflowOptions {
                version: version.into(),
                draining: current != version,
            },
        );
    }
    k.start().await.expect("start");
    k
}

/// W, at version, driven by process owner.
async fn w_fn(
    sh: Arc<Mutex<Shared>>,
    ctx: Context,
    owner: &'static str,
    version: &str,
    input: u64,
) -> Result<String, Error> {
    let i = {
        let mut s = lock(&sh);
        s.drives.push(IdDrive {
            process: owner,
            gen: ctx.generation().to_string(),
            version: version.into(),
            input: input.to_string(),
            state: "begin".into(),
            call_err: None,
            gates: ["begin", "reach", "wait-p"]
                .into_iter()
                .map(|g| (g, CancelToken::new()))
                .collect(),
        });
        s.drives.len() - 1
    };
    pass(&sh, &ctx, i, "begin", "begin").await?;
    if version == "v1" && input != 1 {
        set(&sh, i, "approval");
        if let Err(e) = ctx.wait_for::<String>("approve").await {
            set(&sh, i, "gone");
            return Err(e);
        }
    }
    pass(&sh, &ctx, i, "reach", "at-p").await?;
    set(&sh, i, "calling");
    let r = match ctx.call::<String, _>("pay", &input).await {
        Ok(r) => r,
        Err(e) => {
            let mut s = lock(&sh);
            let refused = e.is_request_mismatch() || e.is_request_unverifiable();
            s.drives[i].state = if refused { "refused" } else { "gone" }.into();
            s.drives[i].call_err = Some(e.clone());
            return Err(e);
        }
    };
    pass(&sh, &ctx, i, "wait-p", "after-p").await?;
    set(&sh, i, "done");
    Ok(format!("{r}@{}", ctx.generation())) // the result tells the run it is of
}

impl World {
    async fn new(legacy: bool) -> Result<World, String> {
        let mem = Arc::new(MemStore::new());
        let store = Arc::new(IdStore {
            mem: mem.clone(),
            found: Mutex::default(),
        });
        let now = common::clock(Arc::new(AtomicI64::new(0)));
        let sh = Arc::new(Mutex::new(Shared::default()));
        let handlers = Arc::new(Handlers::default());
        let a = open(&store, &now, &sh, &handlers, "a", "v1").await;
        let b = open(&store, &now, &sh, &handlers, "b", "v2").await;
        let mut w = World {
            store,
            mem,
            now,
            a,
            b,
            sh,
            handlers,
            m: IdModel::new(false),
            gen_of: HashMap::new(),
            cg_gen: HashMap::new(),
            sub_gen: HashMap::new(),
            regs_at: 0,
            facts: Facts::default(),
        };
        w.a.submit("W", &model_input("big1"), common::id(RUN))
            .await
            .map_err(|e| format!("run 1: {e}"))?;
        w.settle().await?;
        let g = w.w_row().await.ok_or("no run 1")?.generation;
        w.gen_of.insert(g, 1);
        if legacy {
            // Run 1 ran before the digest: approved, P made and done. Its
            // rows are of the form before (form 0, no digest, their input
            // kept); then the processes are upgraded: they restart.
            for op in [
                ["begin", "1"],
                ["approve", "1"],
                ["reach", "1"],
                ["complete", "1"],
            ] {
                let op = Op::of(&op);
                if !w.m.enabled(&op) {
                    return Err(format!("{op:?}: not enabled"));
                }
                w.step(&op).await.map_err(|e| format!("{op:?}: {e}"))?;
            }
            for id in w.mem.snapshot().keys() {
                w.mem.edit_run(id, |r| {
                    r.input_digest_version = 0;
                    r.input_digest = None;
                });
            }
            w.restart().await?;
            w.m = IdModel::new(true);
            w.check_invariants("legacy start")?;
        }
        w.check_sdk("init").await?;
        Ok(w)
    }

    async fn settle(&self) -> Result<(), String> {
        settle(&[self.a.clone(), self.b.clone()], &self.handlers).await
    }

    fn process(&self, ver: &str) -> &Kairo {
        if ver == "v2" {
            &self.b
        } else {
            &self.a
        }
    }

    async fn w_row(&self) -> Option<RunRow> {
        self.mem.get(RUN).await.expect("get")
    }

    /// The last drive of model run g since the last restart (its index).
    fn current(&self, g: i64) -> Option<usize> {
        let s = lock(&self.sh);
        (self.regs_at..s.drives.len())
            .rev()
            .find(|&i| self.gen_of.get(&s.drives[i].gen) == Some(&g))
    }

    fn state(&self, d: Option<usize>) -> String {
        match d {
            None => "none".into(),
            Some(i) => lock(&self.sh).drives[i].state.clone(),
        }
    }

    fn release(&self, d: usize, gate: &str) {
        lock(&self.sh).drives[d].gates[gate].cancel();
    }

    fn n_drives(&self) -> usize {
        lock(&self.sh).drives.len()
    }

    fn handlers_out(&self) -> Vec<String> {
        let s = lock(&self.sh);
        let mut out: Vec<String> = s
            .handlers
            .iter()
            .filter(|(_, g)| !g.is_cancelled())
            .map(|(k, _)| k.clone())
            .collect();
        out.sort();
        out
    }

    fn n_found(&self) -> usize {
        lock(&self.store.found).len()
    }

    fn found_since(&self, n: usize) -> Vec<String> {
        lock(&self.store.found)[n..].to_vec()
    }

    async fn restart(&mut self) -> Result<(), String> {
        self.a.close().await.map_err(|e| e.to_string())?;
        self.b.close().await.map_err(|e| e.to_string())?;
        self.regs_at = self.n_drives();
        self.a = open(&self.store, &self.now, &self.sh, &self.handlers, "a", "v1").await;
        self.b = open(&self.store, &self.now, &self.sh, &self.handlers, "b", "v2").await;
        self.settle().await
    }

    async fn end(&mut self) {
        {
            let s = lock(&self.sh);
            for g in s.handlers.values() {
                g.cancel();
            }
            for d in &s.drives {
                for g in d.gates.values() {
                    g.cancel();
                }
            }
        }
        quiet().await;
        let _ = self.a.close().await;
        let _ = self.b.close().await;
    }

    // ---- facts and invariants ----

    fn check_invariants(&self, op: &str) -> Result<(), String> {
        let m = &self.m;
        let (pays, drives, foreign) = {
            let s = lock(&self.sh);
            let drives: Vec<(String, String, String)> = s
                .drives
                .iter()
                .map(|d| (d.gen.clone(), d.version.clone(), d.input.clone()))
                .collect();
            (s.pays.clone(), drives, s.foreign.clone())
        };
        let start = |g: i64| m.start_of.get(&g).cloned().unwrap_or_default();
        let gen = |g: &str| self.gen_of.get(g).copied().unwrap_or(0);
        // StartInfoKept: every drive is of its run's start version and
        // input; every payment (not the foreign run's) too, and once
        // approved if its start needs it.
        for (dgen, ver, input) in &drives {
            let g = gen(dgen);
            let s = start(g);
            if *ver != s.ver || model_in(input) != s.input {
                return Err(format!(
                    "{op}: StartInfoKept: a drive of run {g} with {ver} {input}, started with {s:?}"
                ));
            }
        }
        let mut per_gen: HashMap<i64, i64> = HashMap::new();
        for p in &pays {
            if foreign.contains(&p.row) {
                continue;
            }
            let g = gen(&p.wgen);
            let s = start(g);
            if model_in(&p.input) != s.input
                || p.ver != s.ver
                || (needs_approval(&s.ver, &s.input) && !p.approved)
            {
                return Err(format!(
                    "{op}: StartInfoKept: run {g} (started {s:?}) paid {p:?}"
                ));
            }
            // ConfirmedResultReused: once.
            let n = per_gen.entry(g).or_insert(0);
            *n += 1;
            if *n > 1 {
                return Err(format!(
                    "{op}: ConfirmedResultReused: run {g} paid twice: {pays:?}"
                ));
            }
        }
        let f = &self.facts;
        for (seen, checked, input) in &f.joins {
            // ResubmissionConsistent, GenerationsApart.
            if start(*seen).input != *input || checked != seen {
                return Err(format!(
                    "{op}: a join ({seen}, {checked}, {input}) of run {seen} started with {:?}",
                    start(*seen)
                ));
            }
        }
        for (seen, checked, input, changed) in &f.refusals {
            if (checked == seen && start(*seen).input == *input) || *changed {
                return Err(format!(
                    "{op}: ResubmissionConsistent: refusal ({seen}, {checked}, {input}, changed {changed}) (run started with {:?})",
                    start(*seen)
                ));
            }
        }
        for x in &f.reads {
            let takeable = (x.tells && x.orig == x.din) || (x.legacy && x.rin == x.din);
            let owed = x.pgen == x.g && x.orig == x.din && (x.tells || x.legacy);
            if x.took && !takeable {
                return Err(format!("{op}: ResubmissionConsistent: took {x:?}"));
            }
            if !x.took && x.changed {
                return Err(format!(
                    "{op}: ResubmissionConsistent: changed a record not taken {x:?}"
                ));
            }
            if x.took && x.pgen != x.g {
                return Err(format!(
                    "{op}: GenerationsApart: took another run's call {x:?}"
                ));
            }
            if owed && !x.took {
                return Err(format!(
                    "{op}: ConfirmedResultReused: stopped at its own call {x:?}"
                ));
            }
        }
        for (of, to) in &f.applies {
            if of != to {
                return Err(format!(
                    "{op}: GenerationsApart: an outcome of call {of} applied to call {to}"
                ));
            }
        }
        for (of, from) in &f.returns {
            if of != from {
                return Err(format!(
                    "{op}: GenerationsApart: a submitter of run {of} was given run {from}'s result"
                ));
            }
        }
        Ok(())
    }

    /// The SDK's state is the model's. A stopped drive is none after a
    /// restart: its lease, handed to nobody for a lease period (an hour), is
    /// not taken up within the replay.
    async fn check_sdk(&self, op: &str) -> Result<(), String> {
        let m = &self.m;
        let row = self.w_row().await;
        if m.w.gen == 0 {
            if let Some(r) = row {
                return Err(format!("{op}: W's row is there: {r:?}"));
            }
            return Ok(());
        }
        let status = match m.w.status.as_str() {
            "running" => "running",
            "done" => "completed",
            "cancelled" => "cancelled",
            s => s,
        };
        match &row {
            Some(r) if self.gen_of.get(&r.generation) == Some(&m.w.gen) && r.status == status => {}
            r => return Err(format!("{op}: W's row {r:?}, the model's {:?}", m.w)),
        }
        if !m.live(m.w.gen) {
            return Ok(());
        }
        let g = m.w.gen;
        let got = self.state(self.current(g));
        let pc = m.drive(g).pc;
        let want: &[&str] = match pc.as_str() {
            "begin" => &["begin"],
            "approval" => &["approval"],
            "at-p" => &["at-p"],
            "waiting-p" => &["calling", "after-p"],
            "stopped" => &["refused", "none"],
            "idle" => &["none", "begin"],
            "none" => &["none"],
            _ => &[],
        };
        if !want.contains(&got.as_str()) {
            return Err(format!(
                "{op}: the drive of run {g} is {got}, the model's {pc}"
            ));
        }
        Ok(())
    }

    // ---- the steps ----

    async fn step(&mut self, op: &Op) -> Result<(), String> {
        match op.name() {
            "begin" => {
                let g = op.gen();
                let d = self.current(g).ok_or(format!("no drive of run {g}"))?;
                self.release(d, "begin");
                let mut dr = self.m.drive(g);
                dr.pc = if needs_approval(&dr.ver, &dr.input) && !self.m.approved.contains(&g) {
                    "approval".into()
                } else {
                    "at-p".into()
                };
                self.m.drives.insert(g, dr);
            }
            "approve" => {
                let g = op.gen();
                let d = self.current(g).ok_or(format!("no drive of run {g}"))?;
                let process = lock(&self.sh).drives[d].process;
                let k = if process == "b" { &self.b } else { &self.a };
                k.signal(RUN, "approve", "ok")
                    .await
                    .map_err(|e| e.to_string())?;
                self.m.approved.insert(g);
                let mut dr = self.m.drive(g);
                dr.pc = "at-p".into();
                self.m.drives.insert(g, dr);
            }
            "reach" => return self.reach(op.gen()).await,
            "wait-p" => {
                let g = op.gen();
                let d = self.current(g).ok_or(format!("no drive of run {g}"))?;
                self.release(d, "wait-p");
                self.m.w.status = "done".into();
                let mut dr = self.m.drive(g);
                dr.pc = "done".into();
                self.m.drives.insert(g, dr);
            }
            "resume" => {
                // The sweep of A, past the lease its closed process ended.
                tokio::time::sleep(Duration::from_millis(1)).await;
                self.a.hooks().sweep().await.map_err(|e| e.to_string())?;
                let (ver, input) = (self.m.w.ver.clone(), self.m.w.input.clone());
                self.m.drives.insert(op.gen(), drive("begin", &ver, &input));
            }
            "complete" => return self.complete(op.gen()).await,
            "submit" => return self.submit(op.arg(1), op.arg(2), op.arg(3)).await,
            "check" => {
                let s = op.arg(1).to_string();
                let mut sb = self.m.sub(&s);
                sb.st = if sb.verdict == "match" {
                    "joined"
                } else {
                    "rejected"
                }
                .into();
                self.m.subs.insert(s, sb);
            }
            "return" => return self.give_result(op.arg(1)).await,
            "foreign" => return self.foreign_run().await,
            "corrupt" => {
                let k = op.arg(1).to_string();
                let id = slot(&k);
                let mut ok = false;
                self.mem.edit_run(&id, |r| {
                    if r.input_digest_version == 1 {
                        r.input_digest = None; // lost: form 1, NULL
                        ok = true;
                    }
                });
                if !ok {
                    return Err(format!("corrupt {k}: {:?}", self.mem.get(&id).await));
                }
                let mut c = self.m.call(&k);
                c.dg = "lost".into();
                self.m.calls.insert(k, c);
                self.m.corrupt = true;
            }
            "restart" => {
                self.restart().await?;
                self.m.restarted = true;
                for d in self.m.drives.values_mut() {
                    if ["begin", "approval", "at-p", "waiting-p"].contains(&d.pc.as_str()) {
                        d.pc = "idle".into();
                    }
                }
            }
            "cancel" => {
                self.a.cancel(RUN).await.map_err(|e| e.to_string())?;
                self.m.w.status = "cancelled".into();
            }
            "remove" => {
                tokio::time::sleep(Duration::from_secs(120)).await;
                self.mem
                    .remove_finished((self.now)() - 60_000, 100)
                    .await
                    .map_err(|e| e.to_string())?;
                let g = self.m.w.gen;
                for c in self.m.calls.values_mut() {
                    if c.pgen == g {
                        *c = MCall::none();
                    }
                }
                self.m.w = MRun {
                    status: "none".into(),
                    ..Default::default()
                };
            }
            _ => return Err(format!("unknown operation {op:?}")),
        }
        self.settle().await
    }

    async fn reach(&mut self, g: i64) -> Result<(), String> {
        let d = self.current(g).ok_or(format!("no drive of run {g}"))?;
        let mut dr = self.m.drive(g);
        let k = model_canon(&dr.input).to_string();
        let r = self.m.call(&k);
        let id = slot(&k);
        let before = self.mem.snapshot();
        let mut verdict = "";
        if r.status != "none" {
            verdict = r.verdict(&dr.input);
            if verdict == "match" && r.status == "done" {
                self.release(d, "wait-p"); // used at once: W completes
            }
        }
        self.release(d, "reach");
        self.settle().await?;
        let after = self.mem.snapshot();
        let state = self.state(Some(d));
        if r.status == "none" {
            // Made: the payment goes out.
            match after.get(&id) {
                Some(row) if state == "calling" => {
                    self.cg_gen
                        .insert(self.m.next_cg, row.row.generation.clone());
                }
                row => return Err(format!("P was not made: {state}, {row:?}")),
            }
            let cg = self.m.next_cg;
            self.m.calls.insert(
                k.clone(),
                MCall {
                    cg,
                    pgen: g,
                    status: "out".into(),
                    orig: dr.input.clone(),
                    dg: dr.input.clone(),
                    legacy: false,
                },
            );
            self.m.handlers.insert(cg, k);
            self.m.next_cg += 1;
            dr.pc = "waiting-p".into();
            self.m.drives.insert(g, dr);
            return Ok(());
        }
        // Found: a read of the record.
        let row_before = before
            .get(&id)
            .map(|r| r.row.clone())
            .ok_or(format!("P {id} was not there"))?;
        let took = state != "refused";
        let digest = Hooks::request_digest("action", "pay", &model_input(&r.orig).to_string())
            .map_err(|e| e.to_string())?;
        let rin = row_before
            .input
            .as_deref()
            .and_then(|i| serde_json::from_str::<Value>(i).ok())
            .and_then(|v| v.get("in").map(|x| model_in(&x.to_string())))
            .unwrap_or_default();
        let x = IdRead {
            g,
            din: dr.input.clone(),
            pgen: self
                .gen_of
                .get(&row_before.parent_generation)
                .copied()
                .unwrap_or(0),
            tells: row_before.input_digest_version == 1
                && row_before.input_digest.as_deref() == Some(digest.as_str()),
            legacy: row_before.input_digest_version == 0 && row_before.input_digest.is_none(),
            rin,
            orig: r.orig.clone(),
            took,
            changed: before.get(&id) != after.get(&id),
        };
        self.facts.reads.push(x);
        if verdict == "match" && r.status == "done" {
            if state != "done" {
                return Err(format!("took a done P but the drive is {state}"));
            }
            self.m.w.status = "done".into();
            dr.pc = "done".into();
            self.m.reused = self.m.reused || self.m.restarted;
        } else if verdict == "match" {
            if state != "calling" {
                return Err(format!("took P out but the drive is {state}"));
            }
            dr.pc = "waiting-p".into();
        } else {
            if state != "refused" {
                return Err(format!("P {verdict}, but the drive is {state}"));
            }
            let err = lock(&self.sh).drives[d].call_err.clone();
            let ok = match (&err, verdict) {
                (Some(e), "unverifiable") => e.is_request_unverifiable(),
                (Some(e), _) => e.is_request_mismatch(),
                (None, _) => false,
            };
            if !ok {
                return Err(format!("P {verdict}: {err:?}"));
            }
            dr.pc = "stopped".into();
        }
        self.m.drives.insert(g, dr);
        Ok(())
    }

    async fn complete(&mut self, cg: i64) -> Result<(), String> {
        let k = self.m.handlers.get(&cg).cloned().unwrap_or_default();
        let id = slot(&k);
        let before = self.mem.snapshot();
        let gate = {
            let s = lock(&self.sh);
            self.cg_gen
                .get(&cg)
                .and_then(|g| s.handlers.get(g))
                .cloned()
        };
        let gate = gate.ok_or(format!("no handler of call {cg}"))?;
        gate.cancel();
        self.settle().await?;
        let after = self.mem.snapshot();
        self.m.handlers.remove(&cg);
        let status = |s: &Snapshot| s.get(&id).map(|r| r.row.status.clone()).unwrap_or_default();
        let (b, a) = (status(&before), status(&after));
        if a != b && a == "completed" {
            let ag = after
                .get(&id)
                .map(|r| r.row.generation.clone())
                .unwrap_or_default();
            let to = self
                .cg_gen
                .iter()
                .find(|(_, g)| **g == ag)
                .map_or(0, |(c, _)| *c);
            self.facts.applies.push((cg, to));
        }
        let mut r = self.m.call(&k);
        if r.status == "out" && r.cg == cg {
            r.status = "done".into();
            self.m.calls.insert(k, r);
            if self.m.w.status == "running" && a != "completed" {
                return Err(format!("P {cg} was not completed: {:?}", after.get(&id)));
            }
        } else if a != b {
            return Err(format!(
                "the outcome of call {cg} changed P {:?} (was {:?})",
                after.get(&id),
                before.get(&id)
            ));
        }
        Ok(())
    }

    async fn submit(&mut self, s: &str, ver: &str, input: &str) -> Result<(), String> {
        let before = self.mem.snapshot();
        let (drives, handlers, n) = (self.n_drives(), self.handlers_out(), self.n_found());
        // What run does up to its result (wait mode): start (the submission
        // and its check, one transaction), and the drive in the background.
        // Its result is taken at return.
        let res = self
            .process(ver)
            .hooks()
            .start("W", &model_input(input), RUN)
            .await;
        if let Ok(gen) = &res {
            self.sub_gen.insert(s.to_string(), gen.clone());
        }
        self.settle().await?;
        let found = self.found_since(n);
        let m = &mut self.m;
        if m.w.gen == 0 {
            res.map_err(|e| format!("the submission: {e}"))?;
            let g = m.last_gen + 1;
            m.last_gen = g;
            let row = self.mem.get(RUN).await.unwrap().ok_or("no run made")?;
            self.gen_of.insert(row.generation, g);
            m.w = MRun {
                gen: g,
                status: "running".into(),
                ver: ver.into(),
                input: input.into(),
            };
            m.start_of.insert(
                g,
                MReq {
                    ver: ver.into(),
                    input: input.into(),
                },
            );
            m.drives.insert(g, drive("begin", ver, input));
            m.subs.insert(
                s.into(),
                MSub {
                    st: "created".into(),
                    seen: g,
                    ver: ver.into(),
                    ..Default::default()
                },
            );
            return Ok(());
        }
        // The transaction found W's row: seen, and checked, in one.
        let first = found.first().cloned().unwrap_or_default();
        if first.is_empty() {
            return Err(format!("the submission found no run: {found:?}"));
        }
        let seen = self.gen_of.get(&first).copied().unwrap_or(0);
        let verdict = if m.w.input == input {
            "match"
        } else {
            "mismatch"
        };
        m.subs.insert(
            s.into(),
            MSub {
                st: "submitted".into(),
                verdict: verdict.into(),
                seen,
                ver: ver.into(),
            },
        );
        if let Ok(gen) = &res {
            let joined = self.gen_of.get(gen).copied().unwrap_or(0);
            if joined != seen {
                return Err(format!("joined run {joined}, found run {seen}"));
            }
        }
        if verdict == "match" {
            res.map_err(|e| format!("the same input was refused: {e}"))?;
            self.facts.joins.push((seen, seen, input.into()));
            return Ok(());
        }
        match &res {
            Err(e) if e.is_request_mismatch() => {}
            r => return Err(format!("another input: {r:?}")),
        }
        let changed = before != self.mem.snapshot()
            || self.n_drives() != drives
            || handlers != self.handlers_out();
        self.facts
            .refusals
            .push((seen, seen, input.into(), changed));
        Ok(())
    }

    /// Submitter s is given its run's result (what run returns in wait
    /// mode), by the process of its version now.
    async fn give_result(&mut self, s: &str) -> Result<(), String> {
        let mut sb = self.m.sub(s);
        let same = self.m.w.gen == sb.seen;
        // The model gives the result now (the run there has finished, or is
        // another): run returns without any other step. One still waiting
        // once every task waits waits for something the model does not do.
        let k = self.process(&sb.ver).clone();
        let gen = self.sub_gen.get(s).cloned().unwrap_or_default();
        let hooks = k.hooks();
        let task = hooks.spawn(async move { k.hooks().run_result(RUN, &gen).await });
        self.settle().await?;
        if !task.is_finished() {
            task.abort();
            return Err(format!(
                "the submitter of run {} is not given a result, though run {} is there ({})",
                sb.seen, self.m.w.gen, self.m.w.status
            ));
        }
        let res = task.await.map_err(|e| e.to_string())?;
        let from = match &res {
            Ok(out) => {
                let out: String = serde_json::from_str(out).map_err(|e| e.to_string())?;
                let gen = out.split_once('@').map(|(_, g)| g).unwrap_or_default();
                self.gen_of.get(gen).copied().unwrap_or(0)
            }
            Err(e) if e.is_cancelled() => 1, // only run 1 is cancelled
            // The workflow's own result lost, not a call's.
            Err(e) if e.result_lost().is_some_and(|l| l.call.is_none()) => 0,
            Err(e) => return Err(format!("the result: {e}")),
        };
        if from == 0 {
            if same {
                return Err(format!(
                    "run {} is there, but its result was lost: {res:?}",
                    sb.seen
                ));
            }
            sb.st = "lost".into();
            self.m.subs.insert(s.into(), sb);
            return Ok(());
        }
        self.facts.returns.push((sb.seen, from));
        if !same {
            // The model gives an error: the run of seen is gone.
            return Err(format!(
                "GenerationsApart: the submitter of run {} was given run {from}'s result",
                sb.seen
            ));
        }
        sb.st = "returned".into();
        self.m.subs.insert(s.into(), sb);
        Ok(())
    }

    async fn foreign_run(&mut self) -> Result<(), String> {
        let row = self.w_row().await.ok_or("no W")?;
        let input = model_input("big2").to_string();
        self.a
            .hooks()
            .make_call("pay", &input, &slot("big"), RUN, &row.generation)
            .await
            .map_err(|e| e.to_string())?;
        let call = self
            .mem
            .get(&slot("big"))
            .await
            .unwrap()
            .ok_or("no foreign call")?;
        lock(&self.sh).foreign.insert(call.generation.clone());
        self.settle().await?;
        let cg = self.m.next_cg;
        self.cg_gen.insert(cg, call.generation);
        self.m.calls.insert(
            "big".into(),
            MCall {
                cg,
                pgen: self.m.w.gen,
                status: "out".into(),
                orig: "big2".into(),
                dg: "big2".into(),
                legacy: false,
            },
        );
        self.m.handlers.insert(cg, "big".into());
        self.m.next_cg += 1;
        self.m.foreign = true;
        Ok(())
    }

    /// Runs op if enabled: Ok(true), it ran (and the checks held).
    async fn apply(&mut self, op: &Op) -> Result<bool, String> {
        if !self.m.enabled(op) {
            return Ok(false);
        }
        self.step(op).await?;
        let name = op.text();
        self.check_invariants(&name)?;
        self.check_sdk(&name).await?;
        Ok(true)
    }
}

/// The traces of scripts/qualification/tlc-sdk-identity.sh, each required,
/// with how many of their steps the decided rules enable (all, but
/// NoKeepStart's: its run waits for the approval its start input needs).
const TRACES: [(&str, bool, Option<usize>); 21] = [
    ("sdk-identity-completes.json", false, None),
    ("sdk-identity-completes-legacy.json", true, None),
    ("sdk-identity-no-keep-start.json", false, Some(3)),
    ("sdk-identity-no-check-resubmit.json", false, None),
    ("sdk-identity-no-lossless.json", false, None),
    ("sdk-identity-no-version-only-joins.json", false, None),
    ("sdk-identity-no-refuse-leaves-run.json", false, None),
    ("sdk-identity-no-check-call.json", false, None),
    ("sdk-identity-no-keep-digest.json", false, None),
    ("sdk-identity-no-same-gen.json", false, None),
    ("sdk-identity-no-same-gen-always.json", false, None),
    (
        "sdk-identity-no-same-gen-always-same-input.json",
        false,
        None,
    ),
    ("sdk-identity-no-lost-is-unverifiable.json", false, None),
    ("sdk-identity-no-lost-is-unverifiable-own.json", false, None),
    ("sdk-identity-no-legacy-by-format.json", false, None),
    ("sdk-identity-no-legacy-exception.json", true, None),
    ("sdk-identity-no-stop-unverifiable.json", false, None),
    (
        "sdk-identity-no-stop-unverifiable-foreign.json",
        false,
        None,
    ),
    ("sdk-identity-no-check-gen.json", false, None),
    ("sdk-identity-no-check-return-gen.json", false, None),
    (
        "sdk-identity-no-check-return-gen-same-input.json",
        false,
        None,
    ),
];

fn trace(name: &str) -> Vec<Op> {
    let file = common::repo()
        .join("sdk/testdata/models/identity")
        .join(name);
    let b = std::fs::read(&file)
        .unwrap_or_else(|e| panic!("the TLC trace {} is required: {e}", file.display()));
    let ops: Vec<Vec<Value>> = serde_json::from_slice(&b)
        .unwrap_or_else(|e| panic!("the TLC trace {}: {e}", file.display()));
    assert!(
        !ops.is_empty(),
        "the TLC trace {}: no operations",
        file.display()
    );
    ops.into_iter().map(Op).collect()
}

fn run_trace(name: &str, legacy: bool, steps: Option<usize>, ops: &[Op]) {
    let res: Result<(), String> = bubble(async {
        let mut w = World::new(legacy).await?;
        let steps = steps.unwrap_or(ops.len());
        let mut res = Ok(());
        for (i, op) in ops.iter().enumerate() {
            match w.apply(op).await {
                Ok(true) => {}
                Ok(false) => {
                    if i != steps {
                        res = Err(format!(
                            "{op:?} (step {}): not enabled; {steps} steps were to be",
                            i + 1
                        ));
                    } else {
                        println!(
                            "{name}: {op:?} (step {}): not enabled by the decided rules (drive of run 1: {})",
                            i + 1,
                            w.m.drive(1).pc
                        );
                    }
                    break;
                }
                Err(e) => {
                    res = Err(format!("{op:?} (step {}): {e}", i + 1));
                    break;
                }
            }
            if i + 1 == ops.len() && steps != ops.len() {
                res = Err(format!("all {} steps ran; {steps} were to be", ops.len()));
            }
        }
        if res.is_ok() && name.contains("completes") {
            // The positive witness: a replay after a restart took the
            // finished payment's result, and W completed with it.
            let row = w.w_row().await;
            if !w.m.reused || row.as_ref().map(|r| r.status.as_str()) != Some("completed") {
                res = Err(format!(
                    "W did not complete by reusing P: reused {}, {row:?}",
                    w.m.reused
                ));
            }
        }
        w.end().await;
        res
    });
    if let Err(e) = res {
        panic!("{name}: {e}");
    }
}

pub(crate) fn identity_model() {
    let dir = common::repo().join("sdk/testdata/models/identity");
    let files = std::fs::read_dir(&dir)
        .unwrap_or_else(|e| panic!("{}: {e}", dir.display()))
        .filter(|e| {
            e.as_ref()
                .is_ok_and(|e| e.path().extension().is_some_and(|x| x == "json"))
        })
        .count();
    assert_eq!(
        files,
        TRACES.len(),
        "{files} traces in {}, {} replayed here",
        dir.display(),
        TRACES.len()
    );
    let mut failed = Vec::new();
    for (name, legacy, steps) in TRACES {
        let ops = trace(name);
        report(
            &mut failed,
            &format!("identity model: trace {name}"),
            || run_trace(name, legacy, steps, &ops),
        );
    }
    let mut env: Vec<Op> = Vec::new();
    for g in ["1", "2"] {
        for o in ["begin", "approve", "reach", "wait-p", "resume", "complete"] {
            env.push(Op::of(&[o, g]));
        }
    }
    for s in ["s2", "s3"] {
        for (v, i) in [
            ("v1", "big1"),
            ("v2", "big1"),
            ("v1", "big2"),
            ("v1", "small"),
        ] {
            env.push(Op::of(&["submit", s, v, i]));
        }
        env.push(Op::of(&["check", s]));
        env.push(Op::of(&["return", s]));
    }
    env.push(Op::of(&["complete", "3"]));
    env.push(Op::of(&["foreign"]));
    env.push(Op::of(&["corrupt", "big"]));
    env.push(Op::of(&["corrupt", "small"]));
    env.push(Op::of(&["restart"]));
    env.push(Op::of(&["cancel"]));
    env.push(Op::of(&["remove"]));
    let n = seeds();
    let mut steps = 0;
    for seed in 0..n {
        let legacy = seed % 5 == 4;
        let mut rng = Rng::new(seed, 0x99);
        let r = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            bubble(async {
                let mut w = match World::new(legacy).await {
                    Ok(w) => w,
                    Err(e) => panic!("seed {seed} (legacy {legacy}): {e}"),
                };
                let mut done: Vec<String> = Vec::new();
                let mut res = Ok(());
                let mut tries = 0;
                while tries < 200 && done.len() < 14 {
                    tries += 1;
                    let op = &env[rng.below(env.len())];
                    // Operations the model does not enable are skipped, as a
                    // generator over enabled steps would.
                    match w.apply(op).await {
                        Ok(true) => done.push(op.text()),
                        Ok(false) => {}
                        Err(e) => {
                            res = Err(format!(
                                "seed {seed} (legacy {legacy}) after {}: {}: {e}",
                                done.join(", "),
                                op.text()
                            ));
                            break;
                        }
                    }
                }
                w.end().await;
                if let Err(e) = res {
                    panic!("{e}");
                }
                done.len()
            })
        }));
        match r {
            Ok(d) => steps += d,
            Err(p) => {
                failed.push(format!("identity model: seeds: {}", message(&p)));
                println!("the SDK identity model: seeds FAILED");
                break;
            }
        }
    }
    assert!(failed.is_empty(), "{}", failed.join("\n"));
    println!(
        "the SDK identity model replayed: {} traces, {n} seeds, {steps} steps",
        TRACES.len()
    );
}
