//! A run keeps the request it started with (ADR 0099), as the Go SDK's
//! suite (sdk/go/kairotest/identity.go) and its regression tests
//! (identity_review_internal_test.go, identity_review2_internal_test.go)
//! check it, in memory, on tokio's paused time: a run is driven with its own
//! input; a request that reaches it (a submission with its id, a replay
//! reaching a call or a child) is checked with its start information, in the
//! transaction that finds it; one refused changes nothing of the store.
//!
//! Each waits by conditions (`wait_until`, a gate's entry or the result,
//! whichever comes first), not by time: the virtual hour of `wait_until` is a
//! guard against a hang, not a verdict.

mod common;

use common::{id, options, wait_until, Counts, Logged};
use kairo_sdk::canonical::call_id;
use kairo_sdk::testing::Hooks;
use kairo_sdk::*;
use serde::{Serialize, Serializer};
use serde_json::value::RawValue;
use serde_json::Value;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::atomic::{AtomicBool, AtomicI32, AtomicI64, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

const BIG1: u64 = 9007199254740992;
const BIG2: u64 = 9007199254740993;

type Snapshot = BTreeMap<String, MemRun>;
type Then = Box<dyn FnOnce() -> BoxFuture<'static, ()> + Send>;
type TxHook = Arc<dyn Fn(&Result<Option<Changes>, Error>) + Send + Sync>;

fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(|e| e.into_inner())
}

fn ok<T>(v: T) -> Result<T, StepError> {
    Ok(v)
}

fn raw(text: &str) -> Box<RawValue> {
    RawValue::from_string(text.to_string()).expect("JSON")
}

fn refused(e: &Error) -> bool {
    e.is_request_mismatch() || e.is_request_unverifiable()
}

tokio::task_local! {
    /// Marks the reads of the Replay under test: told apart from the reads
    /// of the drives that run beside it.
    static REPLAY_READ: bool;
    /// Marks the transactions and reads of the submission under test: told
    /// apart from what another process, or a drive or a waiter of this one,
    /// does on the id meanwhile.
    static SUBMISSION: bool;
}

fn in_submission() -> bool {
    SUBMISSION.try_with(|v| *v).unwrap_or(false)
}

/// What a TestStore checks of the refused transactions (ADR 0099): the
/// store's writes are serialized, so that what a transaction did is what
/// changed between the snapshots taken around it.
#[derive(Default)]
struct Checks {
    refusals: Vec<String>,
    failures: Vec<String>,
    /// The store when the last refused transaction ended.
    last_refusal: Option<Snapshot>,
    /// Transactions on a run, by id, that found it.
    reached: HashMap<String, usize>,
    /// Gives a new row the digest and its form an older or a broken writer
    /// would.
    rewrite: Option<fn(&mut RunRow)>,
}

/// A MemStore with the checks and the hooks the tests arm.
#[derive(Default)]
struct TestStore {
    mem: Arc<MemStore>,
    serial: tokio::sync::Mutex<()>,
    checks: Mutex<Checks>,
    /// Stops the next transaction on an id before it reads, until released:
    /// (id, entered, release).
    gate: Mutex<Option<(String, CancelToken, CancelToken)>>,
    /// Called in each transaction on an id once its function returned,
    /// before the store commits or rolls back.
    in_tx: Mutex<Option<(String, TxHook)>>,
    /// Once: the transaction on an id reads no run; then another process's
    /// run of the id is committed (then runs), and the transaction fails.
    lose: Mutex<Option<(String, Then)>>,
    /// Once: right after the first committed transaction of the submission
    /// under test (SUBMISSION) on an id that found a run, or (true) right
    /// after its read of it that follows.
    after_found: Mutex<Option<(String, bool, Then)>>,
    found: AtomicBool,
    /// Once: right after the Replay's read of an id.
    on_replay_get: Mutex<Option<(String, Then)>>,
    /// Drives handed over to nobody (a workflow's retry, ADR 0063).
    handed: Mutex<HashSet<String>>,
}

impl TestStore {
    fn new(mem: &Arc<MemStore>) -> Arc<TestStore> {
        Arc::new(TestStore {
            mem: mem.clone(),
            ..Default::default()
        })
    }

    fn checks(&self) -> MutexGuard<'_, Checks> {
        lock(&self.checks)
    }

    fn refused(&self) -> Vec<String> {
        self.checks().refusals.clone()
    }

    fn found(&self, id: &str) -> usize {
        self.checks().reached.get(id).copied().unwrap_or(0)
    }

    fn set_rewrite(&self, f: Option<fn(&mut RunRow)>) {
        self.checks().rewrite = f;
    }

    fn verify(&self) {
        let c = self.checks();
        assert!(
            c.failures.is_empty(),
            "refused transactions changed the store:\n{}",
            c.failures.join("\n")
        );
    }

    /// The store, read with its writes held still.
    async fn snapshot(&self) -> Snapshot {
        let _s = self.serial.lock().await;
        self.mem.snapshot()
    }

    fn handed_over(&self, id: &str) -> bool {
        lock(&self.handed).contains(id)
    }
}

fn take_if<T>(slot: &Mutex<Option<T>>, matches: impl Fn(&T) -> bool) -> Option<T> {
    let mut s = lock(slot);
    if s.as_ref().is_some_and(matches) {
        return s.take();
    }
    None
}

impl Store for TestStore {
    fn init(&self) -> BoxFuture<'_, Result<(), Error>> {
        self.mem.init()
    }
    fn with_run<'a>(
        &'a self,
        id: &'a str,
        f: &'a mut RunFn<'_>,
    ) -> BoxFuture<'a, Result<(), Error>> {
        Box::pin(async move {
            if let Some((_, entered, release)) = take_if(&self.gate, |g| g.0 == id) {
                entered.cancel();
                release.cancelled().await;
            }
            if let Some((_, then)) = take_if(&self.lose, |l| l.0 == id) {
                f(None)?;
                then().await;
                return Err(Error::Store(
                    "duplicate key value violates unique constraint".into(),
                ));
            }
            let in_tx = lock(&self.in_tx)
                .as_ref()
                .filter(|h| h.0 == id)
                .map(|h| h.1.clone());
            let serial = self.serial.lock().await;
            let before = self.mem.snapshot();
            let rewrite = self.checks().rewrite;
            let mut refusal = None;
            let mut found = false;
            let res = {
                let mut g = |row: Option<&RunRow>| {
                    let mut out = f(row);
                    if let Err(e) = &out {
                        if refused(e) {
                            refusal = Some(e.clone());
                        }
                    }
                    found = row.is_some();
                    if let (Ok(Some(ch)), None, Some(rw)) = (&mut out, row, rewrite) {
                        if let Some(r) = &mut ch.row {
                            rw(r);
                        }
                    }
                    if let Some(h) = &in_tx {
                        h(&out);
                    }
                    out
                };
                self.mem.with_run(id, &mut g).await
            };
            {
                let mut c = self.checks();
                if found {
                    *c.reached.entry(id.to_string()).or_insert(0) += 1;
                }
                if let Some(e) = refusal {
                    let after = self.mem.snapshot();
                    c.refusals.push(id.to_string());
                    if before != after {
                        c.failures
                            .push(format!("{id} ({e}):\nbefore {before:?}\nafter  {after:?}"));
                    }
                    c.last_refusal = Some(after);
                }
            }
            drop(serial);
            if res.is_ok() && found && in_submission() {
                if let Some((_, _, then)) = take_if(&self.after_found, |h| h.0 == id && !h.1) {
                    then().await;
                } else if lock(&self.after_found).as_ref().is_some_and(|h| h.0 == id) {
                    self.found.store(true, Ordering::SeqCst);
                }
            }
            res
        })
    }
    fn get<'a>(&'a self, id: &'a str) -> BoxFuture<'a, Result<Option<RunRow>, Error>> {
        Box::pin(async move {
            let r = self.mem.get(id).await;
            if self.found.load(Ordering::SeqCst) && in_submission() {
                if let Some((_, _, then)) = take_if(&self.after_found, |h| h.0 == id && h.1) {
                    then().await;
                }
            }
            if REPLAY_READ.try_with(|v| *v).unwrap_or(false) {
                if let Some((_, then)) = take_if(&self.on_replay_get, |h| h.0 == id) {
                    then().await;
                }
            }
            r
        })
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
        Box::pin(async move {
            let _s = self.serial.lock().await;
            self.mem.renew_leases(owner, until, drives).await
        })
    }
    fn expire_leases<'a>(&'a self, owner: &'a str, now: i64) -> BoxFuture<'a, Result<(), Error>> {
        Box::pin(async move {
            let _s = self.serial.lock().await;
            self.mem.expire_leases(owner, now).await
        })
    }
    fn hand_over(&self, l: LeaseRow) -> BoxFuture<'_, Result<(), Error>> {
        Box::pin(async move {
            let _s = self.serial.lock().await;
            let (run, nobody) = (l.run.clone(), l.act == 0 && l.owner.is_empty());
            self.mem.hand_over(l).await?;
            if nobody {
                lock(&self.handed).insert(run);
            }
            Ok(())
        })
    }
    fn next_wake(&self) -> BoxFuture<'_, Result<Option<i64>, Error>> {
        self.mem.next_wake()
    }
    fn remove_finished(&self, cutoff: i64, limit: usize) -> BoxFuture<'_, Result<usize, Error>> {
        Box::pin(async move {
            let _s = self.serial.lock().await;
            self.mem.remove_finished(cutoff, limit).await
        })
    }
    fn claim_drive(&self, l: LeaseRow, now: i64) -> BoxFuture<'_, Result<bool, Error>> {
        Box::pin(async move {
            let _s = self.serial.lock().await;
            self.mem.claim_drive(l, now).await
        })
    }
    fn end_drive(&self, l: LeaseRow, now: i64, resume: bool) -> BoxFuture<'_, Result<(), Error>> {
        Box::pin(async move {
            let _s = self.serial.lock().await;
            self.mem.end_drive(l, now, resume).await
        })
    }
    fn close(&self) -> BoxFuture<'_, Result<(), Error>> {
        Box::pin(async { Ok(()) })
    }
}

/// A clock moved by the test (unix ms).
fn manual_clock() -> (NowFn, Arc<AtomicI64>) {
    let c = Arc::new(AtomicI64::new(1_700_000_000_000));
    let now: NowFn = {
        let c = c.clone();
        Arc::new(move || c.load(Ordering::SeqCst))
    };
    (now, c)
}

fn paused_clock() -> (NowFn, Arc<AtomicI64>) {
    let skew = Arc::new(AtomicI64::new(0));
    (common::clock(skew.clone()), skew)
}

async fn open_with(store: Arc<dyn Store>, now: &NowFn, f: impl FnOnce(&mut Options)) -> Kairo {
    let mut o = options(store, now);
    f(&mut o);
    Kairo::open(o).await.expect("open")
}

fn suspend(o: &mut Options) {
    o.mode = Mode::Suspend;
}

fn with(id_: &str, parent: Option<&str>) -> RunOptions {
    RunOptions {
        id: Some(id_.into()),
        parent: parent.map(str::to_string),
        ..Default::default()
    }
}

#[track_caller]
fn mismatch_on<T: std::fmt::Debug>(r: Result<T, Error>, run: &str, differs: &[&str]) {
    match r {
        Err(e) => match e.request_mismatch() {
            Some(m) if m.run_id == run && m.differs == differs => {
                assert_eq!(RequestMismatchError::KIND, "request_mismatch");
            }
            _ => panic!("want a mismatch of {run} in {differs:?}: {e}"),
        },
        Ok(v) => panic!("want a mismatch of {run} in {differs:?}: {v:?}"),
    }
}

/// The runs of root's tree in s.
fn tree(s: &Snapshot, root: &str) -> Vec<RunRow> {
    let mut ids = vec![root.to_string()];
    let mut i = 0;
    while i < ids.len() {
        let kids: Vec<String> = s
            .values()
            .filter(|r| r.row.parent == ids[i])
            .map(|r| r.row.id.clone())
            .collect();
        ids.extend(kids);
        i += 1;
    }
    ids.iter()
        .filter_map(|id| s.get(id).map(|r| r.row.clone()))
        .collect()
}

#[track_caller]
fn digested(s: &Snapshot, root: &str) {
    let rows = tree(s, root);
    assert!(!rows.is_empty(), "no run {root}");
    for r in rows {
        let d = r.input_digest.clone().unwrap_or_default();
        assert!(
            r.input_digest_version == 1
                && d.len() == 64
                && d.bytes()
                    .all(|c| c.is_ascii_digit() || (b'a'..=b'f').contains(&c)),
            "run {} ({}) keeps no digest: {:?}",
            r.id,
            r.plan,
            r.input_digest
        );
    }
}

/// The rows of root's tree keep the form and digest they were made with,
/// however often they were written since: a row of the form before is not
/// given one.
#[track_caller]
fn forms_kept(s: &Snapshot, root: &str, made: fn(&mut RunRow)) {
    for r in tree(s, root) {
        let mut want = r.clone();
        made(&mut want);
        assert!(
            r.input_digest_version == want.input_digest_version
                && r.input_digest == want.input_digest,
            "run {} ({}, {} events): form {} digest {:?}",
            r.id,
            r.plan,
            r.seq,
            r.input_digest_version,
            r.input_digest
        );
    }
}

/// A row as an SDK before ADR 0099 writes it: form 0, no digest.
fn legacy(r: &mut RunRow) {
    r.input_digest_version = 0;
    r.input_digest = None;
}

/// The digest of the rows a workflow's drive makes (its calls and children)
/// broken, not of the workflow submitted.
fn malformed_calls(r: &mut RunRow) {
    if !r.parent.is_empty() {
        r.input_digest = Some("not-a-digest".into());
    }
}

fn without_drive(s: &Snapshot) -> Snapshot {
    s.iter()
        .map(|(k, v)| {
            let mut v = v.clone();
            v.leases.remove(&0);
            (k.clone(), v)
        })
        .collect()
}

// ---- the suite (sdk/go/kairotest/identity.go) ----

/// Submissions of one id at once, each with another input: one makes the
/// run; each of the others is checked with it, in the transaction that
/// found it, and refused (ADR 0099, decision 2). The run keeps the input it
/// was made with.
#[tokio::test(start_paused = true)]
async fn concurrent_submissions() {
    let mem = Arc::new(MemStore::new());
    let s = TestStore::new(&mem);
    let (now, _) = paused_clock();
    let mut ks = Vec::new();
    for owner in ["k1", "k2"] {
        let k = open_with(s.clone(), &now, |o| o.owner = Some(owner.into())).await;
        k.workflow(
            "hold",
            |ctx: Context, input: String| async move {
                let p: String = ctx.wait_for("go").await?;
                Ok(input + &p)
            },
            WorkflowOptions::default(),
        );
        k.start().await.unwrap();
        ks.push(k);
    }
    let n = 6;
    let tasks: Vec<_> = (0..n)
        .map(|i| {
            let k = ks[i % 2].clone();
            tokio::spawn(async move { k.submit("hold", &format!("in-{i}"), id("same")).await })
        })
        .collect();
    let mut winner = None;
    for (i, t) in tasks.into_iter().enumerate() {
        match t.await.unwrap() {
            Ok(_) => {
                assert!(winner.is_none(), "both {winner:?} and {i} submitted");
                winner = Some(i);
            }
            r => mismatch_on(r, "same", &["input"]),
        }
    }
    let winner = winner.expect("none submitted");
    assert!(s.refused().len() >= n - 1, "refused {:?}", s.refused());
    s.verify();
    let want = format!("in-{winner}");
    ks[1 - winner % 2]
        .submit("hold", &want, id("same"))
        .await
        .expect("the winner's request again");
    ks[winner % 2].signal("same", "go", "!").await.unwrap();
    let out: String = ks[winner % 2].await_("same").await.unwrap();
    assert_eq!(out, want.clone() + "!");
    digested(&mem.snapshot(), "same");
    for k in ks {
        k.close().await.unwrap();
    }
}

/// A run waiting for an approval its input needs: a submission of its id
/// with another input is refused and changes nothing; one of the same input
/// through a process whose current version needs no approval joins it, and
/// the run goes on with its own version and input, still waiting. The
/// approval is not skipped (#211; ADR 0099, decision 1).
#[tokio::test(start_paused = true)]
async fn approval_is_not_skipped() {
    let mem = Arc::new(MemStore::new());
    let s = TestStore::new(&mem);
    let (now, _) = paused_clock();
    let paid = Arc::new(AtomicI32::new(0));
    let approval = |paid: Arc<AtomicI32>| {
        move |ctx: Context, input: String| {
            let paid = paid.clone();
            async move {
                if input == "approval-required" {
                    let _: String = ctx.wait_for("approve").await?;
                }
                paid.fetch_add(1, Ordering::SeqCst);
                Ok(format!("v1:{input}"))
            }
        }
    };
    let k1 = open_with(s.clone(), &now, suspend).await;
    k1.workflow(
        "pay",
        approval(paid.clone()),
        WorkflowOptions {
            version: "v1".into(),
            ..Default::default()
        },
    );
    k1.start().await.unwrap();
    // A process of v2 (no approval), that still drives v1's runs.
    let k2 = open_with(s.clone(), &now, suspend).await;
    k2.workflow(
        "pay",
        approval(paid.clone()),
        WorkflowOptions {
            version: "v1".into(),
            draining: true,
        },
    );
    let p2 = paid.clone();
    k2.workflow(
        "pay",
        move |_ctx: Context, input: String| {
            let p2 = p2.clone();
            async move {
                p2.fetch_add(1, Ordering::SeqCst);
                Ok(format!("v2:{input}"))
            }
        },
        WorkflowOptions {
            version: "v2".into(),
            ..Default::default()
        },
    );
    k2.start().await.unwrap();
    let r = k1
        .run::<String, _>("pay", "approval-required", id("r"))
        .await;
    assert!(matches!(&r, Err(e) if e.is_suspended()), "the run: {r:?}");
    for k in [&k1, &k2] {
        let before = s.snapshot().await;
        mismatch_on(
            k.run::<String, _>("pay", "other", id("r")).await,
            "r",
            &["input"],
        );
        assert_eq!(
            before,
            s.snapshot().await,
            "a refused submission changed the run"
        );
    }
    // The same input, through v2: joins, driven by v1 with its input.
    let r = k2
        .run::<String, _>("pay", "approval-required", id("r"))
        .await;
    assert!(
        matches!(&r, Err(e) if e.is_suspended()),
        "joining through v2: {r:?}"
    );
    let ri = k2.get("r").await.unwrap();
    assert_eq!(
        (
            ri.status.as_str(),
            ri.version.as_str(),
            paid.load(Ordering::SeqCst)
        ),
        ("running", "v1", 0),
        "the run after joining"
    );
    k1.signal("r", "approve", "yes").await.unwrap();
    // The approval drives it on (in k1); then its result is the run's.
    wait_until(|| {
        mem.snapshot()
            .get("r")
            .is_some_and(|r| r.row.status == "completed")
    })
    .await;
    let out = k2
        .run::<String, _>("pay", "approval-required", id("r"))
        .await
        .unwrap();
    assert_eq!(out, "v1:approval-required");
    assert_eq!(paid.load(Ordering::SeqCst), 1);
    assert_eq!(s.refused().len(), 2, "refused {:?}", s.refused());
    s.verify();
    digested(&mem.snapshot(), "r");
    k1.close().await.unwrap();
    k2.close().await.unwrap();
}

/// 9007199254740992 and 9007199254740993 are one call id (its canonical
/// form is a JavaScript number's), but two requests (ADR 0099, decision 3):
/// a submission with the other is refused, one with the same value written
/// otherwise joins.
#[tokio::test(start_paused = true)]
async fn call_id_collision() {
    let mem = Arc::new(MemStore::new());
    let s = TestStore::new(&mem);
    let (now, _) = paused_clock();
    let k = open_with(s.clone(), &now, |_| {}).await;
    let paid = Arc::new(Counts::default());
    let p = paid.clone();
    k.action(
        "pay",
        Effect::Real,
        move |_t, amount: u64| {
            p.add(&amount.to_string());
            async move { ok(format!("paid {amount}")) }
        },
        ActionOptions::default(),
    );
    k.workflow(
        "order",
        |ctx: Context, amount: u64| async move { ctx.call::<String, _>("pay", &amount).await },
        WorkflowOptions::default(),
    );
    k.start().await.unwrap();
    let out = k.run::<String, _>("order", &BIG1, id("o")).await.unwrap();
    assert_eq!(out, "paid 9007199254740992");
    mismatch_on(
        k.run::<String, _>("order", &BIG2, id("o")).await,
        "o",
        &["input"],
    );
    for same in [
        "9007199254740992",
        "9.007199254740992e15",
        "9007199254740992.000",
    ] {
        let out = k
            .run::<String, _>("order", &raw(same), id("o"))
            .await
            .unwrap_or_else(|e| panic!("{same} again: {e}"));
        assert_eq!(out, "paid 9007199254740992", "{same} again");
    }
    assert_eq!(
        (paid.get("9007199254740992"), paid.get("9007199254740993")),
        (1, 0)
    );
    s.verify();
    digested(&mem.snapshot(), "o");
    k.close().await.unwrap();
}

/// A process whose drives, retried (ADR 0063), are taken up once the test
/// moves the clock past the lease.
struct Replayed {
    k: Kairo,
    store: Arc<TestStore>,
    mem: Arc<MemStore>,
    clock: Arc<AtomicI64>,
    logged: Arc<Logged>,
}

impl Replayed {
    async fn open() -> Replayed {
        let mem = Arc::new(MemStore::new());
        let store = TestStore::new(&mem);
        let (now, clock) = manual_clock();
        let logged = Arc::new(Logged::default());
        let k = open_with(store.clone(), &now, |o| {
            o.lease = Duration::from_millis(50);
            o.logger = Some(logged.logger());
        })
        .await;
        Replayed {
            k,
            store,
            mem,
            clock,
            logged,
        }
    }

    /// Waits until the drive of id was handed over.
    async fn handed(&self, id: &str) {
        let s = self.store.clone();
        let id2 = id.to_string();
        wait_until(move || s.handed_over(&id2)).await;
        lock(&self.store.handed).remove(id);
    }

    /// Moves the clock past the lease: the drive handed over is taken up.
    fn expire(&self) {
        self.clock.fetch_add(100, Ordering::SeqCst);
    }
}

/// A replay reaching a call or a child workflow made for another request
/// (a workflow that reads its amount from outside its record, the replay
/// with the other integer of one call id) neither goes on with it nor uses
/// its result: the drive stops, as one that left its record, with nothing
/// made; the workflow is not failed, and goes on once its replay asks for
/// what was made (ADR 0084, 0099). Rows written before the digest (legacy)
/// are checked by the input they keep; a digest that is malformed cannot be
/// checked, and stops the drive too.
#[tokio::test(start_paused = true)]
async fn reached_request_is_checked() {
    struct Case {
        name: &'static str,
        child: bool,
        rewrite: Option<fn(&mut RunRow)>,
        replay: u64,
        stuck: &'static str,
    }
    let differs = "started for another request: its input differs";
    let cases = [
        Case {
            name: "call",
            child: false,
            rewrite: None,
            replay: BIG2,
            stuck: differs,
        },
        Case {
            name: "child",
            child: true,
            rewrite: None,
            replay: BIG2,
            stuck: differs,
        },
        Case {
            name: "legacy-call",
            child: false,
            rewrite: Some(legacy),
            replay: BIG2,
            stuck: differs,
        },
        Case {
            name: "legacy-child",
            child: true,
            rewrite: Some(legacy),
            replay: BIG2,
            stuck: differs,
        },
        // Malformed: the same amount cannot be checked either.
        Case {
            name: "malformed-call",
            child: false,
            rewrite: Some(malformed_calls),
            replay: BIG1,
            stuck: "its input digest is malformed",
        },
        Case {
            name: "malformed-child",
            child: true,
            rewrite: Some(malformed_calls),
            replay: BIG1,
            stuck: "its input digest is malformed",
        },
    ];
    for tc in cases {
        let rid = format!("reach-{}", tc.name);
        let r = Replayed::open().await;
        r.store.set_rewrite(tc.rewrite);
        let k = r.k.clone();
        let paid = Arc::new(Counts::default());
        let p = paid.clone();
        k.action(
            "pay",
            Effect::Real,
            move |_t, amount: u64| {
                p.add(&amount.to_string());
                async move { ok(format!("paid {amount}")) }
            },
            ActionOptions::default(),
        );
        k.workflow(
            "kid",
            |ctx: Context, amount: u64| async move { ctx.call::<String, _>("pay", &amount).await },
            WorkflowOptions::default(),
        );
        let amount = Arc::new(AtomicU64::new(BIG1));
        let drives = Arc::new(AtomicI32::new(0));
        let (a, d, child) = (amount.clone(), drives.clone(), tc.child);
        k.workflow(
            "w",
            move |ctx: Context, _: ()| {
                let (a, d) = (a.clone(), d.clone());
                async move {
                    let amount = a.load(Ordering::SeqCst);
                    let out = if child {
                        ctx.child::<String, _>("kid", &amount).await
                    } else {
                        ctx.call::<String, _>("pay", &amount).await
                    };
                    // Even caught, it stops.
                    if d.fetch_add(1, Ordering::SeqCst) == 0 {
                        return Err(Error::retry_workflow(Error::msg("replay me")));
                    }
                    out
                }
            },
            WorkflowOptions::default(),
        );
        k.start().await.unwrap();
        let res = tokio::spawn({
            let (k, rid) = (k.clone(), rid.clone());
            async move { k.run::<String, _>("w", &(), id(&rid)).await }
        });
        r.handed(&rid).await;
        amount.store(tc.replay, Ordering::SeqCst);
        r.expire();
        let (logged, stuck) = (r.logged.clone(), tc.stuck);
        wait_until(move || logged.has(stuck)).await;
        let s = r.store.clone();
        wait_until(move || !s.refused().is_empty()).await;
        // The drive stops: once it is handed over, nothing of the tree
        // changed since the refusal but its drive lease.
        r.handed(&rid).await;
        let refusal = r
            .store
            .checks()
            .last_refusal
            .clone()
            .expect("no refusal of the tree");
        assert_eq!(
            without_drive(&refusal),
            without_drive(&r.store.snapshot().await),
            "{}: the stopped drive changed the tree",
            tc.name
        );
        let info = k.get(&rid).await.unwrap();
        assert!(
            !info.finished(),
            "{}: the stopped workflow: {info:?}",
            tc.name
        );
        assert_eq!(
            (paid.get("9007199254740992"), paid.get("9007199254740993")),
            (1, 0)
        );
        r.store.set_rewrite(None);
        amount.store(BIG1, Ordering::SeqCst); // the replay asks for what was made
        r.expire();
        if tc.rewrite.is_some() && tc.replay == BIG1 {
            // What cannot be checked stays so: the workflow is left to be
            // cancelled.
            k.cancel(&rid).await.unwrap();
            let out = res.await.unwrap();
            assert!(
                matches!(&out, Err(e) if e.is_cancelled()),
                "{}: {out:?}",
                tc.name
            );
        } else {
            let out = res.await.unwrap();
            assert_eq!(
                out.as_deref().map_err(|e| e.to_string()),
                Ok("paid 9007199254740992"),
                "{}",
                tc.name
            );
        }
        // Written again and again since, its rows keep the form and digest
        // they were made with.
        let snap = r.mem.snapshot();
        match tc.rewrite {
            Some(f) => forms_kept(&snap, &rid, f),
            None => digested(&snap, &rid),
        }
        assert_eq!(
            (paid.get("9007199254740992"), paid.get("9007199254740993")),
            (1, 0)
        );
        r.store.verify();
        k.close().await.unwrap();
    }
}

/// A run of an id whose earlier run's tree was removed is another: a
/// submission is checked with the run there now (ADR 0097, 0099).
#[tokio::test(start_paused = true)]
async fn generations_swap() {
    let mem = Arc::new(MemStore::new());
    let s = TestStore::new(&mem);
    let (now, skew) = paused_clock();
    let k = open_with(s.clone(), &now, |o| {
        o.keep_finished = Some(Duration::from_secs(60))
    })
    .await;
    k.workflow(
        "echo",
        |_ctx: Context, input: String| async move { Ok(format!("echo {input}")) },
        WorkflowOptions::default(),
    );
    k.start().await.unwrap();
    assert_eq!(
        k.run::<String, _>("echo", "first", id("g")).await.unwrap(),
        "echo first"
    );
    let first = mem.get("g").await.unwrap().expect("run 1");
    skew.store(120_000, Ordering::SeqCst);
    k.tick().await.unwrap();
    assert!(
        k.get("g").await.unwrap_err().is_unknown_run(),
        "run 1 was not removed"
    );
    assert_eq!(
        k.run::<String, _>("echo", "second", id("g")).await.unwrap(),
        "echo second"
    );
    let second = mem.get("g").await.unwrap().expect("run 2");
    assert!(second.generation != first.generation && second.input_digest != first.input_digest);
    mismatch_on(
        k.run::<String, _>("echo", "first", id("g")).await,
        "g",
        &["input"],
    );
    assert_eq!(
        k.run::<String, _>("echo", "second", id("g")).await.unwrap(),
        "echo second"
    );
    s.verify();
    k.close().await.unwrap();
}

/// A real call that finished is not made again by a replay in another
/// process after this one stopped: its record is checked (by its digest,
/// or a row written before the digest by the input it keeps), and its
/// result used (ADR 0050, 0099).
#[tokio::test(start_paused = true)]
async fn confirmed_result_reused() {
    for old in [false, true] {
        let rid = format!("reuse-{old}");
        let mem = Arc::new(MemStore::new());
        let s = TestStore::new(&mem);
        if old {
            s.set_rewrite(Some(legacy));
        }
        let (now, _) = paused_clock();
        let paid = Arc::new(Counts::default());
        let pay_id = Arc::new(Mutex::new(String::new()));
        let define = |k: &Kairo| {
            let (p, pid) = (paid.clone(), pay_id.clone());
            k.action(
                "pay",
                Effect::Real,
                move |tc: TaskContext, amount: u64| {
                    p.add(&amount.to_string());
                    *lock(&pid) = tc.run_id.clone();
                    async move { ok(format!("paid {amount}")) }
                },
                ActionOptions::default(),
            );
            k.workflow(
                "order",
                |ctx: Context, amount: u64| async move {
                    let r: String = ctx.call("pay", &amount).await?;
                    let go: String = ctx.wait_for("go").await?;
                    Ok(format!("{r} {go}"))
                },
                WorkflowOptions::default(),
            );
        };
        let k1 = open_with(s.clone(), &now, |o| o.owner = Some("p1".into())).await;
        define(&k1);
        k1.start().await.unwrap();
        k1.submit("order", &BIG2, id(&rid)).await.unwrap();
        let mem2 = mem.clone();
        let rid2 = rid.clone();
        wait_until(move || {
            mem2.snapshot()
                .values()
                .any(|r| r.row.parent == rid2 && r.row.plan == "kairo.wait/go")
        })
        .await;
        k1.close().await.unwrap();
        s.set_rewrite(None); // the process after: of this SDK
        let pay = lock(&pay_id).clone();
        let before = s.found(&pay);
        let logged = Arc::new(Logged::default());
        let k2 = open_with(s.clone(), &now, |o| {
            o.owner = Some("p1".into());
            o.logger = Some(logged.logger());
        })
        .await;
        define(&k2);
        k2.start().await.unwrap();
        k2.signal(&rid, "go", "ok").await.unwrap();
        // It finishes, or its replay stops (refused): not waited for.
        let (mem2, rid2, l2) = (mem.clone(), rid.clone(), logged.clone());
        wait_until(move || {
            mem2.snapshot()
                .get(&rid2)
                .is_some_and(|r| r.row.status == "completed")
                || l2.has("cannot go on")
        })
        .await;
        assert!(!logged.has("cannot go on"), "the replay stopped");
        let out: String = k2.await_(&rid).await.unwrap();
        assert_eq!(out, "paid 9007199254740993 ok");
        assert!(
            s.found(&pay) > before,
            "the replay did not reach the call {pay}"
        );
        assert_eq!(
            (paid.get("9007199254740993"), paid.get("9007199254740992")),
            (1, 0)
        );
        assert!(s.refused().is_empty(), "refused {:?}", s.refused());
        if old {
            // Finished by this SDK: still rows of the form before.
            forms_kept(&mem.snapshot(), &rid, legacy);
        } else {
            digested(&mem.snapshot(), &rid);
        }
        k2.close().await.unwrap();
    }
}

/// A run made before the digest (by an older SDK) is checked by the input
/// it keeps: a submission of the same request joins it, one of another is
/// refused; a digest that is malformed cannot be checked (ADR 0099).
#[tokio::test(start_paused = true)]
async fn rows_without_digest() {
    fn form_1_none(r: &mut RunRow) {
        r.input_digest_version = 1;
        r.input_digest = None;
    }
    fn form_1_malformed(r: &mut RunRow) {
        r.input_digest_version = 1;
        r.input_digest = Some("Z".repeat(64));
    }
    fn form_0_digest(r: &mut RunRow) {
        r.input_digest_version = 0;
        r.input_digest = Some("a".repeat(64));
    }
    fn form_2(r: &mut RunRow) {
        r.input_digest_version = 2;
        r.input_digest = Some("a".repeat(64));
    }
    type Rewrite = fn(&mut RunRow);
    let cases: [(&str, Rewrite); 5] = [
        ("legacy", legacy),
        ("form 1 without a digest", form_1_none),
        ("form 1 malformed", form_1_malformed),
        ("form 0 with a digest", form_0_digest),
        ("unknown form", form_2),
    ];
    for (name, rewrite) in cases {
        let rid = format!("old-{}", name.replace(' ', "-"));
        let mem = Arc::new(MemStore::new());
        let s = TestStore::new(&mem);
        s.set_rewrite(Some(rewrite));
        let (now, _) = paused_clock();
        let k = open_with(s.clone(), &now, suspend).await;
        k.workflow(
            "hold",
            |ctx: Context, _: Value| async move { ctx.wait_for::<String>("go").await },
            WorkflowOptions::default(),
        );
        k.start().await.unwrap();
        k.submit("hold", &raw("{\"b\":1,\"a\":[1.50, \"x\"]}"), id(&rid))
            .await
            .unwrap();
        s.set_rewrite(None);
        forms_kept(&mem.snapshot(), &rid, rewrite);
        // The same request, written otherwise.
        let same = raw("{\"a\":[15e-1,\"\\u0078\"],\"b\":1.0}");
        let before;
        if name == "legacy" {
            let r = k.run::<String, _>("hold", &same, id(&rid)).await;
            assert!(
                matches!(&r, Err(e) if e.is_suspended()),
                "the same request: {r:?}"
            );
            before = s.snapshot().await;
            mismatch_on(
                k.run::<String, _>("hold", &raw("{\"a\":1,\"b\":1}"), id(&rid))
                    .await,
                &rid,
                &["input"],
            );
            // Joined, driven, and written since: still of the form before,
            // its digest not written back.
            forms_kept(&mem.snapshot(), &rid, rewrite);
        } else {
            before = s.snapshot().await;
            match k.run::<String, _>("hold", &same, id(&rid)).await {
                Err(e) if e.request_unverifiable().is_some_and(|u| u.run_id == rid) => {
                    assert_eq!(RequestUnverifiableError::KIND, "request_unverifiable");
                }
                r => panic!("{name}: the same request: {r:?}"),
            }
        }
        assert_eq!(before, s.snapshot().await, "{name}: the run changed");
        k.get(&rid).await.expect("it is still read");
        s.verify();
        k.close().await.unwrap();
    }
}

/// A submission that joins a run with the same input written otherwise does
/// not drive it with its own text: the run goes on with the JSON text of
/// its start, whoever drives it (ADR 0099, decision 1).
#[tokio::test(start_paused = true)]
async fn driven_with_its_own_input() {
    let mem = Arc::new(MemStore::new());
    let (now, clock) = manual_clock();
    let k = open_with(mem.clone(), &now, |o| {
        o.mode = Mode::Suspend;
        o.lease = Duration::from_secs(60);
    })
    .await;
    let drives = Arc::new(AtomicI32::new(0));
    let inputs = Arc::new(Mutex::new(Vec::<String>::new()));
    let (d, ins) = (drives.clone(), inputs.clone());
    k.workflow(
        "raw",
        move |_ctx: Context, input: Box<RawValue>| {
            let (d, ins) = (d.clone(), ins.clone());
            async move {
                lock(&ins).push(input.get().to_string());
                if d.fetch_add(1, Ordering::SeqCst) == 0 {
                    return Err(Error::retry_workflow(Error::msg("drive me again")));
                }
                Ok(input.get().to_string())
            }
        },
        WorkflowOptions::default(),
    );
    k.start().await.unwrap();
    let started = "{\"n\":1.0,\"s\":\"\\u0041\"}";
    let r = k.run::<String, _>("raw", &raw(started), id("own")).await;
    assert!(
        matches!(&r, Err(e) if e.is_suspended()),
        "the first drive: {r:?}"
    );
    clock.fetch_add(120_000, Ordering::SeqCst); // its lease, given up, expires
    let out = k
        .run::<String, _>("raw", &raw("{\"s\":\"A\",\"n\":1}"), id("own"))
        .await;
    // Every drive after the first is of the run's own input; one more may
    // have begun meanwhile (the retry the first asked for).
    assert!(
        matches!(&out, Ok(o) if o == started) && drives.load(Ordering::SeqCst) >= 2,
        "driven by the submission that joined: {out:?} ({} drives)",
        drives.load(Ordering::SeqCst)
    );
    for (i, input) in lock(&inputs).iter().enumerate() {
        assert_eq!(
            input,
            started,
            "drive {} was not given the start input",
            i + 1
        );
    }
    k.close().await.unwrap();
}

// ---- the regressions of #216's reviews (ADR 0099, stage 3 §8.3) ----

/// 1. A submission checked with a finished run is given that run's result,
/// or none: if, right after its check (or the read that follows it), the
/// run's tree is removed and another run of the id finishes with another
/// input, run does not return that run's result: the run it was checked
/// with finished, and its result is no longer kept (ResultLost, of the
/// workflow's own result). The swap follows the submission under test
/// only: with `others_first`, other submissions and reads of the id come
/// before it, and the swap waits for it.
#[tokio::test(start_paused = true)]
async fn result_is_of_the_run_checked() {
    let mut failed = Vec::new();
    for (mode, after_read, others_first) in [
        (Mode::Wait, false, false),
        (Mode::Suspend, false, false),
        (Mode::Wait, true, false),
        (Mode::Suspend, true, false),
        (Mode::Wait, false, true),
        (Mode::Suspend, false, true),
        (Mode::Wait, true, true),
        (Mode::Suspend, true, true),
    ] {
        let rid = format!("checked-{mode:?}-{after_read}-{others_first}");
        let mem = Arc::new(MemStore::new());
        let s = TestStore::new(&mem);
        let (now, _) = paused_clock();
        let define = |k: &Kairo| {
            k.workflow(
                "echo",
                |_ctx: Context, input: String| async move { Ok(format!("echo {input}")) },
                WorkflowOptions::default(),
            );
        };
        let k = open_with(s.clone(), &now, |o| o.mode = mode).await;
        define(&k);
        k.start().await.unwrap();
        let other = open_with(mem.clone(), &now, |o| o.mode = mode).await;
        define(&other);
        other.start().await.unwrap();
        assert_eq!(
            k.run::<String, _>("echo", "first", id(&rid)).await.unwrap(),
            "echo first"
        );
        let replaced = Arc::new(AtomicBool::new(false));
        let then: Then = {
            let (mem, other, rid, now, replaced) = (
                mem.clone(),
                other.clone(),
                rid.clone(),
                now.clone(),
                replaced.clone(),
            );
            Box::new(move || {
                Box::pin(async move {
                    // Run 1's tree removed; run 2 of the id, of another
                    // input, made and finished by another process.
                    mem.remove_finished(now() + 3_600_000, 100).await.unwrap();
                    let out = other.run::<String, _>("echo", "second", id(&rid)).await;
                    assert_eq!(out.unwrap(), "echo second", "run 2");
                    replaced.store(true, Ordering::SeqCst);
                })
            })
        };
        *lock(&s.after_found) = Some((rid.clone(), after_read, then));
        if others_first {
            // Another process's submission and reads, and this one's, of the
            // id: each finds run 1, and is given its result.
            let joined = other.run::<String, _>("echo", "first", id(&rid)).await;
            let read = k.get(&rid).await.map(|r| r.status);
            let mine = k.run::<String, _>("echo", "first", id(&rid)).await;
            if replaced.load(Ordering::SeqCst) {
                failed.push(format!("{rid}: replaced before the submission under test"));
            }
            if joined.as_deref().ok() != Some("echo first")
                || mine.as_deref().ok() != Some("echo first")
                || read.as_deref().ok() != Some("completed")
            {
                failed.push(format!(
                    "{rid}: before the swap: {joined:?}, {mine:?}, {read:?}"
                ));
            }
        }
        let out = SUBMISSION
            .scope(true, k.run::<String, _>("echo", "first", id(&rid)))
            .await;
        // Each case is judged, and all are reported.
        if !replaced.load(Ordering::SeqCst) {
            failed.push(format!("{rid}: the run was not replaced"));
        } else {
            match &out {
                Err(Error::ResultLost(l)) if l.workflow == rid && l.call.is_none() => {}
                _ => failed.push(format!("{rid}: the submission checked with run 1: {out:?}")),
            }
        }
        k.close().await.unwrap();
        other.close().await.unwrap();
    }
    assert!(failed.is_empty(), "{}", failed.join("\n"));
}

/// 1, of a call: waiting for a call, a drive takes its outcome only:
/// another run of the call's id, made while it waited, is not it (ADR 0097,
/// 0099). The call's result is lost, told apart from the workflow's own: the
/// call is not made again, the workflow is not failed, and the drive stops
/// as one that left its record, logged once, and is replayed only a lease
/// period later (ADR 0084).
#[tokio::test(start_paused = true)]
async fn call_waited_for_is_the_call_checked() {
    let r = Replayed::open().await;
    let k = &r.k;
    let gate = CancelToken::new();
    let paid = Arc::new(AtomicI32::new(0));
    let (g, p) = (gate.clone(), paid.clone());
    k.action(
        "pay",
        Effect::Unprotected,
        move |_t, _: u64| {
            let (g, n) = (g.clone(), p.fetch_add(1, Ordering::SeqCst) + 1);
            async move {
                if n == 1 {
                    g.cancelled().await;
                }
                ok(format!("paid #{n}"))
            }
        },
        ActionOptions::default(),
    );
    let got = Arc::new(Mutex::new(None::<Result<String, Error>>));
    let g2 = got.clone();
    k.workflow(
        "w",
        move |ctx: Context, _: ()| {
            let g2 = g2.clone();
            async move {
                let r = ctx.call::<String, _>("pay", &1).await;
                *lock(&g2) = Some(r.clone());
                r
            }
        },
        WorkflowOptions::default(),
    );
    k.start().await.unwrap();
    k.submit("w", &(), id("w")).await.unwrap();
    let pay = call_id("w", "kairo.call/pay", "1", 0);
    let p2 = paid.clone();
    wait_until(move || p2.load(Ordering::SeqCst) == 1).await;
    // The call's run made again while the drive waits for it, and finished.
    let w = r.mem.get("w").await.unwrap().unwrap();
    r.mem.remove_run(&pay);
    k.hooks()
        .make_call("pay", "1", &pay, "w", &w.generation)
        .await
        .unwrap();
    let g3 = got.clone();
    wait_until(move || lock(&g3).is_some()).await;
    let out = lock(&got).take().unwrap();
    match &out {
        Err(Error::ResultLost(l))
            if l.workflow == "w" && l.call.as_deref() == Some(pay.as_str()) => {}
        _ => panic!("the call gave {out:?}, not its result lost"),
    }
    let msg = out.unwrap_err().to_string();
    for part in [pay.as_str(), "workflow w", "not made again"] {
        assert!(msg.contains(part), "{msg}: no {part:?}");
    }
    // The drive stopped, logged with the call and why, and was handed over
    // for a lease period: the workflow is not failed, and the call is not
    // made again.
    r.handed("w").await;
    // Observed once (run.stuck: "a run cannot go on"), with the workflow,
    // the call and why.
    let lost = format!("a run cannot go on run=w err=kairo: call {pay} of workflow w");
    assert_eq!(r.logged.count(&lost), 1, "{:?}", r.logged.all());
    let ri = k.get("w").await.unwrap();
    assert!(!ri.finished(), "the workflow: {ri:?}");
    // Within the lease period (the clock held), nothing more: no drive, no
    // log, however long the process goes on sweeping.
    tokio::time::sleep(Duration::from_secs(60)).await;
    assert_eq!(r.logged.count(&lost), 1, "{:?}", r.logged.all());
    assert!(!k.get("w").await.unwrap().finished());
    assert_eq!(paid.load(Ordering::SeqCst), 2, "the call was made again");
    // A lease period later, the replay checks the run of the call's id there
    // now (ADR 0099): it is of the same request, and its result is used.
    r.expire();
    let out: String = k.await_("w").await.unwrap();
    assert_eq!(out, "paid #2");
    assert_eq!(paid.load(Ordering::SeqCst), 2, "the call was made again");
    assert_eq!(r.logged.count(&lost), 1, "{:?}", r.logged.all());
    gate.cancel();
    k.close().await.unwrap();
}

/// 1, of a call, when the workflow's own run is gone too (its tree removed
/// while its drive waits for a call): the drive is of an earlier run, and
/// ends as one; it is not the call's result lost. Nothing is logged as
/// stuck, and no drive lease is handed over for it (ADR 0097).
#[tokio::test(start_paused = true)]
async fn call_of_a_removed_run_is_not_lost() {
    let r = Replayed::open().await;
    let k = &r.k;
    let gate = CancelToken::new();
    let started = Arc::new(AtomicI32::new(0));
    let (g, st) = (gate.clone(), started.clone());
    k.action(
        "pay",
        Effect::Unprotected,
        move |_t, _: u64| {
            let (g, n) = (g.clone(), st.fetch_add(1, Ordering::SeqCst) + 1);
            async move {
                if n == 1 {
                    g.cancelled().await;
                }
                ok(format!("paid #{n}"))
            }
        },
        ActionOptions::default(),
    );
    let got = Arc::new(Mutex::new(None::<Result<String, Error>>));
    let g2 = got.clone();
    k.workflow(
        "w",
        move |ctx: Context, _: ()| {
            let g2 = g2.clone();
            async move {
                let r = ctx.call::<String, _>("pay", &1).await;
                *lock(&g2) = Some(r.clone());
                r
            }
        },
        WorkflowOptions::default(),
    );
    k.start().await.unwrap();
    k.submit("w", &(), id("w")).await.unwrap();
    let s2 = started.clone();
    wait_until(move || s2.load(Ordering::SeqCst) == 1).await;
    let pay = call_id("w", "kairo.call/pay", "1", 0);
    // The tree removed, the workflow first: whenever the drive finds the
    // call gone, its own run is gone too.
    r.mem.remove_run("w");
    r.mem.remove_run(&pay);
    // Another run of the call's id settles: the drive's wait for the call
    // reads it.
    k.hooks().make_call("pay", "1", &pay, "", "").await.unwrap();
    let g3 = got.clone();
    wait_until(move || lock(&g3).is_some()).await;
    let out = lock(&got).take().unwrap();
    assert!(
        matches!(&out, Err(e) if e.is_stale_run() && !e.is_result_lost()),
        "the call gave {out:?}"
    );
    tokio::time::sleep(Duration::from_secs(60)).await;
    assert!(
        !r.store.handed_over("w"),
        "the earlier run's drive was handed over"
    );
    assert_eq!(r.logged.count("cannot go on"), 0, "{:?}", r.logged.all());
    gate.cancel();
    k.close().await.unwrap();
}

/// 2 and 7. Every refusal of a submission of a child made before
/// generations leaves the store as it was: of another input, under another
/// parent (`parent`), under a parent that can no longer have it. Not a
/// generation is given, to the child or its parent (ADR 0065, 0097, 0099).
#[tokio::test(start_paused = true)]
async fn refusals_of_an_old_child_change_nothing() {
    #[allow(clippy::type_complexity)]
    let cases: [(
        &str,
        &str,
        RunOptions,
        Option<fn(&MemStore)>,
        fn(&Error) -> bool,
    ); 3] = [
        ("another input", "b", with("c", Some("p")), None, |e| {
            e.is_request_mismatch()
        }),
        ("another parent", "a", with("c", Some("q")), None, |e| {
            e.is_parent_unavailable()
        }),
        (
            "its parent finished",
            "a",
            with("c", None),
            Some(|m: &MemStore| {
                m.edit_run("p", |r| r.status = "completed".into());
            }),
            |e| e.is_parent_unavailable(),
        ),
    ];
    for (name, input, opts, prepare, want) in cases {
        let mem = Arc::new(MemStore::new());
        let (now, _) = paused_clock();
        let k = open_with(mem.clone(), &now, suspend).await;
        k.workflow(
            "hold",
            |ctx: Context, _: String| async move { ctx.wait_for::<String>("go").await },
            WorkflowOptions::default(),
        );
        k.start().await.unwrap();
        for p in ["p", "q"] {
            k.submit("hold", "x", id(p)).await.unwrap();
        }
        k.submit("hold", "a", with("c", Some("p"))).await.unwrap();
        mem.strip_generations(&["p", "q", "c"]);
        if let Some(f) = prepare {
            f(&mem);
        }
        let before = mem.snapshot();
        match k.submit("hold", input, opts).await {
            Err(e) if want(&e) => {}
            r => panic!("{name}: {r:?}"),
        }
        assert_eq!(
            before,
            mem.snapshot(),
            "{name}: the refusal changed the store"
        );
        if name == "another input" {
            // A new child under the parent: the parent is given its
            // generation then, and the child made under it.
            k.submit("hold", "c", with("child-2", Some("p")))
                .await
                .unwrap();
            let p = mem.get("p").await.unwrap().unwrap();
            let c = mem.get("child-2").await.unwrap().unwrap();
            assert!(
                !p.generation.is_empty() && c.parent_generation == p.generation,
                "the parent {p:?}, the new child {c:?}"
            );
        }
        k.close().await.unwrap();
    }
}

/// 3. A replay's reach of a call is published once the call is checked
/// with its request, or made: not before. Stopped just before its check,
/// the call may not be recovered; refused, it never may, not even in the
/// transaction that refuses it, before it rolls back; a call checked, or
/// made, may as before (ADR 0062, 0099).
#[tokio::test(start_paused = true)]
async fn reach_is_published_once_checked() {
    for (name, replay, matches) in [("mismatch", BIG2, false), ("match", BIG1, true)] {
        let mem = Arc::new(MemStore::new());
        let s = TestStore::new(&mem);
        let (now, clock) = manual_clock();
        let k = open_with(s.clone(), &now, |o| {
            o.mode = Mode::Suspend;
            o.lease = Duration::from_secs(60);
        })
        .await;
        let hooks = k.hooks();
        let gate = CancelToken::new();
        let out1 = CancelToken::new(); // the step of the call w2 makes runs
        let (g, o1) = (gate.clone(), out1.clone());
        k.action(
            "pay",
            Effect::Real,
            move |_t, amount: u64| {
                let (g, o1) = (g.clone(), o1.clone());
                async move {
                    if amount == 1 {
                        o1.cancel();
                        g.cancelled().await; // a call that is out
                    }
                    ok(format!("paid {amount}"))
                }
            },
            ActionOptions::default(),
        );
        let amount = Arc::new(AtomicU64::new(BIG1));
        let drives = Arc::new(AtomicI32::new(0));
        let (a, d) = (amount.clone(), drives.clone());
        k.workflow(
            "w",
            move |ctx: Context, _: ()| {
                let (a, d) = (a.clone(), d.clone());
                async move {
                    let out = ctx
                        .call::<String, _>("pay", &a.load(Ordering::SeqCst))
                        .await;
                    if d.fetch_add(1, Ordering::SeqCst) == 0 {
                        return Err(Error::retry_workflow(Error::msg("replay me")));
                    }
                    out
                }
            },
            WorkflowOptions::default(),
        );
        k.workflow(
            "w2",
            |ctx: Context, _: ()| async move { ctx.call::<String, _>("pay", &1).await },
            WorkflowOptions::default(),
        );
        k.start().await.unwrap();
        let r = k.run::<String, _>("w", &(), id("w")).await;
        assert!(
            matches!(&r, Err(e) if e.is_suspended()),
            "the first drive: {r:?}"
        );
        let pay = call_id("w", "kairo.call/pay", "9007199254740992", 0);
        let w_gen = mem.get("w").await.unwrap().unwrap().generation;
        // In the transaction that checks the call, refused, the reach is
        // never published, not even until the store rolls back.
        let published_refused = Arc::new(AtomicBool::new(false));
        let refused_once = Arc::new(AtomicBool::new(false));
        {
            let (h, pr, ro, pay2, wg) = (
                hooks.clone(),
                published_refused.clone(),
                refused_once.clone(),
                pay.clone(),
                w_gen.clone(),
            );
            let hook: TxHook = Arc::new(move |out| {
                if let Err(e) = out {
                    if refused(e) {
                        ro.store(true, Ordering::SeqCst);
                    }
                    if h.reached_by(&pay2, &wg) {
                        pr.store(true, Ordering::SeqCst);
                    }
                }
            });
            *lock(&s.in_tx) = Some((pay.clone(), hook));
        }
        amount.store(replay, Ordering::SeqCst);
        let (entered, release) = (CancelToken::new(), CancelToken::new());
        *lock(&s.gate) = Some((pay.clone(), entered.clone(), release.clone()));
        clock.fetch_add(120_000, Ordering::SeqCst); // its lease, given up, expires
        let mut res = tokio::spawn({
            let k = k.clone();
            async move { k.run::<String, _>("w", &(), id("w")).await }
        });
        tokio::select! {
            _ = entered.cancelled() => {}
            r = &mut res => {
                release.cancel();
                panic!("{name}: the replay returned before it reached the call: {r:?}");
            }
        }
        let adv = hooks.may_advance(&pay).await;
        if !matches!(&adv, Err(e) if e.to_string().contains("has not reached")) {
            release.cancel();
            panic!("{name}: before its check: may advance {adv:?}");
        }
        release.cancel();
        let r = res.await.unwrap();
        // The retry the first drive asked for may drive w too, and hold its
        // drive lease: run then returns Suspended, and that drive is the one
        // that reaches the call.
        if matches {
            if !matches!(&r, Err(e) if e.is_suspended()) {
                assert_eq!(r.unwrap(), "paid 9007199254740992");
            }
            let m = mem.clone();
            wait_until(move || {
                m.snapshot()
                    .get("w")
                    .is_some_and(|r| r.row.status == "completed")
            })
            .await;
            let out = mem
                .get("w")
                .await
                .unwrap()
                .unwrap()
                .output
                .unwrap_or_default();
            assert!(out.contains("paid 9007199254740992"), "the replay: {out}");
        } else {
            assert!(
                matches!(&r, Err(e) if e.is_request_mismatch() || e.is_suspended()),
                "the replay: {r:?}"
            );
            let ro = refused_once.clone();
            wait_until(move || ro.load(Ordering::SeqCst)).await;
            assert!(
                !published_refused.load(Ordering::SeqCst),
                "refused: the reach was published in the transaction that refused the call"
            );
            let adv = hooks.may_advance(&pay).await;
            assert!(
                matches!(&adv, Err(e) if e.to_string().contains("has not reached")),
                "refused: may advance {adv:?}"
            );
            // A call made (by another run): reached, while it is out.
            let mut res = tokio::spawn({
                let k = k.clone();
                async move { k.run::<String, _>("w2", &(), id("w2")).await }
            });
            tokio::select! {
                _ = out1.cancelled() => {}
                r = &mut res => {
                    gate.cancel();
                    panic!("w2 returned before its call's step ran: {r:?}");
                }
            }
            // Published once its transaction committed, before its step was
            // carried out: so while the step runs.
            let made = call_id("w2", "kairo.call/pay", "1", 0);
            let adv = hooks.may_advance(&made).await;
            gate.cancel();
            assert!(
                matches!(adv, Ok(true)),
                "a call made, its step running: may advance {adv:?} (its reach is not published)"
            );
            let _ = res.await;
        }
        gate.cancel();
        k.close().await.unwrap();
    }
}

/// 4. Replay checks the records it reaches as a drive does (ADR 0099): one
/// made for another request is not used; the evaluation stops at it, and
/// nothing is written.
#[tokio::test(start_paused = true)]
async fn replay_checks_the_records() {
    let mem = Arc::new(MemStore::new());
    let (now, _) = paused_clock();
    let k = open_with(mem.clone(), &now, suspend).await;
    k.action(
        "pay",
        Effect::Real,
        |_t, amount: u64| async move { ok(format!("paid {amount}")) },
        ActionOptions::default(),
    );
    let amount = Arc::new(AtomicU64::new(BIG1));
    let a = amount.clone();
    k.workflow(
        "w",
        move |ctx: Context, _: ()| {
            let a = a.clone();
            async move {
                ctx.call::<String, _>("pay", &a.load(Ordering::SeqCst))
                    .await
            }
        },
        WorkflowOptions::default(),
    );
    k.start().await.unwrap();
    assert_eq!(
        k.run::<String, _>("w", &(), id("w")).await.unwrap(),
        "paid 9007199254740992"
    );
    let before = mem.snapshot();
    amount.store(BIG2, Ordering::SeqCst);
    let res = k.replay("w").await.unwrap();
    assert!(
        res.outcome == ReplayOutcome::Boundary
            && res
                .boundary
                .as_ref()
                .is_some_and(|b| b.status == "mismatch")
            && res.output.is_none()
            && res.err.as_ref().is_some_and(|e| e.is_request_mismatch()),
        "the replay with another amount: {res:?}"
    );
    assert_eq!(before, mem.snapshot(), "the replay wrote");
    amount.store(BIG1, Ordering::SeqCst);
    let res = k.replay("w").await.unwrap();
    assert!(
        res.outcome == ReplayOutcome::Completed
            && res.output.as_deref() == Some("\"paid 9007199254740992\""),
        "the replay with its amount: {res:?}"
    );
    k.close().await.unwrap();
}

/// JSON that changes each time it is made: 9007199254740992, then
/// 9007199254740993, ...
struct Drifting(Arc<AtomicU64>);

impl Serialize for Drifting {
    fn serialize<S: Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        s.serialize_u64(BIG1 + self.0.fetch_add(1, Ordering::SeqCst))
    }
}

/// 5. A call's, a child's or a submission's input is made JSON once: its
/// id, its row's input, its digest and what its handler (or function) gets
/// are all of that text (ADR 0099).
#[tokio::test(start_paused = true)]
async fn input_is_made_json_once() {
    let mem = Arc::new(MemStore::new());
    let (now, _) = paused_clock();
    let k = open_with(mem.clone(), &now, suspend).await;
    let got = Arc::new(Mutex::new(String::new()));
    let g = got.clone();
    k.action(
        "pay",
        Effect::Real,
        move |_t, amount: u64| {
            *lock(&g) = amount.to_string();
            async move { ok("paid".to_string()) }
        },
        ActionOptions::default(),
    );
    let kid = Arc::new(Mutex::new(String::new()));
    let kd = kid.clone();
    k.workflow(
        "kid",
        move |_ctx: Context, amount: u64| {
            let kd = kd.clone();
            async move {
                *lock(&kd) = amount.to_string();
                Ok(String::new())
            }
        },
        WorkflowOptions::default(),
    );
    let (n1, n2, n3) = (
        Arc::new(AtomicU64::new(0)),
        Arc::new(AtomicU64::new(0)),
        Arc::new(AtomicU64::new(0)),
    );
    let (c1, c2) = (n1.clone(), n2.clone());
    k.workflow(
        "w",
        move |ctx: Context, _: Value| {
            let (c1, c2) = (c1.clone(), c2.clone());
            async move {
                ctx.call::<String, _>("pay", &Drifting(c1)).await?;
                ctx.child::<String, _>("kid", &Drifting(c2)).await
            }
        },
        WorkflowOptions::default(),
    );
    k.start().await.unwrap();
    k.run::<String, _>("w", &Drifting(n3.clone()), id("w"))
        .await
        .unwrap();
    let first = BIG1.to_string();
    for (rid, kind, name, n) in [
        (
            call_id("w", "kairo.call/pay", &first, 0),
            "action",
            "pay",
            &n1,
        ),
        (
            call_id("w", "kairo.workflow/kid", &first, 0),
            "workflow",
            "kid",
            &n2,
        ),
        ("w".to_string(), "workflow", "w", &n3),
    ] {
        let row = mem.get(&rid).await.unwrap().unwrap_or_else(|| {
            panic!(
                "no run {rid} (made JSON {} times)",
                n.load(Ordering::SeqCst)
            )
        });
        let input: Value = serde_json::from_str(row.input.as_deref().unwrap()).unwrap();
        let kept = if kind == "action" {
            &input["in"]
        } else {
            &input["input"]
        };
        assert_eq!(kept.to_string(), first, "{rid} keeps {:?}", row.input);
        assert_eq!(
            row.input_digest,
            Some(Hooks::request_digest(kind, name, &first).unwrap()),
            "{rid}: its digest is not its input's"
        );
        assert_eq!(
            n.load(Ordering::SeqCst),
            1,
            "{rid}: made JSON more than once"
        );
    }
    assert_eq!(
        (lock(&got).clone(), lock(&kid).clone()),
        (first.clone(), first)
    );
    k.close().await.unwrap();
}

/// 6. A reach is published once the transaction that checked or made the
/// call has committed (ADR 0062, 0099): not while it may still roll back,
/// when another process's call of the id, of another request, could be
/// recovered for it; and before the call it made can settle.
#[tokio::test(start_paused = true)]
async fn reach_is_published_after_commit() {
    let mem = Arc::new(MemStore::new());
    let s = TestStore::new(&mem);
    let (now, _) = paused_clock();
    let k = open_with(s.clone(), &now, suspend).await;
    let hooks = k.hooks();
    let seen = Arc::new(Mutex::new(Vec::<bool>::new()));
    let (h, sn) = (hooks.clone(), seen.clone());
    k.action(
        "pay",
        Effect::Unprotected,
        move |tc: TaskContext, _: u64| {
            lock(&sn).push(h.reached_by(&tc.run_id, "g"));
            async move { ok("paid".to_string()) }
        },
        ActionOptions::default(),
    );
    k.start().await.unwrap();
    mem.put_run(RunRow {
        id: "p".into(),
        generation: "g".into(),
        workflow: "w".into(),
        plan: "kairo.workflow".into(),
        status: "running".into(),
        ..Default::default()
    });
    // Losing to another process's call of another input: not reached while
    // its transaction is not committed, and refused.
    let advance = Arc::new(Mutex::new(None::<Result<bool, Error>>));
    let then: Then = {
        let (mem, hooks, advance) = (mem.clone(), hooks.clone(), advance.clone());
        Box::new(move || {
            Box::pin(async move {
                mem.put_run(RunRow {
                    id: "p/call".into(),
                    generation: "winner".into(),
                    parent: "p".into(),
                    parent_generation: "g".into(),
                    plan: "kairo.wait/go".into(),
                    status: "running".into(),
                    input: Some("{\"in\":1}".into()),
                    input_digest_version: 1,
                    input_digest: Some(Hooks::request_digest("wait", "go", "1").unwrap()),
                    ..Default::default()
                });
                *lock(&advance) = Some(hooks.may_advance("p/call").await);
            })
        })
    };
    *lock(&s.lose) = Some(("p/call".into(), then));
    let r = hooks
        .call_in("p", "g", "kairo.wait/go", "null", "p/call")
        .await;
    let adv = lock(&advance).take();
    assert!(
        matches!(&adv, Some(Err(e)) if e.to_string().contains("has not reached")),
        "the winner's call before the loser rolled back: may advance {adv:?}"
    );
    assert!(
        matches!(&r, Err(e) if e.is_request_mismatch()),
        "the losing call: {r:?}"
    );
    assert!(
        !hooks.reached_by("p/call", "g"),
        "reached after the refusal"
    );
    // Made: published once committed, before its step settles it.
    hooks
        .call_in("p", "g", "kairo.call/pay", "1", "p/pay")
        .await
        .unwrap();
    assert_eq!(*lock(&seen), vec![true], "the reach, as its step ran");
    assert!(
        !hooks.reached_by("p/pay", "g"),
        "still reached once the call returned"
    );
    k.close().await.unwrap();
}

/// 8. Replay uses the records of the run of the id it read first, and only
/// those: if, meanwhile, the run's tree is removed and another run of the id
/// made (of the same input: its calls have the same digests), its records
/// are not mixed in; the evaluation stops (ADR 0097, 0099).
#[tokio::test(start_paused = true)]
async fn replay_is_of_the_run_it_read() {
    let mem = Arc::new(MemStore::new());
    let s = TestStore::new(&mem);
    let (now, _) = paused_clock();
    let open = |store: Arc<dyn Store>, receipt: &'static str| {
        let now = now.clone();
        async move {
            let k = open_with(store, &now, |_| {}).await;
            k.action(
                "pay",
                Effect::Real,
                move |_t, _: String| async move { ok(receipt.to_string()) },
                ActionOptions::default(),
            );
            k.workflow(
                "order",
                |ctx: Context, input: String| async move { ctx.call::<String, _>("pay", &input).await },
                WorkflowOptions::default(),
            );
            k.start().await.unwrap();
            k
        }
    };
    let a = open(s.clone(), "receipt1").await;
    let b = open(mem.clone(), "receipt2").await;
    assert_eq!(
        a.run::<String, _>("order", "same", id("w")).await.unwrap(),
        "receipt1"
    );
    let made = Arc::new(AtomicBool::new(false));
    let then: Then = {
        let (mem, b, made) = (mem.clone(), b.clone(), made.clone());
        Box::new(move || {
            Box::pin(async move {
                assert_eq!(
                    mem.remove_finished(i64::MAX, 10).await.unwrap(),
                    1,
                    "removing run 1"
                );
                assert_eq!(
                    b.run::<String, _>("order", "same", id("w")).await.unwrap(),
                    "receipt2",
                    "run 2"
                );
                made.store(true, Ordering::SeqCst);
            })
        })
    };
    *lock(&s.on_replay_get) = Some(("w".into(), then));
    let res = REPLAY_READ.scope(true, a.replay("w")).await.unwrap();
    assert!(made.load(Ordering::SeqCst), "the run was not made again");
    assert!(
        res.outcome == ReplayOutcome::Boundary
            && res.boundary.as_ref().is_some_and(|b| b.status == "missing")
            && res.output.is_none(),
        "the replay: {res:?}"
    );
    a.close().await.unwrap();
    b.close().await.unwrap();
}

/// Replays workflow pair, stopped with pay(1) recorded in the second branch of
/// a parallel, with the branches of `par` (each pays its number): the
/// outcome, and each call's status by its input.
async fn replay_of_pair(par: Vec<u64>) -> (ReplayResult, HashMap<String, String>) {
    let mem = Arc::new(MemStore::new());
    let (now, _) = paused_clock();
    let k = open_with(mem.clone(), &now, suspend).await;
    k.action(
        "pay",
        Effect::Real,
        |_t, n: u64| async move { ok(n) },
        ActionOptions::default(),
    );
    let replaying = Arc::new(AtomicBool::new(false));
    let r = replaying.clone();
    k.workflow(
        "pair",
        move |ctx: Context, _: ()| {
            let (r, par) = (r.clone(), par.clone());
            async move {
                if !r.load(Ordering::SeqCst) {
                    // pay(1) in the branch it is replayed in (a call's id has
                    // its lane).
                    ctx.parallel(vec![
                        branch(|_b: Context| async move { Ok(()) }),
                        branch(|b: Context| async move {
                            b.call::<u64, _>("pay", &1u64).await.map(|_| ())
                        }),
                    ])
                    .await?;
                    return Err(Error::retry_workflow(Error::msg("the process stops")));
                }
                let bs: Vec<Branch> = par
                    .into_iter()
                    .map(|n| {
                        branch(move |b: Context| async move {
                            b.call::<u64, _>("pay", &n).await.map(|_| ())
                        })
                    })
                    .collect();
                ctx.parallel(bs).await
            }
        },
        WorkflowOptions::default(),
    );
    k.start().await.unwrap();
    assert!(
        k.run::<(), _>("pair", &(), id("w")).await.is_err(),
        "the first drive stops"
    );
    replaying.store(true, Ordering::SeqCst);
    let res = k.replay("w").await.unwrap();
    let by_input = res
        .calls
        .iter()
        .map(|c| (c.input.clone().unwrap_or_default(), c.status.clone()))
        .collect();
    (res, by_input)
}

/// A branch of parallel that has not read its call when a branch beside it
/// stops the evaluation still reads it: the calls reached in parallel are all
/// in the outcome, however the branches were polled. Here the first branch
/// stops it at pay(2)'s missing record before the second reads pay(1)'s.
#[tokio::test(start_paused = true)]
async fn replay_gives_the_calls_of_a_branch_that_started_late() {
    let (res, got) = replay_of_pair(vec![2, 1]).await;
    assert_eq!(res.outcome, ReplayOutcome::Boundary, "{res:?}");
    assert_eq!(
        res.boundary
            .as_ref()
            .and_then(|b| b.input.clone())
            .as_deref(),
        Some("2")
    );
    assert_eq!(res.calls.len(), 2, "{:?}", res.calls);
    assert_eq!(
        got.get("1").map(String::as_str),
        Some("completed"),
        "{got:?}"
    );
    assert_eq!(got.get("2").map(String::as_str), Some("missing"), "{got:?}");
}

/// Whether a Replay had stopped is decided once, as parallel begins: every
/// branch of a wide parallel reads its call. pay(1) has a record, the 63
/// others none.
#[tokio::test(start_paused = true)]
async fn replay_gives_the_calls_of_every_branch_of_a_wide_parallel() {
    const N: u64 = 64;
    let (res, got) = replay_of_pair((0..N).collect()).await;
    assert_eq!(res.outcome, ReplayOutcome::Boundary, "{res:?}");
    assert_eq!(
        (res.calls.len(), got.len()),
        (N as usize, N as usize),
        "{:?}",
        res.calls
    );
    for i in 0..N {
        let want = if i == 1 { "completed" } else { "missing" };
        assert_eq!(
            got.get(&i.to_string()).map(String::as_str),
            Some(want),
            "pay({i})"
        );
    }
}

/// An input that cannot be made JSON without losing a number (a NaN, an
/// infinity: serde_json writes them as null) is not submitted or called,
/// and nothing is made (ADR 0099, decision 3).
#[tokio::test(start_paused = true)]
async fn input_without_json_is_refused() {
    let mem = Arc::new(MemStore::new());
    let (now, _) = paused_clock();
    let k = open_with(mem.clone(), &now, suspend).await;
    k.action(
        "pay",
        Effect::Real,
        |_t, _: Value| async move { ok("paid".to_string()) },
        ActionOptions::default(),
    );
    k.workflow(
        "w",
        |ctx: Context, _: Value| async move { ctx.call::<String, _>("pay", &f64::NAN).await },
        WorkflowOptions::default(),
    );
    k.start().await.unwrap();
    let r = k.run::<String, _>("w", &f64::INFINITY, id("nan")).await;
    assert!(r.is_err(), "an infinity submitted: {r:?}");
    assert!(mem.snapshot().is_empty(), "made {:?}", mem.snapshot());
    let r = k.run::<String, _>("w", &(), id("w")).await;
    assert!(r.is_err(), "a NaN called: {r:?}");
    let snap = mem.snapshot();
    assert_eq!(snap.len(), 1, "a call was made: {snap:?}");
    k.close().await.unwrap();
}

/// In suspend mode, a drive stopped at a call made for another request
/// tells both that it stopped (Suspended) and why (the mismatch), and the
/// workflow is not failed (ADR 0084, 0099).
#[tokio::test(start_paused = true)]
async fn suspended_by_a_refusal_tells_why() {
    let mem = Arc::new(MemStore::new());
    let (now, _) = paused_clock();
    let k = open_with(mem.clone(), &now, suspend).await;
    k.action(
        "pay",
        Effect::Real,
        |_t, amount: u64| async move { ok(format!("paid {amount}")) },
        ActionOptions::default(),
    );
    let amount = Arc::new(AtomicU64::new(BIG1));
    let a = amount.clone();
    k.workflow(
        "w",
        move |ctx: Context, _: ()| {
            let a = a.clone();
            async move {
                let r: String = ctx.call("pay", &a.load(Ordering::SeqCst)).await?;
                let go: String = ctx.wait_for("go").await?;
                Ok(format!("{r} {go}"))
            }
        },
        WorkflowOptions::default(),
    );
    k.start().await.unwrap();
    let r = k.run::<String, _>("w", &(), id("w")).await;
    assert!(
        matches!(&r, Err(e) if e.is_suspended() && !e.is_request_mismatch()),
        "{r:?}"
    );
    amount.store(BIG2, Ordering::SeqCst); // the replay pays another amount
    let r = k.run::<String, _>("w", &(), id("w")).await;
    match &r {
        Err(e)
            if e.is_suspended() && e.request_mismatch().is_some_and(|m| m.differs == ["input"]) => {
        }
        r => panic!("the stopped drive: {r:?}"),
    }
    assert_eq!(k.get("w").await.unwrap().status, "running");
    k.close().await.unwrap();
}
