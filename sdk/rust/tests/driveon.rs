//! A workflow whose call settled is driven on, whatever drives it as it
//! settles, and whichever process stops or loses its drive lease (ADR 0107;
//! sdk/go/kairotest/driveon.go), on tokio's paused time.

mod common;

use common::{id, options, Counts};
use kairo_sdk::*;
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicI32, AtomicI64, AtomicUsize, Ordering::SeqCst};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::Semaphore;
use tokio::task::JoinHandle;

const LEASE: Duration = Duration::from_secs(60);

/// Closed once: what it is told by.
#[derive(Clone)]
struct Gate(Arc<Semaphore>);

impl Gate {
    fn new() -> Gate {
        Gate(Arc::new(Semaphore::new(0)))
    }
    fn open(&self) {
        self.0.close();
    }
    async fn opened(&self) {
        let _ = self.0.acquire().await;
    }
    /// opened, or the test fails.
    async fn reached(&self, what: &str) {
        if tokio::time::timeout(LEASE / 6, self.opened())
            .await
            .is_err()
        {
            panic!("{what} was not reached");
        }
    }
}

/// Opens its gate when dropped.
struct Opens(Gate);
impl Drop for Opens {
    fn drop(&mut self) {
        self.0.open();
    }
}

type Matches = Box<dyn Fn(&str, &RunRow) -> bool + Send + Sync>;

struct Hold {
    matches: Matches,
    die: bool,
    fail: bool,
    held: Gate,
    go: Gate,
}

type Locks = Arc<Mutex<HashMap<String, Arc<tokio::sync::Mutex<()>>>>>;

/// A process's store: holds the first operation a hold matches, and fails
/// all from then on if it died. An operation is a "get" or a "commit" of a
/// run, or the "claim" of its drive, once it is done; "recoverable", before a
/// replay reads what of it to take up; or "committing": the changes are computed, the
/// run's row locked, and nothing is written yet (as a SQL store's COMMIT
/// under way).
struct Held {
    mem: Arc<MemStore>,
    locks: Locks,
    holds: Mutex<Vec<Arc<Hold>>>,
    dead: AtomicBool,
    /// end_drive fails this many times.
    fail_end: AtomicI32,
    ends: AtomicUsize,
    /// The process dies once it has ended a drive.
    die_after_end: AtomicBool,
    /// The drive leases a run that settled left its parent.
    parents: AtomicUsize,
    /// Transactions that wait for another on their run.
    blocked: AtomicUsize,
}

/// Whether the replay named reads that the run settled (Changes::read).
fn left_out(ch: &Changes) -> bool {
    ch.read.load(SeqCst)
}

/// ch with its read_by read now, before it is written.
fn read_now(mem: &MemStore, mut ch: Changes) -> Changes {
    let Some(by) = ch.read_by.take() else {
        return ch;
    };
    let held = mem.snapshot().get(&by.run).is_some_and(|r| {
        r.leases
            .get(&0)
            .is_some_and(|l| l.owner == by.owner && l.generation == by.generation)
    });
    if held {
        ch.set_leases.retain(|l| l.act != 0);
    }
    ch.read = Arc::new(AtomicBool::new(held));
    ch
}

impl Held {
    fn hold(&self, matches: Matches) -> Arc<Hold> {
        self.add(matches, false, false)
    }
    /// hold, the process dying there.
    fn die_at(&self, matches: Matches) -> Arc<Hold> {
        self.add(matches, true, false)
    }
    /// The first operation matched fails.
    fn fail_at(&self, matches: Matches) -> Arc<Hold> {
        let h = self.add(matches, false, true);
        h.go.open();
        h
    }
    fn add(&self, matches: Matches, die: bool, fail: bool) -> Arc<Hold> {
        let h = Arc::new(Hold {
            matches,
            die,
            fail,
            held: Gate::new(),
            go: Gate::new(),
        });
        self.holds.lock().unwrap().push(h.clone());
        h
    }
    fn alive(&self) -> Result<(), Error> {
        if self.dead.load(SeqCst) {
            return Err(Error::Store("the process stopped".into()));
        }
        Ok(())
    }
    fn hit(&self, op: &str, row: Option<&RunRow>) -> Option<Arc<Hold>> {
        let row = row?;
        let mut hs = self.holds.lock().unwrap();
        let i = hs.iter().position(|h| (h.matches)(op, row))?;
        Some(hs.remove(i))
    }
    async fn at(&self, op: &str, row: Option<&RunRow>) -> Result<(), Error> {
        if let Some(h) = self.hit(op, row) {
            if h.die {
                self.dead.store(true, SeqCst);
            }
            h.held.open();
            h.go.opened().await;
            if h.fail {
                return Err(Error::Store("the store failed".into()));
            }
        }
        self.alive()
    }
}

impl Store for Held {
    fn init(&self) -> BoxFuture<'_, Result<(), Error>> {
        self.mem.init()
    }
    fn with_run<'a>(
        &'a self,
        id: &'a str,
        f: &'a mut RunFn<'_>,
    ) -> BoxFuture<'a, Result<(), Error>> {
        Box::pin(async move {
            self.alive()?;
            let lock = {
                let mut ls = self.locks.lock().unwrap();
                ls.entry(id.to_string()).or_default().clone()
            };
            if lock.try_lock().is_err() {
                self.blocked.fetch_add(1, SeqCst);
            }
            let locked = lock.lock().await;
            let mut wrote: Option<Changes> = None;
            let mut committing = None;
            let mut g = |row: Option<&RunRow>| {
                let ch = f(row)?;
                committing = self.hit("committing", ch.as_ref().and_then(|c| c.row.as_ref()));
                wrote = ch.clone();
                Ok(if committing.is_some() { None } else { ch })
            };
            self.mem.with_run(id, &mut g).await?;
            if let Some(h) = committing {
                let ch = wrote.take().expect("held");
                let read = ch.read.clone();
                let ch = read_now(&self.mem, ch);
                read.store(left_out(&ch), SeqCst);
                h.held.open();
                h.go.opened().await;
                wrote = Some(ch.clone());
                self.mem.with_run(id, &mut |_| Ok(Some(ch.clone()))).await?;
            }
            drop(locked);
            let Some(ch) = wrote else {
                return self.alive();
            };
            let parents = ch.set_leases.iter().filter(|l| l.act == 0 && l.run != id);
            if !left_out(&ch) {
                self.parents.fetch_add(parents.count(), SeqCst);
            }
            self.at("commit", ch.row.as_ref()).await
        })
    }
    fn get<'a>(&'a self, id: &'a str) -> BoxFuture<'a, Result<Option<RunRow>, Error>> {
        Box::pin(async move {
            self.alive()?;
            let row = self.mem.get(id).await?;
            self.at("get", row.as_ref()).await?;
            Ok(row)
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
        Box::pin(async move {
            self.at("recoverable", self.mem.get(run).await?.as_ref())
                .await?;
            self.mem.recoverable(run, now).await
        })
    }
    fn renew_leases<'a>(
        &'a self,
        owner: &'a str,
        until: i64,
        drives: &'a [String],
    ) -> BoxFuture<'a, Result<(), Error>> {
        Box::pin(async move {
            self.alive()?;
            self.mem.renew_leases(owner, until, drives).await
        })
    }
    fn expire_leases<'a>(&'a self, owner: &'a str, now: i64) -> BoxFuture<'a, Result<(), Error>> {
        self.mem.expire_leases(owner, now)
    }
    fn hand_over(&self, l: LeaseRow) -> BoxFuture<'_, Result<(), Error>> {
        Box::pin(async move {
            self.alive()?;
            self.mem.hand_over(l).await
        })
    }
    fn next_wake(&self) -> BoxFuture<'_, Result<Option<i64>, Error>> {
        self.mem.next_wake()
    }
    fn remove_finished(&self, cutoff: i64, limit: usize) -> BoxFuture<'_, Result<usize, Error>> {
        self.mem.remove_finished(cutoff, limit)
    }
    fn claim_drive(&self, l: LeaseRow, now: i64) -> BoxFuture<'_, Result<bool, Error>> {
        Box::pin(async move {
            self.alive()?;
            let run = l.run.clone();
            let claimed = self.mem.claim_drive(l, now).await?;
            if claimed {
                self.at("claim", self.mem.get(&run).await?.as_ref()).await?;
            }
            Ok(claimed)
        })
    }
    fn end_drive(&self, l: LeaseRow, now: i64, resume: bool) -> BoxFuture<'_, Result<(), Error>> {
        Box::pin(async move {
            self.alive()?;
            self.ends.fetch_add(1, SeqCst);
            if self.fail_end.fetch_sub(1, SeqCst) > 0 {
                return Err(Error::Store("the store failed".into()));
            }
            self.mem.end_drive(l, now, resume).await?;
            if self.die_after_end.load(SeqCst) {
                self.dead.store(true, SeqCst);
            }
            Ok(())
        })
    }
    fn close(&self) -> BoxFuture<'_, Result<(), Error>> {
        Box::pin(async { Ok(()) })
    }
}

/// op on the run of a call, or child workflow, named name.
fn call_of(name: &'static str, op: &'static str, settled: bool) -> Matches {
    Box::new(move |o, r| {
        o == op
            && !r.parent.is_empty()
            && (r.plan.contains(name) || r.workflow == name)
            && (r.status != "running") == settled
    })
}

/// One database, the processes on it, and their clock.
struct World {
    mem: Arc<MemStore>,
    locks: Locks,
    skew: Arc<AtomicI64>,
    now: NowFn,
    /// Of the step's handler, and of the workflow by process.
    runs: Arc<Counts>,
}

impl World {
    fn new() -> World {
        // A test that would wait for ever fails: time passes by itself.
        tokio::spawn(async {
            tokio::time::sleep(1000 * LEASE).await;
            let t = std::thread::current();
            eprintln!("test {} does not end", t.name().unwrap_or_default());
            std::process::exit(101);
        });
        let skew = Arc::new(AtomicI64::new(0));
        World {
            mem: Arc::default(),
            locks: Locks::default(),
            now: common::clock(skew.clone()),
            skew,
            runs: Arc::default(),
        }
    }

    fn store(&self) -> Arc<Held> {
        Arc::new(Held {
            mem: self.mem.clone(),
            locks: self.locks.clone(),
            holds: Mutex::default(),
            dead: AtomicBool::new(false),
            fail_end: AtomicI32::new(0),
            ends: AtomicUsize::new(0),
            die_after_end: AtomicBool::new(false),
            parents: AtomicUsize::new(0),
            blocked: AtomicUsize::new(0),
        })
    }

    /// A process named owner with what def defines.
    async fn process(&self, owner: &str, def: impl FnOnce(&Kairo)) -> (Kairo, Arc<Held>) {
        self.process_for(owner, LEASE, def).await
    }

    async fn process_for(
        &self,
        owner: &str,
        lease: Duration,
        def: impl FnOnce(&Kairo),
    ) -> (Kairo, Arc<Held>) {
        let s = self.store();
        let mut o = options(s.clone(), &self.now);
        o.mode = Mode::Suspend;
        o.owner = Some(owner.into());
        o.lease = lease;
        let k = Kairo::open(o).await.unwrap();
        def(&k);
        k.start().await.unwrap();
        (k, s)
    }

    fn pass(&self, d: Duration) {
        self.skew.fetch_add(d.as_millis() as i64, SeqCst);
    }

    /// The drive leases.
    fn leases(&self) -> Vec<LeaseRow> {
        let runs = self.mem.snapshot();
        runs.values()
            .filter_map(|r| r.leases.get(&0).cloned())
            .collect()
    }

    fn kid(&self, parent: &str) -> String {
        let runs = self.mem.snapshot();
        let kids: Vec<&String> = runs
            .iter()
            .filter(|(_, r)| r.row.parent == parent)
            .map(|(id, _)| id)
            .collect();
        assert_eq!(kids.len(), 1, "children of {parent}");
        kids[0].clone()
    }

    fn completed(&self, id: &str) -> bool {
        self.mem.snapshot()[id].row.status == "completed"
    }

    /// Waits for cond less than what a lease period calls for.
    async fn until(&self, what: &str, cond: impl Fn() -> bool) {
        for _ in 0..1000 {
            if cond() {
                return;
            }
            tokio::time::sleep(LEASE / 6000).await;
        }
        panic!("{what}: {:?}", self.leases());
    }

    /// Workflow id completes with no tick and no run.
    async fn goes_on(&self, id: &str) {
        self.until(&format!("{id} was not driven on"), || self.completed(id))
            .await;
    }

    /// Workflow id completes by what ticks of k find, a lease period having
    /// passed.
    async fn ticked_on(&self, k: &Kairo, id: &str) {
        self.pass(2 * LEASE);
        for _ in 0..4 {
            k.tick().await.unwrap();
            if self.completed(id) {
                return;
            }
        }
        panic!("no tick drives {id} on: {:?}", self.leases());
    }

    /// Workflow id completes by the ticks of k, in a few lease periods in
    /// which other processes renew what they hold.
    async fn taken_on(&self, k: &Kairo, id: &str) {
        for _ in 0..8 {
            self.pass(LEASE / 2);
            tokio::time::sleep(LEASE / 2).await;
            k.tick().await.unwrap();
            if self.completed(id) {
                return;
            }
        }
        panic!("no tick drives {id} on: {:?}", self.leases());
    }

    /// Returns once no drive of owner's holds a lease.
    async fn ended(&self, owner: &str) {
        self.until(&format!("{owner} still drives"), || {
            self.leases().iter().all(|l| l.owner != owner)
        })
        .await;
    }
}

type Ran = JoinHandle<Result<String, Error>>;

fn run(k: &Kairo, name: &'static str, id: &'static str) -> Ran {
    run_with(k, name, common::id(id))
}

fn run_with(k: &Kairo, name: &'static str, o: RunOptions) -> Ran {
    let k = k.clone();
    tokio::spawn(async move { k.run(name, &(), o).await })
}

async fn suspends(res: Ran) {
    let r = tokio::time::timeout(LEASE / 6, res)
        .await
        .expect("the drive ends")
        .unwrap();
    assert!(matches!(&r, Err(e) if e.is_suspended()), "{r:?}");
}

fn signal(k: &Kairo, id: &str, name: &'static str) -> JoinHandle<Result<(), Error>> {
    let (k, id) = (k.clone(), id.to_string());
    tokio::spawn(async move { k.signal(&id, name, "s").await })
}

fn workflow<Fut>(k: &Kairo, name: &str, f: impl Fn(Context) -> Fut + Send + Sync + 'static)
where
    Fut: std::future::Future<Output = Result<String, Error>> + Send + 'static,
{
    k.workflow(name, move |c, _: ()| f(c), WorkflowOptions::default());
}

fn action<Fut>(k: &Kairo, name: &str, f: impl Fn() -> Fut + Send + Sync + 'static)
where
    Fut: std::future::Future<Output = Result<String, StepError>> + Send + 'static,
{
    k.action(
        name,
        Effect::Real,
        move |_, _: serde_json::Value| f(),
        ActionOptions::default(),
    );
}

fn waits(k: &Kairo) {
    workflow(k, "w", |c| async move { c.wait_for("go").await });
}

/// What keeps a process that runs it (busy) renewing its leases.
fn busy_work(k: &Kairo) {
    action(k, "for ever", std::future::pending);
    workflow(k, "busy", |c| async move { c.call("for ever", &()).await });
}

fn waits_and_busy(k: &Kairo) {
    waits(k);
    busy_work(k);
}

async fn busy(w: &World, k: &Kairo) {
    run(k, "busy", "busy1");
    w.until("the step for ever does not run", || {
        let runs = w.mem.snapshot();
        let ran = runs.values().find(|r| r.row.parent == "busy1");
        ran.is_some_and(|r| r.leases.values().any(|l| l.act != 0))
    })
    .await;
}

/// The signal settles the wait after the replay of the application's own run
/// read it: the request to drive on comes during that drive.
#[tokio::test(start_paused = true)]
async fn drive_on_after_a_signal() {
    let w = World::new();
    let (k, s) = w.process("p", waits).await;
    let read = s.hold(call_of("go", "get", false));
    let res = run(&k, "w", "w1");
    read.held.reached("the replay's read").await;
    k.signal("w1", "go", "s").await.unwrap();
    read.go.open();
    suspends(res).await;
    w.goes_on("w1").await;
}

#[tokio::test(start_paused = true)]
async fn drive_on_after_a_timer() {
    let w = World::new();
    let hour = Duration::from_secs(3600);
    let (k, s) = w
        .process("p", |k| {
            workflow(k, "w", move |c| async move {
                c.sleep(hour).await?;
                Ok("slept".into())
            })
        })
        .await;
    let read = s.hold(call_of("sleep", "get", false));
    let res = run(&k, "w", "w1");
    read.held.reached("the replay's read").await;
    w.pass(2 * hour);
    k.tick().await.unwrap();
    read.go.open();
    suspends(res).await;
    w.goes_on("w1").await;
}

/// The process stops once the signal's transaction committed, and the drive
/// has ended: nothing in it drives on.
#[tokio::test(start_paused = true)]
async fn drive_on_after_a_stop() {
    let w = World::new();
    let (k, s) = w.process("p", waits).await;
    let read = s.hold(call_of("go", "get", false));
    let signalled = s.hold(call_of("go", "commit", true));
    let res = run(&k, "w", "w1");
    read.held.reached("the replay's read").await;
    signal(&k, "w1", "go");
    signalled.held.reached("the signal's commit").await;
    read.go.open();
    suspends(res).await;
    s.dead.store(true, SeqCst);
    let (next, _) = w.process("q", waits).await;
    w.ticked_on(&next, "w1").await;
}

/// The child workflow, driven on its own, finishes; the process stops.
#[tokio::test(start_paused = true)]
async fn drive_on_after_a_child_and_a_stop() {
    let w = World::new();
    let def = |k: &Kairo| {
        workflow(k, "kid", |c| async move { c.wait_for("go").await });
        workflow(k, "w", |c| async move { c.child("kid", &()).await });
    };
    let (k, s) = w.process("p", def).await;
    suspends(run(&k, "w", "w1")).await;
    let died = s.die_at(call_of("kid", "commit", true));
    signal(&k, &w.kid("w1"), "go");
    died.held.reached("the child's end").await;
    let (next, _) = w.process("q", def).await;
    w.ticked_on(&next, "w1").await;
}

/// A step's second attempt settles it after the replay read it between the
/// two: that replay does not read the outcome.
#[tokio::test(start_paused = true)]
async fn drive_on_after_a_retry() {
    let w = World::new();
    let runs = w.runs.clone();
    let (k, s) = w
        .process("p", |k| {
            k.action(
                "step",
                Effect::Unprotected,
                move |_, _: ()| {
                    runs.add("step");
                    let first = runs.get("step") == 1;
                    async move {
                        if first {
                            return Err(retryable("again"));
                        }
                        Ok("done".to_string())
                    }
                },
                ActionOptions {
                    max_attempts: Some(3),
                    backoff: Some(LEASE / 2),
                    ..Default::default()
                },
            );
            workflow(k, "w", |c| async move { c.call("step", &()).await });
        })
        .await;
    let read = s.hold(call_of("step", "get", false));
    let res = run(&k, "w", "w1");
    read.held.reached("the replay's read").await;
    // Past the backoff, within the drive's lease. The timer that p set for
    // the backoff itself comes later than the test waits.
    w.pass(LEASE * 3 / 4);
    k.tick().await.unwrap();
    let step = w.kid("w1");
    w.until("the second attempt", || w.completed(&step)).await;
    read.go.open();
    suspends(res).await;
    w.goes_on("w1").await;
    assert_eq!(w.runs.get("step"), 2);
}

/// Defines w: at once a wait for "go", and a step that runs until let go,
/// begun once the replay has read the wait.
struct WaitAndStep {
    runs: Arc<Counts>,
    first: Arc<AtomicBool>,
    running: Gate,
    let_go: Gate,
}

impl WaitAndStep {
    fn new(w: &World) -> WaitAndStep {
        WaitAndStep {
            runs: w.runs.clone(),
            first: Arc::new(AtomicBool::new(true)),
            running: Gate::new(),
            let_go: Gate::new(),
        }
    }

    /// Defines it as workflow name, for process owner.
    fn define(&self, k: &Kairo, name: &str, owner: &'static str) {
        let (runs, running, let_go) =
            (self.runs.clone(), self.running.clone(), self.let_go.clone());
        action(k, "step", move || {
            runs.add("step");
            running.open();
            let let_go = let_go.clone();
            async move {
                let_go.opened().await;
                Ok("stepped".into())
            }
        });
        let (runs, first) = (self.runs.clone(), self.first.clone());
        workflow(k, name, move |c| {
            runs.add(&format!("w at {owner}"));
            let mine = first.swap(false, SeqCst);
            async move {
                let waited = Gate::new();
                let read = Opens(waited.clone());
                c.parallel(vec![
                    branch(move |c: Context| async move {
                        let _read = read;
                        c.wait_for::<String>("go").await.map(|_| ())
                    }),
                    branch(move |c: Context| async move {
                        if mine {
                            waited.opened().await;
                        }
                        c.call::<String, _>("step", &()).await.map(|_| ())
                    }),
                ])
                .await?;
                Ok("both".into())
            }
        });
    }
}

/// A signal comes to another process while this one drives the workflow, its
/// replay past the wait: that process does not take the lease, nor drive.
#[tokio::test(start_paused = true)]
async fn drive_on_across_processes() {
    let w = World::new();
    let b = WaitAndStep::new(&w);
    let (p, _) = w.process("p", |k| b.define(k, "w", "p")).await;
    let (q, _) = w.process("q", |k| b.define(k, "w", "q")).await;
    let res = run(&p, "w", "w1");
    b.running.reached("the step").await;
    let before = w.leases();
    q.signal("w1", "go", "s").await.unwrap();
    let after = w.leases();
    assert_eq!((before.len(), after.len()), (1, 1));
    assert_eq!(after[0].owner, "p");
    assert_eq!(after[0].until, before[0].until);
    assert_ne!(after[0].attempt, before[0].attempt);
    assert_eq!(w.runs.get("w at q"), 0, "q drove the workflow p drives");
    b.let_go.open();
    suspends(res).await;
    w.ended("p").await;
    w.ticked_on(&q, "w1").await;
    assert_eq!(w.runs.get("step"), 1);
}

/// The same, the wait and the step being a child workflow's, replayed within
/// the drive of its parent. The process the signal came to drives the child
/// alone, and reads the step unfinished: each replay misses one of the two.
#[tokio::test(start_paused = true)]
async fn drive_on_across_processes_in_a_child() {
    let w = World::new();
    let b = WaitAndStep::new(&w);
    let def = |k: &Kairo, owner| {
        b.define(k, "both", owner);
        workflow(k, "w", |c| async move { c.child("both", &()).await });
    };
    let (p, _) = w.process("p", |k| def(k, "p")).await;
    let (q, _) = w.process("q", |k| def(k, "q")).await;
    let res = run(&p, "w", "w1");
    b.running.reached("the step").await;
    q.signal(&w.kid("w1"), "go", "s").await.unwrap();
    b.let_go.open();
    suspends(res).await;
    w.ended("p").await;
    w.ticked_on(&q, "w1").await;
    assert_eq!(w.runs.get("step"), 1);
}

/// Two processes replay one child workflow, each under a lease of its own: q
/// drives the child, which got a signal, and p its parent, run again. Each
/// runs one of its two steps, and reads the other's while it runs. No replay
/// reads both, and no process stops.
#[tokio::test(start_paused = true)]
async fn drive_on_after_halves_of_a_child() {
    let w = World::new();
    let gates: Arc<HashMap<String, Gate>> = Arc::new(
        ["x", "y", "go"]
            .map(|g| (g.to_string(), Gate::new()))
            .into(),
    );
    let def = |k: &Kairo, owner: &'static str| {
        for step in ["x", "y"] {
            let (runs, gates) = (w.runs.clone(), gates.clone());
            action(k, step, move || {
                runs.add(step);
                gates[step].open();
                let go = gates["go"].clone();
                async move {
                    go.opened().await;
                    Ok(String::new())
                }
            });
        }
        let gates = gates.clone();
        workflow(k, "kid", move |c| {
            // The step of the other process is reached once it runs there.
            let step = |name: &'static str, by: &str| {
                let (gates, other) = (gates.clone(), owner != by);
                branch(move |c: Context| async move {
                    if other {
                        gates[name].opened().await;
                    }
                    c.call::<String, _>(name, &()).await.map(|_| ())
                })
            };
            let steps = vec![step("x", "q"), step("y", "p")];
            async move {
                c.wait_for::<String>("begin").await?;
                c.parallel(steps).await?;
                Ok(String::new())
            }
        });
        workflow(k, "w", |c| async move { c.child("kid", &()).await });
    };
    let (p, ps) = w.process("p", |k| def(k, "p")).await;
    let (q, qs) = w.process("q", |k| def(k, "q")).await;
    let p_read = ps.hold(call_of("x", "get", false));
    let q_read = qs.hold(call_of("y", "get", false));
    p_read.go.open();
    q_read.go.open();
    suspends(run(&p, "w", "w1")).await;
    let sent = signal(&q, &w.kid("w1"), "begin"); // returns once q drove the child
    gates["x"].reached("the step q runs").await;
    let res = run(&p, "w", "w1");
    p_read.held.reached("p's read of q's step").await;
    q_read.held.reached("q's read of p's step").await;
    gates["go"].open();
    suspends(res).await;
    sent.await.unwrap().unwrap();
    w.ended("q").await;
    w.ticked_on(&p, "w1").await;
    assert_eq!((w.runs.get("x"), w.runs.get("y")), (1, 1));
}

/// The process that runs the step lost its drive lease, and knows nothing of
/// it: the one that took it over read the step unfinished, and suspended.
#[tokio::test(start_paused = true)]
async fn drive_on_after_a_lost_lease() {
    let w = World::new();
    let b = WaitAndStep::new(&w);
    let (p, ps) = w.process("p", |k| b.define(k, "w", "p")).await;
    let (q, _) = w.process("q", |k| b.define(k, "w", "q")).await;
    run(&p, "w", "w1");
    b.running.reached("the step").await;
    q.signal("w1", "go", "s").await.unwrap();
    // Only the drive lease is over: the step's is renewed apart.
    let mut l = w.leases()[0].clone();
    l.until = (w.now)() - 1;
    w.mem.put_lease(l);
    q.tick().await.unwrap();
    assert_ne!(w.runs.get("w at q"), 0, "q took the drive over");
    assert_eq!(w.leases(), vec![]);
    // p dies as its step has settled: nothing in it drives on.
    let died = ps.die_at(call_of("step", "commit", true));
    b.let_go.open();
    died.held.reached("the step's outcome").await;
    w.ticked_on(&q, "w1").await;
    assert_eq!(w.runs.get("step"), 1);
}

/// A child workflow started from outside is not driven for a lease that only
/// expired (ADR 0065), but for a run that settled during its drive it is.
#[tokio::test(start_paused = true)]
async fn drive_on_external_child() {
    let w = World::new();
    let b = WaitAndStep::new(&w);
    let def = |k: &Kairo, owner| {
        b.define(k, "w", owner);
        workflow(k, "root", |c| async move { c.wait_for("end").await });
    };
    let (p, _) = w.process("p", |k| def(k, "p")).await;
    let (q, _) = w.process("q", |k| def(k, "q")).await;
    suspends(run(&p, "root", "root1")).await;
    let res = run_with(
        &p,
        "w",
        RunOptions {
            parent: Some("root1".into()),
            ..id("w1")
        },
    );
    b.running.reached("the step").await;
    q.signal("w1", "go", "s").await.unwrap();
    b.let_go.open();
    suspends(res).await;
    w.ended("p").await;
    w.ticked_on(&q, "w1").await;
}

/// The process the signal came to cannot drive the workflow: it keeps no
/// lease that others would wait for.
#[tokio::test(start_paused = true)]
async fn drive_on_without_the_workflow() {
    let w = World::new();
    let (p, _) = w.process("p", waits).await;
    suspends(run(&p, "w", "w1")).await;
    let (other, _) = w
        .process("other", |k| {
            workflow(k, "x", |_| async { Ok(String::new()) })
        })
        .await;
    other.signal("w1", "go", "s").await.unwrap();
    assert_eq!(w.leases()[0].owner, "", "the lease is not left to others");
    w.ticked_on(&p, "w1").await;
}

/// A drive lease the store did not end is ended later: the process, alive,
/// would renew it, and no other would drive the workflow on.
#[tokio::test(start_paused = true)]
async fn drive_on_after_a_failed_end() {
    let w = World::new();
    let (k, s) = w.process_for("p", Duration::from_millis(150), waits).await;
    s.fail_end.store(1, SeqCst);
    suspends(run(&k, "w", "w1")).await;
    w.until("the lease is not ended", || w.leases().is_empty())
        .await;
    assert_eq!(s.ends.load(SeqCst), 2);
}

/// The process the signal came to does not know the call-id rule of the
/// workflow (ADR 0101): it keeps no lease either.
#[tokio::test(start_paused = true)]
async fn drive_on_without_the_call_id_rule() {
    let w = World::new();
    let (p, _) = w.process("p", waits).await;
    suspends(run(&p, "w", "w1")).await;
    let rule = |n: Option<i32>| {
        w.mem.edit_run("w1", |r| {
            let mut input: serde_json::Value =
                serde_json::from_str(r.input.as_deref().unwrap()).unwrap();
            let known = std::mem::replace(&mut input["call_id_rule"], n.into());
            if n.is_none() {
                input["call_id_rule"] = 1.into();
            }
            assert_ne!(known, input["call_id_rule"]);
            r.input = Some(input.to_string());
        })
    };
    rule(Some(99));
    p.signal("w1", "go", "s").await.unwrap();
    w.pass(2 * LEASE);
    p.tick().await.unwrap();
    assert!(!w.completed("w1"));
    assert_eq!(w.leases()[0].owner, "", "the lease is not left to others");
    rule(None);
    w.ticked_on(&p, "w1").await;
}

/// A drive ends for a transient error, and a signal came to another process
/// meanwhile: the lease, not handed over then, is not kept.
#[tokio::test(start_paused = true)]
async fn drive_on_after_a_transient_error() {
    let w = World::new();
    let b = WaitAndStep::new(&w);
    let def = |k: &Kairo| {
        b.define(k, "w", "p");
        busy_work(k);
    };
    let (p, ps) = w.process("p", def).await;
    let (q, _) = w.process("q", |k| b.define(k, "w", "q")).await;
    let res = run(&p, "w", "w1");
    b.running.reached("the step").await;
    q.signal("w1", "go", "s").await.unwrap();
    ps.fail_at(call_of("step", "get", true));
    b.let_go.open();
    suspends(res).await;
    busy(&w, &p).await;
    w.taken_on(&q, "w1").await;
    assert_eq!(w.runs.get("step"), 1);
}

/// A process stops while it drives, and one of its name that does other work
/// comes after it: that one does not renew what it does not drive.
#[tokio::test(start_paused = true)]
async fn drive_on_after_a_restart_with_other_work() {
    let w = World::new();
    let (p, s) = w.process("p", waits).await;
    let died = s.die_at(call_of("go", "get", false));
    run(&p, "w", "w1");
    died.held.reached("the replay's read").await;
    let (p, _) = w.process("p", busy_work).await;
    busy(&w, &p).await;
    // As when the store was not reached to end the leases of its name.
    let mut l = w.leases().into_iter().find(|l| l.run == "w1").unwrap();
    l.until = (w.now)() + LEASE.as_millis() as i64;
    w.mem.put_lease(l);
    let (q, _) = w.process("q", waits).await;
    q.signal("w1", "go", "s").await.unwrap();
    w.taken_on(&q, "w1").await;
}

/// A drive that lasts keeps its lease.
#[tokio::test(start_paused = true)]
async fn drive_under_way_is_renewed() {
    let w = World::new();
    let b = WaitAndStep::new(&w);
    let (p, _) = w.process("p", |k| b.define(k, "w", "p")).await;
    let (q, _) = w.process("q", |k| b.define(k, "w", "q")).await;
    let res = run(&p, "w", "w1");
    b.running.reached("the step").await;
    for _ in 0..4 {
        tokio::time::sleep(LEASE / 2).await;
        q.tick().await.unwrap();
    }
    assert_eq!(w.runs.get("w at q"), 0, "q drove the workflow p drives");
    b.let_go.open();
    suspends(res).await;
}

/// So it does if it began before the process started, and it runs no step;
/// and a run that settles then leaves its workflow to be driven on.
#[tokio::test(start_paused = true)]
async fn drive_before_the_start_is_renewed() {
    let w = World::new();
    let mut o = options(w.store(), &w.now);
    o.mode = Mode::Suspend;
    o.lease = LEASE;
    let k = Kairo::open(o).await.unwrap();
    waits(&k);
    let let_go = Gate::new();
    let gate = let_go.clone();
    workflow(&k, "long", move |_| {
        let gate = gate.clone();
        async move {
            gate.opened().await;
            Ok(String::new())
        }
    });
    let res = run(&k, "long", "w1");
    tokio::time::sleep(3 * LEASE).await;
    assert!(w.leases()[0].until > (w.now)(), "not renewed");
    let_go.open();
    res.await.unwrap().unwrap();
    suspends(run(&k, "w", "w2")).await;
    k.signal("w2", "go", "s").await.unwrap();
    assert_eq!(w.leases().len(), 1);
    k.start().await.unwrap();
    w.ticked_on(&k, "w2").await;
}

/// Signals keep coming to a process without the workflow: they do not put
/// off when others take it up.
#[tokio::test(start_paused = true)]
async fn drive_on_beside_steady_signals() {
    let w = World::new();
    let (p, _) = w.process("p", waits).await;
    suspends(run(&p, "w", "w1")).await;
    let (other, _) = w.process("other", |_| {}).await;
    for _ in 0..3 {
        other.signal("w1", "go", "s").await.unwrap();
        w.pass(LEASE * 2 / 5);
    }
    p.tick().await.unwrap();
    w.goes_on("w1").await;
}

/// The replay of a child workflow started from outside left its record: it
/// is not tried again until something of it happens.
#[tokio::test(start_paused = true)]
async fn stuck_external_child_is_not_tried_again() {
    let w = World::new();
    let runs = w.runs.clone();
    let (p, _) = w
        .process("p", |k| {
            workflow(k, "root", |c| async move { c.wait_for("end").await });
            action(k, "step", || async { Ok(String::new()) });
            workflow(k, "w", move |c| {
                runs.add("w");
                let first = runs.get("w") == 1;
                async move {
                    c.call::<String, _>("step", &first).await?;
                    c.wait_for("go").await
                }
            });
        })
        .await;
    suspends(run(&p, "root", "root1")).await;
    let o = RunOptions {
        parent: Some("root1".into()),
        ..id("w1")
    };
    suspends(run_with(&p, "w", o)).await;
    p.signal("w1", "go", "s").await.unwrap();
    tokio::time::sleep(3 * LEASE).await;
    assert!(!w.completed("w1"), "it left no record");
    assert_eq!(w.runs.get("w"), 2);
}

/// The store fails as a child workflow is driven on, on its own: a tick
/// takes that up, by its parent's replay, and nothing before it.
#[tokio::test(start_paused = true)]
async fn failing_child_is_left_to_a_tick() {
    let w = World::new();
    let runs = w.runs.clone();
    let (p, s) = w
        .process("p", |k| {
            workflow(k, "kid", move |c| {
                runs.add("kid");
                async move { c.wait_for("go").await }
            });
            workflow(k, "w", |c| async move { c.child("kid", &()).await });
        })
        .await;
    suspends(run(&p, "w", "w1")).await;
    let failed = s.fail_at(call_of("go", "get", true));
    p.signal(&w.kid("w1"), "go", "s").await.unwrap();
    failed.held.reached("the failure").await;
    tokio::time::sleep(3 * LEASE).await;
    assert_eq!(w.runs.get("kid"), 2);
    w.ticked_on(&p, "w1").await;
}

/// The store fails as the process the signal came to is to drive the
/// workflow on: that process, alive and busy, does not keep the lease.
#[tokio::test(start_paused = true)]
async fn drive_on_after_a_failed_redrive() {
    let w = World::new();
    let (p, s) = w.process("p", waits_and_busy).await;
    let (q, _) = w.process("q", waits).await;
    suspends(run(&p, "w", "w1")).await;
    busy(&w, &p).await;
    let failed = s.fail_at(Box::new(|op, r| op == "get" && r.id == "w1"));
    signal(&p, "w1", "go");
    failed.held.reached("the failure").await;
    w.taken_on(&q, "w1").await;
}

/// The signal's transaction commits, and its answer is lost: nothing in the
/// process, alive and busy, sees that it did.
#[tokio::test(start_paused = true)]
async fn drive_on_after_a_lost_answer() {
    let w = World::new();
    let (p, s) = w.process("p", waits_and_busy).await;
    let (q, _) = w.process("q", waits).await;
    suspends(run(&p, "w", "w1")).await;
    busy(&w, &p).await;
    s.fail_at(call_of("go", "commit", true));
    assert!(p.signal("w1", "go", "s").await.is_err());
    w.taken_on(&q, "w1").await;
}

/// The process's claim of the drive commits, and its answer is lost, or the
/// application dropped the run that waited for it: the process, alive and
/// busy, does not keep a lease it does not drive under.
async fn lost_claim(dropped: bool) {
    let w = World::new();
    let (p, s) = w.process("p", waits_and_busy).await;
    let (q, _) = w.process("q", waits).await;
    suspends(run(&p, "w", "w1")).await;
    busy(&w, &p).await;
    let claims: Matches = Box::new(|op, r| op == "claim" && r.id == "w1");
    let claim = if dropped {
        s.hold(claims)
    } else {
        s.fail_at(claims)
    };
    let res = run(&p, "w", "w1");
    claim.held.reached("the claim").await;
    if dropped {
        res.abort();
    }
    let _ = res.await;
    q.signal("w1", "go", "s").await.unwrap();
    w.taken_on(&q, "w1").await;
}

#[tokio::test(start_paused = true)]
async fn drive_on_after_a_lost_claim() {
    lost_claim(false).await;
}

#[tokio::test(start_paused = true)]
async fn drive_on_after_a_dropped_claim() {
    lost_claim(true).await;
}

/// The same of a start, which sets the drive lease with the run.
async fn lost_start(dropped: bool) {
    let w = World::new();
    let (p, s) = w.process("p", waits_and_busy).await;
    let (q, _) = w.process("q", waits).await;
    busy(&w, &p).await;
    let starts: Matches = Box::new(|op, r| op == "commit" && r.id == "w1");
    let start = if dropped {
        s.hold(starts)
    } else {
        s.fail_at(Box::new(|op, r| op == "get" && r.id == "w1"));
        s.fail_at(starts)
    };
    let res = run(&p, "w", "w1");
    start.held.reached("the start").await;
    if dropped {
        res.abort();
    }
    let _ = res.await;
    q.signal("w1", "go", "s").await.unwrap();
    w.taken_on(&q, "w1").await;
}

#[tokio::test(start_paused = true)]
async fn drive_on_after_a_lost_start() {
    lost_start(false).await;
}

#[tokio::test(start_paused = true)]
async fn drive_on_after_a_dropped_start() {
    lost_start(true).await;
}

/// Defines w: a wait for "approved" beside "x" (in child workflow "kid",
/// which then fails, if in_kid) and then "ask": the function's result is
/// that it waits, however the branch with "x" ended.
fn approval(w: &World, in_kid: bool) -> impl Fn(&Kairo) {
    let runs = w.runs.clone();
    move |k| {
        for name in ["x", "ask"] {
            let runs = runs.clone();
            action(k, name, move || {
                runs.add(name);
                async { Ok(String::new()) }
            });
        }
        workflow(k, "kid", |c| async move {
            c.call::<String, _>("x", &()).await?;
            Err(Error::msg("no"))
        });
        workflow(k, "w", move |c| async move {
            c.parallel(vec![
                branch(
                    |c: Context| async move { c.wait_for::<String>("approved").await.map(|_| ()) },
                ),
                branch(move |c: Context| async move {
                    if in_kid {
                        match c.child::<String, _>("kid", &()).await {
                            Err(Error::Workflow(_)) => {}
                            r => return r.map(|_| ()),
                        }
                    } else {
                        c.call::<String, _>("x", &()).await?;
                    }
                    c.call::<String, _>("ask", &()).await.map(|_| ())
                }),
            ])
            .await?;
            Ok(String::new())
        });
    }
}

async fn asks(w: &World, k: &Kairo) {
    w.pass(2 * LEASE);
    for _ in 0..4 {
        k.tick().await.unwrap();
    }
    assert_eq!((w.runs.get("x"), w.runs.get("ask")), (1, 1), "x, ask");
}

/// The process closes as the replay reads that x settled.
#[tokio::test(start_paused = true)]
async fn drive_on_after_a_close_beside_a_wait() {
    let w = World::new();
    let def = approval(&w, true);
    let (p, s) = w.process("p", &def).await;
    let (q, _) = w.process("q", &def).await;
    let read = s.hold(call_of("x", "get", true));
    let res = run(&p, "w", "w1");
    read.held.reached("the read of the outcome").await;
    p.close().await.unwrap();
    read.go.open();
    suspends(res).await;
    asks(&w, &q).await;
}

/// The application drops its run while x settles: the process goes on.
#[tokio::test(start_paused = true)]
async fn drive_on_after_a_dropped_run_beside_a_wait() {
    let w = World::new();
    let (p, s) = w.process("p", approval(&w, false)).await;
    let read = s.hold(call_of("x", "get", true));
    let res = run(&p, "w", "w1");
    read.held.reached("the read of the outcome").await;
    res.abort();
    w.until("ask is not run", || w.runs.get("ask") == 1).await;
    assert_eq!(w.runs.get("x"), 1);
}

/// The store fails as the replay reads that x settled.
#[tokio::test(start_paused = true)]
async fn drive_on_after_a_failed_read_beside_a_wait() {
    let w = World::new();
    let (p, s) = w.process("p", approval(&w, false)).await;
    s.fail_at(call_of("x", "get", true));
    suspends(run(&p, "w", "w1")).await;
    assert!(w.leases()[0].until > (w.now)(), "not put off");
    asks(&w, &p).await;
}

/// The child workflow beside the wait is of a version not here: its process
/// stopped between two of its steps, and only the drive's lease tells of it.
#[tokio::test(start_paused = true)]
async fn drive_on_without_the_childs_version() {
    let w = World::new();
    let def = approval(&w, true);
    let (p, s) = w.process("p", &def).await;
    let read = s.die_at(call_of("x", "get", true));
    let res = run(&p, "w", "w1");
    read.held.reached("the read of the outcome").await;
    res.abort();
    let (other, _) = w
        .process("other", |k| {
            let v2 = WorkflowOptions {
                version: "2".into(),
                ..Default::default()
            };
            k.workflow("kid", |_, _: ()| async { Ok(String::new()) }, v2);
            workflow(k, "w", |c| async move {
                let kid = branch(|c: Context| async move {
                    c.child::<String, _>("kid", &()).await.map(|_| ())
                });
                let wait = branch(|c: Context| async move {
                    c.wait_for::<String>("approved").await.map(|_| ())
                });
                c.parallel(vec![wait, kid]).await?;
                Ok(String::new())
            });
        })
        .await;
    w.pass(2 * LEASE);
    other.tick().await.unwrap();
    let (q, _) = w.process("q", &def).await;
    asks(&w, &q).await;
}

/// Two drives of one run at once in a process. Each read one of two steps
/// between its attempts, and the outcome of the other: neither goes on. The
/// drive the lease has the token of ends first.
#[tokio::test(start_paused = true)]
async fn drive_on_after_two_drives_at_once() {
    let w = World::new();
    let (settle, late, first_ends) = (Gate::new(), Gate::new(), Gate::new());
    let runs = w.runs.clone();
    let (p, _) = w
        .process("p", |k| {
            for name in ["x", "y"] {
                let (runs, settle) = (runs.clone(), settle.clone());
                k.action(
                    name,
                    Effect::Unprotected,
                    move |_, _: ()| {
                        runs.add(name);
                        let (first, settle) = (runs.get(name) == 1, settle.clone());
                        async move {
                            if first {
                                return Err(retryable("again"));
                            }
                            settle.opened().await;
                            Ok(String::new())
                        }
                    },
                    ActionOptions {
                        max_attempts: Some(3),
                        backoff: Some(LEASE / 2),
                        ..Default::default()
                    },
                );
            }
            let (runs, late, first_ends) = (runs.clone(), late.clone(), first_ends.clone());
            workflow(k, "w", move |c| {
                runs.add("w");
                let (n, late, first_ends) = (runs.get("w"), late.clone(), first_ends.clone());
                async move {
                    let step = |name: &'static str, wait: bool| {
                        let late = late.clone();
                        branch(move |c: Context| async move {
                            if wait {
                                late.opened().await;
                            }
                            c.call::<String, _>(name, &()).await.map(|_| ())
                        })
                    };
                    let res = c.parallel(vec![step("x", n == 2), step("y", n == 1)]).await;
                    if n == 1 {
                        first_ends.opened().await;
                    }
                    res.map(|_| String::new())
                }
            });
        })
        .await;
    let between = |n: usize| {
        let waiting = w.mem.snapshot();
        waiting.values().filter(|r| !r.timers.is_empty()).count() == n
    };
    let one = run(&p, "w", "w1");
    w.until("x's first attempt", || between(1)).await;
    tokio::time::sleep(LEASE / 60).await; // read by the first drive
    let two = run(&p, "w", "w1");
    w.until("y's first attempt", || between(2)).await;
    tokio::time::sleep(LEASE / 60).await;
    w.pass(LEASE * 3 / 4);
    late.open(); // each drive reaches the other step, and has it go on
    w.until("the second attempts", || {
        w.runs.get("x") + w.runs.get("y") == 4
    })
    .await;
    settle.open();
    suspends(two).await;
    first_ends.open();
    suspends(one).await;
    w.ticked_on(&p, "w1").await;
    assert_eq!((w.runs.get("x"), w.runs.get("y")), (2, 2));
}

/// w1 as a child workflow started from outside, under root1, both waiting.
async fn external(w: &World) -> (Kairo, Arc<Held>, impl Fn(&Kairo)) {
    let runs = w.runs.clone();
    let def = move |k: &Kairo| {
        waits(k);
        let runs = runs.clone();
        workflow(k, "root", move |c| {
            runs.add("root");
            async move { c.wait_for("end").await }
        });
    };
    let (p, s) = w.process("p", &def).await;
    suspends(run(&p, "root", "root1")).await;
    let o = RunOptions {
        parent: Some("root1".into()),
        ..id("w1")
    };
    suspends(run_with(&p, "w", o)).await;
    (p, s, def)
}

/// The process a signal to a child workflow started from outside came to
/// stops before it drives it on: a tick does, and leaves its parent alone.
#[tokio::test(start_paused = true)]
async fn drive_on_external_child_after_a_stop() {
    let w = World::new();
    let (p, s, def) = external(&w).await;
    let died = s.die_at(call_of("go", "commit", true));
    signal(&p, "w1", "go");
    died.held.reached("the signal's commit").await;
    let (q, _) = w.process("q", def).await;
    w.ticked_on(&q, "w1").await;
    assert_eq!(w.runs.get("root"), 1, "its parent was replayed");
}

/// The store fails as a child workflow started from outside is driven on: a
/// tick does not take that lease up, the process does.
async fn failing_external(what: Matches, tick: bool) {
    let w = World::new();
    let (p, s, _) = external(&w).await;
    let failed = s.fail_at(what);
    p.signal("w1", "go", "s").await.unwrap();
    failed.held.reached("the failure").await;
    tokio::time::sleep(LEASE / 60).await;
    w.pass(2 * LEASE);
    if tick {
        p.tick().await.unwrap();
        assert_eq!(w.leases(), vec![]);
    }
    tokio::time::sleep(LEASE).await;
    w.goes_on("w1").await;
    assert_eq!(w.runs.get("root"), 1, "its parent was replayed");
}

#[tokio::test(start_paused = true)]
async fn drive_on_external_child_after_a_failure() {
    let claim = || -> Matches { Box::new(|op, r| op == "claim" && r.id == "w1") };
    for tick in [false, true] {
        failing_external(call_of("go", "get", true), tick).await;
        failing_external(claim(), tick).await;
    }
}

/// The drive lease of a child workflow whose process stopped is ended by the
/// replay of its parent that reaches it: it does not call for ticks for ever.
#[tokio::test(start_paused = true)]
async fn expired_child_drive_is_ended() {
    let w = World::new();
    let def = |k: &Kairo| {
        let runs = w.runs.clone();
        workflow(k, "kid", move |c| {
            runs.add("kid");
            async move {
                c.wait_for::<String>("one").await?;
                c.wait_for("two").await
            }
        });
        workflow(k, "w", |c| async move { c.child("kid", &()).await });
    };
    let (k, s) = w.process("p", def).await;
    suspends(run(&k, "w", "w1")).await;
    let kid = w.kid("w1");
    let died = s.die_at(call_of("one", "commit", true));
    signal(&k, &kid, "one");
    died.held.reached("the signal's commit").await;
    let (next, _) = w.process("q", def).await;
    w.pass(2 * LEASE);
    for _ in 0..3 {
        next.tick().await.unwrap();
    }
    assert_eq!(w.leases(), vec![], "left after ticks");
    let n = w.runs.get("kid");
    next.tick().await.unwrap();
    assert!(n >= 2 && w.runs.get("kid") == n, "{n} replays, then more");
    next.signal(&kid, "two", "s").await.unwrap();
    w.goes_on("w1").await;
}

/// A drive reads the outcomes of the steps it runs, its child workflows'
/// too: they write no drive lease, and ask for no other drive.
#[tokio::test(start_paused = true)]
async fn steps_of_a_drive_write_no_drive_lease() {
    async fn steps(c: &Context) -> Result<(), Error> {
        c.call::<String, _>("step", &1).await?;
        let step = |n: i32| {
            branch(
                move |c: Context| async move { c.call::<String, _>("step", &n).await.map(|_| ()) },
            )
        };
        c.parallel(vec![step(2), step(3)]).await
    }
    let w = World::new();
    let runs = w.runs.clone();
    let (k, s) = w
        .process("p", |k| {
            action(k, "step", || async { Ok("done".into()) });
            workflow(k, "kid", |c| async move {
                steps(&c).await?;
                Ok(String::new())
            });
            workflow(k, "w", move |c| {
                runs.add("w");
                async move {
                    steps(&c).await?;
                    c.child::<String, _>("kid", &()).await?;
                    c.wait_for("go").await
                }
            });
        })
        .await;
    suspends(run(&k, "w", "w1")).await;
    assert_eq!(s.parents.load(SeqCst), 0, "leases written by its calls");
    assert_eq!(w.leases(), vec![]);
    assert_eq!(w.runs.get("w"), 1);
    // The signal comes after the drive: one lease, one more drive.
    k.signal("w1", "go", "s").await.unwrap();
    w.goes_on("w1").await;
    assert_eq!((s.parents.load(SeqCst), w.runs.get("w")), (1, 2));
}

/// The store's part, each rule by itself.
#[tokio::test]
async fn settled_run_leaves_the_parents_lease() {
    let s = &MemStore::new();
    async fn put(s: &MemStore, id: &str, parent: &str, mut ch: Changes) -> bool {
        ch.row = Some(RunRow {
            id: id.into(),
            plan: "p".into(),
            hash: "h".into(),
            state: vec![1],
            status: "running".into(),
            parent: parent.into(),
            workflow: "w".into(),
            generation: "g".into(),
            ..Default::default()
        });
        ch.generation = "g".into();
        s.with_run(id, &mut |_| Ok(Some(ch.clone()))).await.unwrap();
        ch.read.load(SeqCst)
    }
    for (id, parent) in [("top", ""), ("mid", "top"), ("call", "mid")] {
        put(s, id, parent, Changes::default()).await;
    }
    let lease = |run: &str, owner: &str, attempt, until| LeaseRow {
        run: run.into(),
        attempt,
        owner: owner.into(),
        until,
        generation: "g".into(),
        ..Default::default()
    };
    let settle = |attempt, read_by| {
        let ch = Changes {
            set_leases: vec![lease("mid", "", attempt, 500)],
            read_by,
            ..Default::default()
        };
        put(s, "call", "mid", ch)
    };
    let held = |want: &[LeaseRow]| {
        let got: Vec<LeaseRow> = s
            .snapshot()
            .into_values()
            .filter_map(|r| r.leases.get(&0).cloned())
            .collect();
        assert_eq!(got, want);
    };
    let claim = |l, now| async move { s.claim_drive(l, now).await.unwrap() };
    let end = |l, resume| async move { s.end_drive(l, 101, resume).await.unwrap() };
    // None there: nobody's, until claimed.
    settle(1, None).await;
    held(&[lease("mid", "", 0, 500)]);
    assert!(claim(lease("mid", "p", 1, 500), 100).await);
    // Held, by the settling process or another: only its token changes, and
    // so of one held above.
    assert!(claim(lease("top", "q", 2, 300), 100).await);
    settle(3, None).await;
    held(&[lease("mid", "p", 3, 500), lease("top", "q", 3, 300)]);
    settle(4, None).await;
    held(&[lease("mid", "p", 4, 500), lease("top", "q", 4, 300)]);
    // Expired, too.
    assert!(claim(lease("top", "q", 4, 50), 100).await);
    settle(5, None).await;
    held(&[lease("mid", "p", 5, 500), lease("top", "q", 5, 50)]);
    // Read by the replay under a lease its owner holds: nothing written.
    assert!(settle(6, Some(lease("mid", "p", 0, 0))).await);
    // But the token of each other lease held on the parent or above it.
    held(&[lease("mid", "p", 5, 500), lease("top", "q", 6, 50)]);
    assert!(settle(5, Some(lease("top", "q", 0, 0))).await);
    held(&[lease("mid", "p", 5, 500), lease("top", "q", 6, 50)]);
    assert!(!settle(6, Some(lease("top", "p", 0, 0))).await);
    held(&[lease("mid", "p", 6, 500), lease("top", "q", 6, 50)]);
    // Ended: kept, expired and owned by none, if a run settled meanwhile.
    end(lease("mid", "p", 5, 0), false).await;
    held(&[lease("mid", "", 0, 100), lease("top", "q", 6, 50)]);
    end(lease("top", "p", 6, 0), false).await; // not its owner
    held(&[lease("mid", "", 0, 100), lease("top", "q", 6, 50)]);
    end(lease("top", "q", 6, 0), false).await;
    held(&[lease("mid", "", 0, 100)]);
    // Put off for a transient error, then settled: to be claimed at once.
    assert!(claim(lease("mid", "r", 7, 200), 101).await);
    s.hand_over(lease("mid", "", 7, 600)).await.unwrap();
    assert!(!claim(lease("mid", "p", 8, 600), 201).await);
    settle(7, None).await;
    held(&[lease("mid", "", 0, 500)]);
    // Settled again, it is not put off.
    let ch = Changes {
        set_leases: vec![lease("mid", "", 8, 900)],
        ..Default::default()
    };
    put(s, "call", "mid", ch).await;
    held(&[lease("mid", "", 0, 500)]);
    // Of another generation: left alone.
    let other = LeaseRow {
        generation: "h".into(),
        ..lease("mid", "", 8, 700)
    };
    let ch = Changes {
        set_leases: vec![other],
        ..Default::default()
    };
    put(s, "call", "mid", ch.clone()).await;
    held(&[lease("mid", "", 0, 500)]);
    assert!(claim(lease("mid", "r", 7, 500), 100).await);
    put(s, "call", "mid", ch).await;
    held(&[lease("mid", "r", 7, 500)]);
    // Renewed only if it is driven; a step's lease in any case.
    let step = LeaseRow {
        act: 1,
        ..lease("top", "r", 1, 500)
    };
    s.put_lease(step);
    let until_of_step = || s.snapshot()["top"].leases[&1].until;
    s.renew_leases("r", 510, &["top".into()]).await.unwrap();
    held(&[lease("mid", "r", 7, 500)]);
    assert_eq!(until_of_step(), 510);
    s.renew_leases("r", 520, &["mid".into()]).await.unwrap();
    held(&[lease("mid", "r", 7, 520)]);
    assert_eq!(until_of_step(), 520);
    // Held, it is claimed by its owner only; expired, by any.
    assert!(!claim(lease("mid", "p", 8, 600), 100).await);
    assert!(claim(lease("mid", "r", 8, 200), 100).await);
    assert!(claim(lease("mid", "p", 9, 600), 201).await);
    held(&[lease("mid", "p", 9, 600)]);
    end(lease("mid", "p", 9, 0), true).await;
    held(&[lease("mid", "", 9, 100)]);
    assert!(claim(lease("mid", "q", 10, 600), 101).await);
    end(lease("mid", "q", 10, 0), false).await;
    held(&[]);
}

/// A process takes a drive lease over while the outcome of a step, run by
/// the process that had it, is being committed: that transaction found the
/// lease held, and left out what tells to drive on. The replay of the
/// process that took over waits for it, and reads the outcome.
#[tokio::test(start_paused = true)]
async fn take_over_reads_the_outcome_under_way() {
    let w = World::new();
    let b = WaitAndStep::new(&w);
    let (p, ps) = w.process("p", |k| b.define(k, "w", "p")).await;
    let (q, qs) = w.process("q", |k| b.define(k, "w", "q")).await;
    run(&p, "w", "w1");
    b.running.reached("the step").await;
    q.signal("w1", "go", "s").await.unwrap();
    let committing = ps.hold(call_of("step", "committing", true));
    b.let_go.open();
    committing.held.reached("the outcome's commit").await;
    let mut l = w.leases()[0].clone();
    l.until = 1;
    w.mem.put_lease(l);
    qs.blocked.store(0, SeqCst);
    let ticked = tokio::spawn({
        let q = q.clone();
        async move { q.tick().await }
    });
    w.until("q's replay does not wait for the outcome", || {
        assert!(!ticked.is_finished(), "q's tick did not wait");
        qs.blocked.load(SeqCst) > 0
    })
    .await;
    committing.go.open();
    ticked.await.unwrap().unwrap();
    w.goes_on("w1").await;
}

/// A signal is being committed as the replay is to read the wait: it does not
/// wait for the signal, and reads the wait unsettled.
#[tokio::test(start_paused = true)]
async fn signal_under_way_as_the_replay_reads() {
    let w = World::new();
    let (p, s) = w.process("p", waits).await;
    let reading = s.hold(call_of("go", "recoverable", false));
    let res = run(&p, "w", "w1");
    reading.held.reached("the wait").await;
    let committing = s.hold(call_of("go", "committing", true));
    let sent = signal(&p, "w1", "go");
    committing.held.reached("the signal's commit").await;
    reading.go.open();
    suspends(res).await;
    committing.go.open();
    sent.await.unwrap().unwrap();
    w.goes_on("w1").await;
}

/// A long step of another workflow runs in the process: one that waits is
/// suspended all the same, and goes on, here or in another process.
#[tokio::test(start_paused = true)]
async fn drive_on_beside_a_long_step() {
    let w = World::new();
    let (p, _) = w.process("p", waits_and_busy).await;
    let (q, _) = w.process("q", waits).await;
    busy(&w, &p).await;
    for (id, signalled) in [("w1", &q), ("w2", &p)] {
        suspends(run(&p, "w", id)).await;
        assert!(w.leases().iter().all(|l| l.run != id), "it holds its lease");
        signal(signalled, id, "go"); // answers once its process is idle
        w.goes_on(id).await;
    }
    let ran = w.mem.snapshot()["busy1"].row.status.clone();
    assert_eq!(ran, "running");
}

/// The application drops a call whose run settled, before the replay read
/// it: a step's, or a child workflow's.
async fn dropped_call(kid: bool, stop: bool) {
    let w = World::new();
    let drop_it = Gate::new();
    let def = |k: &Kairo| {
        action(k, "step", || async { Ok("done".into()) });
        workflow(k, "kid", |_| async { Ok("done".into()) });
        let drop_it = drop_it.clone();
        workflow(k, "w", move |c| {
            let drop_it = drop_it.clone();
            async move {
                let call = async {
                    if kid {
                        return c.child("kid", &()).await;
                    }
                    c.call("step", &()).await
                };
                tokio::select! {
                    biased;
                    r = call => return r,
                    _ = drop_it.opened() => {}
                }
                c.wait_for("go").await
            }
        });
    };
    let (k, s) = w.process("p", def).await;
    let read = s.hold(call_of(if kid { "kid" } else { "step" }, "get", true));
    let res = run(&k, "w", "w1");
    read.held.reached("the read of the outcome").await;
    assert_eq!(s.parents.load(SeqCst), 0, "the replay was to read it");
    s.die_after_end.store(stop, SeqCst);
    drop_it.open();
    suspends(res).await;
    if !stop {
        return w.goes_on("w1").await;
    }
    let (next, _) = w.process("q", def).await;
    w.ticked_on(&next, "w1").await;
}

#[tokio::test(start_paused = true)]
async fn drive_on_after_a_dropped_call() {
    dropped_call(false, false).await;
    dropped_call(true, false).await;
}

#[tokio::test(start_paused = true)]
async fn drive_on_after_a_dropped_call_and_a_stop() {
    dropped_call(false, true).await;
    dropped_call(true, true).await;
}

/// The application drops its run of the workflow (a timeout, a client gone)
/// during the drive: the process, alive and busy, does not keep the lease.
#[tokio::test(start_paused = true)]
async fn drive_on_after_a_dropped_run() {
    let w = World::new();
    let (p, _) = w.process("p", waits_and_busy).await;
    let (q, _) = w.process("q", waits).await;
    busy(&w, &p).await;
    let res = run(&p, "w", "w1");
    w.until("the wait is not made", || w.mem.snapshot().len() == 4)
        .await;
    res.abort();
    q.signal("w1", "go", "s").await.unwrap();
    w.taken_on(&q, "w1").await;
}

/// The application drops its signal (a client gone) once it committed, and
/// before anything here saw that it did.
#[tokio::test(start_paused = true)]
async fn drive_on_after_a_dropped_signal() {
    let w = World::new();
    let (k, s) = w.process("p", waits).await;
    suspends(run(&k, "w", "w1")).await;
    let committed = s.hold(call_of("go", "commit", true));
    let sent = signal(&k, "w1", "go");
    committed.held.reached("the signal's commit").await;
    sent.abort();
    w.ticked_on(&k, "w1").await;
}

/// Three steps one after another, beside a wait for a signal that does not
/// come, joined by what ends with the first error.
async fn steps_beside_a_wait(name: &'static str, ends_with_the_steps: bool) {
    let w = World::new();
    let runs = w.runs.clone();
    let (k, _) = w
        .process("p", |k| {
            action(k, "step", move || {
                runs.add("step");
                async {
                    tokio::time::sleep(LEASE / 600).await; // the wait is read first
                    Ok("done".into())
                }
            });
            workflow(k, "w", move |c| async move {
                let steps = async {
                    for n in 0..3 {
                        c.call::<String, _>("step", &n).await?;
                    }
                    Ok("steps".to_string())
                };
                let wait = c.wait_for::<String>("go");
                match name {
                    "steps first" => tokio::try_join!(steps, wait).map(|r| r.0),
                    "wait first" => tokio::try_join!(wait, steps).map(|r| r.1),
                    _ => tokio::select! { biased; r = wait => r, r = steps => r },
                }
            });
        })
        .await;
    let res = run(&k, "w", "w1");
    w.until(&format!("{name}: the steps do not go on"), || {
        w.runs.get("step") == 3
    })
    .await;
    if !ends_with_the_steps {
        suspends(res).await;
        k.signal("w1", "go", "s").await.unwrap();
    }
    w.goes_on("w1").await;
    assert_eq!(w.runs.get("step"), 3);
}

#[tokio::test(start_paused = true)]
async fn steps_go_on_beside_a_wait_steps_first() {
    steps_beside_a_wait("steps first", false).await;
}

#[tokio::test(start_paused = true)]
async fn steps_go_on_beside_a_wait_wait_first() {
    steps_beside_a_wait("wait first", false).await;
}

#[tokio::test(start_paused = true)]
async fn steps_go_on_beside_a_wait_selected() {
    steps_beside_a_wait("select", true).await;
}

/// The same, the wait being a child workflow's.
#[tokio::test(start_paused = true)]
async fn steps_go_on_beside_a_child_that_waits() {
    let w = World::new();
    let runs = w.runs.clone();
    let (k, _) = w
        .process("p", |k| {
            action(k, "step", move || {
                runs.add("step");
                async { Ok("done".into()) }
            });
            workflow(k, "kid", |c| async move { c.wait_for("go").await });
            workflow(k, "w", |c| async move {
                let steps = async {
                    for n in 0..3 {
                        c.call::<String, _>("step", &n).await?;
                    }
                    Ok(())
                };
                tokio::try_join!(c.child("kid", &()), steps).map(|r| r.0)
            });
        })
        .await;
    suspends(run(&k, "w", "w1")).await;
    w.until("the steps do not go on", || w.runs.get("step") == 3)
        .await;
}

/// Calls that all wait suspend, and an error of the application's, or a
/// cancellation, does not wait for them.
#[tokio::test(start_paused = true)]
async fn a_suspension_waits_for_no_other() {
    let w = World::new();
    let (k, s) = w
        .process("p", |k| {
            action(k, "step", || async { Ok("done".into()) });
            workflow(k, "waits", |c| async move {
                tokio::try_join!(c.wait_for::<String>("a"), c.wait_for::<String>("b")).map(|r| r.0)
            });
            workflow(k, "fails", |c| async move {
                let fails = async {
                    c.call::<String, _>("step", &1).await?;
                    Err::<(), _>(Error::msg("no"))
                };
                tokio::try_join!(c.wait_for("a"), fails).map(|r| r.0)
            });
            workflow(k, "held", |c| async move {
                tokio::try_join!(c.wait_for("a"), c.call::<String, _>("step", &2)).map(|r| r.0)
            });
        })
        .await;
    suspends(run(&k, "waits", "w1")).await;
    let r = run(&k, "fails", "w2").await.unwrap();
    assert!(matches!(&r, Err(Error::Workflow(e)) if e.message == "no"));
    let read = s.hold(call_of("step", "get", true));
    let res = run(&k, "held", "w3");
    read.held.reached("the read of the outcome").await;
    let cancelled = tokio::time::timeout(LEASE / 6, k.cancel("w3")).await;
    cancelled.expect("cancelled").unwrap();
    let r = tokio::time::timeout(LEASE / 6, res).await;
    assert!(r.expect("the drive ends").unwrap().is_err());
}

/// A call the application keeps, but no longer polls, is not waited for: it
/// goes no further.
#[tokio::test(start_paused = true)]
async fn a_suspension_waits_for_no_call_left_unpolled() {
    let w = World::new();
    let (k, _) = w
        .process("p", |k| {
            action(k, "step", || async { Ok("done".into()) });
            workflow(k, "w", |c| async move {
                let mut call = std::pin::pin!(c.call("step", &()));
                tokio::select! {
                    biased;
                    r = &mut call => return r,
                    _ = async {} => {}
                }
                c.wait_for("go").await
            });
        })
        .await;
    suspends(run(&k, "w", "w1")).await;
    w.goes_on("w1").await;
}
