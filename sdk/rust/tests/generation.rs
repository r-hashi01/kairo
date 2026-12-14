//! ADR 0097 (sdk/go/generation_internal_test.go): an id used again, after
//! its earlier run's tree was removed (ADR 0054), is another run. What was
//! begun for the earlier run and comes late (a handler's outcome, a timer, a
//! recovery read before, the earlier run's workflow drive) changes nothing of
//! the new run. On tokio's paused time, where Go uses synctest. (A callback
//! of the earlier run is stage 5's.)

mod common;

use common::{id, quiet};
use kairo_sdk::*;
use std::sync::atomic::{AtomicI32, AtomicI64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::{mpsc, Semaphore};

const REUSED: &str = "reused";

fn ok<T>(v: T) -> Result<T, StepError> {
    Ok(v)
}

/// A process whose finished trees are removed a minute after they finish,
/// with leases that do not expire in a test.
async fn reuse(mut opts: impl FnMut(&mut Options)) -> (Kairo, Arc<MemStore>) {
    let mem = Arc::new(MemStore::new());
    let now = common::clock(Arc::new(AtomicI64::new(0)));
    let mut o = common::options(mem.clone(), &now);
    o.keep_finished = Some(Duration::from_secs(60));
    o.lease = Duration::from_secs(3600);
    opts(&mut o);
    (Kairo::open(o).await.unwrap(), mem)
}

/// Cancels workflow REUSED's run, lets its tree be removed, and starts
/// workflow w again with the same id and input.
async fn again(k: &Kairo) {
    quiet().await;
    k.cancel(REUSED).await.unwrap();
    quiet().await;
    tokio::time::sleep(Duration::from_secs(120)).await;
    k.hooks().sweep().await.unwrap();
    assert!(
        k.get(REUSED).await.unwrap_err().is_unknown_run(),
        "the earlier run was not removed"
    );
    k.submit("w", "x", id(REUSED)).await.unwrap();
    quiet().await;
}

/// Workflow REUSED's one call.
async fn only_call(k: &Kairo) -> RunInfo {
    let kids = k.children(REUSED).await.unwrap();
    assert_eq!(kids.len(), 1, "calls of the run: {kids:?}");
    kids[0].clone()
}

async fn step_lease(mem: &MemStore, run: &str) -> LeaseRow {
    let all = mem.expired_leases(i64::MAX, 100).await.unwrap();
    all.into_iter()
        .find(|l| l.run == run && l.act != 0)
        .unwrap_or_else(|| panic!("no step lease of {run}"))
}

type Rx = Arc<tokio::sync::Mutex<mpsc::Receiver<String>>>;

/// The first attempt (the earlier run's) returns what old gives, and ignores
/// cancellation; the later ones what next gives.
fn gated(k: &Kairo, calls: Arc<AtomicI32>) -> (mpsc::Sender<String>, mpsc::Sender<String>) {
    let (old_tx, old_rx) = mpsc::channel::<String>(1);
    let (next_tx, next_rx) = mpsc::channel::<String>(1);
    let (old_rx, next_rx): (Rx, Rx) = (
        Arc::new(tokio::sync::Mutex::new(old_rx)),
        Arc::new(tokio::sync::Mutex::new(next_rx)),
    );
    k.action(
        "held",
        Effect::Unprotected,
        move |_t, _: String| {
            let first = calls.fetch_add(1, Ordering::SeqCst) == 0;
            let rx = if first {
                old_rx.clone()
            } else {
                next_rx.clone()
            };
            async move { ok(rx.lock().await.recv().await.unwrap_or_default()) }
        },
        ActionOptions::default(),
    );
    (old_tx, next_tx)
}

fn w_calls_held(k: &Kairo) {
    k.workflow(
        "w",
        |ctx: Context, i: String| async move { ctx.call::<String, _>("held", &i).await },
        WorkflowOptions::default(),
    );
}

#[tokio::test(start_paused = true)]
async fn late_outcome_of_an_earlier_run_changes_nothing() {
    let (k, mem) = reuse(|_| {}).await;
    let calls = Arc::new(AtomicI32::new(0));
    let (old, next) = gated(&k, calls.clone());
    w_calls_held(&k);
    k.start().await.unwrap();
    k.submit("w", "x", id(REUSED)).await.unwrap();
    again(&k).await;
    let call = only_call(&k).await;
    let held = step_lease(&mem, &call.run_id).await;
    old.send("old".into()).await.unwrap(); // the earlier run's handler returns now
    quiet().await;
    let c = only_call(&k).await;
    assert_eq!(
        c.status, "running",
        "the new run's call after the earlier outcome: {:?}",
        c.output
    );
    assert_eq!(
        step_lease(&mem, &call.run_id).await,
        held,
        "the new attempt's lease changed"
    );
    next.send("new".into()).await.unwrap();
    let out: String = k.await_(REUSED).await.unwrap();
    assert_eq!(out, "new");
    assert_eq!(calls.load(Ordering::SeqCst), 2);
    k.close().await.unwrap();
}

#[tokio::test(start_paused = true)]
async fn timer_of_an_earlier_run_changes_nothing() {
    let (k, mem) = reuse(|_| {}).await;
    let calls = Arc::new(AtomicI32::new(0));
    let c = calls.clone();
    k.action(
        "flaky",
        Effect::Unprotected,
        move |_t, _: String| {
            c.fetch_add(1, Ordering::SeqCst);
            async move { Err::<String, _>(retryable("not yet")) }
        },
        ActionOptions {
            max_attempts: Some(3),
            backoff: Some(Duration::from_secs(3600)),
            ..Default::default()
        },
    );
    k.workflow(
        "w",
        |ctx: Context, i: String| async move { ctx.call::<String, _>("flaky", &i).await },
        WorkflowOptions::default(),
    );
    k.start().await.unwrap();
    k.submit("w", "x", id(REUSED)).await.unwrap();
    quiet().await;
    let timers = || async { mem.due_timers(i64::MAX, 100).await.unwrap() };
    let earlier = timers().await;
    assert_eq!(
        earlier.len(),
        1,
        "the earlier run's backoff timers: {earlier:?}"
    );
    again(&k).await;
    let armed = timers().await;
    assert!(
        armed.len() == 1
            && armed[0].timer == earlier[0].timer
            && armed[0].generation != earlier[0].generation,
        "the new run's timers {armed:?}, the earlier run's {earlier:?}"
    );
    // The earlier run's timer, fired late (as its process held it).
    let err = k.hooks().fire(&earlier[0]).await.unwrap_err();
    assert!(err.is_stale_run(), "firing the earlier run's timer: {err}");
    quiet().await;
    assert_eq!(
        calls.load(Ordering::SeqCst),
        2,
        "the new run's second attempt started early"
    );
    assert_eq!(timers().await, armed, "the new run's timer changed");
    k.close().await.unwrap();
}

#[tokio::test(start_paused = true)]
async fn recovery_read_for_an_earlier_run_changes_nothing() {
    let (k, mem) = reuse(|_| {}).await;
    let calls = Arc::new(AtomicI32::new(0));
    let (old, next) = gated(&k, calls.clone());
    w_calls_held(&k);
    k.start().await.unwrap();
    k.submit("w", "x", id(REUSED)).await.unwrap();
    quiet().await;
    // A sweep read the earlier run's step lease (as expired) ...
    let read = step_lease(&mem, &only_call(&k).await.run_id).await;
    again(&k).await;
    let held = step_lease(&mem, &read.run).await;
    assert_ne!(
        held.generation, read.generation,
        "the leases share a generation"
    );
    // ... and takes it up only now, or puts it off.
    let err = k.hooks().recover(&read).await.unwrap_err();
    assert!(
        err.is_stale_run(),
        "recovering the earlier run's lease: {err}"
    );
    let mut put_off = read.clone();
    put_off.owner.clear();
    put_off.until = 1;
    mem.hand_over(put_off).await.unwrap();
    quiet().await;
    assert_eq!(
        step_lease(&mem, &read.run).await,
        held,
        "the new attempt's lease"
    );
    let c = only_call(&k).await;
    assert_eq!(
        (c.status.as_str(), calls.load(Ordering::SeqCst)),
        ("running", 2)
    );
    next.send("new".into()).await.unwrap();
    let out: String = k.await_(REUSED).await.unwrap();
    assert_eq!(out, "new");
    drop(old); // the earlier run's handler returns: close waits for it, as Go's does
    k.close().await.unwrap();
}

#[tokio::test(start_paused = true)]
async fn drive_of_an_earlier_run_changes_nothing() {
    let (k, _mem) = reuse(|_| {}).await;
    let drives = Arc::new(AtomicI32::new(0));
    let calls = Arc::new(AtomicI32::new(0));
    let old_drive = Arc::new(Semaphore::new(0));
    let new_drive = Arc::new(Semaphore::new(0));
    let old_err: Arc<Mutex<Option<Error>>> = Arc::default();
    let c = calls.clone();
    k.action(
        "a",
        Effect::Unprotected,
        move |_t, i: String| {
            c.fetch_add(1, Ordering::SeqCst);
            async move { ok(format!("from {i}")) }
        },
        ActionOptions::default(),
    );
    let (d, od, nd, oe) = (
        drives.clone(),
        old_drive.clone(),
        new_drive.clone(),
        old_err.clone(),
    );
    k.workflow(
        "w",
        move |ctx: Context, _: String| {
            let first = d.fetch_add(1, Ordering::SeqCst) == 0;
            let (od, nd, oe) = (od.clone(), nd.clone(), oe.clone());
            async move {
                if first {
                    let _ = od.acquire().await; // the earlier run's drive, past its run's end
                    let out = ctx.call::<String, _>("a", "earlier").await;
                    if let Err(e) = &out {
                        *oe.lock().unwrap() = Some(e.clone());
                    }
                    return out;
                }
                let _ = nd.acquire().await;
                ctx.call::<String, _>("a", "new").await
            }
        },
        WorkflowOptions::default(),
    );
    k.start().await.unwrap();
    k.submit("w", "x", id(REUSED)).await.unwrap();
    quiet().await;
    let old_gen = k.get(REUSED).await.unwrap().generation().to_string();
    again(&k).await;
    assert_eq!(
        drives.load(Ordering::SeqCst),
        2,
        "the new run was not driven while the earlier run's drive went on"
    );
    old_drive.add_permits(1);
    quiet().await;
    assert!(
        k.children(REUSED).await.unwrap().is_empty(),
        "children of the new run made by the earlier run's drive"
    );
    assert_eq!(k.get(REUSED).await.unwrap().status, "running");
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    // What that drive does when it ends: it finishes, cancels, settles the
    // tree of the run it drove, not of the new one.
    let h = k.hooks();
    let e = h
        .signal_gen(REUSED, &old_gen, "done", r#"{"ok":true,"value":"earlier"}"#)
        .await
        .unwrap_err();
    assert!(e.is_stale_run(), "finishing for the earlier run: {e}");
    let e = h.cancel_gen(REUSED, &old_gen).await.unwrap_err();
    assert!(e.is_stale_run(), "cancelling for the earlier run: {e}");
    let e = h
        .make_call(
            "a",
            "\"earlier\"",
            &format!("{REUSED}/made-by-earlier"),
            REUSED,
            &old_gen,
        )
        .await
        .unwrap_err();
    assert!(e.is_stale_run(), "a child made for the earlier run: {e}");
    new_drive.add_permits(1);
    let out: String = k.await_(REUSED).await.unwrap();
    assert_eq!(out, "from new");
    let call = only_call(&k).await;
    h.settle_descendants(REUSED, &old_gen).await.unwrap();
    assert_eq!(
        only_call(&k).await.status,
        call.status,
        "the new run's call after settling the earlier run's tree"
    );
    let e = old_err
        .lock()
        .unwrap()
        .clone()
        .expect("the earlier run's drive's call failed");
    assert!(
        e.is_stale_run() || e.is_cancelled(),
        "the earlier run's drive's call: {e}"
    );
    k.close().await.unwrap();
}

#[tokio::test(start_paused = true)]
async fn run_made_before_generations_takes_one_with_what_it_holds() {
    let mem = Arc::new(MemStore::new());
    let now = common::clock(Arc::new(AtomicI64::new(0)));
    let opts = |owner: &str| {
        let mut o = common::options(mem.clone(), &now);
        o.owner = Some(owner.into());
        o.lease = Duration::from_secs(60);
        o
    };
    // A process of a version before generations made the run, and stopped
    // with its call's step out.
    let k1 = Kairo::open(opts("k1")).await.unwrap();
    k1.action(
        "held",
        Effect::Unprotected,
        |tc: TaskContext, _: String| async move {
            tc.cancelled().await;
            Err::<String, _>(StepError::new("cancelled"))
        },
        ActionOptions::default(),
    );
    w_calls_held(&k1);
    k1.start().await.unwrap();
    k1.submit("w", "x", id(REUSED)).await.unwrap();
    quiet().await;
    let call = only_call(&k1).await;
    k1.close().await.unwrap();
    mem.strip_generations(&[REUSED, &call.run_id]);

    let k2 = Kairo::open(opts("k2")).await.unwrap();
    let calls = Arc::new(AtomicI32::new(0));
    let c = calls.clone();
    k2.action(
        "held",
        Effect::Unprotected,
        move |_t, _: String| {
            c.fetch_add(1, Ordering::SeqCst);
            async move { ok("done".to_string()) }
        },
        ActionOptions::default(),
    );
    w_calls_held(&k2);
    k2.start().await.unwrap();
    // An outcome the earlier version sent carries no generation: it applies
    // to no run. The call is given its generation, with its lease.
    let e = k2
        .hooks()
        .complete(&call.run_id, 1, 1, "", "\"old\"")
        .await
        .unwrap_err();
    assert!(e.is_stale_run(), "an outcome without a generation: {e}");
    let row = mem.get(&call.run_id).await.unwrap().unwrap();
    assert!(
        !row.generation.is_empty() && row.status == "running",
        "the call after: {row:?}"
    );
    assert_eq!(
        step_lease(&mem, &call.run_id).await.generation,
        row.generation
    );
    // The leases of the stopped process expire. The sweep gives the
    // workflow its generation (and its call its parent's), drives it, and
    // its replay takes the call's step up.
    tokio::time::sleep(Duration::from_secs(120)).await;
    k2.hooks().sweep().await.unwrap();
    let out: String = k2.await_(REUSED).await.unwrap();
    assert_eq!(out, "done");
    let wf = mem.get(REUSED).await.unwrap().unwrap();
    assert!(!wf.generation.is_empty());
    let c = only_call(&k2).await;
    assert_eq!(c.parent_generation(), wf.generation);
    assert!(c.output.is_some());
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    k2.close().await.unwrap();
}

/// A step lease without generation left of a run that is gone is of no
/// run: the sweep ends it, instead of putting it off forever.
#[tokio::test(start_paused = true)]
async fn lease_without_generation_of_no_run_ends() {
    let (k, mem) = reuse(|o| o.lease = Duration::from_secs(60)).await;
    k.start().await.unwrap();
    mem.put_lease(LeaseRow {
        run: "gone".into(),
        act: 1,
        attempt: 1,
        owner: "stopped".into(),
        until: 0,
        generation: String::new(),
    });
    k.hooks().sweep().await.unwrap();
    let all = mem.expired_leases(i64::MAX, 100).await.unwrap();
    assert!(all.is_empty(), "leases after the sweep: {all:?}");
    k.close().await.unwrap();
}

/// A child is advanced only once its parent's replay reached it (ADR 0062),
/// and reaching it for an earlier run of the parent's id is not reaching it
/// for the run now (ADR 0097).
#[tokio::test(start_paused = true)]
async fn reach_of_an_earlier_run_does_not_advance_the_new_run() {
    let mem = Arc::new(MemStore::new());
    let now = common::clock(Arc::new(AtomicI64::new(0)));
    let open = |owner: &str, version: &str| {
        let mut o = common::options(mem.clone(), &now);
        o.owner = Some(owner.into());
        o.mode = Mode::Suspend;
        o.keep_finished = Some(Duration::from_secs(60));
        o.lease = Duration::from_secs(60);
        let version = version.to_string();
        async move {
            let k = Kairo::open(o).await.unwrap();
            k.workflow(
                "w",
                |ctx: Context, i: String| async move { ctx.call::<String, _>("held", &i).await },
                WorkflowOptions {
                    version,
                    ..Default::default()
                },
            );
            k
        }
    };
    let earlier = Arc::new(Semaphore::new(0));
    let held_in_a = Arc::new(AtomicI32::new(0));
    let a = open("a", "v1").await;
    let (e, h) = (earlier.clone(), held_in_a.clone());
    a.action(
        "held",
        Effect::Unprotected,
        move |_t, _: String| {
            let first = h.fetch_add(1, Ordering::SeqCst) == 0;
            let e = e.clone();
            async move {
                if first {
                    let _ = e.acquire().await; // the earlier run's handler: goes on past its run
                }
                ok("from a".to_string())
            }
        },
        ActionOptions::default(),
    );
    a.start().await.unwrap();
    tokio::spawn({
        let a = a.clone();
        async move { a.run::<String, _>("w", "x", id(REUSED)).await }
    });
    quiet().await;

    let b = open("b", "v2").await;
    b.action(
        "held",
        Effect::Unprotected,
        |tc: TaskContext, _: String| async move {
            tc.cancelled().await; // runs until b stops
            Err::<String, _>(StepError::new("cancelled"))
        },
        ActionOptions::default(),
    );
    b.start().await.unwrap();
    b.cancel(REUSED).await.unwrap();
    tokio::time::sleep(Duration::from_secs(120)).await;
    b.hooks().sweep().await.unwrap();
    assert!(
        b.get(REUSED).await.unwrap_err().is_unknown_run(),
        "the earlier run was not removed"
    );
    tokio::spawn({
        let b = b.clone();
        async move { b.run::<String, _>("w", "x", id(REUSED)).await }
    });
    quiet().await;
    let call = only_call(&b).await;
    b.close().await.unwrap();
    quiet().await;
    let events = || mem.events(&call.run_id).len();
    let before = events();

    tokio::time::sleep(Duration::from_secs(120)).await; // b's leases expire
    a.hooks().sweep().await.unwrap();
    quiet().await;
    assert_eq!(
        events(),
        before,
        "the new run's call, which no replay of the new run reached, went on"
    );
    assert_eq!(held_in_a.load(Ordering::SeqCst), 1);
    earlier.add_permits(1);
    a.close().await.unwrap();
}

/// A drive begun for a run of an id that goes on after that run's tree was
/// removed makes no run of the id (ADR 0097).
#[tokio::test(start_paused = true)]
async fn drive_of_a_removed_run_makes_no_run() {
    let (k, _mem) = reuse(|_| {}).await;
    let drives = Arc::new(AtomicI32::new(0));
    let d = drives.clone();
    k.workflow(
        "w",
        move |_ctx: Context, i: String| {
            d.fetch_add(1, Ordering::SeqCst);
            async move { Ok(format!("done {i}")) }
        },
        WorkflowOptions::default(),
    );
    k.start().await.unwrap();
    let out: String = k.run("w", "x", id(REUSED)).await.unwrap();
    assert_eq!(out, "done x");
    let earlier_gen = k.get(REUSED).await.unwrap().generation().to_string();
    tokio::time::sleep(Duration::from_secs(120)).await;
    k.hooks().sweep().await.unwrap();
    assert!(
        k.get(REUSED).await.unwrap_err().is_unknown_run(),
        "the earlier run was not removed"
    );
    // The earlier run's drive goes on now (as one begun with its start,
    // holding the drive lease's token).
    let e = k
        .hooks()
        .drive(REUSED, &earlier_gen, "w", "\"x\"", "", 1)
        .await
        .unwrap_err();
    assert!(e.is_stale_run(), "the earlier run's drive: {e}");
    assert!(
        k.get(REUSED).await.unwrap_err().is_unknown_run(),
        "the earlier run's drive made a run of the id"
    );
    assert_eq!(drives.load(Ordering::SeqCst), 1);
    // A new run of the id is made and goes on as usual.
    let out: String = k.run("w", "y", id(REUSED)).await.unwrap();
    assert_eq!(out, "done y");
    let g = k.get(REUSED).await.unwrap().generation().to_string();
    assert!(!g.is_empty() && g != earlier_gen);
    k.close().await.unwrap();
}
