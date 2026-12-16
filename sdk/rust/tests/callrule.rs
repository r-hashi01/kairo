//! A run keeps the call-id rule it started with (ADR 0101): a new run's
//! start record keeps version 1, a run of version 1 or of none is driven by
//! the JSON rule, and a run of a version not known here is neither driven
//! nor replayed, and nothing of it is written; its result can be read.
//!
//! No SDK writes a version after 1 yet: the runs of one are made here by
//! editing the start record a run of version 1 was made with.

mod common;

use common::{id, options, quiet};
use kairo_sdk::canonical::{call_id, canonical};
use kairo_sdk::*;
use serde_json::{json, Value};
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicI64, AtomicUsize, Ordering};
use std::sync::Arc;

const PLAN_WORKFLOW: &str = "kairo.workflow";

fn ok<T>(v: T) -> Result<T, StepError> {
    Ok(v)
}

async fn open(mem: &Arc<MemStore>, now: &NowFn, mode: Mode) -> Kairo {
    let mut o = options(mem.clone(), now);
    o.mode = mode;
    Kairo::open(o).await.expect("open")
}

/// The start record's `call_id_rule` (None: the key is not there).
fn rule_of(row: &RunRow) -> Option<Value> {
    let v: Value = serde_json::from_str(row.input.as_deref().expect("an input")).expect("JSON");
    v.get("call_id_rule").cloned()
}

/// Sets run `id`'s start record's `call_id_rule` to `rule` (JSON text), or
/// removes it (None), as another SDK, or one before ADR 0101, writes it.
fn set_rule(mem: &MemStore, id: &str, rule: Option<&str>) {
    assert!(mem.edit_run(id, |r| {
        let mut v: BTreeMap<String, Box<serde_json::value::RawValue>> =
            serde_json::from_str(r.input.as_deref().unwrap()).unwrap();
        match rule {
            Some(t) => {
                v.insert("call_id_rule".into(), serde_json::from_str(t).unwrap());
            }
            None => {
                v.remove("call_id_rule");
            }
        }
        r.input = Some(serde_json::to_string(&v).unwrap());
    }));
}

/// The workflows and the action the tests drive, counting what runs.
#[derive(Default)]
struct Counted {
    /// Entries of workflow functions, by name.
    entered: common::Counts,
    paid: AtomicUsize,
}

impl Counted {
    /// "w" pays `amount` (the input) and waits for "go"; "p" runs "w" as a
    /// child with its input; "done" returns its input.
    fn define(self: &Arc<Self>, k: &Kairo) {
        let me = self.clone();
        k.action(
            "pay",
            Effect::Unprotected,
            move |_t, amount: Value| {
                me.paid.fetch_add(1, Ordering::SeqCst);
                async move { ok(format!("paid {amount}")) }
            },
            ActionOptions::default(),
        );
        let me = self.clone();
        k.workflow(
            "w",
            move |ctx: Context, amount: Value| {
                me.entered.add("w");
                async move {
                    let paid: String = ctx.call("pay", &amount).await?;
                    let go: String = ctx.wait_for("go").await?;
                    Ok(format!("{paid} {go}"))
                }
            },
            WorkflowOptions::default(),
        );
        let me = self.clone();
        k.workflow(
            "p",
            move |ctx: Context, amount: Value| {
                me.entered.add("p");
                async move { ctx.child::<String, _>("w", &amount).await }
            },
            WorkflowOptions::default(),
        );
        let me = self.clone();
        k.workflow(
            "done",
            move |_ctx: Context, v: Value| {
                me.entered.add("done");
                async move { Ok(v) }
            },
            WorkflowOptions::default(),
        );
    }
}

/// f, or a failure if it has not returned within a virtual hour: a drive
/// that is not refused waits for a result instead.
async fn bounded<T>(f: impl std::future::Future<Output = T>) -> T {
    tokio::time::timeout(std::time::Duration::from_secs(3600), f)
        .await
        .expect("no answer within a virtual hour")
}

fn clock() -> NowFn {
    common::clock(Arc::new(AtomicI64::new(0)))
}

/// A new run keeps version 1, whatever makes it: a submission, a child, a
/// run attached to a parent from outside (ADR 0065). Its calls' ids are the
/// JSON rule's: of the input's JSON text.
#[tokio::test(start_paused = true)]
async fn new_runs_keep_version_1() {
    let mem = Arc::new(MemStore::new());
    let now = clock();
    let c = Arc::new(Counted::default());
    let k = open(&mem, &now, Mode::Wait).await;
    c.define(&k);
    k.start().await.unwrap();
    let amount = json!({"b": 1.50, "a": "x"});
    k.submit("p", &amount, id("top")).await.unwrap();
    let attached = RunOptions {
        id: Some("attached".into()),
        parent: Some("top".into()),
        ..Default::default()
    };
    let c2 = c.clone();
    common::wait_until(move || c2.paid.load(Ordering::SeqCst) == 1).await;
    k.submit("done", &1, attached).await.unwrap();
    assert_eq!(
        k.run::<Value, _>("done", &2, id("plain")).await.unwrap(),
        json!(2)
    );
    let child = call_id("top", "kairo.workflow/w", &canonical(&amount).unwrap(), 0);
    let snap = mem.snapshot();
    for wid in ["top", child.as_str(), "attached", "plain"] {
        let row = &snap.get(wid).unwrap_or_else(|| panic!("no run {wid}")).row;
        assert_eq!(row.plan, PLAN_WORKFLOW);
        assert_eq!(rule_of(row), Some(json!(1)), "{wid}: {:?}", row.input);
    }
    let pay = call_id(&child, "kairo.call/pay", &canonical(&amount).unwrap(), 0);
    assert!(snap.contains_key(&pay), "no call {pay}: {:?}", snap.keys());
    k.close().await.unwrap();
}

/// A run without a version (started before it was kept) is driven by the
/// rule this SDK had then, the JSON rule: its recorded call is found by the
/// same id and not made again.
#[tokio::test(start_paused = true)]
async fn unversioned_runs_are_driven_by_the_json_rule() {
    let mem = Arc::new(MemStore::new());
    let now = clock();
    let c = Arc::new(Counted::default());
    let a = open(&mem, &now, Mode::Suspend).await;
    c.define(&a);
    a.start().await.unwrap();
    let amount = json!({"b": 1.50, "a": "x"});
    a.submit("w", &amount, id("w")).await.unwrap();
    assert_eq!(c.paid.load(Ordering::SeqCst), 1);
    set_rule(&mem, "w", None);
    a.close().await.unwrap();
    let b = open(&mem, &now, Mode::Suspend).await;
    c.define(&b);
    b.start().await.unwrap();
    b.signal("w", "go", "now").await.unwrap();
    let out: String = b.await_("w").await.unwrap();
    assert_eq!(out, r#"paid {"a":"x","b":1.5} now"#);
    assert_eq!(c.paid.load(Ordering::SeqCst), 1, "the call was made again");
    assert_eq!(
        rule_of(&mem.snapshot()["w"].row),
        None,
        "a version was written"
    );
    b.close().await.unwrap();
}

fn rule_unknown<T: std::fmt::Debug>(r: &Result<T, Error>, run: &str, rule: &str) {
    match r {
        Err(e) => match e.call_id_rule_unknown() {
            Some(u) if u.run_id == run && u.rule == rule => {
                assert_eq!(CallIdRuleError::KIND, "call_id_rule_unknown");
            }
            _ => panic!("{run}: {e}"),
        },
        Ok(v) => panic!("{run}: {v:?}"),
    }
}

/// A run of a version not known here (2, 0, a string, null) is not driven:
/// not by a sweep that finds its drive lease expired, not by a submission of
/// its id (it is refused, in either mode), not by a replay. Nothing of the
/// store is written, and nothing runs; Replay stops at its start.
#[tokio::test(start_paused = true)]
async fn unknown_rule_is_not_driven() {
    for rule in ["2", "0", r#""1""#, "null"] {
        let mem = Arc::new(MemStore::new());
        let now = clock();
        let c = Arc::new(Counted::default());
        let a = open(&mem, &now, Mode::Suspend).await;
        c.define(&a);
        a.start().await.unwrap();
        a.submit("w", &5, id("w")).await.unwrap();
        a.close().await.unwrap();
        set_rule(&mem, "w", Some(rule));
        // Its drive lease, of a process that stopped.
        mem.put_lease(LeaseRow {
            run: "w".into(),
            act: 0,
            attempt: 1,
            owner: "gone".into(),
            until: now() - 1,
            generation: mem.snapshot()["w"].row.generation.clone(),
        });
        let before = mem.snapshot();
        let entered = c.entered.get("w");
        let b = open(&mem, &now, Mode::Wait).await;
        c.define(&b);
        b.start().await.unwrap();
        b.tick().await.unwrap();
        quiet().await;
        rule_unknown(
            &bounded(b.run::<String, _>("w", &5, id("w"))).await,
            "w",
            rule,
        );
        rule_unknown(&bounded(b.submit("w", &5, id("w"))).await, "w", rule);
        let s = open(&mem, &now, Mode::Suspend).await;
        c.define(&s);
        s.start().await.unwrap();
        rule_unknown(
            &bounded(s.run::<String, _>("w", &5, id("w"))).await,
            "w",
            rule,
        );
        s.tick().await.unwrap();
        let r = b.replay("w").await.unwrap();
        assert_eq!(r.outcome, ReplayOutcome::Boundary, "{rule}");
        let at = r.boundary.as_ref().expect("a boundary");
        assert_eq!(
            (at.run_id.as_str(), at.status.as_str(), r.calls.len()),
            ("w", "call_id_rule_unknown", 1),
            "{rule}"
        );
        assert!(r.err.as_ref().is_some_and(Error::is_call_id_rule_unknown));
        quiet().await;
        assert_eq!(c.entered.get("w"), entered, "{rule}: driven");
        assert_eq!(c.paid.load(Ordering::SeqCst), 1, "{rule}: paid again");
        let after = mem.snapshot();
        for (k, v) in &before {
            if after.get(k) != Some(v) {
                panic!("{rule}: {k} changed:\n{v:?}\n{:?}", after.get(k));
            }
        }
        assert!(
            after == before,
            "{rule}: the store changed: {:?}",
            after.keys()
        );
        // Read as any other run.
        assert_eq!(b.get("w").await.unwrap().status, before["w"].row.status);
        // A signal is applied to its wait; the drive it wakes is not
        // claimed, and the workflow's row and events are not written. (The
        // wait that settles sets the workflow's drive lease, as it does for
        // any workflow (ADR 0059): how a process that does not know a run's
        // rule leaves shared leases is the next version's (ADR 0101).)
        for k in [&b, &s] {
            k.signal("w", "go", "now").await.unwrap();
            k.tick().await.unwrap();
            quiet().await;
        }
        assert_eq!(c.entered.get("w"), entered, "{rule}: driven once signalled");
        let after = mem.snapshot();
        assert!(
            (&after["w"].row, after["w"].events) == (&before["w"].row, before["w"].events),
            "{rule}: the workflow's run changed once signalled:\n{:?}\n{:?}",
            before["w"],
            after["w"]
        );
        b.close().await.unwrap();
        s.close().await.unwrap();
    }
}

/// A child is driven by its own start record's rule: a parent of version 1
/// that reaches a child of a version not known here stops, as one that left
/// its record (ADR 0084), and is not failed; nothing of the child is run or
/// written.
#[tokio::test(start_paused = true)]
async fn unknown_rule_child_is_not_driven() {
    let mem = Arc::new(MemStore::new());
    let now = clock();
    let c = Arc::new(Counted::default());
    let a = open(&mem, &now, Mode::Suspend).await;
    c.define(&a);
    a.start().await.unwrap();
    a.submit("p", &5, id("p")).await.unwrap();
    a.close().await.unwrap();
    let child = call_id("p", "kairo.workflow/w", "5", 0);
    set_rule(&mem, &child, Some("2"));
    let subtree = |s: &BTreeMap<String, MemRun>| {
        s.iter()
            .filter(|(k, _)| k.starts_with(&child))
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect::<Vec<_>>()
    };
    let before = subtree(&mem.snapshot());
    assert_eq!(
        before.len(),
        3,
        "the child, its call and its wait: {before:?}"
    );
    let entered = c.entered.get("w");
    let b = open(&mem, &now, Mode::Suspend).await;
    c.define(&b);
    b.start().await.unwrap();
    let out = b.run::<String, _>("p", &5, id("p")).await;
    rule_unknown(&out, &child, "2");
    assert!(out.unwrap_err().is_suspended());
    quiet().await;
    assert_eq!(c.entered.get("w"), entered, "the child was driven");
    assert_eq!(c.paid.load(Ordering::SeqCst), 1);
    assert!(subtree(&mem.snapshot()) == before, "the child changed");
    assert!(!b.get("p").await.unwrap().finished(), "the parent ended");
    b.close().await.unwrap();
}

/// The result of a run of a version not known here is read as any other's:
/// `run` of its id, `await_`, `get`. Replay still does not evaluate it.
#[tokio::test(start_paused = true)]
async fn unknown_rule_result_is_read() {
    for mode in [Mode::Wait, Mode::Suspend] {
        let mem = Arc::new(MemStore::new());
        let now = clock();
        let c = Arc::new(Counted::default());
        let k = open(&mem, &now, mode).await;
        c.define(&k);
        k.start().await.unwrap();
        assert_eq!(k.run::<i64, _>("done", &7, id("d")).await.unwrap(), 7);
        set_rule(&mem, "d", Some("2"));
        let before = mem.snapshot();
        assert_eq!(k.run::<i64, _>("done", &7, id("d")).await.unwrap(), 7);
        assert_eq!(k.await_::<i64>("d").await.unwrap(), 7);
        assert_eq!(k.get("d").await.unwrap().status, "completed");
        let r = k.replay("d").await.unwrap();
        assert_eq!(r.outcome, ReplayOutcome::Boundary);
        assert_eq!(c.entered.get("done"), 1, "{mode:?}: evaluated again");
        assert!(mem.snapshot() == before, "{mode:?}: the store changed");
        k.close().await.unwrap();
    }
}
