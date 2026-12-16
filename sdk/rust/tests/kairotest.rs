//! The Go SDK's behaviour suite (sdk/go/kairotest/suite.go), in memory, on
//! tokio's paused time: the cases of stage 2 (ADR 0098, decision 7.3).

mod common;

use common::{id, options, wait_until, wait_until_async, Counts, Logged, Wrapped};
use kairo_sdk::*;
use serde::{Deserialize, Serialize};
use std::sync::atomic::{AtomicBool, AtomicI32, AtomicI64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::{mpsc, Semaphore};

type Mem = Arc<MemStore>;

fn mem() -> Mem {
    Arc::new(MemStore::new())
}

fn clock() -> (NowFn, Arc<AtomicI64>) {
    let skew = Arc::new(AtomicI64::new(0));
    (common::clock(skew.clone()), skew)
}

async fn open(o: Options) -> Kairo {
    Kairo::open(o).await.expect("open")
}

fn ok<T>(v: T) -> Result<T, StepError> {
    Ok(v)
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Default)]
struct Edit {
    answers: Vec<String>,
    wrote: String,
    again: String,
}

/// A process that stops in the middle: another one resumes the workflow,
/// and nothing that finished runs again; the real call runs once.
#[tokio::test(start_paused = true)]
async fn resumed_elsewhere_runs_nothing_twice() {
    let store = mem();
    let (now, _) = clock();
    let runs = Arc::new(Counts::default());
    let hang = Arc::new(AtomicBool::new(true));
    let start = || {
        let (store, now, runs, hang) = (store.clone(), now.clone(), runs.clone(), hang.clone());
        async move {
            let k = open(options(store, &now)).await;
            let r = runs.clone();
            k.action(
                "llm",
                Effect::Unprotected,
                move |_t, q: String| {
                    r.add("llm");
                    async move { ok(q.to_uppercase()) }
                },
                ActionOptions::default(),
            );
            let r = runs.clone();
            k.action(
                "write",
                Effect::Real,
                move |_t, p: String| {
                    r.add("write");
                    async move { ok(format!("wrote {p}")) }
                },
                ActionOptions::default(),
            );
            k.workflow(
                "edit",
                move |ctx: Context, files: Vec<String>| {
                    let hang = hang.clone();
                    async move {
                        let answers = Arc::new(Mutex::new(vec![String::new(); files.len()]));
                        let mut bs = Vec::new();
                        for (i, f) in files.iter().enumerate() {
                            let (answers, f) = (answers.clone(), f.clone());
                            bs.push(branch(move |b: Context| async move {
                                let a: String = b.call("llm", &f).await?;
                                answers.lock().unwrap()[i] = a;
                                Ok(())
                            }));
                        }
                        ctx.parallel(bs).await?;
                        let w: String = ctx.call("write", &files[0]).await?;
                        if hang.load(Ordering::SeqCst) {
                            ctx.done().await; // as a process that stops here
                            return Err(Error::msg("stopped"));
                        }
                        let again: String = ctx.call("llm", "done").await?;
                        let answers = answers.lock().unwrap().clone();
                        Ok(Edit {
                            answers,
                            wrote: w,
                            again,
                        })
                    }
                },
                WorkflowOptions::default(),
            );
            k.start().await.unwrap();
            k
        }
    };
    let files = vec!["a".to_string(), "b".into(), "c".into()];
    let k1 = start().await;
    let first = tokio::spawn({
        let (k1, files) = (k1.clone(), files.clone());
        async move { k1.run::<Edit, _>("edit", &files, id("edit-1")).await }
    });
    wait_until(|| runs.get("write") == 1).await;
    assert_eq!(runs.get("llm"), 3);
    k1.close().await.unwrap();
    let _ = first.await.unwrap();

    hang.store(false, Ordering::SeqCst);
    let k2 = start().await;
    let want = Edit {
        answers: vec!["A".into(), "B".into(), "C".into()],
        wrote: "wrote a".into(),
        again: "DONE".into(),
    };
    let out: Edit = k2.run("edit", &files, id("edit-1")).await.unwrap();
    assert_eq!(out, want);
    assert_eq!((runs.get("write"), runs.get("llm")), (1, 4));
    // Run again: the result, and nothing runs.
    let again: Edit = k2.run("edit", &files, id("edit-1")).await.unwrap();
    assert_eq!(again, want);
    assert_eq!(runs.get("llm"), 4);
    k2.close().await.unwrap();
}

#[tokio::test(start_paused = true)]
async fn sleep_signal_and_child() {
    let (now, _) = clock();
    let k = open(options(mem(), &now)).await;
    k.action(
        "llm",
        Effect::Unprotected,
        |_t, q: String| async move { ok(q.to_uppercase()) },
        ActionOptions::default(),
    );
    #[derive(Serialize, Deserialize)]
    struct Approval {
        by: String,
    }
    k.workflow(
        "child",
        |ctx: Context, q: String| async move { ctx.call::<String, _>("llm", &q).await },
        WorkflowOptions::default(),
    );
    k.workflow(
        "timed",
        |ctx: Context, _: ()| async move {
            let t0 = ctx.now().await?;
            ctx.sleep(Duration::from_millis(300)).await?;
            let t1 = ctx.now().await?;
            let a: Approval = ctx.wait_for("approve").await?;
            let c: String = ctx.child("child", "kid").await?;
            Ok(serde_json::json!({"slept": t1 - t0, "by": a.by, "child": c}))
        },
        WorkflowOptions::default(),
    );
    k.start().await.unwrap();
    let done = tokio::spawn({
        let k = k.clone();
        async move {
            k.run::<serde_json::Value, _>("timed", &(), id("timed-1"))
                .await
        }
    });
    wait_until_async(|| {
        let k = k.clone();
        async move {
            k.signal("timed-1", "approve", &Approval { by: "alice".into() })
                .await
                .is_ok()
        }
    })
    .await;
    let out = done.await.unwrap().unwrap();
    assert!(out["slept"].as_i64().unwrap() >= 300, "{out}");
    assert_eq!(out["by"], "alice");
    assert_eq!(out["child"], "KID");
    // now, sleep, now, the wait, the child workflow
    assert_eq!(k.children("timed-1").await.unwrap().len(), 5);
    k.close().await.unwrap();
}

#[tokio::test(start_paused = true)]
async fn cancel() {
    let (now, _) = clock();
    let k = open(options(mem(), &now)).await;
    let started = Arc::new(Semaphore::new(0));
    let stopped = Arc::new(Semaphore::new(0));
    let (s1, s2) = (started.clone(), stopped.clone());
    k.action(
        "slow",
        Effect::Unprotected,
        move |tc: TaskContext, _: ()| {
            let (s1, s2) = (s1.clone(), s2.clone());
            async move {
                s1.add_permits(1);
                tc.cancelled().await;
                s2.add_permits(1);
                Err::<(), _>(StepError::new("cancelled"))
            }
        },
        ActionOptions::default(),
    );
    k.workflow(
        "long",
        |ctx: Context, _: ()| async move { ctx.call::<(), _>("slow", &()).await },
        WorkflowOptions::default(),
    );
    k.workflow(
        "quick",
        |_ctx: Context, _: ()| async move { Ok("done".to_string()) },
        WorkflowOptions::default(),
    );
    k.start().await.unwrap();
    let got: String = k.run("quick", &(), id("quick-1")).await.unwrap();
    assert_eq!(got, "done");
    assert!(matches!(
        k.cancel("quick-1").await,
        Err(Error::RunSettled(_))
    ));
    let res = tokio::spawn({
        let k = k.clone();
        async move { k.run::<(), _>("long", &(), id("long-1")).await }
    });
    let _ = started.acquire().await.unwrap();
    k.cancel("long-1").await.unwrap();
    k.cancel("long-1").await.expect("a repeated cancel");
    let err = res.await.unwrap().unwrap_err();
    assert!(err.is_cancelled(), "{err}");
    let _ = stopped.acquire().await.unwrap();
    k.close().await.unwrap();
}

/// Suspend mode: each invocation goes as far as it can and returns; Tick
/// and Signal drive the workflow on; no call runs twice; Wake is told when.
#[tokio::test(start_paused = true)]
async fn serverless_across_invocations() {
    let store = mem();
    let (now, _) = clock();
    let runs = Arc::new(Counts::default());
    let wakes = Arc::new(Mutex::new(Vec::<i64>::new()));
    let start = || {
        let (store, now, runs, wakes) = (store.clone(), now.clone(), runs.clone(), wakes.clone());
        async move {
            let mut o = options(store, &now);
            o.mode = Mode::Suspend;
            o.wake = Some(Arc::new(move |at| {
                wakes.lock().unwrap().push(at);
                Ok(())
            }));
            let k = open(o).await;
            let r = runs.clone();
            k.action(
                "llm",
                Effect::Unprotected,
                move |_t, q: String| {
                    r.add("llm");
                    async move { ok(q.to_uppercase()) }
                },
                ActionOptions::default(),
            );
            let r = runs.clone();
            k.action(
                "write",
                Effect::Real,
                move |_t, v: String| {
                    r.add("write");
                    async move { ok(format!("wrote {v}")) }
                },
                ActionOptions::default(),
            );
            k.workflow(
                "job",
                |ctx: Context, q: String| async move {
                    let a: String = ctx.call("llm", &q).await?;
                    ctx.sleep(Duration::from_millis(300)).await?;
                    let w: String = ctx.call("write", &a).await?;
                    let by: String = ctx.wait_for("approve").await?;
                    Ok(format!("{w} for {by}"))
                },
                WorkflowOptions::default(),
            );
            k.start().await.unwrap();
            k
        }
    };
    let k = start().await;
    let err = k
        .run::<String, _>("job", "hi", id("sl-1"))
        .await
        .unwrap_err();
    assert!(err.is_suspended(), "{err}");
    assert_eq!(
        (
            runs.get("llm"),
            runs.get("write"),
            wakes.lock().unwrap().len()
        ),
        (1, 0, 1)
    );
    k.close().await.unwrap();

    let wake = wakes.lock().unwrap()[0];
    tokio::time::sleep(Duration::from_millis((wake - now() + 20).max(0) as u64)).await;
    let k = start().await;
    k.tick().await.unwrap();
    assert_eq!(runs.get("write"), 1);
    k.close().await.unwrap();

    let k = start().await;
    k.signal("sl-1", "approve", "alice").await.unwrap();
    let out: String = k.run("job", "hi", id("sl-1")).await.unwrap();
    assert_eq!(out, "wrote HI for alice");
    assert_eq!(
        (runs.get("llm"), runs.get("write")),
        (1, 1),
        "a call ran twice"
    );
    k.close().await.unwrap();
}

/// Finished workflows go with their calls once kept long enough (ADR 0054).
#[tokio::test(start_paused = true)]
async fn finished_trees_removed() {
    let (now, skew) = clock();
    let mut o = options(mem(), &now);
    o.keep_finished = Some(Duration::from_secs(3600));
    let k = open(o).await;
    k.action(
        "llm",
        Effect::Unprotected,
        |_t, q: String| async move { ok(q) },
        ActionOptions::default(),
    );
    k.workflow(
        "w",
        |ctx: Context, _: ()| async move { ctx.call::<String, _>("llm", "x").await },
        WorkflowOptions::default(),
    );
    k.start().await.unwrap();
    k.run::<String, _>("w", &(), id("w-1")).await.unwrap();
    assert_eq!(k.children("w-1").await.unwrap().len(), 1);
    skew.store(2 * 3600 * 1000, Ordering::SeqCst);
    k.tick().await.unwrap();
    assert!(k.get("w-1").await.unwrap_err().is_unknown_run());
    assert!(k.children("w-1").await.unwrap().is_empty());
    k.close().await.unwrap();
}

/// A caller that stops waiting (here: drops the run's future) does not
/// cancel the workflow: its calls stay, and it goes on when it is run again.
#[tokio::test(start_paused = true)]
async fn stop_waiting_is_not_cancel() {
    let (now, _) = clock();
    let k = open(options(mem(), &now)).await;
    k.workflow(
        "inner",
        |ctx: Context, _: ()| async move { ctx.wait_for::<String>("go").await },
        WorkflowOptions::default(),
    );
    k.workflow(
        "outer",
        |ctx: Context, _: ()| async move { ctx.child::<String, _>("inner", &()).await },
        WorkflowOptions::default(),
    );
    k.start().await.unwrap();
    let r = tokio::time::timeout(
        Duration::from_millis(200),
        k.run::<String, _>("outer", &(), id("stop-1")),
    )
    .await;
    assert!(r.is_err(), "the run returned: {r:?}");
    let kids = k.children("stop-1").await.unwrap();
    assert_eq!(kids.len(), 1);
    let inner = kids[0].run_id.clone();
    for i in ["stop-1", inner.as_str()] {
        assert!(!k.get(i).await.unwrap().finished(), "{i}");
    }
    let res = tokio::spawn({
        let k = k.clone();
        async move { k.run::<String, _>("outer", &(), id("stop-1")).await }
    });
    k.signal(&inner, "go", "on").await.unwrap();
    assert_eq!(res.await.unwrap().unwrap(), "on");
    k.close().await.unwrap();
}

/// Cancelling a workflow cancels the workflows it made, and their calls.
#[tokio::test(start_paused = true)]
async fn cancel_reaches_children() {
    let (now, _) = clock();
    let k = open(options(mem(), &now)).await;
    let started = Arc::new(Semaphore::new(0));
    let stopped = Arc::new(Semaphore::new(0));
    let (s1, s2) = (started.clone(), stopped.clone());
    k.action(
        "slow",
        Effect::Unprotected,
        move |tc: TaskContext, _: ()| {
            let (s1, s2) = (s1.clone(), s2.clone());
            async move {
                s1.add_permits(1);
                tc.cancelled().await;
                s2.add_permits(1);
                Err::<(), _>(StepError::new("cancelled"))
            }
        },
        ActionOptions::default(),
    );
    k.workflow(
        "inner",
        |ctx: Context, _: ()| async move { ctx.call::<(), _>("slow", &()).await },
        WorkflowOptions::default(),
    );
    k.workflow(
        "outer",
        |ctx: Context, _: ()| async move { ctx.child::<(), _>("inner", &()).await },
        WorkflowOptions::default(),
    );
    k.start().await.unwrap();
    let res = tokio::spawn({
        let k = k.clone();
        async move { k.run::<(), _>("outer", &(), id("tree-1")).await }
    });
    let _ = started.acquire().await.unwrap();
    k.cancel("tree-1").await.unwrap();
    let kids = k.children("tree-1").await.unwrap();
    assert_eq!(kids.len(), 1);
    let grandkids = k.children(&kids[0].run_id).await.unwrap();
    assert_eq!(grandkids.len(), 1);
    for i in [&kids[0].run_id, &grandkids[0].run_id] {
        assert_eq!(k.get(i).await.unwrap().status, "cancelled", "{i}");
    }
    let err = res.await.unwrap().unwrap_err();
    assert!(err.is_cancelled(), "{err}");
    let _ = stopped.acquire().await.unwrap();
    k.close().await.unwrap();
}

/// A resident process that stops without closing: another one takes its
/// workflow up when its drive lease expires, and the real call it made is
/// not made again (ADR 0059).
#[tokio::test(start_paused = true)]
async fn stopped_driver_is_taken_up() {
    let store = mem();
    let (now, _) = clock();
    let runs = Arc::new(Counts::default());
    let start = |s: Arc<dyn Store>, hang: bool| {
        let (now, runs) = (now.clone(), runs.clone());
        async move {
            let mut o = options(s, &now);
            o.lease = Duration::from_millis(200);
            let k = open(o).await;
            let r = runs.clone();
            k.action(
                "write",
                Effect::Real,
                move |_t, p: String| {
                    r.add("write");
                    async move { ok(format!("wrote {p}")) }
                },
                ActionOptions::default(),
            );
            k.workflow(
                "w",
                move |ctx: Context, p: String| async move {
                    let w: String = ctx.call("write", &p).await?;
                    if hang {
                        ctx.done().await;
                        return Err(Error::msg("stopped"));
                    }
                    Ok(format!("{w}!"))
                },
                WorkflowOptions::default(),
            );
            k.start().await.unwrap();
            k
        }
    };
    let a = Arc::new(Wrapped::over(store.clone()));
    let k1 = start(a.clone(), true).await;
    k1.submit("w", "f", id("taken-1")).await.unwrap();
    wait_until(|| runs.get("write") == 1).await;
    // The write's outcome recorded: otherwise the real call would stop for
    // review when its lease expires, rightly (invariant 5; issue #99).
    wait_until_async(|| {
        let k1 = k1.clone();
        async move {
            k1.children("taken-1")
                .await
                .is_ok_and(|cs| cs.iter().any(|c| c.status == "completed"))
        }
    })
    .await;
    a.dead.store(true, Ordering::SeqCst); // stops: its lease is not renewed

    let k2 = start(store.clone(), false).await;
    let out: String = tokio::time::timeout(Duration::from_secs(10), k2.await_("taken-1"))
        .await
        .expect("in time")
        .unwrap();
    assert_eq!(out, "wrote f!");
    assert_eq!(runs.get("write"), 1);
    k2.close().await.unwrap();
    k1.close().await.unwrap();
}

/// A step lost with its process is retried once, after its backoff, not at
/// once (#192); not when the next process declares the action real (its
/// unknown outcome is left for review, invariant 5).
async fn lost_unprotected_step_retried_once(after: Effect) {
    let backoff = Duration::from_millis(500);
    let store = mem();
    let (now, _) = clock();
    let entered = Arc::new(Semaphore::new(0));
    let starts = Arc::new(Mutex::new(Vec::<i64>::new()));
    let start = |first: bool| {
        let (store, now, entered, starts) =
            (store.clone(), now.clone(), entered.clone(), starts.clone());
        async move {
            let mut o = options(store, &now);
            o.owner = Some("same-process".into());
            let k = open(o).await;
            let effect = if first { Effect::Unprotected } else { after };
            let clock = now.clone();
            k.action(
                "held",
                effect,
                move |tc: TaskContext, _in: String| {
                    let (entered, starts, clock) = (entered.clone(), starts.clone(), clock.clone());
                    async move {
                        if first {
                            entered.add_permits(1);
                            tc.cancelled().await; // runs until the process closes
                            return Err(StepError::new("cancelled"));
                        }
                        starts.lock().unwrap().push(clock());
                        ok("ok".to_string())
                    }
                },
                ActionOptions {
                    max_attempts: Some(5),
                    backoff: Some(backoff),
                    ..Default::default()
                },
            );
            k.workflow(
                "root",
                |ctx: Context, i: String| async move { ctx.child::<String, _>("turn", &i).await },
                WorkflowOptions::default(),
            );
            k.workflow(
                "turn",
                |ctx: Context, i: String| async move { ctx.call::<String, _>("held", &i).await },
                WorkflowOptions::default(),
            );
            k.start().await.unwrap();
            k
        }
    };
    let k1 = start(true).await;
    let rid = format!("lost-{after:?}");
    k1.submit("root", "x", id(&rid)).await.unwrap();
    let _ = entered.acquire().await.unwrap();
    k1.close().await.unwrap();
    let opened = now();
    let k2 = start(false).await;
    if after == Effect::Real {
        wait_until_async(|| {
            let (k2, rid) = (k2.clone(), rid.clone());
            async move {
                let Ok(turns) = k2.children(&rid).await else {
                    return false;
                };
                if turns.len() != 1 {
                    return false;
                }
                let calls = k2.children(&turns[0].run_id).await.unwrap_or_default();
                calls.len() == 1 && calls[0].status == "blocked"
            }
        })
        .await;
        assert!(
            starts.lock().unwrap().is_empty(),
            "the lost attempt of a step now real was retried"
        );
        k2.close().await.unwrap();
        return;
    }
    let out: String = tokio::time::timeout(Duration::from_secs(10), k2.await_(&rid))
        .await
        .expect("in time")
        .unwrap();
    assert_eq!(out, "ok");
    let s = starts.lock().unwrap().clone();
    assert_eq!(s.len(), 1, "the lost attempt was retried {} times", s.len());
    // The core waits the backoff from when the recovery is applied, which
    // is after the second process opened.
    assert!(
        s[0] >= opened + backoff.as_millis() as i64 - 10,
        "retried before its backoff ended"
    );
    k2.close().await.unwrap();
}

#[tokio::test(start_paused = true)]
async fn lost_unprotected_step_retried_once_unprotected() {
    lost_unprotected_step_retried_once(Effect::Unprotected).await;
}

#[tokio::test(start_paused = true)]
async fn lost_unprotected_step_retried_once_real() {
    lost_unprotected_step_retried_once(Effect::Real).await;
}

/// While a process drives a workflow, another one that runs it does not
/// drive it too: it waits for the result.
#[tokio::test(start_paused = true)]
async fn live_driver_is_not_doubled() {
    let lease = 200i64;
    let store = mem();
    let clock_ms = Arc::new(AtomicI64::new(1_000_000_000));
    let now: NowFn = {
        let c = clock_ms.clone();
        Arc::new(move || c.load(Ordering::SeqCst))
    };
    let renewed = Arc::new(AtomicI64::new(0));
    let swept = Arc::new(AtomicI64::new(0));
    let runs = Arc::new(Counts::default());
    let start = |name: &'static str| {
        let (store, now, runs) = (store.clone(), now.clone(), runs.clone());
        let mut w = Wrapped::over(store);
        if name == "k1" {
            w.renewed = Some(renewed.clone());
        } else {
            w.swept = Some(swept.clone());
        }
        async move {
            let mut o = options(Arc::new(w), &now);
            o.lease = Duration::from_millis(lease as u64);
            let k = open(o).await;
            k.workflow(
                "w",
                move |ctx: Context, _: ()| {
                    runs.add(name);
                    async move { ctx.wait_for::<String>("go").await }
                },
                WorkflowOptions::default(),
            );
            k.start().await.unwrap();
            k
        }
    };
    let (k1, k2) = (start("k1").await, start("k2").await);
    k1.submit("w", &(), id("one-1")).await.unwrap();
    wait_until(|| runs.get("k1") == 1).await;
    let res = tokio::spawn({
        let k2 = k2.clone();
        async move { k2.run::<String, _>("w", &(), id("one-1")).await }
    });
    // Steps shorter than the lease, three of them: past its first period.
    for _ in 0..3 {
        let at = clock_ms.fetch_add(150, Ordering::SeqCst) + 150;
        wait_until(|| renewed.load(Ordering::SeqCst) >= at + lease).await; // k1 renews
        wait_until(|| swept.load(Ordering::SeqCst) >= at).await; // k2's sweep finds it alive
        assert_eq!(runs.get("k2"), 0, "k2 drove it");
    }
    k2.signal("one-1", "go", "went").await.unwrap();
    assert_eq!(res.await.unwrap().unwrap(), "went");
    assert_eq!(runs.get("k2"), 0, "k2 drove it");
    k1.close().await.unwrap();
    k2.close().await.unwrap();
}

/// Signals sent before the workflow reaches its waits are received there,
/// in order.
#[tokio::test(start_paused = true)]
async fn signal_before_the_wait() {
    let (now, _) = clock();
    let k = open(options(mem(), &now)).await;
    let gate = Arc::new(Semaphore::new(0));
    let g = gate.clone();
    k.action(
        "gate",
        Effect::Unprotected,
        move |_t, _: ()| {
            let g = g.clone();
            async move {
                let _ = g.acquire().await;
                ok(())
            }
        },
        ActionOptions::default(),
    );
    k.workflow(
        "w",
        |ctx: Context, _: ()| async move {
            ctx.call::<(), _>("gate", &()).await?;
            let a: String = ctx.wait_for("s").await?;
            let b: String = ctx
                .wait_for_timeout("s", Some(Duration::from_secs(60)))
                .await?;
            Ok(vec![a, b])
        },
        WorkflowOptions::default(),
    );
    k.start().await.unwrap();
    assert!(
        k.signal("nope", "s", "x").await.is_err(),
        "a signal to no workflow"
    );
    k.submit("w", &(), id("ahead-1")).await.unwrap();
    for p in ["first", "second"] {
        k.signal("ahead-1", "s", p).await.unwrap();
    }
    gate.add_permits(100);
    let out: Vec<String> = k.await_("ahead-1").await.unwrap();
    assert_eq!(out, vec!["first", "second"]);
    k.close().await.unwrap();
}

/// An action's retryable failures are retried up to its max_attempts; a
/// call that fails is a CallError, a workflow that fails a WorkflowError.
#[tokio::test(start_paused = true)]
async fn retries_and_typed_errors() {
    let (now, _) = clock();
    let k = open(options(mem(), &now)).await;
    let runs = Arc::new(Counts::default());
    let r = runs.clone();
    k.action(
        "flaky",
        Effect::Unprotected,
        move |tc: TaskContext, _: ()| {
            r.add("flaky");
            async move {
                if tc.attempt < 5 {
                    return Err(retryable("busy"));
                }
                ok(tc.attempt)
            }
        },
        ActionOptions {
            max_attempts: Some(5),
            backoff: Some(Duration::from_millis(1)),
            ..Default::default()
        },
    );
    let r = runs.clone();
    k.action(
        "broken",
        Effect::Unprotected,
        move |_t, _: serde_json::Value| {
            r.add("broken");
            async move { Err::<(), _>(StepError::new("no such file")) }
        },
        ActionOptions {
            max_attempts: Some(5),
            ..Default::default()
        },
    );
    k.workflow(
        "w",
        |ctx: Context, _: ()| async move {
            let n: i32 = ctx.call("flaky", &()).await?;
            let e = ctx.call::<(), _>("broken", &()).await.unwrap_err();
            match e.call_error() {
                Some(ce)
                    if ce.action == "broken"
                        && ce.status == "failed"
                        && ce.message.contains("no such file") => {}
                _ => return Err(Error::msg(format!("not the CallError: {e}"))),
            }
            ctx.call::<(), _>("broken", &1).await?;
            Ok(n)
        },
        WorkflowOptions::default(),
    );
    k.start().await.unwrap();
    let err = k.run::<i32, _>("w", &(), id("retry-1")).await.unwrap_err();
    match &err {
        Error::Workflow(we) => {
            assert_eq!(we.id, "retry-1");
            assert!(we.message.contains("no such file"), "{err}");
        }
        _ => panic!("{err}"),
    }
    assert_eq!(runs.get("flaky"), 5);
    assert_eq!(runs.get("broken"), 2); // a failure not retryable: once each
    k.close().await.unwrap();
}

/// Two parallel calls whose branches make the same call: each runs it, and
/// a process that resumes the workflow gets each its own result.
#[tokio::test(start_paused = true)]
async fn parallel_twice() {
    let store = mem();
    let (now, _) = clock();
    let n = Arc::new(AtomicI32::new(0));
    let hang = Arc::new(AtomicBool::new(true));
    let start = || {
        let (store, now, n, hang) = (store.clone(), now.clone(), n.clone(), hang.clone());
        async move {
            let k = open(options(store, &now)).await;
            k.action(
                "next",
                Effect::Unprotected,
                move |_t, _: String| {
                    let v = n.fetch_add(1, Ordering::SeqCst) + 1;
                    async move { ok(v) }
                },
                ActionOptions::default(),
            );
            k.workflow(
                "w",
                move |ctx: Context, _: ()| {
                    let hang = hang.clone();
                    async move {
                        let got = Arc::new(Mutex::new(vec![0i32; 4]));
                        for round in 0..2 {
                            let (g1, g2) = (got.clone(), got.clone());
                            ctx.parallel(vec![
                                branch(move |b: Context| async move {
                                    g1.lock().unwrap()[2 * round] = b.call("next", "x").await?;
                                    Ok(())
                                }),
                                branch(move |b: Context| async move {
                                    g2.lock().unwrap()[2 * round + 1] = b.call("next", "y").await?;
                                    Ok(())
                                }),
                            ])
                            .await?;
                        }
                        if hang.load(Ordering::SeqCst) {
                            ctx.done().await;
                            return Err(Error::msg("stopped"));
                        }
                        let got = got.lock().unwrap().clone();
                        Ok(got)
                    }
                },
                WorkflowOptions::default(),
            );
            k.start().await.unwrap();
            k
        }
    };
    let k = start().await;
    k.submit("w", &(), id("par-1")).await.unwrap();
    wait_until(|| n.load(Ordering::SeqCst) == 4).await;
    k.close().await.unwrap();
    hang.store(false, Ordering::SeqCst);
    let k = start().await;
    let out: Vec<i32> = k.run("w", &(), id("par-1")).await.unwrap();
    assert_eq!(n.load(Ordering::SeqCst), 4, "a call ran again");
    // Each position of the result is the recorded result of its own call,
    // found by the call's id (its branch's lane), not by the order the
    // handlers ran in.
    let mut stored = Vec::new();
    for round in 0..2 {
        for (b, input) in ["x", "y"].iter().enumerate() {
            let lane = if round == 0 {
                format!("p{b}")
            } else {
                format!("p{b}@{round}")
            };
            let plain = kairo_sdk::canonical::call_id(
                "par-1",
                "kairo.call/next",
                &kairo_sdk::canonical::canonical(input).unwrap(),
                0,
            );
            let call = format!("{}{lane}.0", &plain[..plain.len() - 1]);
            let ri = k.get(&call).await.unwrap();
            let v: i32 = serde_json::from_str(ri.output.as_deref().unwrap()).unwrap();
            stored.push(v);
        }
    }
    assert_eq!(out, stored, "the results are not their calls'");
    let distinct: std::collections::HashSet<_> = stored.iter().collect();
    assert_eq!(distinct.len(), 4, "the calls' results {stored:?}");
    k.close().await.unwrap();
}

/// A child left by a stopped process is not recovered before its parent's
/// replay reaches it. If the replay takes another path, the child is
/// cancelled before the parent records success or failure (ADR 0062).
async fn unreached_child_is_cancelled(fail: bool) {
    let store = mem();
    let (now, _) = clock();
    let calls = Arc::new(AtomicI32::new(0));
    let skip = Arc::new(AtomicBool::new(false));
    let rid = format!("unreached-{fail}");
    let start = || {
        let (store, now, calls, skip) = (store.clone(), now.clone(), calls.clone(), skip.clone());
        async move {
            let mut o = options(store, &now);
            o.mode = Mode::Suspend;
            o.owner = Some(format!("unreached-child-test-{fail}"));
            let k = open(o).await;
            k.action(
                "old",
                Effect::Unprotected,
                move |tc: TaskContext, _: ()| {
                    calls.fetch_add(1, Ordering::SeqCst);
                    async move {
                        tc.cancelled().await;
                        Err::<String, _>(StepError::new("cancelled"))
                    }
                },
                ActionOptions::default(),
            );
            k.workflow(
                "parent",
                move |ctx: Context, _: ()| {
                    let skip = skip.load(Ordering::SeqCst);
                    async move {
                        if skip {
                            if fail {
                                return Err(Error::msg("guard failed"));
                            }
                            return Ok("new path".to_string());
                        }
                        ctx.call::<String, _>("old", &()).await
                    }
                },
                WorkflowOptions::default(),
            );
            k.start().await.unwrap();
            k
        }
    };
    let k = start().await;
    let stopped = tokio::spawn({
        let (k, rid) = (k.clone(), rid.clone());
        async move { k.run::<String, _>("parent", &(), id(&rid)).await }
    });
    wait_until(|| calls.load(Ordering::SeqCst) == 1).await;
    k.close().await.unwrap();
    let _ = stopped.await.unwrap();

    skip.store(true, Ordering::SeqCst);
    let k = start().await; // the named process expires its earlier leases on open
    k.tick().await.unwrap();
    assert_eq!(calls.load(Ordering::SeqCst), 1, "the old child ran again");
    let children = k.children(&rid).await.unwrap();
    assert_eq!(children.len(), 1);
    assert_eq!(children[0].status, "cancelled");
    assert!(k.get(&rid).await.unwrap().finished());
    let out = k.run::<String, _>("parent", &(), id(&rid)).await;
    if fail {
        assert!(matches!(out, Err(Error::Workflow(_))), "{out:?}");
    } else {
        assert_eq!(out.unwrap(), "new path");
    }
    k.close().await.unwrap();
}

#[tokio::test(start_paused = true)]
async fn unreached_child_is_cancelled_success() {
    unreached_child_is_cancelled(false).await;
}

#[tokio::test(start_paused = true)]
async fn unreached_child_is_cancelled_failure() {
    unreached_child_is_cancelled(true).await;
}

/// In wait mode, a child workflow whose parent's replay does not reach it
/// is not driven on its own: a lost step under it wakes the root's drive
/// (ADR 0062, decision 1; issue #193).
#[tokio::test(start_paused = true)]
async fn unreached_child_is_not_driven() {
    let store = mem();
    let (now, _) = clock();
    let entered = Arc::new(Semaphore::new(0));
    let held = Arc::new(AtomicI32::new(0));
    let start = |first: bool| {
        let (store, now, entered, held) =
            (store.clone(), now.clone(), entered.clone(), held.clone());
        async move {
            let mut o = options(store, &now);
            o.owner = Some("unreached-child-wait".into());
            let k = open(o).await;
            k.action(
                "held",
                Effect::Unprotected,
                move |tc: TaskContext, _: String| {
                    let (entered, held) = (entered.clone(), held.clone());
                    async move {
                        if first {
                            entered.add_permits(1);
                            tc.cancelled().await; // runs until the process closes
                            return Err(StepError::new("cancelled"));
                        }
                        held.fetch_add(1, Ordering::SeqCst);
                        ok("ok".to_string())
                    }
                },
                ActionOptions {
                    max_attempts: Some(5),
                    backoff: Some(Duration::from_millis(1)),
                    ..Default::default()
                },
            );
            let guard_in = if first { "as before" } else { "changed" };
            k.action(
                "guard",
                Effect::Unprotected,
                |_t, i: String| async move {
                    if i != "as before" {
                        tokio::time::sleep(Duration::from_millis(200)).await; // longer than held's backoff
                        return ok(false);
                    }
                    ok(true)
                },
                ActionOptions::default(),
            );
            k.workflow(
                "root",
                |ctx: Context, i: String| async move { ctx.child::<String, _>("parent", &i).await },
                WorkflowOptions::default(),
            );
            k.workflow(
                "parent",
                move |ctx: Context, i: String| async move {
                    let ok: bool = ctx.call("guard", guard_in).await?;
                    if !ok {
                        return Err(Error::msg("went another way")); // never reaches c
                    }
                    ctx.child::<String, _>("c", &i).await
                },
                WorkflowOptions::default(),
            );
            k.workflow(
                "c",
                |ctx: Context, i: String| async move { ctx.call::<String, _>("held", &i).await },
                WorkflowOptions::default(),
            );
            k.start().await.unwrap();
            k
        }
    };
    let k1 = start(true).await;
    k1.submit("root", "x", id("unreached-wait")).await.unwrap();
    let _ = entered.acquire().await.unwrap();
    k1.close().await.unwrap();
    let k2 = start(false).await;
    let r = tokio::time::timeout(
        Duration::from_secs(10),
        k2.await_::<String>("unreached-wait"),
    )
    .await
    .expect("in time");
    assert!(matches!(r, Err(Error::Workflow(_))), "root: {r:?}");
    assert_eq!(
        held.load(Ordering::SeqCst),
        0,
        "held ran under the child its parent's replay never reached"
    );
    // The parent cancelled the child it did not reach before it failed (ADR
    // 0062, decision 2).
    let mut todo = vec!["unreached-wait".to_string()];
    while let Some(i) = todo.pop() {
        for c in k2.children(&i).await.unwrap() {
            assert!(c.finished(), "{} is {}", c.run_id, c.status);
            todo.push(c.run_id);
        }
    }
    k2.close().await.unwrap();
}

/// A runtime whose workflows give up their drive to be replayed: expire
/// waits until the drive of id was handed over, calls then, and moves the
/// clock past the lease (ADR 0063).
struct Replayed {
    k: Kairo,
    store: Arc<Wrapped>,
    clock: Arc<AtomicI64>,
    logged: Arc<Logged>,
}

impl Replayed {
    async fn open() -> Replayed {
        let clock = Arc::new(AtomicI64::new(1_700_000_000_000));
        let now: NowFn = {
            let c = clock.clone();
            Arc::new(move || c.load(Ordering::SeqCst))
        };
        let store = Arc::new(Wrapped::over(mem()));
        let logged = Arc::new(Logged::default());
        let mut o = options(store.clone(), &now);
        o.lease = Duration::from_millis(50);
        o.logger = Some(logged.logger());
        Replayed {
            k: open(o).await,
            store,
            clock,
            logged,
        }
    }

    async fn expire(&self, id: &str, then: impl FnOnce()) {
        wait_until(|| self.store.handed_over(id)).await;
        self.store.handed.lock().unwrap().remove(id);
        then();
        self.clock.fetch_add(100, Ordering::SeqCst);
    }
}

/// A workflow whose replay makes a real call it did not make before, while
/// the call it made then is not reached, is stopped before the new call
/// runs: nothing is made, no outcome is recorded even if the workflow
/// catches the error, and it goes on once code that replays as it first
/// ran drives it (ADR 0084).
#[tokio::test(start_paused = true)]
async fn diverged_replay_stops_before_effects() {
    let r = Replayed::open().await;
    let k = r.k.clone();
    let paid = Arc::new(Counts::default());
    let p = paid.clone();
    k.action(
        "pay",
        Effect::Real,
        move |_t, amount: i32| {
            p.add(&amount.to_string());
            async move { ok("paid".to_string()) }
        },
        ActionOptions::default(),
    );
    let amount = Arc::new(AtomicI32::new(1));
    let drives = Arc::new(AtomicI32::new(0));
    let (a, d) = (amount.clone(), drives.clone());
    k.workflow(
        "w",
        move |ctx: Context, _: ()| {
            let (a, d) = (a.clone(), d.clone());
            async move {
                // The amount comes from outside the record: not deterministic.
                let _ = ctx
                    .call::<String, _>("pay", &a.load(Ordering::SeqCst))
                    .await; // even caught, it stops
                if d.fetch_add(1, Ordering::SeqCst) == 0 {
                    return Err(Error::retry_workflow(Error::msg("replay me")));
                }
                Ok("done".to_string())
            }
        },
        WorkflowOptions::default(),
    );
    k.start().await.unwrap();
    let res = tokio::spawn({
        let k = k.clone();
        async move { k.run::<String, _>("w", &(), id("diverged-1")).await }
    });
    r.expire("diverged-1", || amount.store(2, Ordering::SeqCst))
        .await; // the replay pays another amount
    wait_until(|| r.logged.has("left its record")).await;
    assert_eq!((paid.get("1"), paid.get("2")), (1, 0));
    assert!(!k.get("diverged-1").await.unwrap().finished());
    // Code that replays as the workflow first ran: it goes on.
    r.expire("diverged-1", || amount.store(1, Ordering::SeqCst))
        .await;
    assert_eq!(res.await.unwrap().unwrap(), "done");
    assert_eq!((paid.get("1"), paid.get("2")), (1, 0));
    k.close().await.unwrap();
}

/// An id used again after its earlier run's tree was removed (ADR 0054) is
/// another run: the earlier run's handler, returning late in the process
/// that ran it, does not settle the new run's call; it is reported, and
/// the new run goes on (ADR 0097).
#[tokio::test(start_paused = true)]
async fn earlier_runs_late_outcome() {
    let store = mem();
    let (now, skew) = clock();
    let calls = Arc::new(AtomicI32::new(0));
    let (old_tx, old_rx) = mpsc::channel::<String>(1);
    let (next_tx, next_rx) = mpsc::channel::<String>(1);
    let old_rx = Arc::new(tokio::sync::Mutex::new(old_rx));
    let next_rx = Arc::new(tokio::sync::Mutex::new(next_rx));
    let logged = Arc::new(Logged::default());
    let process = |owner: &str, logger: Option<LoggerFn>| {
        let (store, now, calls, old_rx, next_rx) = (
            store.clone(),
            now.clone(),
            calls.clone(),
            old_rx.clone(),
            next_rx.clone(),
        );
        let owner = owner.to_string();
        async move {
            let mut o = options(store, &now);
            o.owner = Some(owner);
            o.keep_finished = Some(Duration::from_secs(3600));
            if let Some(l) = logger {
                o.logger = Some(l);
            }
            let k = open(o).await;
            k.action(
                "held",
                Effect::Unprotected,
                move |_t, _: String| {
                    let first = calls.fetch_add(1, Ordering::SeqCst) == 0;
                    let (old_rx, next_rx) = (old_rx.clone(), next_rx.clone());
                    async move {
                        // The first ignores the cancellation of its run.
                        let rx = if first { old_rx } else { next_rx };
                        let v = rx.lock().await.recv().await.unwrap_or_default();
                        ok(v)
                    }
                },
                ActionOptions::default(),
            );
            k.workflow(
                "w",
                |ctx: Context, i: String| async move { ctx.call::<String, _>("held", &i).await },
                WorkflowOptions::default(),
            );
            k.start().await.unwrap();
            k
        }
    };
    // k1 runs the earlier run's step; k2 (another process on the data)
    // removes its tree and runs the new one.
    let k1 = process("k1", Some(logged.logger())).await;
    let k2 = process("k2", None).await;
    let rid = "reused-id";
    k1.submit("w", "x", id(rid)).await.unwrap();
    wait_until(|| calls.load(Ordering::SeqCst) == 1).await;
    k2.cancel(rid).await.unwrap();
    skew.store(2 * 3600 * 1000, Ordering::SeqCst);
    k2.tick().await.unwrap();
    assert!(
        k2.get(rid).await.unwrap_err().is_unknown_run(),
        "the earlier run is still there"
    );
    k2.submit("w", "x", id(rid)).await.unwrap();
    wait_until(|| calls.load(Ordering::SeqCst) == 2).await;
    old_tx.send("old".into()).await.unwrap();
    wait_until(|| logged.has("earlier run")).await;
    let kids = k2.children(rid).await.unwrap();
    assert_eq!(kids.len(), 1);
    assert_eq!(
        kids[0].status, "running",
        "the new run's call after the earlier run's outcome"
    );
    next_tx.send("new".into()).await.unwrap();
    let out: String = k2.await_(rid).await.unwrap();
    assert_eq!(out, "new");
    k1.close().await.unwrap();
    k2.close().await.unwrap();
}
