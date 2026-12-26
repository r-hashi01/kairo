//! The SDK domain models (scripts/qualification/tla/Sdk*.tla) replayed on
//! the Rust runtime (ADR 0098, decision 7.4), as the Go SDK replays them
//! (sdk/go/generation_model_test.go, recovery_model_test.go,
//! identity_model_test.go): their TLC
//! traces (sdk/testdata/models/, each required by name) and fixed seeds of
//! the same environment operations (KAIRO_MODEL_SEEDS, default 30). The run
//! identity model (ADR 0099) is in models/identity.rs.
//!
//! They run only with KAIRO_QUALIFICATION=1 (Go's qualification tag), and
//! need the feature `qualification` (the runtime's task counts): with
//! KAIRO_QUALIFICATION=1 and without it, they fail. Each prints "the SDK
//! <model> model replayed: ..." once it did, which
//! scripts/qualification/sdk-models.sh requires.
//!
//! Each trace and seed runs in a runtime of its own on tokio's paused time
//! (Go's synctest bubble). `settle` stands for synctest.Wait, by events, not
//! by time: the runtime counts its tasks from when they are registered while
//! they are ready or running (a waker counts a waiting one again as it is
//! woken), and the test counts its handlers. Once no task is ready or
//! running and no handler runs but at its gate, everything waits for what
//! only the test or time gives: only then is an operation checked.

mod common;

/// Whether to replay: KAIRO_QUALIFICATION=1, which needs the feature
/// `qualification` (without it, the replays fail: they cannot wait on the
/// runtime's task counts).
fn enabled(model: &str) -> bool {
    if std::env::var("KAIRO_QUALIFICATION").as_deref() != Ok("1") {
        eprintln!(
            "the SDK {model} model: skipped (KAIRO_QUALIFICATION=1 with --features qualification runs it)"
        );
        return false;
    }
    if cfg!(feature = "qualification") {
        return true;
    }
    panic!("the SDK {model} model: KAIRO_QUALIFICATION=1 needs --features qualification");
}

#[test]
fn generation_model() {
    if enabled("generation") {
        #[cfg(feature = "qualification")]
        replay::generation_model();
    }
}

#[test]
fn recovery_model() {
    if enabled("recovery") {
        #[cfg(feature = "qualification")]
        replay::recovery_model();
    }
}

#[test]
fn identity_model() {
    if enabled("identity") {
        #[cfg(feature = "qualification")]
        identity::identity_model();
    }
}

#[cfg(feature = "qualification")]
#[path = "models/identity.rs"]
mod identity;

#[cfg(feature = "qualification")]
mod replay {
    use super::common;

    use kairo_sdk::*;
    use std::collections::{BTreeMap, HashMap, HashSet};
    use std::future::Future;
    use std::path::PathBuf;
    use std::sync::atomic::{AtomicI64, Ordering};
    use std::sync::{Arc, Mutex};
    use std::time::Duration;
    use tokio::sync::Semaphore;

    pub(crate) fn seeds() -> u64 {
        std::env::var("KAIRO_MODEL_SEEDS")
            .ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(30)
    }

    /// The TLC trace `name` of `model`: required.
    fn trace(model: &str, name: &str) -> Vec<Vec<String>> {
        let file: PathBuf = common::repo()
            .join("sdk/testdata/models")
            .join(model)
            .join(name);
        let b = std::fs::read(&file)
            .unwrap_or_else(|e| panic!("the TLC trace {} is required: {e}", file.display()));
        let ops: Vec<Vec<String>> = serde_json::from_slice(&b)
            .unwrap_or_else(|e| panic!("the TLC trace {}: {e}", file.display()));
        assert!(
            !ops.is_empty(),
            "the TLC trace {}: no operations",
            file.display()
        );
        ops
    }

    /// Runs f in a runtime of its own on paused time (a bubble).
    pub(crate) fn bubble<F: Future>(f: F) -> F::Output {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .start_paused(true)
            .build()
            .expect("a runtime")
            .block_on(f)
    }

    /// Lets the processes go on, at the end (nothing is checked after it).
    pub(crate) async fn quiet() {
        tokio::time::sleep(Duration::from_millis(1)).await;
    }

    /// The handlers of a world's actions: entered, waiting at their gate (or
    /// for their step's cancellation), and returned.
    #[derive(Default)]
    pub(crate) struct Handlers {
        entered: AtomicI64,
        at_gate: AtomicI64,
        returned: AtomicI64,
    }

    impl Handlers {
        /// A handler's body waiting at its gate: counted as such.
        pub(crate) async fn at_gate<F: Future>(&self, f: F) -> F::Output {
            self.at_gate.fetch_add(1, Ordering::SeqCst);
            let out = f.await;
            self.at_gate.fetch_sub(1, Ordering::SeqCst);
            out
        }

        pub(crate) fn enter(&self) {
            self.entered.fetch_add(1, Ordering::SeqCst);
        }

        pub(crate) fn leave(&self) {
            self.returned.fetch_add(1, Ordering::SeqCst);
        }

        fn state(&self) -> (i64, i64, i64) {
            (
                self.entered.load(Ordering::SeqCst),
                self.at_gate.load(Ordering::SeqCst),
                self.returned.load(Ordering::SeqCst),
            )
        }

        /// Handlers that run, not at their gate.
        fn running(&self) -> i64 {
            let (e, g, r) = self.state();
            e - r - g
        }
    }

    /// Waits until what was started is done, by what the runtimes and handlers
    /// report: no task of the processes is ready or running (each waits: for a
    /// run, a timer, a gate of the test's, a sweep held at the store), and no
    /// handler runs but at its gate. Nothing is assumed of how many polls that
    /// takes: at_rest returns on the count. The clock moves, a millisecond at a
    /// time and at most 30 s (below any timer of the models), only while a
    /// handler still runs with every task waiting: it waits for time (sleeps).
    pub(crate) async fn settle(ks: &[Kairo], handlers: &Handlers) -> Result<(), String> {
        let mut waited = 0;
        loop {
            for k in ks {
                k.hooks().at_rest().await;
            }
            // Read at once, with no task run in between: all at rest together.
            let busy: i64 = ks.iter().map(|k| k.hooks().active()).sum();
            if busy > 0 {
                continue;
            }
            if handlers.running() == 0 {
                return Ok(());
            }
            if waited >= 30_000 {
                return Err(format!(
                    "the processes did not settle: handlers (entered, at gate, returned) {:?}",
                    handlers.state()
                ));
            }
            tokio::time::sleep(Duration::from_millis(1)).await;
            waited += 1;
        }
    }

    /// A small PCG (the seeds' operations; Go's math/rand gives others).
    pub(crate) struct Rng(u64, u64);

    impl Rng {
        pub(crate) fn new(seed: u64, stream: u64) -> Rng {
            let mut r = Rng(0, (stream << 1) | 1);
            r.next();
            r.0 = r.0.wrapping_add(seed);
            r.next();
            r
        }
        fn next(&mut self) -> u32 {
            let old = self.0;
            self.0 = old.wrapping_mul(6364136223846793005).wrapping_add(self.1);
            let x = (((old >> 18) ^ old) >> 27) as u32;
            x.rotate_right((old >> 59) as u32)
        }
        pub(crate) fn below(&mut self, n: usize) -> usize {
            (self.next() as usize) % n
        }
    }

    pub(crate) fn message(p: &Box<dyn std::any::Any + Send>) -> String {
        p.downcast_ref::<String>()
            .cloned()
            .or_else(|| p.downcast_ref::<&str>().map(|s| s.to_string()))
            .unwrap_or_else(|| "panic".into())
    }

    /// Runs a trace; its failure is noted, and the others still run.
    pub(crate) fn report(failed: &mut Vec<String>, what: &str, f: impl FnOnce()) {
        match std::panic::catch_unwind(std::panic::AssertUnwindSafe(f)) {
            Ok(()) => println!("the SDK {what} passed"),
            Err(p) => {
                println!("the SDK {what} FAILED: {}", message(&p));
                failed.push(format!("{what}: {}", message(&p)));
            }
        }
    }

    fn op_name(op: &[String]) -> String {
        op.concat()
    }

    fn ok<T>(v: T) -> Result<T, StepError> {
        Ok(v)
    }

    // ---- The generation model (SdkGeneration.tla, ADR 0097) ----
    //
    // A runs w (run 1) at version v1; B runs it again (run 2) at v2, which A
    // has not. Suspend mode, an unprotected action. Operations:
    //
    //	cancel           the application cancels w (run 1)
    //	remove           kept long enough, run 1's finished tree is removed
    //	submit B         B runs w again (run 2); its handler runs the attempt
    //	stop B           B closes, its handler with it
    //	late-outcome A   A's handler of run 1 returns, late
    //	sweep A          the leases B left expire; A's sweep runs
    //	resume-drive A   A's drive of run 1 goes on, with its generation and
    //	                 its drive lease's token
    //	complete B       B's handler returns
    //
    // After each of A's operations, no row but run 1's tree changed, none was
    // removed and none was made (LateWorkChangesNoOtherRun, AdvanceOnlyReached,
    // NoRunMadeByAnEarlierDrive).

    /// What is kept of a run: generation, status, events, leases, timers.
    type Rows = BTreeMap<String, MemRun>;

    struct GenWorld {
        mem: Arc<MemStore>,
        now: NowFn,
        a: Kairo,
        b: Kairo,
        gate_a: Arc<Semaphore>,
        gate_b: Arc<Semaphore>,
        handlers: Arc<Handlers>,
        /// A's handler returned (late-outcome's event).
        returned_a: Arc<AtomicI64>,
        gen1: String,
        run1: HashSet<String>,
        w_gen: &'static str,
        w_status: &'static str,
        handler_a: bool,
        up_b: bool,
        handler_b: bool,
        c_out: bool,
        drive_a: bool,
        lease_b: bool,
        submitted_b: bool,
    }

    #[allow(clippy::too_many_arguments)]
    async fn gen_open(
        mem: &Arc<MemStore>,
        now: &NowFn,
        owner: &str,
        version: &str,
        gate: Arc<Semaphore>,
        stops: bool,
        handlers: Arc<Handlers>,
        returned: Arc<AtomicI64>,
    ) -> Kairo {
        let mut o = common::options(mem.clone(), now);
        o.owner = Some(owner.into());
        o.mode = Mode::Suspend;
        o.keep_finished = Some(Duration::from_secs(60));
        o.lease = Duration::from_secs(60);
        let k = Kairo::open(o).await.expect("open");
        k.action(
            "act",
            Effect::Unprotected,
            move |tc: TaskContext, _: String| {
                let (gate, h, returned) = (gate.clone(), handlers.clone(), returned.clone());
                async move {
                    h.enter();
                    let out = if !stops {
                        // A's, of run 1: goes on past its run.
                        let _ = h.at_gate(gate.acquire()).await;
                        ok("from a".to_string())
                    } else {
                        h.at_gate(async {
                            tokio::select! { // B's: until the test lets it, or B stops
                                _ = gate.acquire() => ok("from b".to_string()),
                                _ = tc.cancelled() => Err(StepError::new("cancelled")),
                            }
                        })
                        .await
                    };
                    returned.fetch_add(1, Ordering::SeqCst);
                    h.leave();
                    out
                }
            },
            ActionOptions::default(),
        );
        k.workflow(
            "w",
            |ctx: Context, i: String| async move { ctx.call::<String, _>("act", &i).await },
            WorkflowOptions {
                version: version.into(),
                ..Default::default()
            },
        );
        k.start().await.expect("start");
        k
    }

    impl GenWorld {
        async fn new() -> GenWorld {
            let mem = Arc::new(MemStore::new());
            let now = common::clock(Arc::new(AtomicI64::new(0)));
            let (gate_a, gate_b) = (Arc::new(Semaphore::new(0)), Arc::new(Semaphore::new(0)));
            let handlers = Arc::new(Handlers::default());
            let returned_a = Arc::new(AtomicI64::new(0));
            let a = gen_open(
                &mem,
                &now,
                "a",
                "v1",
                gate_a.clone(),
                false,
                handlers.clone(),
                returned_a.clone(),
            )
            .await;
            let b = gen_open(
                &mem,
                &now,
                "b",
                "v2",
                gate_b.clone(),
                true,
                handlers.clone(),
                Arc::default(),
            )
            .await;
            GenWorld {
                mem,
                now,
                a,
                b,
                gate_a,
                gate_b,
                handlers,
                returned_a,
                gen1: String::new(),
                run1: HashSet::new(),
                w_gen: "",
                w_status: "",
                handler_a: false,
                up_b: false,
                handler_b: false,
                c_out: false,
                drive_a: false,
                lease_b: false,
                submitted_b: false,
            }
        }

        /// A runs w (run 1): its handler runs the call's attempt, and its drive
        /// waits at the call.
        async fn begin(&mut self) {
            let a = self.a.clone();
            // Counted from now, as the runtime's tasks are.
            self.a
                .hooks()
                .spawn(async move { a.run::<String, _>("w", "x", common::id("w")).await });
            self.settle().await.expect("run 1 began");
            let row = self.mem.get("w").await.unwrap().expect("run 1");
            assert!(!row.generation.is_empty(), "run 1: {row:?}");
            self.gen1 = row.generation;
            self.run1 = self
                .mem
                .snapshot()
                .values()
                .map(|r| r.row.generation.clone())
                .collect();
            (self.w_gen, self.w_status) = ("1", "running");
            (self.handler_a, self.up_b, self.c_out, self.drive_a) = (true, true, true, true);
        }

        async fn settle(&self) -> Result<(), String> {
            settle(&[self.a.clone(), self.b.clone()], &self.handlers).await
        }

        async fn end(&mut self) {
            self.gate_a.add_permits(1000);
            self.gate_b.add_permits(1000);
            quiet().await;
            let _ = self.a.close().await;
            let _ = self.b.close().await;
        }

        /// An operation of A (what it holds of run 1) changed no run but run
        /// 1's, removed none, and made none.
        fn generations_apart(&self, op: &str, before: &Rows, after: &Rows) -> Result<(), String> {
            for (id, b) in before {
                if !after.contains_key(id) && !self.run1.contains(&b.row.generation) {
                    return Err(format!(
                    "LateWorkChangesNoOtherRun/AdvanceOnlyReached: {op} removed run {id} (generation {})",
                    b.row.generation
                ));
                }
            }
            for (id, a) in after {
                let Some(b) = before.get(id) else {
                    return Err(format!(
                        "NoRunMadeByAnEarlierDrive: {op} made run {id} (generation {})",
                        a.row.generation
                    ));
                };
                if self.run1.contains(&b.row.generation) {
                    continue; // of run 1's tree
                }
                if a.row.generation != b.row.generation
                    || a.row.status != b.row.status
                    || a.events != b.events
                    || a.leases != b.leases
                    || a.timers != b.timers
                {
                    return Err(format!(
                    "LateWorkChangesNoOtherRun/AdvanceOnlyReached: {op} changed run {id}: {a:?}, was {b:?}"
                ));
                }
            }
            Ok(())
        }

        /// Applies op if the model enables it; Ok(true): it did.
        async fn step(&mut self, name: &str) -> Result<bool, String> {
            let before = self.mem.snapshot();
            let mut by_a = false;
            match name {
                "cancel" => {
                    if self.w_gen != "1" || self.w_status != "running" {
                        return Ok(false);
                    }
                    self.b.cancel("w").await.map_err(|e| e.to_string())?;
                    (self.w_status, self.c_out) = ("cancelled", false);
                }
                "remove" => {
                    if self.w_gen.is_empty() || self.w_status == "running" {
                        return Ok(false);
                    }
                    // The store's removal of finished trees (ADR 0054), as a
                    // third process's sweep would do it.
                    tokio::time::sleep(Duration::from_secs(120)).await;
                    self.mem
                        .remove_finished((self.now)() - 60_000, 100)
                        .await
                        .map_err(|e| e.to_string())?;
                    if let Some(row) = self.mem.get("w").await.unwrap() {
                        return Err(format!("run 1 was not removed: {row:?}"));
                    }
                    (self.w_gen, self.w_status, self.c_out, self.lease_b) = ("", "", false, false);
                }
                "submitB" => {
                    if !self.w_gen.is_empty() || !self.up_b || self.handler_b || self.submitted_b {
                        return Ok(false);
                    }
                    let b = self.b.clone();
                    self.b
                        .hooks()
                        .spawn(async move { b.run::<String, _>("w", "x", common::id("w")).await });
                    (self.w_gen, self.w_status) = ("2", "running");
                    (self.handler_b, self.c_out, self.lease_b, self.submitted_b) =
                        (true, true, true, true);
                }
                "stopB" => {
                    if !self.up_b {
                        return Ok(false);
                    }
                    // Its handler returns as B closes: its outcome is not applied.
                    self.b.close().await.map_err(|e| e.to_string())?;
                    (self.up_b, self.handler_b) = (false, false);
                }
                "late-outcomeA" => {
                    if !self.handler_a {
                        return Ok(false);
                    }
                    by_a = true;
                    self.gate_a.add_permits(1000);
                    self.handler_a = false;
                    if self.c_out && self.w_gen == "1" {
                        // Of run 1's call: A's drive of run 1 goes on, and run 1
                        // completes.
                        (self.c_out, self.w_status, self.drive_a) = (false, "done", false);
                    }
                }
                "sweepA" => {
                    if !self.lease_b || self.up_b || !self.c_out {
                        return Ok(false);
                    }
                    by_a = true;
                    tokio::time::sleep(Duration::from_secs(120)).await;
                    self.a.hooks().sweep().await.map_err(|e| e.to_string())?;
                }
                "resume-driveA" => {
                    if !self.drive_a || self.handler_a {
                        return Ok(false);
                    }
                    by_a = true;
                    // A drive of run 1 is of run 1 only: what it changes, the
                    // invariants check; what it returns is run 1's.
                    let _ = self
                        .a
                        .hooks()
                        .drive("w", &self.gen1, "w", "\"x\"", "", 1)
                        .await;
                    self.drive_a = false;
                }
                "completeB" => {
                    if !self.handler_b || !self.up_b || self.w_gen != "2" || !self.c_out {
                        return Ok(false);
                    }
                    self.gate_b.add_permits(1000);
                    (self.handler_b, self.c_out, self.lease_b, self.w_status) =
                        (false, false, false, "done");
                }
                _ => return Err(format!("unknown operation {name}")),
            }
            // What the operation started is done: then it is checked.
            self.settle().await?;
            if name == "late-outcomeA" && self.returned_a.load(Ordering::SeqCst) != 1 {
                return Err("late-outcomeA: A's handler of run 1 did not return".into());
            }
            if by_a {
                self.generations_apart(name, &before, &self.mem.snapshot())?;
            }
            Ok(true)
        }

        /// Run 2, done in the model, completed.
        async fn check_end(&self) -> Result<(), String> {
            if self.w_gen == "2" && self.w_status == "done" {
                let row = self.mem.get("w").await.unwrap();
                match row {
                    Some(r) if r.status == "completed" && r.generation != self.gen1 => {}
                    r => return Err(format!("run 2 did not complete: {r:?}")),
                }
            }
            Ok(())
        }
    }

    fn run_generation_trace(label: &str, ops: &[Vec<String>]) {
        bubble(async {
            let mut w = GenWorld::new().await;
            w.begin().await;
            let mut res = Ok(());
            for (i, op) in ops.iter().enumerate() {
                match w.step(&op_name(op)).await {
                    Ok(true) => {}
                    Ok(false) => {
                        res = Err(format!("step {} {op:?}: not enabled", i + 1));
                        break;
                    }
                    Err(e) => {
                        res = Err(format!("step {} {op:?}: {e}", i + 1));
                        break;
                    }
                }
            }
            if res.is_ok() {
                res = w.check_end().await;
            }
            w.end().await;
            if let Err(e) = res {
                panic!("{label}: {e}");
            }
        });
    }

    pub(super) fn generation_model() {
        // The four traces of scripts/qualification/tlc-sdk-generation.sh, each
        // required: #204, the two defects found in its review, and run 2
        // completing.
        let names = [
            "sdk-generation-old204.json",
            "sdk-generation-oldreach.json",
            "sdk-generation-oldmake.json",
            "sdk-generation-completes.json",
        ];
        let mut failed = Vec::new();
        for name in names {
            let ops = trace("generation", name);
            report(
                &mut failed,
                &format!("generation model: trace {name}"),
                || run_generation_trace(name, &ops),
            );
        }
        let env: [&[&str]; 8] = [
            &["cancel"],
            &["remove"],
            &["submit", "B"],
            &["stop", "B"],
            &["late-outcome", "A"],
            &["sweep", "A"],
            &["resume-drive", "A"],
            &["complete", "B"],
        ];
        let n = seeds();
        let mut steps = 0;
        for seed in 0..n {
            let mut rng = Rng::new(seed, 0x204);
            let r = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                bubble(async {
                    let mut w = GenWorld::new().await;
                    w.begin().await;
                    let mut done: Vec<String> = Vec::new();
                    let mut res = Ok(());
                    let mut tries = 0;
                    while tries < 40 && done.len() < 8 {
                        tries += 1;
                        let op = op_name(
                            &env[rng.below(env.len())]
                                .iter()
                                .map(|s| s.to_string())
                                .collect::<Vec<_>>(),
                        );
                        // Operations the model does not enable are skipped, as a
                        // generator over enabled steps would.
                        match w.step(&op).await {
                            Ok(true) => done.push(op),
                            Ok(false) => {}
                            Err(e) => {
                                res = Err(format!(
                                    "seed {seed} after {}: {op}: {e}",
                                    done.join(", ")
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
                    failed.push(format!("generation model: seeds: {}", message(&p)));
                    println!("the SDK generation model: seeds FAILED");
                    break;
                }
            }
        }
        assert!(failed.is_empty(), "{}", failed.join("\n"));
        println!(
            "the SDK generation model replayed: {} traces, {n} seeds, {steps} steps",
            names.len()
        );
    }

    // ---- The recovery model (SdkRecovery.tla, ADR 0059, 0062, 0085) ----
    //
    // Wait mode, an unprotected action, the tree root -> parent -> child ->
    // held. Environment operations are applied; the runtime's (replay, drive,
    // fire, deliver) are what the implementation does, and are not:
    //
    //	crash p1        the first process closes while its handler runs attempt 1
    //	start p2        the second process, same owner, opens and starts
    //	sweep-find p2   a sweep of p2 has read the expired leases and waits, at
    //	                the store, before acting on them (the first is the one
    //	                start runs; a later one is started here)
    //	sweep-apply p2  that sweep goes on: it acts on what it read
    //	guard v         parent's guard (a signal its replay waits for) says v
    //	elapse          the time for the retry's backoff passes
    //	complete p2     p2's handler returns a success for the attempt it runs
    //
    // After each step:
    //
    //	LeaseOfAttemptOut   the attempt out in the core has its lease, of its
    //	                    step and attempt, as its dispatch wrote it; no other
    //	                    step lease is left (#192)
    //	ResumeOnlyFromRoot  held is recovered or delivered in p2 only after a
    //	                    replay from the root reached child: child entered
    //	                    with the marks of root's call and parent's on its
    //	                    context (#193)
    //
    // held's backoff is a minute and elapse two (Go: a millisecond and ten):
    // settle may move the clock while something waits for time (at most 30 s),
    // which must not pass the backoff; only elapse does.

    const BACKOFF: Duration = Duration::from_secs(60);
    const HELD: &str = "kairo.call/held";

    #[derive(Default)]
    struct Log(Mutex<Vec<String>>);

    impl Log {
        fn add(&self, s: String) {
            self.0.lock().unwrap().push(s);
        }
        fn snapshot(&self) -> Vec<String> {
            self.0.lock().unwrap().clone()
        }
    }

    /// A sweep held at the store once it read expired leases.
    struct SweepGate {
        release: Arc<Semaphore>,
    }

    /// The store of the recovery model: a MemStore that holds a sweep once it
    /// read expired leases, notes held's call run, and logs a recovery of it
    /// (a step_err of an unknown outcome, or a recover event) once committed.
    struct ModelStore {
        mem: Arc<MemStore>,
        log: Arc<Log>,
        held: Mutex<Option<SweepGate>>,
        held_id: Mutex<String>,
    }

    impl ModelStore {
        fn held_sweep(&self) -> bool {
            self.held.lock().unwrap().is_some()
        }

        fn release_sweep(&self) -> bool {
            match self.held.lock().unwrap().take() {
                Some(g) => {
                    g.release.add_permits(1);
                    true
                }
                None => false,
            }
        }

        fn held_id(&self) -> String {
            self.held_id.lock().unwrap().clone()
        }
    }

    impl Store for ModelStore {
        fn init(&self) -> BoxFuture<'_, Result<(), Error>> {
            self.mem.init()
        }
        fn with_run<'a>(
            &'a self,
            id: &'a str,
            f: &'a mut RunFn<'_>,
        ) -> BoxFuture<'a, Result<(), Error>> {
            Box::pin(async move {
                let mut recovered = false; // in the last try of the transaction
                let res = {
                    let mut g = |row: Option<&RunRow>| {
                        let ch = f(row);
                        recovered = false;
                        if let (Ok(Some(c)), Some(r)) = (&ch, row) {
                            if r.plan == HELD {
                                *self.held_id.lock().unwrap() = id.to_string();
                                recovered = c.events.iter().any(|e| {
                                    let v: serde_json::Value =
                                        serde_json::from_slice(e).unwrap_or_default();
                                    v["kind"] == "recover"
                                        || (v["kind"] == "step_err" && v["unknown"] == true)
                                });
                            }
                        } else if let Some(r) = row {
                            if r.plan == HELD {
                                *self.held_id.lock().unwrap() = id.to_string();
                            }
                        }
                        ch
                    };
                    self.mem.with_run(id, &mut g).await
                };
                if res.is_ok() && recovered {
                    self.log.add("held recovered".into());
                }
                res
            })
        }
        fn get<'a>(&'a self, id: &'a str) -> BoxFuture<'a, Result<Option<RunRow>, Error>> {
            self.mem.get(id)
        }
        fn children<'a>(&'a self, parent: &'a str) -> BoxFuture<'a, Result<Vec<RunRow>, Error>> {
            self.mem.children(parent)
        }
        fn due_timers(
            &self,
            now: i64,
            limit: usize,
        ) -> BoxFuture<'_, Result<Vec<TimerRow>, Error>> {
            self.mem.due_timers(now, limit)
        }
        fn expired_leases(
            &self,
            now: i64,
            limit: usize,
        ) -> BoxFuture<'_, Result<Vec<LeaseRow>, Error>> {
            Box::pin(async move {
                let rows = self.mem.expired_leases(now, limit).await?;
                if rows.is_empty() {
                    return Ok(rows);
                }
                let release = Arc::new(Semaphore::new(0));
                *self.held.lock().unwrap() = Some(SweepGate {
                    release: release.clone(),
                });
                let _ = release.acquire().await;
                Ok(rows)
            })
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
        fn expire_leases<'a>(
            &'a self,
            owner: &'a str,
            now: i64,
        ) -> BoxFuture<'a, Result<(), Error>> {
            self.mem.expire_leases(owner, now)
        }
        fn hand_over(&self, l: LeaseRow) -> BoxFuture<'_, Result<(), Error>> {
            self.mem.hand_over(l)
        }
        fn next_wake(&self) -> BoxFuture<'_, Result<Option<i64>, Error>> {
            self.mem.next_wake()
        }
        fn remove_finished(
            &self,
            cutoff: i64,
            limit: usize,
        ) -> BoxFuture<'_, Result<usize, Error>> {
            self.mem.remove_finished(cutoff, limit)
        }
        fn claim_drive(&self, l: LeaseRow, now: i64) -> BoxFuture<'_, Result<bool, Error>> {
            self.mem.claim_drive(l, now)
        }
        fn end_drive(
            &self,
            l: LeaseRow,
            now: i64,
            resume: bool,
        ) -> BoxFuture<'_, Result<(), Error>> {
            self.mem.end_drive(l, now, resume)
        }
        fn close(&self) -> BoxFuture<'_, Result<(), Error>> {
            Box::pin(async { Ok(()) })
        }
    }

    /// p2's handler: the attempts it got, and their gates (complete).
    #[derive(Default)]
    struct Handled {
        delivered: Vec<i32>,
        gates: HashMap<i32, Arc<Semaphore>>,
    }

    impl Handled {
        fn gate(&mut self, a: i32) -> Arc<Semaphore> {
            self.gates
                .entry(a)
                .or_insert_with(|| Arc::new(Semaphore::new(0)))
                .clone()
        }
    }

    struct RecWorld {
        store: Arc<ModelStore>,
        log: Arc<Log>,
        now: NowFn,
        k1: Option<Kairo>,
        k1_closed: bool,
        k2: Option<Kairo>,
        running: Arc<Semaphore>,
        guard: String,
        parent_id: String,
        found: bool,
        sweeps: usize,
        handled: Arc<Mutex<Handled>>,
        handlers: Arc<Handlers>,
        completed: usize,
        before: Vec<LeaseRow>,
    }

    impl RecWorld {
        fn new() -> RecWorld {
            let log = Arc::new(Log::default());
            RecWorld {
                store: Arc::new(ModelStore {
                    mem: Arc::new(MemStore::new()),
                    log: log.clone(),
                    held: Mutex::default(),
                    held_id: Mutex::default(),
                }),
                log,
                now: common::clock(Arc::new(AtomicI64::new(0))),
                k1: None,
                k1_closed: false,
                k2: None,
                running: Arc::new(Semaphore::new(0)),
                guard: "closed".into(),
                parent_id: String::new(),
                found: false,
                sweeps: 0,
                handled: Arc::default(),
                handlers: Arc::default(),
                completed: 0,
                before: Vec::new(),
            }
        }

        async fn open(&self, proc: u8) -> Kairo {
            let mut o = common::options(self.store.clone(), &self.now);
            o.owner = Some("sdk-recovery-model".into());
            o.lease = Duration::from_secs(3600);
            let k = Kairo::open(o).await.expect("open");
            let (running, handled, log, hs) = (
                self.running.clone(),
                self.handled.clone(),
                self.log.clone(),
                self.handlers.clone(),
            );
            k.action(
                "held",
                Effect::Unprotected,
                move |tc: TaskContext, _: String| {
                    let (running, handled, log, hs) =
                        (running.clone(), handled.clone(), log.clone(), hs.clone());
                    async move {
                        hs.enter();
                        let out = if proc == 1 {
                            running.add_permits(1);
                            hs.at_gate(tc.cancelled()).await; // runs until the process closes
                            Err(StepError::new("cancelled"))
                        } else {
                            let a = tc.attempt;
                            let gate = {
                                let mut h = handled.lock().unwrap();
                                h.delivered.push(a);
                                h.gate(a)
                            };
                            log.add(format!("held delivered {a}"));
                            hs.at_gate(async {
                                tokio::select! {
                                    _ = gate.acquire() => ok("ok".to_string()),
                                    _ = tc.cancelled() => Err(StepError::new("cancelled")),
                                }
                            })
                            .await
                        };
                        hs.leave();
                        out
                    }
                },
                ActionOptions {
                    max_attempts: Some(5),
                    backoff: Some(BACKOFF),
                    ..Default::default()
                },
            );
            // Marks that only the actual calls root -> parent -> child carry, on
            // their contexts (a child workflow's Context starts with its
            // caller's values): child knows whether the replay that reached it
            // came from the root. A child driven on its own starts without them.
            k.workflow(
                "root",
                move |ctx: Context, i: String| async move {
                    let ctx = if proc == 2 {
                        ctx.with_value("from-root", "1")
                    } else {
                        ctx
                    };
                    ctx.child::<String, _>("parent", &i).await
                },
                WorkflowOptions::default(),
            );
            k.workflow(
                "parent",
                move |ctx: Context, i: String| async move {
                    let go: bool = ctx.wait_for(&format!("guard-{proc}")).await?;
                    if !go {
                        return Err(Error::msg("parent went another way")); // never reaches child
                    }
                    let ctx = if proc == 2 && ctx.value("from-root").is_some() {
                        ctx.with_value("through-parent", "1")
                    } else {
                        ctx
                    };
                    ctx.child::<String, _>("child", &i).await
                },
                WorkflowOptions::default(),
            );
            let log = self.log.clone();
            k.workflow(
                "child",
                move |ctx: Context, i: String| {
                    let log = log.clone();
                    async move {
                        if proc == 2 {
                            let from_root = ctx.value("from-root").is_some()
                                && ctx.value("through-parent").is_some();
                            log.add(format!("child reached (from the root: {from_root})"));
                        }
                        ctx.call::<String, _>("held", &i).await
                    }
                },
                WorkflowOptions::default(),
            );
            k.start().await.expect("start");
            k
        }

        /// The model's initial state: the first process ran the tree; held's
        /// attempt 1 runs in its handler.
        async fn begin(&mut self) -> Result<(), String> {
            let k1 = self.open(1).await;
            k1.submit("root", "x", common::id("root"))
                .await
                .map_err(|e| e.to_string())?;
            self.k1 = Some(k1.clone());
            self.settle().await?;
            let kids = k1.children("root").await.map_err(|e| e.to_string())?;
            if kids.len() != 1 {
                return Err(format!("root's children {kids:?}"));
            }
            self.parent_id = kids[0].run_id.clone();
            k1.signal(&self.parent_id, "guard-1", &true)
                .await
                .map_err(|e| e.to_string())?;
            self.settle().await?;
            if self.running.try_acquire().is_err() {
                return Err(
                    "held's attempt 1 never reached its handler in the first process".into(),
                );
            }
            Ok(())
        }

        /// Lets everything go and closes.
        async fn end(&mut self) {
            while self.store.release_sweep() {
                quiet().await;
            }
            for g in self.handled.lock().unwrap().gates.values() {
                g.add_permits(1000);
            }
            self.crash().await;
            if let Some(k2) = &self.k2 {
                let _ = k2.close().await;
            }
            quiet().await;
        }

        async fn crash(&mut self) {
            if !self.k1_closed {
                self.k1_closed = true;
                if let Some(k1) = &self.k1 {
                    let _ = k1.close().await;
                }
            }
        }

        /// Applies an environment operation of the model; whether its enabling
        /// condition held here. Runtime operations are not applied.
        async fn apply(&mut self, op: &[String]) -> Result<bool, String> {
            match op[0].as_str() {
                "crash" => self.crash().await,
                "start" => self.k2 = Some(self.open(2).await),
                "sweep-find" => {
                    let Some(k2) = self.k2.clone() else {
                        return Ok(false);
                    };
                    if self.sweeps >= 2 {
                        return Ok(false);
                    }
                    if !self.store.held_sweep() {
                        // A later sweep; the first is start's.
                        let h = k2.hooks();
                        h.clone().spawn(async move {
                            let _ = h.sweep().await;
                        });
                        self.settle().await?;
                    }
                    if !self.store.held_sweep() || self.found {
                        return Ok(false);
                    }
                    self.found = true;
                    self.sweeps += 1;
                }
                "sweep-apply" => {
                    if !self.found {
                        return Ok(false);
                    }
                    self.found = false;
                    self.store.release_sweep();
                }
                "guard" => {
                    let v = op[1].as_str();
                    let Some(k2) = self.k2.clone() else {
                        return Ok(false);
                    };
                    if self.guard != "closed" {
                        return Ok(false);
                    }
                    self.guard = v.to_string();
                    self.log.add(format!("guard {v}"));
                    k2.signal(&self.parent_id, "guard-2", &(v == "go"))
                        .await
                        .map_err(|e| e.to_string())?;
                }
                "elapse" => tokio::time::sleep(BACKOFF * 2).await,
                "complete" => {
                    let gate = {
                        let mut h = self.handled.lock().unwrap();
                        if self.completed >= h.delivered.len() {
                            return Ok(false);
                        }
                        let a = h.delivered[self.completed];
                        h.gate(a)
                    };
                    self.completed += 1;
                    gate.add_permits(1000);
                }
                // The runtime's own: what the model says the implementation does.
                "replay" | "drive" | "fire" | "deliver" => return Ok(true),
                _ => return Err(format!("unknown operation {op:?}")),
            }
            // What the operation started is done: then it is checked.
            self.settle().await?;
            Ok(true)
        }

        /// settle, over both processes (a sweep held at the store waits there).
        async fn settle(&self) -> Result<(), String> {
            let ks: Vec<Kairo> = self.k1.iter().chain(self.k2.iter()).cloned().collect();
            settle(&ks, &self.handlers).await
        }

        fn hooks(&self) -> testing::Hooks {
            self.k2
                .as_ref()
                .or(self.k1.as_ref())
                .expect("a process")
                .hooks()
        }

        /// held's attempt out, if any: (act, attempt).
        async fn held_out(&self) -> Result<Option<(u32, i32)>, String> {
            let id = self.store.held_id();
            if id.is_empty() {
                return Ok(None);
            }
            let Some(row) = self.store.mem.get(&id).await.map_err(|e| e.to_string())? else {
                return Ok(None);
            };
            let h = self.hooks();
            let out = h.dispatched(&row.state).map_err(|e| e.to_string())?;
            let dispatches = h
                .dispatches(HELD, &id, &self.store.mem.events(&id))
                .map_err(|e| e.to_string())?;
            Ok(out.first().map(|act| {
                let attempt = dispatches
                    .iter()
                    .rev()
                    .find(|(a, _)| a == act)
                    .map_or(0, |(_, p)| *p);
                (*act, attempt)
            }))
        }

        async fn held_leases(&self) -> Vec<LeaseRow> {
            let id = self.store.held_id();
            if id.is_empty() {
                return Vec::new();
            }
            let (leases, _) = self.store.mem.recoverable(&id, i64::MAX).await.unwrap();
            leases.into_iter().filter(|l| l.act != 0).collect()
        }

        /// The first of the model's invariants that does not hold.
        async fn check(&self) -> Result<(), String> {
            let out = self.held_out().await?;
            let leases = self.held_leases().await;
            match out {
                Some((act, attempt))
                    if leases.len() != 1
                        || leases[0].act != act
                        || leases[0].attempt != attempt =>
                {
                    return Err(format!(
                    "LeaseOfAttemptOut: attempt {attempt} of step {act} is out, but held's leases are {leases:?}"
                ));
                }
                None if !leases.is_empty() => {
                    return Err(format!(
                        "LeaseOfAttemptOut: no attempt is out, but held's leases are {leases:?}"
                    ));
                }
                _ => {}
            }
            for b in &self.before {
                for l in &leases {
                    if l.act == b.act && l.attempt == b.attempt && l != b {
                        return Err(format!(
                        "LeaseOfAttemptOut: the lease of attempt {} changed: before {b:?}, after {l:?}",
                        l.attempt
                    ));
                    }
                }
            }
            // held is resumed only after a replay from the root reached child.
            let log = self.log.snapshot();
            for e in &log {
                if e == "child reached (from the root: true)" {
                    break;
                }
                if e == "held recovered" || e.starts_with("held delivered") {
                    return Err(format!(
                    "ResumeOnlyFromRoot: {e:?} before a replay from the root reached child; in order: {log:?}"
                ));
                }
            }
            Ok(())
        }

        /// Applies op and checks the invariants after it.
        async fn step(&mut self, op: &[String]) -> Result<bool, String> {
            self.before = self.held_leases().await;
            if !self.apply(op).await? {
                return Ok(false);
            }
            self.check().await?;
            Ok(true)
        }

        /// Lets the run end: answers the guard if still closed (go), then lets
        /// the backoff pass and the handler complete until root ends. With the
        /// guard's go, one attempt reached p2's handler and root gave "ok"; with
        /// its no, none did and root failed.
        async fn finish(&mut self) -> Result<(), String> {
            if self.store.held_sweep() {
                self.found = true;
                self.step(&["sweep-apply".into(), "p2".into()])
                    .await
                    .map_err(|e| format!("finishing, sweep-apply: {e}"))?;
            }
            let mut steps: Vec<Vec<String>> = vec![vec!["guard".into(), "go".into()]];
            for _ in 0..20 {
                steps.push(vec!["elapse".into()]);
                steps.push(vec!["complete".into(), "p2".into()]);
            }
            let k2 = self.k2.clone().ok_or("no p2")?;
            for op in steps {
                if k2.get("root").await.is_ok_and(|r| r.finished()) {
                    break;
                }
                self.step(&op)
                    .await
                    .map_err(|e| format!("finishing, {op:?}: {e}"))?;
            }
            let out = tokio::time::timeout(Duration::from_secs(60), k2.await_::<String>("root"))
                .await
                .map_err(|_| "root did not end".to_string())?;
            let delivered = self.handled.lock().unwrap().delivered.clone();
            if self.guard == "go" {
                if delivered.len() != 1 || out.as_deref().ok() != Some("ok") {
                    return Err(format!(
                    "guard go: p2's handler got attempts {delivered:?}, root gave {out:?}; want one, \"ok\""
                ));
                }
                return Ok(());
            }
            if !delivered.is_empty() || !matches!(out, Err(Error::Workflow(_))) {
                return Err(format!(
                "guard nogo: p2's handler got attempts {delivered:?}, root gave {out:?}; want none, its failure"
            ));
            }
            Ok(())
        }
    }

    /// Applies ops; the first step that broke an invariant, or how the run
    /// ended wrong.
    fn run_recovery(label: &str, ops: &[Vec<String>], skip_disabled: bool) -> usize {
        bubble(async {
            let mut w = RecWorld::new();
            let mut done = 0;
            let mut res = w.begin().await;
            if res.is_ok() {
                for (i, op) in ops.iter().enumerate() {
                    match w.step(op).await {
                        Ok(true) => done += 1,
                        // Operations the model does not enable are skipped by the
                        // seeds, as a generator over enabled steps would; a trace
                        // has none.
                        Ok(false) if skip_disabled => {}
                        Ok(false) => {
                            res = Err(format!(
                                "step {} {op:?} is not enabled on the runtime as in the model",
                                i + 1
                            ));
                            break;
                        }
                        Err(e) => {
                            res = Err(format!("step {} {op:?} broke {e}", i + 1));
                            break;
                        }
                    }
                }
            }
            if res.is_ok() {
                res = w.finish().await;
            }
            w.end().await;
            if let Err(e) = res {
                panic!("{label}, operations {ops:?}: {e}");
            }
            done
        })
    }

    pub(super) fn recovery_model() {
        // The three traces of scripts/qualification/tlc-sdk-recovery.sh: each is
        // required (the fixed seeds do not find #192's old rule; its trace does).
        let names = [
            "sdk-recovery-old192.json",
            "sdk-recovery-old193.json",
            "sdk-recovery-completes.json",
        ];
        let mut failed = Vec::new();
        for name in names {
            let ops = trace("recovery", name);
            report(
                &mut failed,
                &format!("recovery model: trace {name}"),
                || {
                    run_recovery(&format!("trace {name}"), &ops, false);
                },
            );
        }
        let env: [&[&str]; 6] = [
            &["sweep-find", "p2"],
            &["sweep-apply", "p2"],
            &["guard", "go"],
            &["guard", "nogo"],
            &["elapse"],
            &["complete", "p2"],
        ];
        let n = seeds();
        let mut steps = 0;
        for seed in 0..n {
            let mut rng = Rng::new(seed, 0x5d6);
            let mut ops: Vec<Vec<String>> = vec![
                vec!["crash".into(), "p1".into()],
                vec!["start".into(), "p2".into()],
            ];
            while ops.len() < 10 {
                ops.push(
                    env[rng.below(env.len())]
                        .iter()
                        .map(|s| s.to_string())
                        .collect(),
                );
            }
            match std::panic::catch_unwind(|| run_recovery(&format!("seed {seed}"), &ops, true)) {
                Ok(d) => steps += d,
                Err(p) => {
                    failed.push(format!("recovery model: seeds: {}", message(&p)));
                    println!("the SDK recovery model: seeds FAILED");
                    break;
                }
            }
        }
        assert!(failed.is_empty(), "{}", failed.join("\n"));
        println!(
            "the SDK recovery model replayed: {} traces, {n} seeds, {steps} steps",
            names.len()
        );
    }
}
