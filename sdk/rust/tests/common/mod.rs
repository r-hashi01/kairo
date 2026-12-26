#![allow(dead_code)] // each test binary uses what it needs of it
//! What the tests share: kairo.wasm, from KAIRO_WASM or built from this
//! repository with go (as the TypeScript and Python SDKs' tests do).

use std::path::PathBuf;
use std::process::Command;
use std::sync::OnceLock;

/// The repository's root.
pub fn repo() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../..")
}

/// kairo.wasm: KAIRO_WASM, or built once into the tests' directory.
pub fn wasm() -> PathBuf {
    static WASM: OnceLock<PathBuf> = OnceLock::new();
    WASM.get_or_init(|| {
        if let Ok(p) = std::env::var("KAIRO_WASM") {
            return PathBuf::from(p);
        }
        let out = PathBuf::from(env!("CARGO_TARGET_TMPDIR")).join("kairo.wasm");
        let status = Command::new("go")
            .args(["build", "-buildmode=c-shared", "-o"])
            .arg(&out)
            .arg("./cmd/kairo-wasm")
            .env("GOOS", "wasip1")
            .env("GOARCH", "wasm")
            .current_dir(repo())
            .status()
            .expect("go, to build kairo.wasm (or set KAIRO_WASM)");
        assert!(status.success(), "building kairo.wasm");
        out
    })
    .clone()
}

use kairo_sdk::{BoxFuture, Error, LeaseRow, RunFn, RunRow, Store, TimerRow};
use std::collections::HashSet;
use std::future::Future;
use std::sync::atomic::{AtomicBool, AtomicI64, Ordering};
use std::sync::{Arc, Mutex};

/// A clock on tokio's (paused, in tests) time: unix ms from a fixed
/// instant, moved further by `skew` (ms) as the test says. One per test,
/// shared by its processes.
pub fn clock(skew: Arc<AtomicI64>) -> kairo_sdk::NowFn {
    let base = tokio::time::Instant::now();
    Arc::new(move || {
        1_700_000_000_000 + base.elapsed().as_millis() as i64 + skew.load(Ordering::SeqCst)
    })
}

/// Options on `store` with this repository's kairo.wasm, clock `now` and
/// logs dropped.
pub fn options(store: Arc<dyn Store>, now: &kairo_sdk::NowFn) -> kairo_sdk::Options {
    let mut o = kairo_sdk::Options::new(store);
    o.wasm = Some(kairo_sdk::Wasm::Path(wasm()));
    o.now = Some(now.clone());
    o.logger = Some(Arc::new(|_: &str| {}));
    o
}

/// RunOptions with an id.
pub fn id(id: &str) -> kairo_sdk::RunOptions {
    kairo_sdk::RunOptions {
        id: Some(id.to_string()),
        ..Default::default()
    }
}

/// Lets every task run until all of them wait (as Go's synctest.Wait, on
/// tokio's paused time).
pub async fn quiet() {
    tokio::time::sleep(std::time::Duration::from_millis(1)).await;
}

/// Waits until cond holds (at most a virtual hour).
pub async fn wait_until(mut cond: impl FnMut() -> bool) {
    for _ in 0..360_000 {
        if cond() {
            return;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    panic!("condition not reached");
}

/// wait_until, with a condition that is a future.
pub async fn wait_until_async<F, Fut>(mut cond: F)
where
    F: FnMut() -> Fut,
    Fut: Future<Output = bool>,
{
    for _ in 0..360_000 {
        if cond().await {
            return;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    panic!("condition not reached");
}

/// Counts by key.
#[derive(Default)]
pub struct Counts(Mutex<std::collections::HashMap<String, usize>>);

impl Counts {
    pub fn add(&self, k: &str) {
        *self.0.lock().unwrap().entry(k.to_string()).or_insert(0) += 1;
    }
    pub fn get(&self, k: &str) -> usize {
        self.0.lock().unwrap().get(k).copied().unwrap_or(0)
    }
}

/// Collects what a runtime logs.
#[derive(Default)]
pub struct Logged(Mutex<Vec<String>>);

impl Logged {
    pub fn logger(self: &Arc<Self>) -> kairo_sdk::LoggerFn {
        let me = self.clone();
        Arc::new(move |m: &str| me.0.lock().unwrap().push(m.to_string()))
    }
    pub fn has(&self, part: &str) -> bool {
        self.0.lock().unwrap().iter().any(|m| m.contains(part))
    }
    /// How many lines logged have part.
    pub fn count(&self, part: &str) -> usize {
        self.0
            .lock()
            .unwrap()
            .iter()
            .filter(|m| m.contains(part))
            .count()
    }
    pub fn all(&self) -> Vec<String> {
        self.0.lock().unwrap().clone()
    }
}

/// A store over another, as the Go suite's wrappers: `dead` fails what a
/// stopped process cannot do (deadStore); `renewed` and `swept` record the
/// lease ends a process renews to and the clock its sweeps look at
/// (watchedStore); `handed` records drives handed to nobody (onceStore).
#[derive(Default)]
pub struct Wrapped {
    pub inner: Option<Arc<dyn Store>>,
    pub dead: AtomicBool,
    pub renewed: Option<Arc<AtomicI64>>,
    pub swept: Option<Arc<AtomicI64>>,
    pub handed: Mutex<HashSet<String>>,
}

impl Wrapped {
    pub fn over(inner: Arc<dyn Store>) -> Wrapped {
        Wrapped {
            inner: Some(inner),
            ..Default::default()
        }
    }
    fn s(&self) -> &Arc<dyn Store> {
        self.inner.as_ref().expect("a store")
    }
    fn dead(&self) -> Result<(), Error> {
        if self.dead.load(Ordering::SeqCst) {
            return Err(Error::Store("the process stopped".into()));
        }
        Ok(())
    }
    pub fn handed_over(&self, run: &str) -> bool {
        self.handed.lock().unwrap().contains(run)
    }
}

fn raise(v: &AtomicI64, to: i64) {
    v.fetch_max(to, Ordering::SeqCst);
}

impl Store for Wrapped {
    fn init(&self) -> BoxFuture<'_, Result<(), Error>> {
        self.s().init()
    }
    fn with_run<'a>(
        &'a self,
        id: &'a str,
        f: &'a mut RunFn<'_>,
    ) -> BoxFuture<'a, Result<(), Error>> {
        Box::pin(async move {
            self.dead()?;
            self.s().with_run(id, f).await
        })
    }
    fn get<'a>(&'a self, id: &'a str) -> BoxFuture<'a, Result<Option<RunRow>, Error>> {
        self.s().get(id)
    }
    fn children<'a>(&'a self, parent: &'a str) -> BoxFuture<'a, Result<Vec<RunRow>, Error>> {
        self.s().children(parent)
    }
    fn due_timers(&self, now: i64, limit: usize) -> BoxFuture<'_, Result<Vec<TimerRow>, Error>> {
        Box::pin(async move {
            self.dead()?;
            self.s().due_timers(now, limit).await
        })
    }
    fn expired_leases(
        &self,
        now: i64,
        limit: usize,
    ) -> BoxFuture<'_, Result<Vec<LeaseRow>, Error>> {
        Box::pin(async move {
            self.dead()?;
            if let Some(s) = &self.swept {
                raise(s, now);
            }
            self.s().expired_leases(now, limit).await
        })
    }
    fn recoverable<'a>(
        &'a self,
        run: &'a str,
        now: i64,
    ) -> BoxFuture<'a, Result<(Vec<LeaseRow>, Vec<TimerRow>), Error>> {
        self.s().recoverable(run, now)
    }
    fn renew_leases<'a>(
        &'a self,
        owner: &'a str,
        until: i64,
        drives: &'a [String],
    ) -> BoxFuture<'a, Result<(), Error>> {
        Box::pin(async move {
            self.dead()?;
            if let Some(r) = &self.renewed {
                raise(r, until);
            }
            self.s().renew_leases(owner, until, drives).await
        })
    }
    fn expire_leases<'a>(&'a self, owner: &'a str, now: i64) -> BoxFuture<'a, Result<(), Error>> {
        self.s().expire_leases(owner, now)
    }
    fn hand_over(&self, l: LeaseRow) -> BoxFuture<'_, Result<(), Error>> {
        Box::pin(async move {
            self.dead()?;
            let (run, nobody) = (l.run.clone(), l.act == 0 && l.owner.is_empty());
            self.s().hand_over(l).await?;
            if nobody {
                self.handed.lock().unwrap().insert(run);
            }
            Ok(())
        })
    }
    fn next_wake(&self) -> BoxFuture<'_, Result<Option<i64>, Error>> {
        self.s().next_wake()
    }
    fn remove_finished(&self, cutoff: i64, limit: usize) -> BoxFuture<'_, Result<usize, Error>> {
        self.s().remove_finished(cutoff, limit)
    }
    fn claim_drive(&self, l: LeaseRow, now: i64) -> BoxFuture<'_, Result<bool, Error>> {
        self.s().claim_drive(l, now)
    }
    fn end_drive(&self, l: LeaseRow, now: i64, resume: bool) -> BoxFuture<'_, Result<(), Error>> {
        Box::pin(async move {
            self.dead()?;
            self.s().end_drive(l, now, resume).await
        })
    }
    fn close(&self) -> BoxFuture<'_, Result<(), Error>> {
        Box::pin(async { Ok(()) })
    }
}
