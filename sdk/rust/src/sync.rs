//! What the runtime waits with: a cancellation that reaches what was made
//! under it (as Go's context), a count of work in flight (as a WaitGroup),
//! and a future that turns a panic into a value (as Go's recover).

use std::any::Any;
use std::future::Future;
use std::panic::AssertUnwindSafe;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, Weak};
use std::task::{Context as TaskCx, Poll};
use tokio::sync::Notify;

struct TokenInner {
    cancelled: AtomicBool,
    notify: Notify,
    children: Mutex<Vec<Weak<TokenInner>>>,
}

/// A cancellation: cancelled once, and with it every token made under it.
#[derive(Clone)]
pub struct CancelToken(Arc<TokenInner>);

impl Default for CancelToken {
    fn default() -> Self {
        CancelToken::new()
    }
}

impl std::fmt::Debug for CancelToken {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "CancelToken({})", self.is_cancelled())
    }
}

impl CancelToken {
    pub fn new() -> CancelToken {
        CancelToken(Arc::new(TokenInner {
            cancelled: AtomicBool::new(false),
            notify: Notify::new(),
            children: Mutex::new(Vec::new()),
        }))
    }

    /// A token cancelled with this one (or on its own).
    pub fn child(&self) -> CancelToken {
        let c = CancelToken::new();
        let mut kids = self.0.children.lock().unwrap_or_else(|e| e.into_inner());
        if self.is_cancelled() {
            drop(kids);
            c.cancel();
            return c;
        }
        kids.retain(|w| w.strong_count() > 0);
        kids.push(Arc::downgrade(&c.0));
        c
    }

    pub fn cancel(&self) {
        if self.0.cancelled.swap(true, Ordering::SeqCst) {
            return;
        }
        self.0.notify.notify_waiters();
        let kids = std::mem::take(&mut *self.0.children.lock().unwrap_or_else(|e| e.into_inner()));
        for k in kids.iter().filter_map(Weak::upgrade) {
            CancelToken(k).cancel();
        }
    }

    pub fn is_cancelled(&self) -> bool {
        self.0.cancelled.load(Ordering::SeqCst)
    }

    /// Returns once cancelled.
    pub async fn cancelled(&self) {
        loop {
            let n = self.0.notify.notified();
            tokio::pin!(n);
            n.as_mut().enable();
            if self.is_cancelled() {
                return;
            }
            n.await;
        }
    }
}

/// Work in flight: counted up as it starts, down as it ends; `idle` returns
/// once none is.
#[derive(Default)]
pub(crate) struct Busy {
    n: AtomicUsize,
    notify: Notify,
}

impl Busy {
    pub(crate) fn add(&self) {
        self.n.fetch_add(1, Ordering::SeqCst);
    }

    pub(crate) fn done(&self) {
        if self.n.fetch_sub(1, Ordering::SeqCst) == 1 {
            self.notify.notify_waiters();
        }
    }

    pub(crate) fn count(&self) -> usize {
        self.n.load(Ordering::SeqCst)
    }

    pub(crate) async fn idle(&self) {
        loop {
            let n = self.notify.notified();
            tokio::pin!(n);
            n.as_mut().enable();
            if self.count() == 0 {
                return;
            }
            n.await;
        }
    }
}

/// Ends one unit of `Busy` when dropped (the task ended, or was aborted).
pub(crate) struct BusyGuard<'a>(pub(crate) &'a Busy);

impl Drop for BusyGuard<'_> {
    fn drop(&mut self) {
        self.0.done();
    }
}

/// `f`, with a panic in it as its output (Err, with its message).
pub(crate) struct CatchUnwind<F>(pub(crate) Pin<Box<F>>);

impl<F: Future> Future for CatchUnwind<F> {
    type Output = Result<F::Output, String>;
    fn poll(mut self: Pin<&mut Self>, cx: &mut TaskCx<'_>) -> Poll<Self::Output> {
        let f = self.0.as_mut();
        match std::panic::catch_unwind(AssertUnwindSafe(|| f.poll(cx))) {
            Ok(Poll::Pending) => Poll::Pending,
            Ok(Poll::Ready(v)) => Poll::Ready(Ok(v)),
            Err(p) => Poll::Ready(Err(panic_message(&p))),
        }
    }
}

pub(crate) fn panic_message(p: &Box<dyn Any + Send>) -> String {
    if let Some(s) = p.downcast_ref::<&str>() {
        return (*s).to_string();
    }
    if let Some(s) = p.downcast_ref::<String>() {
        return s.clone();
    }
    "panic".to_string()
}

/// Futures run at once, each to its end: their outputs in order. A panic in
/// one is its output (Err), not the others' end.
pub(crate) struct JoinAll<'a, T> {
    futs: Vec<Option<Pin<Box<dyn Future<Output = T> + Send + 'a>>>>,
    out: Vec<Option<Result<T, String>>>,
}

impl<'a, T> JoinAll<'a, T> {
    pub(crate) fn new(futs: Vec<Pin<Box<dyn Future<Output = T> + Send + 'a>>>) -> Self {
        let n = futs.len();
        JoinAll {
            futs: futs.into_iter().map(Some).collect(),
            out: (0..n).map(|_| None).collect(),
        }
    }
}

impl<T> Unpin for JoinAll<'_, T> {}

impl<T> Future for JoinAll<'_, T> {
    type Output = Vec<Result<T, String>>;
    fn poll(mut self: Pin<&mut Self>, cx: &mut TaskCx<'_>) -> Poll<Self::Output> {
        let this = &mut *self;
        for (i, slot) in this.futs.iter_mut().enumerate() {
            let Some(f) = slot else { continue };
            let polled = std::panic::catch_unwind(AssertUnwindSafe(|| f.as_mut().poll(cx)));
            match polled {
                Ok(Poll::Pending) => {}
                Ok(Poll::Ready(v)) => {
                    this.out[i] = Some(Ok(v));
                    *slot = None;
                }
                Err(p) => {
                    this.out[i] = Some(Err(panic_message(&p)));
                    *slot = None;
                }
            }
        }
        if this.futs.iter().any(Option::is_some) {
            return Poll::Pending;
        }
        Poll::Ready(
            this.out
                .iter_mut()
                .map(|o| o.take().expect("joined"))
                .collect(),
        )
    }
}

tokio::task_local! {
    /// Set in the tasks whose work Active counts.
    static COUNTED: ();
}

/// The runtime's work in progress: each task that does its work counts
/// while it runs, not while it waits for a run, for other work, or for an
/// action's handler (the application's code). The count at rest is what
/// the domain models' replays wait for before they check (an event, not a
/// time); epoch changes with every count.
#[derive(Default)]
pub(crate) struct Active {
    n: AtomicI64,
    epoch: AtomicU64,
}

struct Add<'a>(&'a Active, i64);

impl Drop for Add<'_> {
    fn drop(&mut self) {
        self.0.add(self.1);
    }
}

impl Active {
    fn add(&self, d: i64) {
        self.n.fetch_add(d, Ordering::SeqCst);
        self.epoch.fetch_add(1, Ordering::SeqCst);
    }

    pub(crate) fn count(&self) -> i64 {
        self.n.load(Ordering::SeqCst)
    }

    pub(crate) fn epoch(&self) -> u64 {
        self.epoch.load(Ordering::SeqCst)
    }

    /// f, counted as work while it runs.
    pub(crate) async fn work<F: Future>(&self, f: F) -> F::Output {
        self.add(1);
        let _done = Add(self, -1);
        COUNTED.scope((), f).await
    }

    /// f, a wait: not counted while it waits, in a task that is counted.
    pub(crate) async fn waiting<F: Future>(&self, f: F) -> F::Output {
        if COUNTED.try_with(|_| ()).is_err() {
            return f.await;
        }
        self.add(-1);
        let _back = Add(self, 1);
        f.await
    }
}
