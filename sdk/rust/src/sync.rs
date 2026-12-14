//! What the runtime waits with: a cancellation that reaches what was made
//! under it (as Go's context), a count of work in flight (as a WaitGroup),
//! and a future that turns a panic into a value (as Go's recover).

use std::any::Any;
use std::future::Future;
use std::panic::AssertUnwindSafe;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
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
