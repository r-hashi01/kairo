//! What the runtime waits with: a cancellation that reaches what was made
//! under it (as Go's context), a count of work in flight (as a WaitGroup),
//! and a future that turns a panic into a value (as Go's recover).

use std::any::Any;
use std::future::Future;
use std::panic::AssertUnwindSafe;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, Weak};
use std::task::{Context as TaskCx, Poll, Wake, Waker};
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

/// The calls of a workflow function under way: each from when it is first
/// polled until it ends, is dropped, or is to suspend.
#[derive(Default)]
pub(crate) struct Calls {
    under_way: Mutex<Vec<Arc<Call>>>,
    changed: Notify,
}

/// A call of Calls, and the waker its future is polled with.
pub(crate) struct Call {
    calls: Arc<Calls>,
    /// How often its future was polled, and that number as it was last
    /// woken.
    polls: AtomicUsize,
    woken: AtomicUsize,
    waker: Mutex<Option<Waker>>,
}

impl Calls {
    /// Runs f, a call.
    pub(crate) async fn run<Fut: Future>(
        self: &Arc<Self>,
        f: impl FnOnce(Arc<Call>) -> Fut,
    ) -> Fut::Output {
        let call = Arc::new(Call {
            calls: self.clone(),
            polls: AtomicUsize::new(0),
            woken: AtomicUsize::new(0),
            waker: Mutex::new(None),
        });
        self.lock().push(call.clone());
        struct End(Arc<Call>);
        impl Drop for End {
            fn drop(&mut self) {
                self.0.calls.end(&self.0);
            }
        }
        let _end = End(call.clone());
        let waker = Waker::from(call.clone());
        let mut fut = Box::pin(f(call.clone()));
        std::future::poll_fn(|cx| {
            *call.waker.lock().unwrap_or_else(|e| e.into_inner()) = Some(cx.waker().clone());
            call.polls.fetch_add(1, Ordering::SeqCst);
            fut.as_mut().poll(&mut TaskCx::from_waker(&waker))
        })
        .await
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, Vec<Arc<Call>>> {
        self.under_way.lock().unwrap_or_else(|e| e.into_inner())
    }

    fn end(&self, call: &Arc<Call>) {
        self.lock().retain(|c| !Arc::ptr_eq(c, call));
        self.changed.notify_waiters();
    }

    /// Ends call, which is to suspend, and returns once no other goes on. One
    /// woken, and not polled for it, does not: the function keeps its future
    /// and polls it no more.
    pub(crate) async fn others(&self, call: &Arc<Call>) {
        self.end(call);
        loop {
            let changed = self.changed.notified();
            tokio::pin!(changed);
            changed.as_mut().enable();
            let woken: Vec<(Arc<Call>, usize)> = self
                .lock()
                .iter()
                .map(|c| (c.clone(), c.polls.load(Ordering::SeqCst)))
                .filter(|(c, polls)| c.woken.load(Ordering::SeqCst) == *polls)
                .collect();
            // What is polled beside this (tokio::join!) goes on, or begins,
            // first.
            let mut polled = false;
            std::future::poll_fn(|cx| {
                if std::mem::replace(&mut polled, true) {
                    return Poll::Ready(());
                }
                cx.waker().wake_by_ref();
                Poll::Pending
            })
            .await;
            let unpolled = |c: &Arc<Call>| {
                let polls = c.polls.load(Ordering::SeqCst);
                woken.iter().any(|(w, n)| Arc::ptr_eq(w, c) && *n == polls)
            };
            if self.lock().iter().all(unpolled) {
                return;
            }
            changed.await;
        }
    }
}

impl Wake for Call {
    fn wake(self: Arc<Self>) {
        let polls = self.polls.load(Ordering::SeqCst);
        self.woken.store(polls, Ordering::SeqCst);
        // Not of one that is to suspend: others itself is woken by it.
        if self.calls.lock().iter().any(|c| Arc::ptr_eq(c, &self)) {
            self.calls.changed.notify_waiters();
        }
        let w = self.waker.lock().unwrap_or_else(|e| e.into_inner()).take();
        if let Some(w) = w {
            w.wake();
        }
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

/// The runtime's tasks, counted for the domain models' replays (feature
/// `qualification`, off by default: without it Active is empty and spawn is
/// tokio's, ADR 0041). A task counts from when it is registered (spawn)
/// while it is ready or running, and not while it waits: its waker counts
/// it again the moment anything wakes it. A count of none means every task
/// waits for what only the outside (a handler's gate, time, the test) can
/// give: the replays check only then (Go's synctest.Wait, by events).
#[derive(Default)]
pub(crate) struct Active {
    #[cfg(feature = "qualification")]
    counts: std::sync::Arc<counted::Counts>,
}

impl Active {
    /// Spawns f as one of the runtime's tasks, counted from now.
    pub(crate) fn spawn<F>(&self, f: F) -> tokio::task::JoinHandle<F::Output>
    where
        F: Future + Send + 'static,
        F::Output: Send + 'static,
    {
        #[cfg(feature = "qualification")]
        {
            tokio::spawn(counted::Tracked::new(self.counts.clone(), f))
        }
        #[cfg(not(feature = "qualification"))]
        {
            tokio::spawn(f)
        }
    }

    /// The tasks ready or running now.
    #[cfg(feature = "qualification")]
    pub(crate) fn count(&self) -> i64 {
        self.counts.count()
    }

    /// Returns once no task is ready or running.
    #[cfg(feature = "qualification")]
    pub(crate) async fn at_rest(&self) {
        self.counts.at_rest().await
    }
}

#[cfg(feature = "qualification")]
mod counted {
    use std::future::Future;
    use std::pin::Pin;
    use std::sync::atomic::{AtomicI64, Ordering};
    use std::sync::{Arc, Mutex};
    use std::task::{Context, Poll, Wake, Waker};
    use tokio::sync::Notify;

    #[derive(Default)]
    pub(crate) struct Counts {
        n: AtomicI64,
        rest: Notify,
    }

    impl Counts {
        fn add(&self, d: i64) {
            if self.n.fetch_add(d, Ordering::SeqCst) + d == 0 {
                self.rest.notify_waiters();
            }
        }

        pub(crate) fn count(&self) -> i64 {
            self.n.load(Ordering::SeqCst)
        }

        pub(crate) async fn at_rest(&self) {
            loop {
                let n = self.rest.notified();
                tokio::pin!(n);
                n.as_mut().enable();
                if self.count() == 0 {
                    return;
                }
                n.await;
            }
        }
    }

    #[derive(Clone, Copy, PartialEq, Eq)]
    enum State {
        /// Waiting: not counted.
        Idle,
        /// Woken (or new), not yet polled: counted.
        Ready,
        /// Being polled: counted.
        Running,
        /// Being polled, and woken meanwhile: counted (it is ready after).
        RunningWoken,
        Done,
    }

    /// A task's state, shared with its wakers.
    struct Task {
        state: Mutex<State>,
        counts: Arc<Counts>,
    }

    impl Task {
        fn woken(&self) {
            let mut s = self.state.lock().unwrap_or_else(|e| e.into_inner());
            match *s {
                State::Idle => {
                    *s = State::Ready;
                    self.counts.add(1);
                }
                State::Running => *s = State::RunningWoken,
                _ => {}
            }
        }
    }

    /// The waker of a counted task: counts it, then wakes it.
    struct Hook {
        task: Arc<Task>,
        inner: Waker,
    }

    impl Wake for Hook {
        fn wake(self: Arc<Self>) {
            self.wake_by_ref();
        }
        fn wake_by_ref(self: &Arc<Self>) {
            self.task.woken();
            self.inner.wake_by_ref();
        }
    }

    /// A future counted while it is ready or running.
    pub(crate) struct Tracked<F> {
        fut: Pin<Box<F>>,
        task: Arc<Task>,
    }

    impl<F> Tracked<F> {
        /// Registered now: ready, and counted.
        pub(crate) fn new(counts: Arc<Counts>, fut: F) -> Tracked<F> {
            counts.add(1);
            Tracked {
                fut: Box::pin(fut),
                task: Arc::new(Task {
                    state: Mutex::new(State::Ready),
                    counts,
                }),
            }
        }
    }

    impl<F: Future> Future for Tracked<F> {
        type Output = F::Output;
        fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<F::Output> {
            {
                let mut s = self.task.state.lock().unwrap_or_else(|e| e.into_inner());
                if *s == State::Idle {
                    self.task.counts.add(1); // polled without a wake
                }
                *s = State::Running;
            }
            let waker = Waker::from(Arc::new(Hook {
                task: self.task.clone(),
                inner: cx.waker().clone(),
            }));
            let out = self.fut.as_mut().poll(&mut Context::from_waker(&waker));
            let mut s = self.task.state.lock().unwrap_or_else(|e| e.into_inner());
            match (&out, *s) {
                (Poll::Pending, State::RunningWoken) => *s = State::Ready,
                (Poll::Pending, _) => {
                    *s = State::Idle;
                    self.task.counts.add(-1);
                }
                (Poll::Ready(_), _) => {
                    *s = State::Done;
                    self.task.counts.add(-1);
                }
            }
            out
        }
    }

    impl<F> Drop for Tracked<F> {
        /// Dropped before it ended (aborted, or never run): its count goes.
        fn drop(&mut self) {
            let mut s = self.task.state.lock().unwrap_or_else(|e| e.into_inner());
            if matches!(*s, State::Ready | State::Running | State::RunningWoken) {
                self.task.counts.add(-1);
            }
            *s = State::Done;
        }
    }
}
