//! The Rust SDK of kairo (ADR 0098): workflows written as code, run by the
//! runtime embedded in this process with a store, with the same domain
//! contract, rows, call ids and core (kairo.wasm) as the Go, TypeScript and
//! Python SDKs.

pub mod canonical;
pub mod core;
pub mod digest;

mod callrule;
mod context;
mod corethread;
mod divergence;
mod error;
mod identity;
mod json;
mod kairo;
mod memstore;
mod random;
mod replay;
mod runtime;
mod store;
mod sync;
#[doc(hidden)]
pub mod testing;

pub use context::{branch, Branch, Context};
pub use error::{
    retryable, unknown, CallError, CallIdRuleError, DivergedError, Error, RequestMismatchError,
    RequestUnverifiableError, ResultLostError, StepError, WorkflowError,
};
pub use kairo::{
    ActionOptions, Effect, Kairo, LoggerFn, Mode, NowFn, Options, RunOptions, SignalOptions,
    SignalReceipt, TaskContext, WakeFn, Wasm, WorkflowOptions, FOREVER,
};
pub use memstore::{MemRun, MemStore};
pub use random::RandomFn;
pub use replay::{ReplayCall, ReplayOutcome, ReplayResult};
pub use runtime::RunInfo;
pub use store::{
    check_parent, check_parent_generation, BoxFuture, Changes, LeaseRow, RunFn, RunRow, Store,
    TimerRow,
};
pub use sync::CancelToken;
