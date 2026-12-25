# kairo for Go

**Durable workflows that run inside your Go process.** No workflow server, no broker: the kairo core runs here natively (no WebAssembly), and SQLite or PostgreSQL holds the state.

Write a workflow as an ordinary Go function. Every call it makes is recorded, so after a crash or a redeploy, running it again with the same id picks up where it stopped. Finished calls return their recorded results, and nothing that acts on the world runs twice.

The tables, call ids and contracts are the TypeScript and Python SDKs' ([`kairo-sdk`](https://www.npmjs.com/package/kairo-sdk)): processes in any of the three languages can share one database and resume each other's workflows.

[GitHub](https://github.com/r-hashi01/kairo) · [pkg.go.dev](https://pkg.go.dev/github.com/r-hashi01/kairo/sdk/go) · [Serverless guide](https://github.com/r-hashi01/kairo/blob/main/docs/serverless.md) · MIT

```sh
go get github.com/r-hashi01/kairo@latest     # Go 1.27+; the standard library only
go get modernc.org/sqlite                     # or any database/sql driver for SQLite or PostgreSQL
```

## Quick start

```go
package main

import (
	"context"
	"database/sql"
	"fmt"
	"log"

	kairo "github.com/r-hashi01/kairo/sdk/go"
	_ "modernc.org/sqlite"
)

type Req struct {
	Order  string `json:"order"`
	Amount int    `json:"amount"`
}

func main() {
	ctx := context.Background()
	db, _ := sql.Open("sqlite", "kairo.db")
	store, _ := kairo.NewSQLStore(db, kairo.SQLite)
	k, err := kairo.Open(ctx, kairo.Options{Store: store})
	if err != nil {
		log.Fatal(err)
	}
	defer k.Close()

	// Safe to run again after a crash.
	kairo.Action(k, "classify", kairo.Unprotected, func(_ *kairo.TaskContext, r Req) (bool, error) {
		return r.Amount > 100, nil
	})
	// Recorded before it runs; never runs twice.
	kairo.Action(k, "refund-payment", kairo.Real, func(_ *kairo.TaskContext, r Req) (string, error) {
		return "refunded " + r.Order, nil // call your payment API here
	})

	kairo.Workflow(k, "refund", func(ctx *kairo.Context, r Req) (string, error) {
		risky, err := kairo.Call[bool](ctx, "classify", r)
		if err != nil {
			return "", err
		}
		if risky {
			if _, err := kairo.WaitFor[string](ctx, "approve"); err != nil { // days, at no cost
				return "", err
			}
		}
		return kairo.Call[string](ctx, "refund-payment", r)
	})

	if err := k.Start(ctx); err != nil {
		log.Fatal(err)
	}
	out, err := kairo.Run[string](ctx, k, "refund", Req{Order: "o-42", Amount: 50}, kairo.WithID("refund-o-42"))
	fmt.Println(out, err)

	// Meanwhile, from your API, a Slack button, another process:
	//   k.Signal(ctx, "refund-o-42", "approve", "alice")
}
```

Run it, kill it at any point, and run it again: the workflow resumes, and `refund-payment` runs exactly once.

## The model

### Actions and their effects

An action is a function your workflows call. You declare what it does to the world, and kairo decides from that how it may be retried.

| Effect | Meaning | If the process dies while it runs |
|---|---|---|
| `kairo.Unprotected` | Safe to repeat: an LLM call, a read, a computation | It runs again |
| `kairo.Real` | Acts on the world: a payment, an email, a write | It stops for review (`blocked`). It is never re-run blindly |

A real step is dispatched only after its intent is committed to the database. Options: `Timeout(d)`, `Destination(name)` (a fixed rate-limit key), `MaxAttempts(n)` and `Backoff(d)` (below), `IdempotentRetry()` (a real action that may run again with the same idempotency key, `TaskContext.IdempotencyKey`), `Limit(n)`, `Rate(perMinute)` and `WeightRate(perMinute)`, and `URL(url, async)` for [actions over HTTP(S)](#actions-over-https).

A handler that returns an error fails its step for good. To say otherwise, wrap the error:

| Returned | Means | The step |
|---|---|---|
| `kairo.Retryable(err)` | It did not take effect: try again | Is retried up to `MaxAttempts` (default 3; 1 for a real action), `Backoff` apart (default 200ms, doubled each time) |
| `kairo.RetryAfter(err, d)` | It definitely did not take effect; the destination asked to wait | Is retried no sooner than both `Backoff` and `d`; other work for that destination waits too |
| `kairo.Unknown(err)` | It may have taken effect | Is never taken for success: a real step stops for review, an unprotected one is retried |

`TaskContext` is a `context.Context`, done when the step is aborted (its timeout, its workflow cancelled, the process closing). `t.Emit(chunk)` sends live output to `k.Subscribe(id)`; it is not recorded. `t.SetWeight(n)` reports the attempt's actual non-negative admission weight.

### Workflows

```go
kairo.Workflow(k, "name", func(ctx *kairo.Context, in In) (Out, error) { ... })
```

| In a workflow | Does |
|---|---|
| `kairo.Call[O](ctx, action, in)` | Runs an action once, however often the workflow runs again |
| `kairo.Call[O](ctx, action, in, kairo.CallDestination(name))` | Selects this call's destination; it is part of the durable call identity |
| `kairo.Parallel(ctx, fns...)` | Runs calls at once; each function gets its branch's `Context` |
| `ctx.Sleep(d)` | Waits in the database, not in memory: the process may stop meanwhile |
| `kairo.WaitFor[P](ctx, signal, kairo.WaitTimeout(d))` | Waits for `k.Signal(ctx, id, signal, payload)` and returns the payload; past the timeout it returns `kairo.ErrTimedOut` |
| `ctx.Now()`, `ctx.Random()` | The time and a random number, the same each time the workflow runs again |
| `kairo.Child[O](ctx, name, in)` | Runs a child workflow |

A workflow must be deterministic between its calls: read the clock and randomness through `ctx.Now()` and `ctx.Random()`, do I/O in actions, and run calls at once only through `Parallel`. Each branch of each `Parallel` numbers its calls apart from the others'; waits are numbered across the workflow, in the order it reaches them, so that a signal finds a wait in a branch (two branches that wait for the same signal at once receive them in the order they reach their waits). A panic fails the workflow; it does not crash the process.

If a replay leaves its record — it is about to make a call with an effect (an action that is not unprotected, or a child workflow) while a recorded call with an effect it would have reached first was never reached — nothing is made: the call fails with `ErrDiverged` (a `*DivergedError`), the drive records no outcome even if the workflow catches it, the run is logged and observed as `run.stuck`, and it is replayed again a lease period later. Deploy code that replays as the workflow first ran, start new runs on a new version, or cancel it (ADR 0084). Each branch of `Parallel` is judged by its own record.

A run keeps the request it started with (ADR 0099). Submitting its id again (`Run`, `Submit`, with `WithID` or `Parent`) joins it only if the workflow and the input are the same, compared as JSON without losing numbers (`9007199254740992` and `9007199254740993` differ; `1` and `1.0`, or keys in another order, do not; the version is not compared). Otherwise it returns `ErrRequestMismatch` (a `*RequestMismatchError`, with what differs), or `ErrRequestUnverifiable` (a `*RequestUnverifiableError`) when the run's stored request cannot be read, and the run is left as it was. Whoever drives a run drives it with its own workflow, version and input, not with the input of a submission that joined it. A replay that reaches a call or child workflow made for another request (an input read from outside the record can give two inputs one call id) stops the drive as a divergence does: neither the call goes on nor its result is used. An input that has no exact JSON form (a key twice, a lone surrogate) is not submitted or called. Runs written by an SDK before this are checked by the input they keep. `Run` returns the result of the run it made or joined: if that run finished and was removed and another run of the id took its place before the result was taken, it returns `ErrResultLost`, not the other run's result. `Replay` checks the records it reaches the same way, and stops at one made for another request (`ReplayCall.Status` "mismatch" or "unverifiable").

A result lost is a `*ResultLostError` (`ErrResultLost`): `Workflow` is the workflow's run id, `Call` the run id of its call (an action's call, a wait or a child workflow) whose result is lost, or empty when the result lost is the workflow's own, and `Reason` why (`ReasonRunReplaced`: its run is gone, another run of its id in its place; `ReasonNotKept`: its result is no longer kept). A call's result lost does not fail the workflow, and the call is not made again automatically, as its effect would then be twice: the drive stops as a divergence does, and the workflow is driven again a lease period later, once a period, each time stopping at the same call and observed as `run.stuck` with that error. To go on: find what the call did (its effect may have taken place), `Cancel` the workflow to end it, and, if the work is still to be done, start it again under a new id. The workflow's own result lost (`Run` gives it, `Call` empty) changes nothing: the run of the id now is another's; read it with `Get` if needed.

A run keeps the call-id rule it started with (ADR 0101). A new run's start record keeps `"call_id_rule":1`, whichever way it is made (`Run`, `Submit`, a child, one attached with `Parent`, on kairod too): a call's id is of its input's JSON text, made once. A run without the key (started before it was kept, by any SDK) goes on by this SDK's rule before it, the JSON rule, the same as version 1; how its start record is written is not looked at. A run of another version (one a later SDK writes) is not driven here: `Run` and `Submit`, which drive the run they start or join, refuse to join it while it is unfinished, at once in either mode, with `ErrCallIDRule` (a `*CallIDRuleError`, `Kind` `call_id_rule_unknown`), writing nothing; `Await` and `Get` only read it, and `Await` waits for it to finish (driven by an SDK that knows its version); a parent's replay that reaches such a child stops as a divergence does, a drive a sweep or a settled call begins does not claim it and observes it as `run.stuck`, and `Replay` stops at its start (`ReplayCall.Status` `call_id_rule_unknown`). Nothing of it is written, and it is not failed; its result can still be read (`Get`, `Await`, and `Run` once it has finished). A run without a version that the TypeScript SDK started may give a call another id here when the call's input is not plain JSON (a `Date`, a value with `toJSON`): drive such runs with the SDK that started them until they end.

To change a workflow's function while runs of it are under way, give it a version. A run keeps the version it started with to its end, and a process drives only the runs whose version it has. New runs start with the current version; keep the old one, `Draining`, until no run of it is left (`RunInfo.Version`, `k.List`).

```go
kairo.Workflow(k, "refund", refundV1, kairo.WorkflowVersion("1"), kairo.Draining()) // finishes the runs that started with it
kairo.Workflow(k, "refund", refundV2, kairo.WorkflowVersion("2"))                   // new runs; one current version per name
```

A change to an action's settings (timeout, retries, backoff) applies to its calls already under way. One exception: while a real call's attempt is out, the call does not go on under settings that are no longer real (it could run twice). The tick reports it as `run.stuck` (`kairo.ErrEffectWeakened`); restore the action, or settle the call with `k.Resolve`, `k.ResolveFailed` or `k.Cancel`.

A call that fails or is cancelled returns a `*kairo.CallError` (`RunID`, `Action`, `Status`: `failed` or `cancelled`, `Message`); `errors.Is(err, kairo.ErrCancelled)` holds for a cancelled one. A workflow that fails returns a `*kairo.WorkflowError` (`ID`, `Message`; `Err` is the error it failed with, when it failed in this process). A function that returns an error for which `errors.Is(err, kairo.ErrCancelled)` holds (a cancelled call, wait or child workflow it did not handle) does not fail the workflow: the workflow is cancelled, with its unfinished calls and child workflows, whichever process the cancellation came from, and `Run` returns `ErrCancelled`. Handle it to end otherwise (ADR 0089). If completion and cancellation race, `Run` and `Child` return whichever durable outcome was recorded first, both live and after a restart.

A Store operation that fails while a workflow is being driven does not permanently fail that workflow. The current drive gives up without recording an outcome and the embedded runtime replays it after the drive lease expires; completed calls are read from their records. Return `kairo.RetryWorkflow(err)` to request the same behavior for another transient application error. This is separate from `kairo.Retryable`, which retries one action attempt. In suspend mode it returns `kairo.ErrSuspended`; with kairod it returns `kairo.ErrStopped`, and the same run ID resumes it.

With either backend, calls and child workflows belong to their parent's tree. A workflow started outside another workflow can join its unfinished tree with `kairo.Parent(parentID)`; parent validation and creation are atomic. An expired drive lease or a kairod restart alone does not replay such an externally attached workflow: submit the same id again to reach it. After a restart, an ordinary child is recovered only when its parent's replay reaches that same call. Before a parent records success or failure, or `Cancel` returns, every unfinished descendant is durably cancelled. The embedded runtime removes a finished tree together; kairod retains each finished child for its idempotency period.

### Running

| | |
|---|---|
| `kairo.Run[O](ctx, k, name, in, kairo.WithID(id), kairo.WithMeta(m), kairo.Parent(parentID))` | Starts workflow `id`, or resumes it, and returns its result. The id is an idempotency key. `Parent` atomically joins an unfinished workflow's tree (`kairo.ErrParentUnavailable`). In a resident process the workflow is driven in the background: a `ctx` that ends returns `kairo.ErrStopped`, and the workflow goes on |
| `k.Submit(ctx, name, in, ...)` | Starts workflow `id` and returns its id once the start is durable, without waiting. It also accepts `kairo.Parent(parentID)` |
| `kairo.Await[O](ctx, k, id)` | The result of workflow `id`, from any process, once it has finished |
| `k.Signal(ctx, id, name, payload)` | Delivers a signal to the first wait for it; a wait the workflow has not reached yet receives it when it does |
| `k.SendSignal(ctx, id, name, payload, kairo.OnlyIfWaiting(), kairo.SignalID(key))` | Atomically delivers a signal and returns its wait run id, zero-based occurrence and whether it was early, with either the embedded runtime or kairod. Without `OnlyIfWaiting`, it may make the next wait early; with it, no current wait returns `kairo.ErrNotWaiting`. Reuse `SignalID` when retrying an ambiguous kairod response from another process. |
| `k.Cancel(ctx, id)` | Cancels the workflow, the workflows it made and the calls they wait for, and waits for the durable outcome. Repeated cancellation succeeds; a workflow already completed or failed returns `kairo.ErrRunSettled` |
| `k.Resolve(ctx, callID, output)`, `k.ResolveFailed(ctx, callID, msg)` | Settles a call stopped for review (a real step whose outcome is unknown), over kairod or embedded. Settling one stuck because its effect was weakened is embedded only |
| `k.List(ctx, kairo.Filter{Workflow, Status, Since, Until, After, Limit})` | Workflows (not child workflows or calls), oldest first, with `Meta`, `Created`, `Updated` |
| `k.Get(ctx, id)`, `k.Children(ctx, id)` | A run, and the runs it made |
| `k.Replay(ctx, id)` | Evaluates an embedded code workflow from its saved call records without running or changing anything |
| `k.Progress(ctx, id)` | The workflow's tree (its calls, waits and child workflows, the root first, then in creation order), each run with its recorded events: started, dispatched, succeeded, failed, waiting, timer, signal, recovered, resolved, cancelled |

`Replay` is a record-only diagnostic. It evaluates the function registered for the run's saved workflow version, and returns the durable root (`Run`), only the calls the function reached (`Calls`), and the local `Outcome`, `Output` or `Err`. A missing, unfinished, blocked or trimmed call produces `ReplayBoundary` and `Boundary`; even if the workflow catches that call's error, the replay remains at the boundary. Actions and child workflow functions do not run, waits do not advance, and no run, lease, timer or signal is changed. A child is one recorded call; replay its RunID explicitly to inspect its internals. The durable root remains authoritative if its result differs from the local evaluation. This API is available with `Open` while the embedded store still retains the tree, not with `Connect`/kairod.

`Progress` reads the tree and its recorded events in one read-only transaction and changes nothing (ADR 0088). It returns only what was recorded: the attempt of each outcome, a failure's message, type (`process_lost`: the process running the attempt stopped), whether it was retryable or unknown, a signal's name, a wait's deadline. An attempt's start is recorded only for real steps (`dispatched`), and each event's `At` is the clock of the process that applied it. It needs the embedded runtime (`kairo.ErrNeedsEmbedded`) on a store that implements `kairo.TreeStore` (`MemStore` and `SQLStore` do; otherwise `kairo.ErrProgressUnsupported`); a run that is not there, or was removed with its finished tree, is `kairo.ErrUnknownRun`. To see runs in the browser, the TypeScript SDK's `kairo-view` opens the same database.

To stop a resident process without leaving a real step to review, `k.Drain(ctx)` before `k.Close()`: no new step starts here (workflows stop at their next call, including while a child run's durable start is still unconfirmed, to go on where they are driven next), and the steps already running finish and have their outcomes recorded. With kairod, its worker first retires its credit and waits until kairod accepts every in-flight result. An older kairod that did not negotiate this capability makes `Drain` return an error matching `protocol.ErrDrainUnsupported`; use `Close` or another shutdown policy. Cancelling a `Run` context also stops an unconfirmed start without recording workflow success or failure. When kairod answers `429`, the SDK honors `Retry-After` and retries that definitely-not-started run with the same RunID; unconfirmed-start and overload retries use stable bounded jitter. `Close` alone is a process that stops.

A process that drives a workflow holds a lease on it. If the process stops, another process that has the workflow takes it up once the lease expires (`Options.Lease`, 30s by default); while the lease lives, a `Run` elsewhere waits instead of running the workflow twice. `Close` hands its leases over at once. Where the store can tell that a process is gone (a SQLite file: an OS lock of each process's beside it; PostgreSQL: a session advisory lock), a resident process takes a gone process's work up within `Options.OwnerCheck` (a sixth of the lease by default) instead of waiting for its lease; a process that loses its own mark stops (ADR 0086).

Limits are process-local by default: `Options.Concurrency` (steps at once), and `Limit`, `Rate` and `WeightRate` on an action. `Options.DestinationLimits` may resolve current limits when each runtime destination is admitted; positive action and resolved limits use the stricter value. Actual weight can put the bucket into debt and delay later work.

With an embedded SQLite or PostgreSQL store, add `SharedLimits()` to an action, or return `DestinationLimits{Shared: true}`, to share request rate, actual-weight debt and `RetryAfter` pauses across processes using that store. `Limit` and `Options.Concurrency` stay process-local. A shared limit fails closed if the Store lacks this capability; it is not supported by `Connect` or asynchronous URL actions.

### Logging and observing

What goes wrong in the runtime's background work (lease renewals, sweeps, timers, callbacks) goes to `Options.Logger` (`*slog.Logger`, `slog.Default()` by default).

`Options.Observe` is given a `kairo.Observation` as each thing happens, to count, time and trace runs (metrics, OpenTelemetry) without kairo depending on either. It is called inside the runtime, so it must not block; one that panics is logged and the runtime goes on.

`Options.Metrics` receives bounded-cardinality `kairo.Metric` batches for start confirmation and Drain. It is disabled by default; enabled measurements cross a bounded non-blocking buffer, and `MetricStats` reports drops and failed batches. Names, units and finite labels are defined by ADR 0076; metrics never include a RunID or payload.

| `Kind` | When | With |
|---|---|---|
| `kairo.ObsRunStarted` | This process made a new run | `RunID`, `Plan`, `Parent`, `Workflow` |
| `kairo.ObsRunSettled` | A run completed, failed, was cancelled, or stopped for review | `Status`, `Error` |
| `kairo.ObsStepStarted` | A step's handler is about to run | `Action`, `StepID`, `Attempt` |
| `kairo.ObsStepFinished` | It returned; also when an outcome comes on the callback (no `Duration`) | `Status` (`StepOK`, `StepRetryable`, `StepFailed`, `StepUnknown`, `StepWaiting`, `StepPending`), `Error`, `Duration` |
| `kairo.ObsRunStuck` | A tick could not take a run on (it is put off a lease period; the other runs go on), or a workflow's drive stopped without an outcome. On kairod, a workflow not known to have started within the retention (`ErrResumeExpired`: it started earlier, ADR 0105, or under kairod v0.6.1 or older its start time was not kept, ADR 0106; the error says which) is reported only when kairod refuses something: a `Run` that names its id, or a call it makes while driven. To end it, cancel it. Not when the time passes, nor when a signal reaches it (issue #269) | `Error` |

### Testing

`kairotest.New(t)` gives your tests a kairo in memory, in suspend mode, on a clock the test moves (from 2026-01-01T00:00:00Z, or `kairotest.At`). Nothing waits in real time: a workflow that sleeps or waits returns `kairo.ErrSuspended`, and `env.Advance(d)` fires what comes due, in order, each at its own time.

```go
env := kairotest.New(t)
kairo.Action(env.K, "charge", kairo.Real, stubCharge)
kairo.Workflow(env.K, "refund", refund) // sleeps a day, then waits an hour for "approve"
env.Start()
_, err := kairo.Run[string](ctx, env.K, "refund", order, kairo.WithID("r-1")) // kairo.ErrSuspended
env.Advance(24 * time.Hour)
env.Signal("r-1", "approve", "alice")
out, err := kairo.Await[string](ctx, env.K, "r-1")
env.Calls("r-1") // call kairo.sleep, wait approve, call charge: Kind, Name, Input, Output, Status
```

Other options go in `kairotest.With(func(o *kairo.Options) { ... })`. The environment closes when the test ends.

## Storage

```go
kairo.NewSQLStore(db, kairo.SQLite)               // any SQLite driver (modernc.org/sqlite, ...)
kairo.NewSQLStore(db, kairo.Postgres)             // any PostgreSQL driver (github.com/jackc/pgx/v5/stdlib, ...)
kairo.NewMemStore()                               // runs that need not outlive the process; tests
```

The `*sql.DB` is yours: kairo does not close it. For PostgreSQL, `pgnotify.Wrap(store, dsn)` (`github.com/r-hashi01/kairo/sdk/go/pgnotify`, a module of its own) wakes a wait in one process when a run settles in another (`LISTEN`/`NOTIFY`). For a file-backed SQLite store on the same host, `sqlitenotify.Wrap(store, "kairo.db")` (`github.com/r-hashi01/kairo/sdk/go/sqlitenotify`) provides the same wake-up through local sockets. Every process writing that database should use the wrapper for immediate wake-ups; the lease-period recheck remains the fallback. Finished runs are removed, together with everything they started, once they have been kept long enough: `Options.KeepFinished`, or `KAIRO_KEEP_FINISHED` (`24h` by default, `7d`, `forever`). A workflow that is still waiting keeps its history for as long as it waits.

## Serverless

With `Mode: kairo.Suspend`, an invocation advances the workflow as far as it can and returns: `Run` returns `kairo.ErrSuspended` at a timer or a signal. A scheduler brings it back.

```go
k, _ := kairo.Open(ctx, kairo.Options{
	Store: store,
	Mode:  kairo.Suspend,
	HTTP:  kairo.HTTPOptions{TickSecret: os.Getenv("CRON_SECRET")}, // "Authorization: Bearer ..." on /tick
	Wake:  func(at time.Time) error { return scheduleTick(at) },      // a one-off call of /tick then
})
defineWorkflows(k)
k.Start(ctx)
http.Handle("/kairo/", k.Handler()) // /kairo/action, /kairo/callback, /kairo/tick
```

- **`/tick`:** Cron or one-off schedulers call it. It takes up due timers and steps whose process died, and answers `{ "next": <unix ms> }`. `k.Tick(ctx)` does the same in code.
- **`Wake(at)`:** Called before a call returns, with the earliest time something is due. Schedule exactly one wake-up then, instead of polling.
- **`kairo.TickHandler(open)`:** The entry point for schedulers that call a function directly (e.g. AWS Lambda from EventBridge Scheduler).

## Actions over HTTP(S)

An action can live elsewhere: on a GPU box, in another service, behind a URL.

```go
k, _ := kairo.Open(ctx, kairo.Options{Store: store, HTTP: kairo.HTTPOptions{
	Secret:      os.Getenv("KAIRO_ACTION_SECRET"),
	CallbackURL: "https://app.example.com/kairo/callback",
}})
kairo.Action(k, "render", kairo.Unprotected, renderHere, kairo.URL("https://gpu.example.com/kairo/action", true))
```

- Calls are signed (`Kairo-Signature`, HMAC-SHA256 with a timestamp) and carry an `Idempotency-Key`.
- A `200` answer is the result. A `202` means the result comes later, as a signed callback.
- Action and callback request and response bodies default to 16 MiB. Set `HTTP.MaxBodyBytes` per deployment from 1 byte through 512 MiB. Oversized requests are rejected with `413`; oversized or truncated responses are never parsed as success.
- `4xx` fails the step. `5xx`, a timeout or a broken connection make the outcome unknown.
- HTTPS is required, except to `localhost` or with `AllowInsecure`. Trust your own CA with `CA`.

The serving side is the same `k.Handler()`, with the action's real handler. A handler's `kairo.Retryable` is sent as a retryable failure; its `kairo.Unknown` is answered with `502`, which the caller takes as unknown.

## With kairod

If you can run a resident process, [kairod](https://github.com/r-hashi01/kairo#kairod-when-you-can-keep-a-process-running) gives the same model microsecond hand-offs, RPM/TPM limits across processes, and workers in any language:

```go
k, err := kairo.Connect(ctx, "http://127.0.0.1:8420", "/var/lib/kairo/worker.sock", kairo.Options{})
```

The workflow code is the same: the runs live in kairod (over its HTTP API), and this process runs its actions' steps (over kairod's worker socket) and drives its workflows under fenced leases. `List`, `Children`, review resolution, suspend mode and `Tick` work through kairod. In suspend mode a child call is allowed to become terminal or quiescent before the invocation returns, and `Wake` receives its earliest timer or lease deadline. Signals sent before their wait still need the embedded runtime (`kairo.ErrNeedsEmbedded`).

For URL-backed actions, set `HTTP.Secret` as usual. Do not set `HTTP.CallbackURL` with kairod: a configured kairod negotiates async callback support with the SDK worker and supplies a short-lived, attempt-scoped callback URL on each eligible task. `HTTP.CallbackURL` remains required with the embedded runtime.

## License

MIT
