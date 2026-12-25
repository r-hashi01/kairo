# kairo-sdk for Python

**Durable workflows that run inside your Python process.** No workflow server, no broker: the kairo core runs here as WebAssembly, and SQLite or PostgreSQL holds the state.

Write a workflow as an ordinary `async` function. Every call it makes is recorded, so after a crash or a redeploy, running it again with the same id picks up where it stopped. Finished calls return their recorded results, and nothing that acts on the world runs twice.

[GitHub](https://github.com/r-hashi01/kairo) · [Serverless guide](https://github.com/r-hashi01/kairo/blob/main/docs/serverless.md) · [TypeScript SDK](https://www.npmjs.com/package/kairo-sdk) · MIT

```sh
pip install "kairo-sdk[embedded]"     # Python 3.12+; the extra adds wasmtime
```

The embedded runtime compiles its WASM core once per process and keeps the machine code in `KAIRO_WASM_CACHE` (default `$XDG_CACHE_HOME/kairo-sdk`, else `~/.cache/kairo-sdk`; `off` to disable). A new process reads that instead of compiling again. For a serverless function, point `KAIRO_WASM_CACHE` at a directory shipped with the code, and fill it in the build with the production wasmtime, OS and CPU (`python -c "from kairo_sdk.core import Core; Core()"`). A directory others can write to is never used.

## Quick start

```python
import asyncio
from kairo_sdk import EmbeddedBackend, Kairo, SQLiteStore

async def main():
    k = Kairo(backend=await EmbeddedBackend.open(SQLiteStore("kairo.db")))

    @k.action("classify", effect="unprotected")     # safe to run again after a crash
    def classify(req, ctx):
        return {"risky": req["amount"] > 100}

    @k.action("refund-payment")                     # effect="real" (the default): never runs twice
    def refund_payment(req, ctx):
        return {"refunded": req["order"]}

    @k.workflow("refund")
    async def refund(ctx, req):
        verdict = await ctx.call("classify", req)
        if verdict["risky"]:
            await ctx.wait_for("approve")            # wait days for a human, at no cost
        await ctx.sleep(60)                          # a durable timer (seconds)
        return await ctx.call("refund-payment", req)

    await k.start()
    print(await k.run("refund", {"order": "o-42", "amount": 50}, id="refund-o-42"))
    await k.close()

asyncio.run(main())
```

Action handlers may be plain functions (they run on a thread) or `async` functions. Each takes the input and a context.

## The model

### Actions and their effects

| `effect` | Meaning | If the process dies while it runs |
|---|---|---|
| `"unprotected"` | Safe to repeat: an LLM call, a read, a computation | It runs again |
| `"real"` (the default) | Acts on the world: a payment, an email, a write | It stops for review (`blocked`). It is never re-run blindly |

A real step is dispatched only after its intent is committed to the database. Options: `timeout` (`"30s"`, `"5m"`), `destination` (a fixed rate-limit key), `max_attempts` and `backoff` (below), `limit`, `rate` and `weight_rate`, and `url` for [actions over HTTP(S)](#actions-over-https).

A handler that raises fails its step for good. To say otherwise, raise one of these:

| Raised | Means | The step |
|---|---|---|
| `RetryableError` | It did not take effect: try again | Is retried up to `max_attempts` (default 3; 1 for a real action), `backoff` apart (default `"200ms"`, doubled each time) |
| `RetryAfterError(message, seconds)` | It definitely did not take effect; the destination asked to wait | Is retried no sooner than both `backoff` and the requested wait; other work for that destination waits too |
| `UnknownOutcomeError` | It may have taken effect | Is never taken for success: a real step stops for review, an unprotected one is retried |

### Workflows

| In a workflow | Does |
|---|---|
| `await ctx.call(action, input)` | Runs an action once, however often the workflow runs again |
| `await ctx.call(action, input, destination=name)` | Selects this call's destination; it is part of the durable call identity |
| `await asyncio.gather(ctx.call(...), ...)` | Runs calls at once |
| `await ctx.sleep(seconds)` | Waits in the database, not in memory: the process may stop meanwhile |
| `await ctx.wait_for(signal, timeout=None)` | Waits for `k.signal(id, signal, payload)` and returns the payload; past `timeout` (seconds) it raises `TimedOutError` |
| `await ctx.now()`, `await ctx.random()` | The time and a random number, the same each time the workflow runs again |
| `await ctx.workflow(name, input)` | Runs a child workflow |

A workflow must be deterministic between its calls: read the clock and randomness through `ctx.now()` and `ctx.random()`, and do I/O in actions.

If a replay leaves its record — it is about to make a call with an effect (an action that is not unprotected, or a child workflow) while a recorded call with an effect it would have reached first was never reached — nothing is made: the call fails with `DivergedError`, the drive records no outcome even if the workflow catches it, the run is logged and observed as `run.stuck`, and it is replayed again a lease period later. Deploy code that replays as the workflow first ran, start new runs on a new version, or cancel it (ADR 0084). Calls made at once (`asyncio.gather`) are judged once the function can go no further without the new call: until then it waits.

With the embedded runtime, a run keeps the request it started with (ADR 0099). Submitting its id again (`run`, `submit`, with `id=` or `parent=`) joins it only if the workflow and the input are the same, compared as JSON without losing numbers (`9007199254740992` and `9007199254740993` differ; `1` and `1.0`, or keys in another order, do not; the version is not compared). Otherwise it raises `RequestMismatchError` (with `differs`), or `RequestUnverifiableError` when the run's stored request cannot be read, and the run is left as it was. Whoever drives a run drives it with its own workflow, version and input, not with the input of a submission that joined it. An input is made JSON once (`json.dumps`); one with no exact JSON form (NaN, the infinities) is not submitted or called (`InputError`). A replay that reaches a call or child workflow made for another request stops the drive as a divergence does; in suspend mode `run` then raises an error that is both a `Suspended` and the refusal. Runs written by an SDK before this are checked by the input they keep. `run` returns the result of the run it made or joined: if that run finished and was removed and another run of the id took its place first, it raises `ResultLostError`, not the other run's result. `replay` checks the records it reaches the same way (`ReplayCall.status` "mismatch" or "unverifiable").

A run also keeps the version of the rule its call ids are made by (ADR 0101). A run started now, by any route (embedded or over kairod, a run, a child, one attached with `parent=`), keeps version 1 in its start record (`"call_id_rule": 1`): a call's id is made from its input made JSON once, the same in every SDK. A run started by an SDK before this has no version, and goes on with this SDK's rule before it, which is that same rule: the Python SDK drives it as it drives version 1. A run of a version this SDK does not know (a later SDK's) is not driven, and nothing of it is made; it is not failed. `run` and `submit` of its id, which would drive it, raise `CallIdRuleError` of kind `call_id_rule_unknown` at once, in either mode, while it has not finished; once it has, `run` returns its result. What only reads waits or reads as before: `result` (in wait mode it waits for the outcome a process that knows the version records), `children`, `progress`. A drive that comes to such a run otherwise (a takeover of its expired drive, a child workflow its parent's replay reaches, judged by the child's own start record) stops as a divergence does, reported as `run.stuck` with the `CallIdRuleError` (in suspend mode the parent's `run` raises an error that is both a `Suspended` and the `CallIdRuleError`); a finished child's result is taken as it is. `replay` of such a run stops before evaluating it (`outcome == "boundary"`, `boundary.status` the error's kind). If you run SDKs of more than one language on one store, let a run without a version be driven only by the language that started it until such runs are gone, or keep values with a JSON form of their own (a `toJSON`, say) out of call inputs: the TypeScript SDK's rule before this differed for them.

`ResultLostError` tells whose result is lost. `of_call` is false for a workflow's own (what `run` or `result` waits for; `run_id` is the workflow's). It is true for one of its calls (an action call, a wait or a child workflow its replay reached: `run_id` is the call's, `workflow` the workflow's; `run_id` is empty when a kairod workflow started longer ago than its records are kept, and which call is not known). A call whose result is lost is not made again, since it may have taken effect, and its workflow is not failed: the drive stops as a divergence does, even if the workflow catches the error, and the run is reported as `run.stuck` with a message that has the workflow's id, the call's id, why, and that the call is not made again. It is tried again a lease period later, and stops the same way; nothing makes the call again on its own. To recover, check in the system the call acted on whether it took effect, then `await k.cancel(id)` the workflow and, if its work is still to be done, start it again with a new id (`k.resolve` does not apply: the call has finished). The embedded runtime keeps a workflow's calls while it runs (ADR 0054), so this happens over kairod.

`ResumeExpiredError` (kairod only) tells that `workflow` is not known to have started within kairod's retention (`-idempotency-ttl`, 24 hours by default). Either it started earlier (ADR 0105), or kairod's records hold no start time for it (ADR 0106). The second case is a child workflow, or a run submitted over HTTP with neither a parent nor a workflow name, that started under kairod v0.6.1 or older. The message ends with kairod's reason, which says which case it is; what to do is the same. The records of its finished calls may be gone, so kairod refuses to resume it or to make a new call for it: nothing acts twice. kairod judges this by its own setting and clock; the SDK's `idempotency_ttl` argument is deprecated and has no effect. The workflow is not failed: it stays `running` until you cancel it, and the refusal is reported as `run.stuck`. Passing the retention is not reported by itself: `run.stuck` comes only when kairod refuses something, that is, a `run` that names the workflow's id, or a call or child workflow it makes while it is driven. The ticks' own claims name no id, and kairod leaves such a workflow out of them silently: one that waits, or that a signal reaches, past its retention looks like any `running` one until something runs it by its id (issue #269). Do not rely on `run.stuck` alone to find them; look at the start times of the `running` workflows (kairod gives no `created_at` for one whose start time is not recorded). In suspend mode `run` raises an exception that is both a `Suspended` and a `ResumeExpiredError`; in wait mode, a `StoppedError` whose `__cause__` is one. It is a subclass of `ResultLostError`, so code that catches that still does; `run_id` is empty, as which call's record is gone, if any, is not known. Give kairod a retention longer than your longest workflow, and finish the running workflows before you change it.

To change a workflow's function while runs of it are under way, give it a version. A run keeps the version it started with to its end, and a process drives only the runs whose version it has. New runs start with the current version; keep the old one, `draining=True`, until no run of it is left (`"version"` in `get` and `list`).

```python
@k.workflow("refund", version="1", draining=True)  # finishes the runs that started with it
async def refund_v1(ctx, req): ...

@k.workflow("refund", version="2")  # new runs; one current version per name
async def refund_v2(ctx, req): ...
```

A change to an action's settings (timeout, retries, backoff) applies to its calls already under way. One exception: while a real call's attempt is out, the call does not go on under settings that are no longer real (it could run twice). The tick reports it as `RUN_STUCK`; restore the action, or settle the call with `k.resolve`, `k.resolve_failed` or `k.cancel`.

A call that fails or is cancelled raises `CallError` (`run_id`, `action`, `status`: `"failed"` or `"cancelled"`, `message`); a cancelled one is a `Cancelled` too. A workflow whose function raises fails: `run` and `result` raise `WorkflowError` (`id`, `message`; its `__cause__` is what the function raised, when it failed in this process). Both are `RuntimeError`s. A function that ends with a cancellation it does not catch (what it raises is a `Cancelled`, or has one in its `__cause__` chain) does not fail the workflow: the workflow is cancelled, with its unfinished calls and child workflows, whichever process the cancellation came from, and `run` raises `Cancelled`. Catch it to end otherwise (ADR 0089). If completion and cancellation race, `run` and child workflows return whichever durable outcome was recorded first, both live and after a restart.

A Store operation that fails while a workflow is being driven does not permanently fail that workflow. The current drive gives up without recording an outcome and the embedded runtime replays it after the drive lease expires; completed calls are read from their records. Raise `WorkflowRetryError` to request the same behavior for another transient application error. This is separate from `RetryableError`, which retries one action attempt. Suspend mode raises `Suspended`; with kairod it raises `StoppedError`, and the same run ID resumes it.

With either backend, calls and child workflows belong to their parent's tree. A workflow started outside another workflow can join its unfinished tree with `parent=parent_id`; parent validation and creation are atomic. An expired drive lease or a kairod restart alone does not replay such an externally attached workflow: submit the same id again to reach it. After a restart, an ordinary child is recovered only when its parent's replay reaches that same call. Before a parent records success or failure, or `cancel` returns, every unfinished descendant is durably cancelled. The embedded runtime removes a finished tree together; kairod retains each finished child for its idempotency period.

### Running

| | |
|---|---|
| `await k.run(name, input, id=..., meta=None, parent=None)` | Starts workflow `id`, or resumes it, and returns its result. The id is an idempotency key. `parent` atomically joins an unfinished workflow's tree (`ParentUnavailableError`). A caller that stops waiting (its task cancelled, or timed out) gets `StoppedError`; the workflow goes on |
| `await k.submit(name, input, id=..., meta=None, parent=None)` | Starts workflow `id` and returns its id once the start is durable, without waiting |
| `await k.result(id)` | The result of workflow `id`, from any process, once it has finished |
| `await k.signal(id, name, payload)` | Delivers a signal to the first wait for it; a wait the workflow has not reached yet receives it when it does |
| `await k.send_signal(id, name, payload, only_if_waiting=False, signal_id=key)` | Atomically delivers a signal and returns its wait `run_id`, zero-based `index` and whether it was `early`, with either the embedded runtime or kairod. By default it may make the next wait early; `only_if_waiting=True` raises `NotWaitingError` when no current wait exists. Reuse `signal_id` when retrying an ambiguous kairod response from another process. |
| `await k.cancel(id)` | Cancels the workflow and the calls it waits for, and waits for the durable outcome. Repeated cancellation succeeds; a workflow already completed or failed raises `RunSettledError` |
| `await k.resolve(call_id, output)`, `await k.resolve_failed(call_id, message)` | Settles a call stopped for review (a real step whose outcome is unknown), over kairod or embedded: it took effect with `output`, or it failed. Settling one stuck because its effect was weakened is embedded only |
| `await k.children(id)` | The runs made directly by `id`, over kairod or embedded |
| `await k.list(workflow=, status=, since=, until=, after=, limit=)` | Workflows (not child workflows or calls), oldest first, with `meta`, `created_at` and `updated_at` |
| `await k.replay(id)` | Evaluates an embedded code workflow from its saved call records without running or changing anything |
| `await k.progress(id)` | The workflow's tree (its calls, waits and child workflows; the root first, then in creation order), each run with its recorded events: `started`, `dispatched`, `succeeded`, `failed`, `waiting`, `timer`, `signal`, `recovered`, `resolved`, `cancelled` |

`progress` reads the tree and its recorded events in one read-only transaction and changes nothing (ADR 0088). It returns a `RunProgress` whose `runs` are run dicts (as `children` gives them) with `kind`, `name` and `events` (`RunEvent`): only what was recorded, the attempt of each outcome, a failure's message, type (`process_lost`: the process running the attempt stopped), whether it was retryable or unknown, a signal's name, a wait's deadline. An attempt's start is recorded only for real steps (`dispatched`), and each event's `at` is the clock of the process that applied it. It needs the embedded runtime, on a store with `tree` (the SQLite and PostgreSQL stores; otherwise `NotImplementedError`); a run that is not there, or was removed with its finished tree, raises a 404 `KairoError`. To see runs in the browser, the TypeScript SDK's `kairo-view` opens the same database.

`replay` is a record-only diagnostic. It evaluates the function registered for the run's saved workflow version, and returns the durable `run`, only the `calls` the function reached, and the local `outcome`, `output` or `error`. A missing, unfinished, blocked or trimmed call produces `outcome == "boundary"` and `boundary`; even if the workflow catches that call's error, the replay remains at the boundary. Actions and child workflow functions do not run, waits do not advance, and no run, lease, timer or signal is changed. A child is one recorded call; replay its `run_id` explicitly to inspect its internals. The durable root remains authoritative if its result differs from the local evaluation. This API is available while an embedded store still retains the tree, not with kairod.

To stop a resident process without leaving a real step to review, `await k.drain()` before `await k.close()`: no new step starts here (workflows stop at their next call, including while a child run's durable start is still unconfirmed, to go on where they are driven next), and the steps already running finish and have their outcomes recorded. With kairod, its worker first retires its credit and waits until kairod accepts every in-flight result. An older kairod that did not negotiate this capability raises `DrainUnsupportedError`; use `close` or another shutdown policy. When kairod answers `429`, the SDK honors `Retry-After` and retries that definitely-not-started run with the same RunID; unconfirmed-start and overload retries use stable bounded jitter. To bound the wait, `async with asyncio.timeout(...)`: the steps go on, and `close` then stops them. `close` alone is a process that stops. A cancelled synchronous HTTP call can leave its helper thread until the request ends; `Kairo(request_timeout=...)` bounds that time (90 seconds by default).

A process that drives a workflow holds a lease on it. If the process stops, another process that has the workflow takes it up once the lease expires; while the lease lives, a `run` elsewhere waits instead of running the workflow twice. Where the store can tell that a process is gone (a SQLite file: an OS lock of each process's beside it; PostgreSQL: a session advisory lock), a resident process takes a gone process's work up within `owner_check_ms` (a sixth of the lease by default) instead of waiting for its lease; a process that loses its own mark stops (ADR 0086).

Limits are process-local by default: `concurrency` on `Kairo` (steps at once), and `limit`, `rate` and `weight_rate` on an action. `destination_limits(destination)` may resolve current `DestinationLimits` at admission; positive action and resolved limits use the stricter value. An action calls `ctx.set_weight(n)` to report actual non-negative weight; debt delays later work.

With an embedded SQLite or PostgreSQL store, set `shared_limits=True` on an action, or return `DestinationLimits(shared=True)`, to share request rate, actual-weight debt and `RetryAfterError` pauses across processes using that store. `limit` and `concurrency` stay process-local. A shared limit fails closed if the Store lacks this capability; it is not supported by kairod or asynchronous URL actions.

### Logging and observing

What goes wrong in the runtime's background work (lease renewals, sweeps, timers, workflows driven in the background, callbacks) is logged to `logging.getLogger("kairo_sdk")`, or to `Kairo(..., logger=...)`.

`Kairo(..., observe=fn)` gives `fn` an `Observation` (a dataclass) as each thing happens, to count, time and trace runs (metrics, OpenTelemetry) without kairo depending on either. It is called inside the runtime, so it must not block; one that raises is logged and the runtime goes on.

`Kairo(..., metrics=fn)` gives `fn` bounded-cardinality `Metric` values for start confirmation and Drain on a process-level background handoff. It is disabled by default and never includes a run id or payload. Names, units and finite labels are defined by ADR 0076.

```python
k = Kairo(backend=backend, observe=lambda o: metrics.record(o))
```

| `kind` | When | With |
|---|---|---|
| `RUN_STARTED` (`"run.started"`) | This process made a new run | `run_id`, `plan`, `parent`, `workflow` |
| `RUN_SETTLED` (`"run.settled"`) | A run completed, failed, was cancelled, or stopped for review (`blocked`) | `status`, `error` |
| `STEP_STARTED` (`"step.started"`) | A step's handler is about to run | `action`, `step_id`, `attempt` |
| `STEP_FINISHED` (`"step.finished"`) | It returned; also when an outcome comes on the callback (`duration` None) | `status` (`STEP_OK`, `STEP_RETRYABLE`, `STEP_FAILED`, `STEP_UNKNOWN`, `STEP_WAITING`, `STEP_PENDING`), `error`, `duration` (seconds) |
| `RUN_STUCK` (`"run.stuck"`) | A tick could not take a run on (its event waits a lease period; the other runs go on), or a workflow's drive stopped without an outcome, kairod's refusal past its retention among them (only when something is refused, not when the time passes: see `ResumeExpiredError`) | `error` |

With kairod (`HttpBackend`), only `STEP_STARTED` and `STEP_FINISHED` of the steps this process's worker runs are observed (on the worker's threads): runs are kairod's.

### Testing

`kairo_sdk.testing.TestEnv` gives your tests a kairo in memory (SQLite `:memory:`), in suspend mode, on a clock the test moves (from 2026-01-01T00:00:00Z, or `at`). Nothing waits in real time: a workflow that sleeps or waits raises `Suspended`, and `await env.advance(seconds)` fires what comes due, in order, each at its own time.

```python
from kairo_sdk.testing import TestEnv

async with await TestEnv.open() as env:
    env.k.action("charge")(lambda o, ctx: f"charged {o['id']}")
    env.k.workflow("refund")(refund)        # sleeps a day, then waits an hour for "approve"
    await env.start()
    with self.assertRaises(Suspended):
        await env.k.run("refund", order, id="r-1")
    await env.advance(24 * 3600)
    await env.signal("r-1", "approve", "alice")
    assert await env.k.result("r-1") == "charged o-1 by alice"
    [f"{c.kind} {c.name}" for c in await env.calls("r-1")]  # call kairo.sleep, wait approve, call charge
```

`await env.calls(id)` lists the calls a workflow made, in the order it made them: `kind` (`call`, `wait`, `workflow`), `name`, `input`, `output` (an action's output, a wait's payload, a child workflow's result), `status` and `error`. `env.now()` is the clock (a datetime); other `Kairo` arguments go to `TestEnv.open`.

## Storage

```python
SQLiteStore("kairo.db")                       # the standard library's sqlite3; one file
SQLiteStore("kairo.db", notify=True)          # also wake waits across same-host processes
PostgresStore(pool)                           # your psycopg_pool.AsyncConnectionPool
```

SQLite notifications use one local socket per process and are best-effort wake hints; SQLite remains authoritative and the lease-period recheck is the fallback. Enable `notify=True` in every process writing the same database namespace for immediate wake-ups.

PostgreSQL also wakes a wait in one process when a run settles in another (`LISTEN`/`NOTIFY`). Finished runs are removed, together with everything they started, once they have been kept long enough: `keep_finished` on `EmbeddedBackend.open`, or `KAIRO_KEEP_FINISHED` (`24h` by default, `7d`, `forever`). A workflow that is still waiting keeps its history for as long as it waits.

## Serverless

With `mode="suspend"`, an invocation advances the workflow as far as it can and returns: `run` raises `Suspended` at a timer or a signal. A scheduler brings it back.

```python
k = Kairo(
    backend=await EmbeddedBackend.open(PostgresStore(pool)),
    mode="suspend",
    tick_secret=os.environ["CRON_SECRET"],    # "Authorization: Bearer ..." on /tick
    wake=schedule_one_off_tick,               # async (at: unix ms) -> None
)
define_workflows(k)
await k.start()
app = k.asgi_app()                            # an ASGI app: /action, /callback, /tick
```

- **`/tick`:** Cron or one-off schedulers call it. It takes up due timers and steps whose process died, and answers `{"next": <unix ms>}`.
- **`wake(at)`:** Called before a call returns, with the earliest time something is due. Schedule exactly one wake-up then, instead of polling.
- **`tick_handler(make)`:** The entry point for schedulers that call a function directly (e.g. AWS Lambda from EventBridge Scheduler).

## Actions over HTTP(S)

An action can live elsewhere: on a GPU box, in another service, behind a URL.

```python
k = Kairo(backend=backend, secret=os.environ["KAIRO_ACTION_SECRET"], callback_url="https://app.example.com/kairo/callback")
k.action("render", effect="unprotected", url="https://gpu.example.com/kairo/action", async_=True)(lambda i, ctx: None)
```

- Calls are signed (`Kairo-Signature`, HMAC-SHA256 with a timestamp) and carry an `Idempotency-Key`.
- A `200` answer is the result. A `202` means the result comes later, as a signed callback.
- Action and callback request and response bodies default to 16 MiB. Set `max_body_bytes` per deployment from 1 byte through 512 MiB. Oversized requests are rejected with `413`; oversized or truncated responses are never parsed as success.
- `4xx` fails the step. `5xx`, a timeout or a broken connection make the outcome unknown.
- HTTPS is required, except to `localhost` or with `allow_insecure=True`. Trust your own CA with `ca`.

The serving side is the same `k.asgi_app()`, with the action's real handler. A handler's `RetryableError` is sent as a retryable failure; its `UnknownOutcomeError` is answered with `502` (and an async action sends no callback), which the caller takes as unknown.

## With kairod

If you can run a resident process, [kairod](https://github.com/r-hashi01/kairo#kairod-when-you-can-keep-a-process-running) gives the same model microsecond hand-offs, RPM/TPM limits across processes, and workers in any language. The workflow code is the same:

```python
k = Kairo("http://127.0.0.1:8420", worker="/var/lib/kairo/worker.sock")
```

`mode="suspend"` and `await k.tick()` also work with kairod. Drivers use fenced leases; before a suspended invocation returns, its current child call is terminal or quiescent. `wake` receives the earliest timer or lease deadline, so the host schedules one future tick instead of polling. Sending a signal before its wait exists remains an embedded-runtime feature.

For URL-backed actions, pass `secret` as usual, but omit `callback_url`: a configured kairod negotiates async callback support with the SDK worker and supplies a short-lived, attempt-scoped callback URL on each eligible task. `callback_url` remains required with the embedded backend.

### Workers

To serve kairod's graph plans (not workflows written as code), a worker pulls tasks over kairod's worker protocol. It is the standard library only.

```python
from kairo_sdk import Result, Worker

def handler(task, ctx):
    ctx.emit("streamed text")                 # live output
    if ctx.cancelled.is_set():                # the step was cancelled or timed out
        return Result(error="cancelled", retryable=True)
    return Result(output={"echo": task.input})

Worker("py-1", ["my.action"], handler, concurrency=8).run("/var/lib/kairo/worker.sock")
```

A handler always returns a `Result`, even when cancelled: that frees its slot. It tells a definite failure (`retryable`) from an unknown outcome (`unknown`).

### Dify nodes (graphon)

`kairo_sdk.graphon` runs Dify's workflow nodes ([graphon](https://pypi.org/project/graphon/) 0.7.0) as kairo tasks, for plans converted by `compat/dify`. Install with `pip install "kairo-sdk[graphon]"`, then:

```sh
python -m kairo_sdk.serve --socket /var/lib/kairo/worker.sock --actions dify.template-transform,dify.http-request
```

## License

MIT
