# kairo-sdk for TypeScript

**Durable workflows that run inside your Node process.** No workflow server, no broker: the kairo core runs here as WebAssembly, and SQLite or PostgreSQL holds the state.

Write a workflow as an ordinary `async` function. Every call it makes is recorded, so after a crash or a redeploy, running it again with the same id picks up where it stopped. Finished calls return their recorded results, and nothing that acts on the world runs twice.

[GitHub](https://github.com/r-hashi01/kairo) · [Serverless guide](https://github.com/r-hashi01/kairo/blob/main/docs/serverless.md) · [Python SDK](https://pypi.org/project/kairo-sdk/) · MIT

```sh
npm install kairo-sdk        # Node 22+; no runtime dependencies
```

## Quick start

```ts
import { EmbeddedBackend, Kairo, SQLiteStore } from 'kairo-sdk';

const k = new Kairo({ backend: await EmbeddedBackend.open({ store: new SQLiteStore('kairo.db') }) });

k.defineAction('classify', {
  effect: 'unprotected',                 // safe to run again after a crash
  handler: async (req: { amount: number }) => ({ risky: req.amount > 100 }),
});
k.defineAction('refund-payment', {
  effect: 'real',                        // recorded before it runs; never runs twice
  handler: async (req: { order: string }) => ({ refunded: req.order }),
});

k.workflow('refund', async (ctx, req: { order: string; amount: number }) => {
  const verdict = await ctx.call('classify', req);
  if (verdict.risky) await ctx.waitFor('approve');    // wait days for a human, at no cost
  await ctx.sleep(60_000);                            // a durable timer (ms)
  return ctx.call('refund-payment', req);
});

await k.start();
console.log(await k.run('refund', { order: 'o-42', amount: 50 }, { id: 'refund-o-42' }));
await k.close();
```

## The model

### Actions and their effects

An action is a function your workflows call. You declare what it does to the world, and kairo decides from that how it may be retried.

| `effect` | Meaning | If the process dies while it runs |
|---|---|---|
| `'unprotected'` | Safe to repeat: an LLM call, a read, a computation | It runs again |
| `'real'` (the default) | Acts on the world: a payment, an email, a write | It stops for review (`blocked`). It is never re-run blindly |

A real step is dispatched only after its intent is committed to the database. Options: `timeout` (`'30s'`, `'5m'`), `destination` (a fixed rate-limit key), `maxAttempts` and `backoff` (below), `limit`, `rate` and `weightRate`, and `url` for [actions over HTTP(S)](#actions-over-https).

A handler that throws fails its step for good. To say otherwise, throw one of these:

| Thrown | Means | The step |
|---|---|---|
| `RetryableError` | It did not take effect: try again | Is retried up to `maxAttempts` (default 3; 1 for a real action), `backoff` apart (default `'200ms'`, doubled each time) |
| `RetryAfterError(message, ms)` | It definitely did not take effect; the destination asked to wait | Is retried no sooner than both `backoff` and `ms`; other work for that destination waits too |
| `UnknownOutcomeError` | It may have taken effect | Is never taken for success: a real step stops for review, an unprotected one is retried |

### Workflows

```ts
k.workflow('name', async (ctx, input) => { ... });
```

| In a workflow | Does |
|---|---|
| `ctx.call(action, input)` | Runs an action once, however often the workflow runs again |
| `ctx.call(action, input, { destination })` | Selects this call's destination; it is part of the durable call identity |
| `ctx.parallel([() => ctx.call(...), ...])` | Runs calls at once |
| `ctx.sleep(ms)` | Waits in the database, not in memory: the process may stop meanwhile |
| `ctx.waitFor(signal, { timeout? })` | Waits for `k.signal(id, signal, payload)` and returns the payload; past `timeout` (ms) it throws `TimedOutError` |
| `ctx.now()`, `ctx.random()` | The time and a random number, the same each time the workflow runs again |
| `ctx.workflow(name, input)` | Runs a child workflow |

A workflow must be deterministic between its calls: read the clock and randomness through `ctx.now()` and `ctx.random()`, and do I/O in actions.

If a replay leaves its record — it is about to make a call with an effect (an action that is not unprotected, or a child workflow) while a recorded call with an effect it would have reached first was never reached — nothing is made: the call fails with `DivergedError`, the drive records no outcome even if the workflow catches it, the run is logged and observed as `run.stuck`, and it is replayed again a lease period later. Deploy code that replays as the workflow first ran, start new runs on a new version, or cancel it (ADR 0084). Calls made at once (`ctx.parallel`, `Promise.all`) are judged once the function can go no further without the new call: until then it waits.

To change a workflow's function while runs of it are under way, give it a version. A run keeps the version it started with to its end, and a process drives only the runs whose version it has. New runs start with the current version; keep the old one, `draining`, until no run of it is left (`version` in `get` and `list`).

```ts
k.workflow('refund', refundV1, { version: '1', draining: true }); // finishes the runs that started with it
k.workflow('refund', refundV2, { version: '2' });                 // new runs; one current version per name
```

A change to an action's settings (timeout, retries, backoff) applies to its calls already under way. One exception: while a real call's attempt is out, the call does not go on under settings that are no longer real (it could run twice). The tick reports it as `run.stuck`; restore the action, or settle the call with `k.resolve`, `k.resolveFailed` or `k.cancel`.

A call that fails or is cancelled throws `CallError` (`runId`, `action`, `status`: `'failed'` or `'cancelled'`, `error`: the failure as recorded); a cancelled one has a `CancelledError` as its `cause`. A workflow whose function throws fails: `run` and `result` throw `WorkflowError` (`id`, `error`; `cause` is what the function threw, when it failed in this process). A function that ends with a cancellation it does not catch (what it throws has a `CancelledError` among its causes) does not fail the workflow: the workflow is cancelled, with its unfinished calls and child workflows, whichever process the cancellation came from, and `run` throws `CancelledError`. Catch it to end otherwise (ADR 0089). If completion and cancellation race, `run` and child workflows return whichever durable outcome was recorded first, both live and after a restart.

A Store operation that fails while a workflow is being driven does not permanently fail that workflow. The current drive gives up without recording an outcome and the embedded runtime replays it after the drive lease expires; completed calls are read from their records. Throw `WorkflowRetryError` to request the same behavior for another transient application error. This is separate from `RetryableError`, which retries one action attempt. Suspend mode throws `Suspended`; with kairod it throws `StoppedError`, and the same run ID resumes it.

With either backend, calls and child workflows belong to their parent's tree. A workflow started outside another workflow can join its unfinished tree with `{ parent }`; parent validation and creation are atomic. An expired drive lease or a kairod restart alone does not replay such an externally attached workflow: submit the same id again to reach it. After a restart, an ordinary child is recovered only when its parent's replay reaches that same call. Before a parent records success or failure, or `cancel` returns, every unfinished descendant is durably cancelled. The embedded runtime removes a finished tree together; kairod retains each finished child for its idempotency period.

### Running

| | |
|---|---|
| `k.run(name, input, { id, meta?, signal?, parent? })` | Starts workflow `id`, or resumes it, and returns its result. The id is an idempotency key. `parent` atomically joins an unfinished workflow's tree (`ParentUnavailableError`). An aborted `signal` throws `StoppedError`; the workflow goes on |
| `k.submit(name, input, { id, meta?, parent? })` | Starts workflow `id` and returns its id once the start is durable, without waiting |
| `k.result(id, { signal? })` | The result of workflow `id`, from any process, once it has finished |
| `k.signal(id, name, payload)` | Delivers a signal to the first wait for it; a wait the workflow has not reached yet receives it when it does |
| `k.sendSignal(id, name, payload, { onlyIfWaiting?, signalId? })` | Atomically delivers a signal and returns its wait `runId`, zero-based `index` and whether it was `early`, with either the embedded runtime or kairod. By default it may make the next wait early; `onlyIfWaiting` throws `NotWaitingError` when no current wait exists. Reuse `signalId` when retrying an ambiguous kairod response from another process. |
| `k.cancel(id)` | Cancels the workflow and the calls it waits for, and waits for the durable outcome. Repeated cancellation succeeds; a workflow already completed or failed throws `RunSettledError` |
| `k.resolve(callId, output)`, `k.resolveFailed(callId, message)` | Settles a call stopped for review (a real step whose outcome is unknown), over kairod or embedded: it took effect with `output`, or it failed. Settling one stuck because its effect was weakened is embedded only |
| `k.children(id)` | The runs made directly by `id`, over kairod or embedded |
| `k.list({ workflow?, status?, since?, until?, after?, limit? })` | Workflows (not child workflows or calls), oldest first, with `meta`, `createdAt` and `updatedAt` |
| `k.replay(id, { signal? })` | Evaluates an embedded code workflow from its saved call records without running or changing anything |
| `k.progress(id)` | The workflow's tree (its calls, waits and child workflows; the root first, then in creation order), each run with its recorded events: `started`, `dispatched`, `succeeded`, `failed`, `waiting`, `timer`, `signal`, `recovered`, `resolved`, `cancelled` |

`progress` reads the tree and its recorded events in one read-only transaction and changes nothing (ADR 0088). It returns only what was recorded: the attempt of each outcome, a failure's message, type (`process_lost`: the process running the attempt stopped), whether it was retryable or unknown, a signal's name, a wait's deadline. An attempt's start is recorded only for real steps (`dispatched`), and each event's `at` is the clock of the process that applied it. It needs the embedded runtime, on a store with `tree` (`SQLiteStore`, `PostgresStore`); a run that is not there, or was removed with its finished tree, throws a 404 `KairoError`.

### Call ids across releases, and lost results

A workflow's call ids are made with one rule from its start to its end (ADR 0101). A new run keeps `"call_id_rule": 1` in its start record: a call's id is of its input's JSON text (a `Date` is its ISO string), as in every kairo SDK. A run started by a release before it keeps no version, and goes on with this SDK's rule of then (an object is walked by its own keys: a `Date` is `{}`), so that its recorded calls keep their ids.

- **Upgrading:** do not run processes of this release and of an earlier one on the same store at once: the earlier one drives new runs with its old rule. A run of no version is driven with this SDK's old rule; if Go or Python started it, or will take it over, and a call's input has a `toJSON` (a `Date`) or a function-valued key, the two rules differ: let the language that started each such run finish it.
- **A rule version unknown here** (a later release's) is not driven or replayed, and nothing of the run changes. Driving and reading are told apart:
  - `run` and `submit` drive the run they join, so for an unfinished run of such a version they throw `CallIdRuleError` (`kind: 'call_id_rule_unknown'`) at once, in either mode. A finished one's result is given as any other's.
  - `result` only reads: it waits for the run (wait mode) until a process of its version finishes it. `children` and `progress` read it too.
  - A drive from the store (its lease expired, a call of it settled) stops so, reported as `run.stuck`; suspend mode throws `Suspended` whose `cause` is the error. A child of such a version stops its parent's drive so, failing neither.
  - `replay` returns `outcome: 'boundary'` with the error.

`ResultLostError` tells whose result kairo no longer keeps (`lost`, `runId`, `workflowId`, `reason`):

- **`lost: 'workflow'`:** the result of the workflow asked for (`run`, `result`). The run the request made or joined finished and was removed, or kairod no longer keeps its result. No other run's result is given for it.
- **`lost: 'call'`:** the result of call `runId` (an action call, a child workflow, a wait) that workflow `workflowId` made. The workflow is not failed for it, and the call is not made again, even if the workflow catches the error: the drive stops as a replay that left its record does, is reported as `run.stuck` (with both ids and why), and is replayed again a lease period later. Nothing makes the call again automatically.

`ResumeExpiredError` (kairod only): workflow `workflowId` is not known to have started within kairod's retention (`-idempotency-ttl`, 24 hours by default). Either it started earlier (ADR 0105), or kairod's records hold no start time for it (ADR 0106). The second case is a child workflow, or a run submitted over HTTP with neither a parent nor a workflow name, that started under kairod v0.6.1 or older. The message ends with kairod's reason, which says which case it is; what to do is the same. The records of its finished calls may be gone, so kairod refuses to resume it or to make a new call for it: nothing acts twice. kairod judges this by its own setting and clock; the SDK's `idempotencyTTL` option is deprecated and has no effect. The workflow is not failed: it stays `running` until you cancel it, and the refusal is reported as `run.stuck`. Passing the retention is not reported by itself: `run.stuck` comes only when kairod refuses something, that is, a `run` that names the workflow's id, or a call or child workflow it makes while it is driven. The ticks' own claims name no id, and kairod leaves such a workflow out of them silently: one that waits, or that a signal reaches, past its retention looks like any `running` one until something runs it by its id (issue #269). Do not rely on `run.stuck` alone to find them; look at the start times of the `running` workflows (kairod gives no `created_at` for one whose start time is not recorded). `run` throws `Suspended` (suspend mode) or `StoppedError` (wait mode) whose `cause` is the error. It is not a `ResultLostError`. Give kairod a retention longer than your longest workflow, and finish the running workflows before you change it.

To recover from a lost call's result, find out from the system the call acted on whether it took effect. Then cancel the workflow (`k.cancel(workflowId)`) and, if the work is still to be done, start it again under a new id.

### The run viewer

`kairo-view` shows the workflows in a database in the browser: each workflow's calls on a time line, with attempts that failed, were interrupted because their process stopped, or wait; their inputs and outputs; and it updates while the page is open. It reads only through `list` and `progress`, and it can send a signal to a wait, resolve a call stopped for review, and cancel a workflow, through `signal`, `resolve`/`resolveFailed` and `cancel`. It does not drive workflows: the processes that run them take up what it sends.

```sh
npx kairo-view .kairo/app.db                       # SQLite
npx kairo-view --postgres "$DATABASE_URL"          # PostgreSQL, with pg installed where it runs
```

or in the process that runs the workflows, which also lets it cancel and resolve their calls:

```ts
import { serveViewer } from 'kairo-sdk';
const viewer = await serveViewer(k); // after k.start()
console.log(viewer.url);
```

It listens on loopback only (127.0.0.1, or `::1`), and every request needs the key in the URL it prints: anyone with that URL can read the runs' inputs and outputs and act on them, so do not share it or expose the port. Started on its own, it has the plans of workflows and waits but not your actions': it refuses to cancel a workflow while one of its calls is unfinished, or to resolve a call, rather than do it in part (409). Open it with `serveViewer` in a process that defines the actions for those.

`replay` is a record-only diagnostic. It evaluates the function registered for the run's saved workflow version, and returns the durable `run`, only the `calls` the function reached, and the local `outcome`, `output` or `error`. A missing, unfinished, blocked or trimmed call produces `outcome: 'boundary'` and `boundary`; even if the workflow catches that call's error, the replay remains at the boundary. Actions and child workflow functions do not run, waits do not advance, and no run, lease, timer or signal is changed. A child is one recorded call; replay its `runId` explicitly to inspect its internals. The durable root remains authoritative if its result differs from the local evaluation. This API is available while an embedded store still retains the tree, not with kairod.

To stop a resident process without leaving a real step to review, `await k.drain({ signal? })` before `k.close()`: no new step starts here (workflows stop at their next call, including while a child run's durable start is still unconfirmed, to go on where it is driven next), and the steps already running finish and have their outcomes recorded. With kairod, its worker first retires its credit and waits until kairod accepts every in-flight result. An older kairod that did not negotiate this capability throws `DrainUnsupportedError`; use `close` or another shutdown policy. An aborted `signal` throws `StoppedError`; the same signal passed to `run` also stops an unconfirmed start without recording workflow success or failure. When kairod answers `429`, the SDK honors `Retry-After` and retries that definitely-not-started run with the same RunID; unconfirmed-start and overload retries use stable bounded jitter. `close` alone is a process that stops.

A process that drives a workflow holds a lease on it. If the process stops, another process that has the workflow takes it up once the lease expires; while the lease lives, a `run` elsewhere waits instead of running the workflow twice. Where the store can tell that a process is gone (a SQLite file: an OS lock of each process's beside it; PostgreSQL: a session advisory lock), a resident process takes a gone process's work up within `ownerCheckMs` (a sixth of the lease by default) instead of waiting for its lease; a process that loses its own mark stops (ADR 0086).

Limits are process-local by default: `concurrency` on `Kairo` (steps at once), and `limit`, `rate` and `weightRate` on an action. `destinationLimits(destination)` may resolve current limits at admission; positive action and resolved limits use the stricter value. An action calls `ctx.setWeight(n)` to report actual non-negative weight; debt delays later work.

With an embedded SQLite or PostgreSQL store, set `sharedLimits: true` on an action, or return `{shared: true}` from `destinationLimits`, to share request rate, actual-weight debt and `RetryAfterError` pauses across processes using that store. `limit` and `concurrency` stay process-local. A shared limit fails closed if the Store lacks this capability; it is not supported by kairod or asynchronous URL actions.

### Logging and observing

What goes wrong in the runtime's background work (lease renewals, sweeps, timers, workflows driven in the background, callbacks) goes to `logger` on `Kairo`: an object with `warn(msg, attrs?)` and `error(msg, attrs?)`, the console by default.

`observe` on `Kairo` is given an `Observation` as each thing happens, to count, time and trace runs (metrics, OpenTelemetry) without kairo depending on either. It is called inside the runtime, so it must not block; one that throws is logged and the runtime goes on.

`metrics` on `Kairo` receives bounded-cardinality `Metric` values for start confirmation and Drain through a bounded asynchronous handoff. It is disabled by default and never includes a run id or payload. Names, units and finite labels are defined by ADR 0076.

```ts
const k = new Kairo({ backend, observe: (o) => metrics.record(o) });
```

| `kind` (`ObservationKind`) | When | With |
|---|---|---|
| `run.started` | This process made a new run | `runId`, `plan`, `parent`, `workflow` |
| `run.settled` | A run completed, failed, was cancelled, or stopped for review (`blocked`) | `status`, `error` |
| `step.started` | A step's handler is about to run | `action`, `stepId`, `attempt` |
| `step.finished` | It returned; also when an outcome comes on the callback (no `duration`) | `status` (`StepStatus`: `ok`, `retryable`, `failed`, `unknown`, `waiting`, `pending`), `error`, `duration` (ms) |
| `run.stuck` | A tick could not take a run on (its event waits a lease period; the other runs go on), or a workflow's drive stopped without an outcome: a replay that left its record, a call's result lost, a call-id rule version unknown here, a refusal of kairod past its retention (only when something is refused, not when the time passes: see `ResumeExpiredError`) | `error` |

With kairod (`HttpBackend`), only `step.started` and `step.finished` of the steps this process's worker runs are observed: runs are kairod's.

### Testing

`createTestEnv()` gives your tests a kairo in memory (SQLite `:memory:`), in suspend mode, on a clock the test moves (from 2026-01-01T00:00:00Z, or `at`). Nothing waits in real time: a workflow that sleeps or waits throws `Suspended`, and `advance(ms)` fires what comes due, in order, each at its own time.

```ts
const env = await createTestEnv();
env.k.defineAction('charge', { handler: async (o) => `charged ${o.id}` });
env.k.workflow('refund', refund);          // sleeps a day, then waits an hour for "approve"
await env.start();
await assert.rejects(env.k.run('refund', order, { id: 'r-1' }), Suspended);
await env.advance(24 * 3600_000);
await env.signal('r-1', 'approve', 'alice');
assert.equal(await env.k.result('r-1'), 'charged o-1 by alice');
(await env.calls('r-1')).map((c) => `${c.kind} ${c.name}`); // call kairo.sleep, wait approve, call charge
await env.close();
```

`env.calls(id)` lists the calls a workflow made, in the order it made them: `kind` (`call`, `wait`, `workflow`), `name`, `input`, `output` (an action's output, a wait's payload, a child workflow's result), `status` and `error`. Other `Kairo` options go in `kairo`.

## Storage

```ts
new SQLiteStore('kairo.db')                               // node:sqlite; one file
new SQLiteStore('kairo.db', { notify: true })             // also wake waits across same-host processes
new PostgresStore(new pg.Pool({ connectionString }))      // your node-postgres pool
```

SQLite notifications use one local socket per process and are best-effort wake hints; SQLite remains authoritative and the lease-period recheck is the fallback. Enable `notify` in every process writing the same database namespace for immediate wake-ups.

PostgreSQL also wakes a wait in one process when a run settles in another (`LISTEN`/`NOTIFY`). Finished runs are removed, together with everything they started, once they have been kept long enough: `keepFinished` on `EmbeddedBackend.open`, or `KAIRO_KEEP_FINISHED` (`24h` by default, `7d`, `forever`). A workflow that is still waiting keeps its history for as long as it waits.

## Serverless

With `mode: 'suspend'`, an invocation advances the workflow as far as it can and returns: `run` throws `Suspended` at a timer or a signal. A scheduler brings it back.

```ts
const k = new Kairo({
  backend: await EmbeddedBackend.open({ store: new PostgresStore(pool) }),
  mode: 'suspend',
  tickSecret: process.env.CRON_SECRET,   // "Authorization: Bearer ..." on /tick
  wake: async (at) => { /* schedule a one-off call of /tick at `at` (unix ms) */ },
});
defineWorkflows(k);
await k.start();
// One route serves /action, /callback and /tick:
export const handler = k.fetchHandler();       // (Request) => Promise<Response>
```

- **`/tick`:** Cron (e.g. Vercel Cron) or one-off schedulers call it. It takes up due timers and steps whose process died, and answers `{ "next": <unix ms> }`.
- **`wake(at)`:** Called before a call returns, with the earliest time something is due. Schedule exactly one wake-up then, instead of polling.
- **`tickHandler(make)`:** The entry point for schedulers that call a function directly (e.g. AWS Lambda from EventBridge Scheduler).

Recipes for Vercel, Lambda, Cloud Tasks and QStash are in the [serverless guide](https://github.com/r-hashi01/kairo/blob/main/docs/serverless.md).

## Actions over HTTP(S)

An action can live elsewhere: on a GPU box, in another service, behind a URL.

```ts
const k = new Kairo({ backend, secret: process.env.KAIRO_ACTION_SECRET, callbackUrl: 'https://app.example.com/kairo/callback' });
k.defineAction('render', { effect: 'unprotected', url: 'https://gpu.example.com/kairo/action', async: true, handler: async () => null });
```

- Calls are signed (`Kairo-Signature`, HMAC-SHA256 with a timestamp) and carry an `Idempotency-Key`.
- A `200` answer is the result. A `202` means the result comes later, as a signed callback.
- Action and callback request and response bodies default to 16 MiB. Set `maxBodyBytes` per deployment from 1 byte through 512 MiB. Oversized requests are rejected with `413`; oversized or truncated responses are never parsed as success.
- `4xx` fails the step. `5xx`, a timeout or a broken connection make the outcome unknown.
- HTTPS is required, except to `localhost` or with `allowInsecure`. Trust your own CA with `ca`.

The serving side is the same `k.fetchHandler()`, with the action's real `handler`. For `node:http`, wrap it with `nodeHandler()`. A handler's `RetryableError` is sent as a retryable failure; its `UnknownOutcomeError` is answered with `502` (and an async action sends no callback), which the caller takes as unknown.

## With kairod

If you can run a resident process, [kairod](https://github.com/r-hashi01/kairo#kairod-when-you-can-keep-a-process-running) gives the same model microsecond hand-offs, RPM/TPM limits across processes, and workers in any language:

```ts
const k = new Kairo({ url: 'http://127.0.0.1:8420', worker: '/var/lib/kairo/worker.sock' });
```

The workflow code is the same.

For URL-backed actions, pass `secret` as usual, but omit `callbackUrl`: a configured kairod negotiates async callback support with the SDK worker and supplies a short-lived, attempt-scoped callback URL on each eligible task. `callbackUrl` remains required with the embedded backend.

`mode: 'suspend'` and `k.tick()` also work with kairod. Drivers use fenced leases; before a suspended invocation returns, its current child call is terminal or quiescent. `wake` receives the earliest timer or lease deadline, so the host schedules one future tick instead of polling. Sending a signal before its wait exists remains an embedded-runtime feature.

## License

MIT
