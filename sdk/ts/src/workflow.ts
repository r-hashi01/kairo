// Workflows written as code (ADR 0049). A workflow is a function that runs
// in this process; each call it makes (an action, a wait, a clock read)
// is a run of its own in kairo, whose id comes from the call: running the
// function again with the same workflow id returns the calls that
// finished, and runs nothing twice.

import { createHash, randomUUID, timingSafeEqual } from 'node:crypto';

import { HttpBackend, type Backend, type DriveClaim } from './backend.ts';
import { BodyTooLargeError, SignatureError, checkURL, normalizeMaxBody, post, readBody, sign, verify } from './http.ts';
import { KairoError, finished, type EffectName, type NodeSpec, type RunInfo } from './client.ts';
import { EffectWeakenedError, Embedded, generationsOf, info as rowInfo, newToken, ParentGenNeededError, settledInDrive, type Drive, type Reach, type RunStart } from './embedded.ts';
import {
	CALL_ID_RULE,
	callIdRuleOf,
	CallIdRuleError,
	callRequest,
	exactValue,
	jsonText,
	newRequest,
	refusalOf,
	refused,
	REQUEST_WORKFLOW,
	verifyRequest,
	type RequestMismatchError,
	type RequestUnverifiableError,
	ResumeExpiredError,
	type CallIdRule,
	type RunRequest,
} from './identity.ts';
import type { Result, Task } from './protocol.ts';
import { consoleLogger, observe, stepStatus, type Logger, type Observer } from './observe.ts';
import { MetricEmitter, MetricName, type MetricSink } from './metrics.ts';
import { ChildrenUnsettledError, isWorkflowRetry, ParentUnavailableError, StaleRunError, WorkflowRetryError, type LeaseRow } from './store.ts';
import type { CoreCommand } from './core.ts';
import { progressKind, runEvent, type RunProgress } from './progress.ts';
import { WORKFLOW_PLAN, waitPlan, waitRoot } from './plans.ts';
import { DivergedError, Divergence } from './divergence.ts';
import type { Address, TaskContext } from './worker.ts';

/** An action: what a step of a workflow runs, on this process's worker. */
export interface ActionDef<I = any, O = any> {
	/** "real" (the default) acts outside and never runs twice; "unprotected" may run again. */
	effect?: EffectName;
	handler: (input: I, ctx: TaskContext) => Promise<O>;
	/** How long a call may run before its outcome is unknown (e.g. "5m"). */
	timeout?: string;
	/** The rate-limit key (default: the action). Actions of one destination share limit and rate: the strictest. */
	destination?: string;
	/**
	 * A step of the action is tried at most this many times when it fails
	 * retryably (RetryableError; default 3, or 1 for a real action: such a
	 * step is retried only when it did not take effect).
	 */
	maxAttempts?: number;
	/** The wait before a step's second attempt, doubled for each one after (e.g. "10ms"; default "200ms"). */
	backoff?: string;
	/** At most this many steps of the action (of its destination) run in this process at once (ADR 0059). */
	limit?: number;
	/** At most this many steps of the action (of its destination) start in this process a minute, spaced evenly (ADR 0059). */
	rate?: number;
	/** At most this much reported weight of the destination is admitted per minute (ADR 0077). */
	weightRate?: number;
	/** Share rate, actual-weight and Retry-After state through the embedded Store (ADR 0078). */
	sharedLimits?: boolean;
	/**
	 * Where the action runs (ADR 0052): its steps are called over HTTP(S)
	 * at this URL, and the handler runs there (fetchHandler). https, or
	 * http to this machine, or http with allowInsecure.
	 */
	url?: string;
	/**
	 * Where the URL serves it: answer at once (202) and run the handler
	 * after, sending its outcome to the callback. For long actions.
	 */
	async?: boolean;
	allowInsecure?: boolean;
}

export type WorkflowFn<I = any, O = any> = (ctx: Context, input: I) => Promise<O>;

/** A workflow's version (ADR 0060). */
export interface WorkflowOptions {
	/**
	 * This function's version of the workflow. A run is driven by the
	 * version it started with, to its end: a process drives only the runs
	 * whose version it has. Default "": none.
	 */
	version?: string;
	/** This version only finishes the runs that started with it; new runs start with the current one (the one not draining). */
	draining?: boolean;
}

/** A workflow's versions (ADR 0060): the current one starts new runs; the others only finish the runs they started. */
interface WorkflowDef {
	versions: Map<string, WorkflowFn>;
	current: string;
	currents: number;
}

/**
 * A workflow run's input, its start record: the workflow, its version (when
 * it has one), the input it was given, and the call-id rule version its
 * call ids are made with to its end (ADR 0101): every workflow run made
 * here, top-level, child, attached from outside, embedded or on kairod.
 */
function workflowInput(name: string, version: string, input: unknown, externalParent = false): Record<string, unknown> {
	return {
		workflow: name,
		input: input ?? null,
		...(version ? { version } : {}),
		...(externalParent ? { external_parent: true } : {}),
		call_id_rule: CALL_ID_RULE,
	};
}

/**
 * Reads a workflow run's input, its start record. Every start record holds
 * its input, null when there is none: one without is not read (ADR 0102,
 * decision 4). A version missing is none.
 */
function workflowOf(input: unknown): { name: string; version: string; input: unknown; externalParent: boolean } | undefined {
	const w = input as { workflow?: unknown; version?: unknown; input?: unknown; external_parent?: unknown } | null | undefined;
	if (!w || typeof w.workflow !== 'string' || !w.workflow || w.input === undefined) return undefined;
	return { name: w.workflow, version: typeof w.version === 'string' ? w.version : '', input: w.input, externalParent: w.external_parent === true };
}

/** A workflow run whose version this process does not have (another process's to drive). */
class NotHereError extends KairoError {
	override name = 'NotHereError';
}

function notHere(name: string, version: string): NotHereError {
	return new NotHereError(404, `workflow ${name} version ${JSON.stringify(version)} is not registered here`);
}

export interface KairoOptions {
	/**
	 * Where calls run: kairod (HttpBackend, the default, from url and
	 * worker) or the runtime embedded here (EmbeddedBackend, ADR 0051).
	 */
	backend?: Backend;
	/** kairod's HTTP API. */
	url?: string;
	/** kairod's worker socket (a UNIX socket path, or {host, port}). */
	worker?: Address;
	token?: string;
	tenant?: string;
	/**
	 * @deprecated No effect: kairod itself refuses, by its own
	 * -idempotency-ttl and clock, to resume a workflow past its retention
	 * (ResumeExpiredError, ADR 0105).
	 */
	idempotencyTTL?: number;
	/**
	 * Steps at once in this process: on kairod's worker, or in the embedded
	 * runtime (ADR 0059; kairo.now, kairo.random and kairo.sleep are not
	 * counted). Steps over it wait, leased, for a slot. Default: no limit.
	 */
	concurrency?: number;
	/** Resolves current limits when a destination is admitted (shared is opt-in). */
	destinationLimits?: (destination: string) => DestinationLimits;
	/**
	 * "wait" (the default): run() drives a workflow to its end, waiting in
	 * this process for timers and signals. "suspend" (serverless, embedded
	 * or kairod): run() goes as far as it can now and throws Suspended at a call
	 * that waits for a timer or a signal; tick() and signal() drive the
	 * workflows on when their calls settle (ADR 0051).
	 */
	mode?: 'wait' | 'suspend';
	/** Actions over HTTP(S) (ADR 0052): the secret both sides sign with. */
	secret?: string;
	/** Actions over HTTP(S): where this process takes outcomes (fetchHandler's /callback). */
	callbackUrl?: string;
	/** Certificates to trust (PEM) for actions and callbacks over https, besides the system's. */
	ca?: string | Buffer | Array<string | Buffer>;
	/** Action/callback request and response limit; default 16 MiB, maximum 512 MiB (ADR 0081). */
	maxBodyBytes?: number;
	/** Allows plain http to other machines (callbackUrl, and actions that do not say otherwise). */
	allowInsecure?: boolean;
	/**
	 * Keeps the platform running work after a response (e.g. Vercel's or
	 * Cloudflare's waitUntil): used for async actions served by fetchHandler.
	 */
	waitUntil?: (p: Promise<unknown>) => void;
	/**
	 * Suspend mode (ADR 0053): the bearer token a scheduler calls
	 * fetchHandler's /tick with. Without it, /tick is not served.
	 */
	tickSecret?: string;
	/**
	 * Suspend mode (ADR 0053): told, before run, tick, signal and callbacks
	 * return, when something is next to do (unix ms): schedule a one-off
	 * call of /tick (or tick()) then, instead of polling.
	 */
	wake?: (at: number) => Promise<void>;
	/**
	 * Takes what goes wrong in the runtime's background work: lease
	 * renewals, sweeps, timers, steps' outcomes, workflows driven in the
	 * background, callbacks (default: the console).
	 */
	logger?: Logger;
	/**
	 * Given each Observation as it happens: runs that start and settle,
	 * steps' attempts that start and finish (to count, time and trace them).
	 * It is called in the runtime, as it works: it must not block. With
	 * kairod (HttpBackend), only the steps this process's worker runs.
	 */
	observe?: Observer;
	/** Receives bounded-cardinality operational measurements asynchronously. */
	metrics?: MetricSink;
}

export interface DestinationLimits {
	concurrency?: number;
	requestsPerMinute?: number;
	weightPerMinute?: number;
	shared?: boolean;
}

/**
 * A result kairo no longer keeps (ADR 0099). lost tells whose:
 *
 *	workflow  the result of workflow runId, asked for (run, result): the run
 *	          the request made or was checked with finished, and its tree
 *	          was removed (another run of the id may be there now: its
 *	          result is not given for this one); or kairod no longer keeps it
 *	call      the result of call runId (an action call, a child workflow, a
 *	          wait) that workflow workflowId made: the workflow is not
 *	          failed for it, and the call is not made again, by this drive
 *	          or any later one; the drive stops, as one that left its record
 *	          does (ADR 0084), until someone cancels or resolves (README)
 *
 * reason is why it is lost.
 */
export class ResultLostError extends Error {
	override name = 'ResultLostError';
	readonly lost: 'workflow' | 'call';
	/** The run whose result is lost: the workflow's, or the call's. */
	readonly runId: string;
	/** Of a call: the workflow that made it ("" otherwise). */
	readonly workflowId: string;
	/** Why it is lost ("" if not told). */
	readonly reason: string;

	constructor(message?: string, opts: ErrorOptions & { lost?: 'workflow' | 'call'; runId?: string; workflowId?: string; reason?: string } = {}) {
		super(message, opts.cause !== undefined ? { cause: opts.cause } : undefined);
		this.lost = opts.lost ?? 'workflow';
		this.runId = opts.runId ?? '';
		this.workflowId = opts.workflowId ?? '';
		this.reason = opts.reason ?? '';
	}
}

/** The result of workflow id is lost, for why. */
function lostWorkflow(id: string, why: string, cause?: unknown): ResultLostError {
	return new ResultLostError(`the result of workflow ${id} is lost: ${why}`, { lost: 'workflow', runId: id, reason: why, ...(cause !== undefined ? { cause } : {}) });
}

/** The result of call runId of workflow workflowId is lost, for why: the workflow is not failed for it. */
function lostCall(runId: string, workflowId: string, why: string, cause?: unknown): ResultLostError {
	return new ResultLostError(
		`the result of call ${runId} of workflow ${workflowId} is lost: ${why}; the workflow is not failed, and the call is not made again automatically: to go on, cancel the workflow`,
		{ lost: 'call', runId, workflowId, reason: why, ...(cause !== undefined ? { cause } : {}) },
	);
}

/**
 * What stops a drive, as one that left its record does (ADR 0084), and
 * fails nothing: a call or child reached that was made for another request
 * (ADR 0099), a child of a call-id rule unknown here (ADR 0101), a call's
 * result lost (ADR 0099), the workflow past kairod's retention (ADR 0105).
 * The drive is pinned to it (Divergence.fix). e itself, not its causes.
 */
function stopsDrive(e: unknown): e is RequestMismatchError | RequestUnverifiableError | CallIdRuleError | ResultLostError | ResumeExpiredError {
	return refused(e) || e instanceof CallIdRuleError || e instanceof ResumeExpiredError || (e instanceof ResultLostError && e.lost === 'call');
}

/** The ResumeExpiredError e is, or one of its causes is (undefined: none). */
function resumeExpiredOf(e: unknown): ResumeExpiredError | undefined {
	for (let i = 0; i < 64 && e instanceof Error; i++, e = e.cause) if (e instanceof ResumeExpiredError) return e;
	return undefined;
}

/** What of e, or of its causes, stopsDrive (undefined: none). */
function stopOf(e: unknown): Error | undefined {
	for (let i = 0; i < 64 && e instanceof Error; i++, e = e.cause) if (stopsDrive(e)) return e;
	return undefined;
}

/**
 * Whether a drive that ended with e is given back to kairod to be driven
 * again at once (release retry=true): a retry asked for, or a transient
 * error, but not one that stopped as such (stopOf), nor a replay that left
 * its record (ADR 0084). Those wait for an event (a call's result, a child's
 * end, a signal, a drive of the same id), as ADR 0060 and 0063 decide: kairod
 * takes retry=true as ready now, and the drive would spin.
 */
function releaseRetry(e: unknown): boolean {
	if (!isWorkflowRetry(e) || stopOf(e)) return false;
	for (let i = 0; i < 64 && e instanceof Error; i++, e = e.cause) if (e instanceof DivergedError) return false;
	return true;
}
/** kairod's error_code of a run an operator abandoned (ADR 0094). */
export const CODE_RUN_ABANDONED = 'run_abandoned';
/**
 * Whether e is a call or child workflow whose run an operator abandoned
 * because kairod could not restore its state (ADR 0094): a CallError or a
 * WorkflowError with code CODE_RUN_ABANDONED. It is neither a
 * ResultLostError nor an ordinary failure, though kairod reports it trimmed
 * and failed: real steps it had started may or may not have taken effect,
 * and must be checked in the systems they act on. Nothing retries it.
 */
export function isRunAbandoned(e: unknown): boolean {
	return (e instanceof CallError || e instanceof WorkflowError) && e.code === CODE_RUN_ABANDONED;
}
/**
 * The workflow was cancelled. A workflow function that ends with an error
 * whose causes reach a CancelledError (a cancelled call, wait or child
 * workflow it did not catch) ends cancelled, not failed (ADR 0089).
 */
export class CancelledError extends Error {}
/** Cancel did not change the workflow because it had completed or failed. */
export class RunSettledError extends Error {}
/** The workflow waits (a timer, a signal): tick() or signal() drives it on. */
export class Suspended extends Error {}
/**
 * The caller stopped waiting (its signal aborted), or the process is
 * closing. The workflow is not cancelled: it goes on (ADR 0059).
 */
export class StoppedError extends Error {}
/** sendSignal(onlyIfWaiting) found no current wait (ADR 0064). */
export class NotWaitingError extends Error {}
/** A wait's timeout came before its signal (waitFor's timeout, ADR 0059). */
export class TimedOutError extends Error {}

export type ReplayOutcome = 'completed' | 'failed' | 'boundary';

/** One call reached while evaluating a workflow from saved records. */
export interface ReplayCall {
	runId: string;
	kind: 'call' | 'wait' | 'workflow';
	name: string;
	status: string;
	input: unknown;
	output?: unknown;
	error?: string;
}

/**
 * A read-only diagnostic evaluation; run is the authoritative durable root.
 * Outcome boundary without a boundary: the run's start record keeps a
 * call-id rule version unknown here (error is a CallIdRuleError, ADR 0101),
 * and nothing was evaluated.
 */
export interface ReplayResult {
	run: RunInfo;
	calls: ReplayCall[];
	outcome: ReplayOutcome;
	output?: unknown;
	error?: unknown;
	boundary?: ReplayCall;
}

/**
 * The replay reached a call that has no saved terminal result, or (ADR 0099)
 * one made for another request (status "mismatch") or whose request cannot
 * be checked ("unverifiable"): then cause is why, a RequestMismatchError or
 * a RequestUnverifiableError.
 */
export class ReplayBoundaryError extends Error {
	override name = 'ReplayBoundaryError';
	readonly call: ReplayCall;

	constructor(call: ReplayCall, cause?: Error) {
		super(`record-only replay stopped at ${call.runId} (${call.kind}: ${call.status})${cause ? `: ${cause.message}` : ''}`, cause ? { cause } : undefined);
		this.call = call;
	}
}

/** The wait that atomically accepted a signal (ADR 0064). */
export interface SignalReceipt {
	runId: string;
	/** Zero-based occurrence of waitFor with this signal name. */
	index: number;
	/** This send made the wait before the workflow reached it. */
	early: boolean;
}
/** Another process holds the workflow's drive lease (ADR 0059). */
class DrivenElsewhere extends Error {}

/** Thrown by an action's handler: a failure that may be retried (it did not take effect). */
export class RetryableError extends Error {
	override name = 'RetryableError';
}

/** A definite retryable refusal that asks the destination to wait (ADR 0077). */
export class RetryAfterError extends RetryableError {
	override name = 'RetryAfterError';
	readonly retryAfter: number;
	constructor(message: string, retryAfter: number) {
		super(message);
		this.retryAfter = Math.max(0, retryAfter);
	}
}

/**
 * Thrown by an action's handler: its outcome is unknown (it may have taken
 * effect). Never taken for success (invariant 5): a real step stops for
 * review, an unprotected one is retried.
 */
export class UnknownOutcomeError extends Error {
	override name = 'UnknownOutcomeError';
}

/**
 * A call that did not complete: it failed (its action's failure, after its
 * retries) or was cancelled (then its cause is a CancelledError).
 */
export class CallError extends Error {
	override name = 'CallError';
	/** The call's run. */
	readonly runId: string;
	/** The action called ("" for a wait). */
	readonly action: string;
	/** "failed" or "cancelled". */
	readonly status: string;
	/** The failure as recorded ("" when cancelled). */
	readonly error: string;
	/** kairod's error_code: CODE_RUN_ABANDONED for an abandoned run. */
	readonly code: string;

	constructor(runId: string, action: string, status: string, error = '', code = '') {
		const what = action ? `${runId} (${action})` : runId;
		super(`call ${what} ${status}${error ? `: ${error}` : ''}`, status === 'cancelled' ? { cause: new CancelledError(`call ${runId} cancelled`) } : undefined);
		this.runId = runId;
		this.action = action;
		this.status = status;
		this.error = error;
		this.code = code;
	}
}

/**
 * A workflow that failed: its function threw (cause: what it threw, when
 * it failed in this process). error is what is recorded.
 */
export class WorkflowError extends Error {
	override name = 'WorkflowError';
	readonly id: string;
	readonly error: string;
	/** kairod's error_code: CODE_RUN_ABANDONED for an abandoned run. */
	readonly code: string;

	constructor(id: string, error: string, opts?: { cause?: unknown; code?: string }) {
		super(`workflow ${id} failed: ${error}`, opts?.cause !== undefined ? { cause: opts.cause } : undefined);
		this.id = id;
		this.error = error;
		this.code = opts?.code ?? '';
	}
}

/** The result of a handler that threw. */
function failure(e: unknown): Result {
	const error = String((e as Error)?.message ?? e);
	const errorType = (e as Error)?.name;
	if (e instanceof UnknownOutcomeError) return { error, unknown: true, retryable: true, errorType };
	return { error, ...(e instanceof RetryableError ? { retryable: true } : {}),
		...(e instanceof RetryAfterError && e.retryAfter > 0 ? { retryAfter: e.retryAfter, rateLimited: true } : {}),
		...(errorType ? { errorType } : {}) };
}

/** A result as an action over HTTP(S) answers it (ADR 0052): an unknown outcome has no 200 body. */
function toWire(r: Result): { wire: Wire; unknown: boolean } {
	const usage = { ...(r.weight !== undefined ? { weight: r.weight } : {}) };
	if (r.unknown) return { wire: { error: r.error ?? '', ...usage, ...(r.errorType ? { error_type: r.errorType } : {}) }, unknown: true };
	if (r.error !== undefined) return { wire: { error: r.error, ...usage, ...(r.retryable ? { retryable: true } : {}),
		...(r.retryable && r.retryAfter ? { retry_after_ms: Math.floor(r.retryAfter) } : {}), ...(r.errorType ? { error_type: r.errorType } : {}) }, unknown: false };
	return { wire: { output: r.output ?? null, ...usage }, unknown: false };
}

/** The action a call's plan calls ("" for a wait). */
function calledAction(plan: string): string {
	return plan.startsWith(PLAN_CALL) ? plan.slice(PLAN_CALL.length) : '';
}

/** What list selects (ADR 0059): workflows of workflow, in status, created in [since, until), after the run after, at most limit. */
export interface ListOptions {
	workflow?: string;
	status?: string;
	since?: number | Date;
	until?: number | Date;
	after?: string;
	limit?: number;
}

const PLAN_CALL = 'kairo.call/';
const PLAN_WAIT = 'kairo.wait/';
const PLAN_WORKFLOW = 'kairo.workflow';
const BUILTIN = { now: 'kairo.now', random: 'kairo.random', sleep: 'kairo.sleep' };
/** Tries of a new id for a run given none: one found taken is another's run (ADR 0099). */
const GENERATED_ID_ATTEMPTS = 16;

class ReplayDrive {
	readonly calls: ReplayCall[] = [];
	boundary?: ReplayCall;
	/** Why it stopped at boundary, if refused (ADR 0099). */
	cause?: Error;
	fatal?: unknown;
	hasFatal = false;
	/** Reads without their answer yet, and who waits for none (settled). */
	private reading = 0;
	private readonly idle: Array<() => void> = [];
	private readonly rt: Embedded;
	private readonly root: string;
	/**
	 * The generation of the run of root read first: the records used are of
	 * that run only, not of one of the id made since (ADR 0097, 0099).
	 */
	private readonly rootGen: string;

	constructor(rt: Embedded, root: string, rootGen: string) {
		this.rt = rt;
		this.root = root;
		this.rootGen = rootGen;
	}

	/**
	 * Reaches the record of call runId, made for request q with input. A
	 * record made for another request, or that cannot be checked, is not
	 * used: the evaluation stops at it (ADR 0099). Nothing is written.
	 */
	async read(runId: string, kind: ReplayCall['kind'], name: string, input: unknown, q: RunRequest): Promise<unknown> {
		this.reading++;
		try {
			return await this.readOne(runId, kind, name, input, q);
		} finally {
			if (--this.reading === 0) for (const w of this.idle.splice(0)) w();
		}
	}

	/**
	 * Resolves once every read made has its answer. The evaluation is over
	 * when the function returns, but a read of calls made in parallel may
	 * still wait for its row: the calls reached would lack it, by the order of
	 * the answers (ADR 0099).
	 */
	async settled(): Promise<void> {
		while (this.reading > 0) await new Promise<void>((resolve) => this.idle.push(resolve));
	}

	private async readOne(runId: string, kind: ReplayCall['kind'], name: string, input: unknown, q: RunRequest): Promise<unknown> {
		if (this.boundary) throw new ReplayBoundaryError(this.boundary, this.cause);
		let row;
		try {
			row = await this.rt.row(runId);
		} catch (e) {
			this.fatal = e;
			this.hasFatal = true;
			throw e;
		}
		if (!row) return this.stop({ runId, kind, name, status: 'missing', input });
		const info = rowInfo(row);
		const call: ReplayCall = {
			runId,
			kind,
			name,
			status: info.status,
			input,
			...('output' in info ? { output: info.output } : {}),
			...(info.error ? { error: info.error } : {}),
		};
		// Not a record of the run replayed: of another parent, or made under
		// another run of its id (one made again since it was read).
		if (info.parent !== this.root || (row.parentGeneration ?? '') !== this.rootGen) return this.stop({ runId, kind, name, status: 'missing', input });
		try {
			verifyRequest(runId, row, q);
		} catch (e) {
			const r = refusalOf(e);
			if (!r) throw e;
			return this.stop({ runId, kind, name, input, status: r.kind === 'request_mismatch' ? 'mismatch' : 'unverifiable', error: r.message }, r);
		}
		if (info.trimmed) return this.stop({ ...call, status: 'trimmed', output: undefined });
		if (!finished(info)) return this.stop(call);
		this.calls.push(call);
		if (kind === 'workflow') return done(runId, info);
		if (info.status !== 'completed') throw new CallError(runId, kind === 'call' ? name : '', info.status, info.error ?? '');
		return info.output;
	}

	private stop(call: ReplayCall, cause?: Error): never {
		this.calls.push(call);
		if (!this.boundary) {
			this.boundary = call;
			this.cause = cause;
		}
		throw new ReplayBoundaryError(call, cause);
	}
}

/** Whether header is "Bearer <token>", compared in constant time. */
function bearer(header: string | null, token: string): boolean {
	const digest = (s: string) => createHash('sha256').update(s).digest();
	return timingSafeEqual(digest(header ?? ''), digest(`Bearer ${token}`));
}

/**
 * A function's entry for a scheduler that calls it, not over HTTP (e.g.
 * AWS Lambda from EventBridge Scheduler, ADR 0053): each call makes a
 * Kairo (started, suspend mode), ticks, and closes it. Returns when
 * something is next to do.
 */
export function tickHandler(make: () => Promise<Kairo>): () => Promise<{ next: number | null }> {
	return async () => {
		const k = await make();
		try {
			return { next: await k.tick() };
		} finally {
			await k.close();
		}
	};
}

/** A result as actions over HTTP(S) send it (ADR 0052). */
interface Wire {
	output?: unknown;
	error?: string;
	retryable?: boolean;
	weight?: number;
	retry_after_ms?: number;
	error_type?: string;
	wait?: { until: number; output?: unknown };
}

function fromWire(w: Wire): Result {
	if (typeof w !== 'object' || w === null) throw new Error('not a result');
	const weight = Number.isSafeInteger(w.weight) && (w.weight ?? -1) >= 0 ? w.weight : undefined;
	const retryAfter = w.retryable && Number.isSafeInteger(w.retry_after_ms) && (w.retry_after_ms ?? 0) > 0 ? w.retry_after_ms : undefined;
	if (w.error !== undefined) return { error: String(w.error), retryable: !!w.retryable, ...(weight !== undefined ? { weight } : {}),
		...(retryAfter !== undefined ? { retryAfter, rateLimited: true } : {}), ...(w.error_type ? { errorType: w.error_type } : {}) };
	if (w.wait) return { wait: { until: Number(w.wait.until), output: w.wait.output ?? null }, ...(weight !== undefined ? { weight } : {}) };
	return { output: w.output ?? null, ...(weight !== undefined ? { weight } : {}) };
}

/** Milliseconds of a duration such as "300ms", "5s", "5m", "1h". */
function durationMs(d: string | undefined): number | undefined {
	const m = d ? /^(\d+(?:\.\d+)?)(ms|s|m|h)$/.exec(d) : null;
	if (!m) return undefined;
	return Number(m[1]) * { ms: 1, s: 1000, m: 60_000, h: 3_600_000 }[m[2] as 'ms' | 's' | 'm' | 'h'];
}

/** JSON with object keys sorted: equal values, equal text. */
function canonical(v: unknown): string {
	if (Array.isArray(v)) return '[' + v.map(canonical).join(',') + ']';
	if (v && typeof v === 'object') {
		const o = v as Record<string, unknown>;
		return '{' + Object.keys(o).filter((k) => o[k] !== undefined).sort().map((k) => JSON.stringify(k) + ':' + canonical(o[k])).join(',') + '}';
	}
	return JSON.stringify(v ?? null);
}

/** The "_kairo_signal" a wait's outcome keeps, so a retry with the same ID finds it (ADR 0071; issue #102). */
function signalMeta(id: string, early: boolean, onlyIfWaiting: boolean): { id: string; early: boolean; only_if_waiting: boolean } {
	return { id, early, only_if_waiting: onlyIfWaiting };
}

function recordedSignal(output: unknown, payload: unknown, signalId: string, onlyIfWaiting: boolean): boolean | undefined {
	if (!output || typeof output !== 'object') return undefined;
	const row = output as { payload?: unknown; _kairo_signal?: { id?: unknown; early?: unknown; only_if_waiting?: unknown } };
	const meta = row._kairo_signal;
	if (!meta || meta.id !== signalId) return undefined;
	if (canonical(row.payload) !== canonical(payload) || !!meta.only_if_waiting !== onlyIfWaiting)
		throw new Error(`logical signal id ${JSON.stringify(signalId)} conflicts with its recorded outcome`);
	return !!meta.early;
}

export class Kairo {
	readonly backend: Backend;
	private readonly opts: KairoOptions;
	private readonly actions = new Map<string, ActionDef>();
	private readonly workflows = new Map<string, WorkflowDef>();
	private readonly replayDrives = new WeakMap<Context, ReplayDrive>();
	private readonly planned = new Set<string>();
	private readonly driving = new Set<AbortController>();
	private readonly driveIdleWaiters = new Set<() => void>();
	private readonly drivingById = new Map<string, AbortController>();
	private readonly cancelRequests = new Map<string, { done: Promise<boolean>; finish: (settled: boolean) => void }>();
	private readonly treeCancellations = new Map<string, number>();
	readonly suspend: boolean;
	/**
	 * Workflows being driven here, by driveKey (the run of the id of a
	 * generation, ADR 0097), and by how many drives; suspend mode: those to
	 * drive again after.
	 */
	private readonly drivingIds = new Map<string, number>();
	private readonly redriving = new Set<string>();
	private readonly again = new Set<string>();
	private readonly redrives = new Set<Promise<void>>();
	private stopHook?: () => void;
	/** Closing: calls interrupted now go on in kairo, to be resumed (not cancelled). */
	private closing = false;
	/** Draining (drain): no new call starts here. */
	private draining = false;
	/** The embedded runtime, when that is the backend (drive leases, ADR 0059). */
	private readonly rt?: Embedded;
	/** Wait mode: workflows driven in the background here (by driveKey). */
	private readonly owned = new Set<string>();
	/** What close waits for: those drives, and what else writes with no caller to wait for it (hold). */
	private readonly background = new Set<Promise<void>>();
	/** Ends with the process (close): what waits in it stops. */
	private readonly life = new AbortController();
	/** Wait mode: the sweep, once a lease period, of what stopped processes left (ADR 0059). */
	private sweepTimer?: ReturnType<typeof setInterval>;
	private ownerTimer?: ReturnType<typeof setInterval>;
	/** Wait mode: callers waiting in result() (run() included); the sweep keeps the process alive while there are any. */
	private awaiting = 0;
	private sweeping?: Promise<void>;
	/** Limits (ADR 0059): steps at once in this process (embedded), and by destination. */
	private slots?: Slots;
	private readonly limits = new Map<string, Limiter>();
	private readonly logger: Logger;
	/** The clock (unix ms): the embedded runtime's (EmbeddedOptions.now), or Date.now. */
	private readonly clock: () => number;
	/** Tick drains process-wide work; concurrent callers take turns. */
	private tickTail = Promise.resolve();
	private readonly metrics?: MetricEmitter;
	private readonly maxBodyBytes: number;

	constructor(opts: KairoOptions = {}) {
		this.opts = opts;
		this.maxBodyBytes = normalizeMaxBody(opts.maxBodyBytes);
		this.metrics = opts.metrics ? new MetricEmitter(opts.metrics) : undefined;
		this.backend =
			opts.backend ?? new HttpBackend({ url: opts.url, worker: opts.worker, token: opts.token, concurrency: opts.concurrency });
		if (this.backend instanceof HttpBackend && this.metrics) this.backend.setMetrics(this.metrics);
		this.suspend = opts.mode === 'suspend';
		if (this.suspend && !(this.backend as Backend).idle && !(this.backend instanceof HttpBackend))
			throw new Error('suspend mode needs the embedded backend or kairod');
		const rt = (this.backend as { runtime?: unknown }).runtime;
		if (rt instanceof Embedded) {
			this.rt = rt;
			if (opts.logger) rt.logger = opts.logger;
			if (opts.observe) rt.observer = opts.observe;
			// Before start, too: a workflow may be run by then.
			rt.leaseParents = this.suspend;
			rt.drivesHeld = () => [...this.drivingIds.keys()].map((key) => key.slice(0, key.lastIndexOf('\0')));
			// A process that lost its liveness mark may have had its work taken
			// up already: it stops, as a process that stops (ADR 0086).
			rt.onLost = () => {
				if (this.closing) return;
				this.logger.warn('kairo: this process lost its liveness mark; it stops', {});
				void this.close();
			};
			// A real step's intent goes with its dispatch only if it passes its
			// limits at once; one that waits records it once it passes (ADR 0085).
			rt.admitNow = (runId, gen, c) => this.admitNow(runId, gen, c);
			rt.unadmit = (runId, gen, c) => this.unadmit(runId, gen, c);
		}
		this.logger = opts.logger ?? this.rt?.logger ?? consoleLogger;
		const rtNow = this.rt?.now;
		this.clock = rtNow ? () => rtNow() : Date.now;
	}

	/** Measurements dropped before delivery, and sink failures. */
	get metricStats(): { dropped: number; failed: number } {
		return { dropped: this.metrics?.dropped ?? 0, failed: this.metrics?.failed ?? 0 };
	}

	defineAction<I, O>(name: string, def: ActionDef<I, O>): void {
		if (name.startsWith('kairo.')) throw new Error(`action ${name}: names beginning with "kairo." are kairo's`);
		if (def.url) checkURL(def.url, def.allowInsecure ?? this.opts.allowInsecure);
		this.actions.set(name, def);
	}

	/** Declares a workflow, or one of its versions (ADR 0060). */
	workflow<I, O>(name: string, fn: WorkflowFn<I, O>, opts: WorkflowOptions = {}): void {
		let d = this.workflows.get(name);
		if (!d) this.workflows.set(name, (d = { versions: new Map(), current: '', currents: 0 }));
		const version = opts.version ?? '';
		if (!opts.draining) {
			d.current = version;
			d.currents++;
		}
		d.versions.set(version, fn);
	}

	/** Workflow name's function at version (undefined: not here). */
	private fnFor(name: string, version: string): WorkflowFn | undefined {
		return this.workflows.get(name)?.versions.get(version);
	}

	/** The version new runs of workflow name start with (undefined: no such workflow). */
	private currentVersion(name: string): string | undefined {
		const d = this.workflows.get(name);
		return d && d.currents > 0 ? d.current : undefined;
	}

	/** Registers the actions and their plans, and starts running the actions' steps. */
	async start(): Promise<void> {
		for (const [name, d] of this.workflows) {
			if (d.currents !== 1) throw new Error(`workflow ${name}: ${d.currents} current versions (one, the others draining)`);
		}
		for (const [name, def] of this.actions) {
			if (def.sharedLimits && def.async) throw new Error(`action ${name}: sharedLimits does not support asynchronous URL actions`);
			if (def.sharedLimits && (!this.rt || !this.rt.supportsSharedRates))
				throw new Error(`action ${name}: sharedLimits needs an embedded runtime with a shared-rate Store`);
			if (def.sharedLimits) for (const [label, value] of [['rate', def.rate], ['weightRate', def.weightRate]] as const)
				if (value !== undefined && (!Number.isSafeInteger(value) || value < 0)) throw new Error(`action ${name}: shared ${label} must be a non-negative safe integer`);
		}
		const specs: NodeSpec[] = [...this.actions].map(([action, def]) => ({
			action,
			effect: def.effect ?? 'real',
			destination_from: '$kairo_destination',
			...(def.timeout ? { timeout: def.timeout } : {}),
			...(def.destination ? { destination: def.destination } : {}),
			...(def.maxAttempts ? { max_attempts: def.maxAttempts } : {}),
			...(def.backoff ? { backoff: def.backoff } : {}),
		}));
		for (const action of Object.values(BUILTIN)) specs.push({ action, effect: 'unprotected' });
		if ([...this.actions.values()].some((d) => d.url)) {
			if (!this.opts.secret) throw new Error('actions with a url need secret');
			if (this.backend instanceof HttpBackend) {
				this.backend.callbackActions = [...this.actions].filter(([, d]) => d.url).map(([name]) => name);
			} else {
				if (!this.opts.callbackUrl) throw new Error('actions with a url need callbackUrl with the embedded runtime');
				checkURL(this.opts.callbackUrl, this.opts.allowInsecure);
				if (!this.backend.complete) throw new Error('actions with a url need the embedded backend or kairod');
			}
		}
		for (const [name, def] of this.actions) {
			if (!def.limit && !def.rate && !def.weightRate && !def.sharedLimits) continue;
			// Actions of one destination share its limits: the strictest.
			const key = def.destination || name;
			let l = this.limits.get(key);
			if (!l) this.limits.set(key, (l = new Limiter()));
			l.declare({ concurrency: def.limit, requestsPerMinute: def.rate, weightPerMinute: def.weightRate, shared: def.sharedLimits });
		}
		// kairod's worker limits its own tasks.
		if (this.rt && this.opts.concurrency) this.slots = new Slots(this.opts.concurrency);
		// The embedded runtime observes the steps it runs; with kairod, the worker's are observed here.
		const observer = this.rt ? undefined : this.opts.observe;
		await this.backend.start(specs, observer ? (task, ctx) => this.serveObserved(observer, task, ctx) : (task, ctx) => this.serve(task, ctx));
		for (const { action } of specs) await this.plan(PLAN_CALL + action, { kind: 'step', id: 'call', action,
			input: { in: '$input.in', $kairo_destination: '$input.destination' } });
		await this.plan(WORKFLOW_PLAN.name, WORKFLOW_PLAN.root, WORKFLOW_PLAN.vars);
		const rt = this.rt;
		if (rt) {
			rt.lostDrive = (l) => this.lostDrive(l);
			// In wait mode the root's drive reaches the child: driving its parent (or
			// it) on its own would mark it reached without its parent's replay (issue
			// #193). In suspend mode each workflow is driven on its own.
			rt.wakeTree = (parent, root) => this.redrive(this.suspend ? parent : root);
			rt.planFor = waitPlan;
		}
		if (this.suspend && rt) {
			// A call that settles drives its workflow on (its id is the
			// workflow's id, "/", the call's key).
			this.stopHook = this.backend.onSettled!((r, read) => {
				const i = r.run_id.lastIndexOf('/');
				if (i > 0 && !read) this.redrive(r.run_id.slice(0, i));
			});
		} else if (rt) {
			// Wait mode: a resident process takes up, once a lease period, what
			// processes that stopped left (ADR 0059): their workflows, steps and
			// timers. One timer for the process, not one for each run; it does
			// not keep the process alive by itself.
			const sweep = () => {
				if (this.sweeping || this.closing) return;
				this.sweeping = (async () => {
					try {
						if (!this.draining) await rt.tick(); // draining: left to other processes
						await rt.recheck();
					} catch (e) {
						// Again next time.
						if (!this.closing) this.logger.warn('kairo: sweeping', { err: e });
					} finally {
						this.sweeping = undefined;
					}
				})();
			};
			sweep();
			this.sweepTimer = setInterval(sweep, rt.lease);
			this.sweepTimer.unref?.();
			// Between sweeps: owners whose mark is gone have their work taken
			// up at once, without waiting for their leases (ADR 0086).
			this.ownerTimer = setInterval(() => {
				if (this.closing || this.draining) return;
				this.hold(rt.checkOwners()).then((took) => took && sweep(), (e) => this.logger.warn('kairo: checking owners', { err: e }));
			}, rt.ownerCheckMs);
			this.ownerTimer.unref?.();
		}
	}

	/**
	 * Stops serving actions and driving workflows, as a process that stops
	 * does: the workflows it drove stay unfinished in kairo, to be resumed.
	 * Embedded: no real step starts from now on, but one whose intent is
	 * recorded already; that one always does, told to stop. The handlers and
	 * workflow functions still running are left behind, however long they
	 * take (drain waits for the handlers), and what they come to is not
	 * recorded. Nothing here writes in the background once this returns; a
	 * run, signal or tick the application called is not waited for.
	 */
	async close(): Promise<void> {
		this.closing = true;
		this.rt?.stop();
		this.stopHook?.();
		clearInterval(this.sweepTimer);
		clearInterval(this.ownerTimer);
		this.life.abort();
		for (const a of this.driving) a.abort();
		// The drives here end; their leases are left expired, for another
		// process to take up (ADR 0059).
		await Promise.allSettled([...this.background, ...this.redrives, this.sweeping]);
		await this.backend.close();
	}

	/**
	 * Stops this process at the edges of its steps, before close: no new
	 * step starts here (a workflow driven here stops at its next call, to
	 * go on where it is driven next; timers and sweeps are left to a tick
	 * here or elsewhere), and the steps already running run to their end
	 * and have their outcomes recorded. Returns once they have; a signal
	 * that aborts first throws StoppedError, and close then stops what
	 * still runs, as a process that stops (a real step then waits for
	 * review in the next process). After drain, close.
	 */
	async drain(opts: { signal?: AbortSignal } = {}): Promise<void> {
		const started = this.metrics ? performance.now() : 0;
		this.metrics?.emit({
			name: MetricName.drainStartingTasks,
			kind: 'histogram',
			unit: '{task}',
			value: this.backend instanceof HttpBackend ? this.backend.inflight : 0,
		});
		this.metrics?.emit({ name: MetricName.drainStartingDrives, kind: 'histogram', unit: '{drive}', value: this.driving.size });
		let outcome = 'failed';
		try {
			await this.drainInner(opts);
			outcome = 'completed';
		} catch (error) {
			if (opts.signal?.aborted || error instanceof StoppedError)
				outcome = opts.signal?.reason?.name === 'TimeoutError' ? 'timeout' : 'cancelled';
			else if ((error as Error)?.name === 'DrainUnsupportedError') outcome = 'unsupported';
			throw error;
		} finally {
			const labels = { outcome };
			this.metrics?.emit({ name: MetricName.drain, kind: 'counter', unit: '{event}', value: 1, labels });
			this.metrics?.emit({
				name: MetricName.drainDuration,
				kind: 'histogram',
				unit: 's',
				value: (performance.now() - started) / 1000,
				labels,
			});
		}
	}

	private async drainInner(opts: { signal?: AbortSignal } = {}): Promise<void> {
		const rt = this.rt;
		this.draining = true;
		rt?.drain();
		for (const a of this.driving) a.abort(); // stops at its next call; its drive lease is handed over
		const signal = opts.signal;
		const idle = rt ? rt.quiet() : (async () => {
			this.logger.info?.('kairo: draining kairod worker', {
				worker_tasks: this.backend instanceof HttpBackend ? this.backend.inflight : 0,
				workflow_drives: this.driving.size,
			});
			try {
				await Promise.all([this.backend.drain?.(signal), this.waitForDrives()]);
			} catch (e) {
				this.logger.warn('kairo: kairod worker drain stopped', { err: e });
				throw e;
			}
			this.logger.info?.('kairo: kairod worker drained');
		})();
		if (!signal) return idle;
		if (signal.aborted) throw new StoppedError('drain: stopped waiting for the steps running here');
		let stop!: () => void;
		const stopped = new Promise<never>((_, rej) => {
			stop = () => rej(new StoppedError('drain: stopped waiting for the steps running here'));
			signal.addEventListener('abort', stop, { once: true });
		});
		try {
			await Promise.race([idle, stopped]);
		} finally {
			signal.removeEventListener('abort', stop);
		}
	}

	/** Has close wait for p, which writes with no caller to wait for it. */
	private hold<T>(p: Promise<T>): Promise<T> {
		const ended: Promise<void> = p.then(() => {}, () => {}).finally(() => this.background.delete(ended));
		this.background.add(ended);
		return p;
	}

	private waitForDrives(): Promise<void> {
		if (this.driving.size === 0) return Promise.resolve();
		return new Promise((resolve) => this.driveIdleWaiters.add(resolve));
	}

	/**
	 * Suspend mode: takes up due timers and steps whose process stopped,
	 * drives on the workflows whose calls settle, and returns once that is
	 * done (call it from a scheduler). Returns when something is next to
	 * do (unix ms), or null.
	 */
	async tick(): Promise<number | null> {
		const previous = this.tickTail;
		let release!: () => void;
		this.tickTail = new Promise<void>((resolve) => {
			release = resolve;
		});
		await previous;
		try {
			return await this.tickOnce();
		} finally {
			release();
		}
	}

	private async tickOnce(): Promise<number | null> {
		if (this.backend instanceof HttpBackend) {
			this.backend.clearDue(this.clock());
			for (;;) {
				const claim = await this.backend.claimWorkflow(this.supportedWorkflows());
				if (!claim) break;
				const w = workflowOf(claim.run.input);
				if (!w) {
					await this.backend.releaseWorkflow(claim);
					continue;
				}
				try {
					await this.runAs(w.name, w.input, claim.run.run_id, claim.run.parent ? { id: claim.run.parent } : undefined, '', claim.run.generation ?? '');
					await this.backend.releaseWorkflow(claim);
				} catch (e) {
					await this.backend.releaseWorkflow(claim, releaseRetry(e));
					if (!(e instanceof Suspended) && !(e instanceof KairoError && e.status === 404) && !isWorkflowRetry(e)) throw e;
				}
			}
		} else {
			await this.backend.tick?.();
		}
		await this.settle();
		return this.wakeUp();
	}

	private supportedWorkflows(): Record<string, string[]> {
		return Object.fromEntries([...this.workflows].map(([name, d]) => [name, [...d.versions.keys()].sort()]));
	}

	/** Suspend mode: tells wake when something is next to do (ADR 0053); returns it. */
	private async wakeUp(): Promise<number | null> {
		if (!this.suspend) return null;
		const at = (await this.backend.nextWake?.()) ?? null;
		if (at !== null) await this.opts.wake?.(at);
		return at;
	}

	/** Returns once the work started here and the workflows driven on are done. */
	private async settle(): Promise<void> {
		for (;;) {
			await this.backend.idle?.();
			if (this.redrives.size === 0) {
				await this.backend.idle?.();
				if (this.redrives.size === 0) return;
			}
			await Promise.allSettled([...this.redrives]);
		}
	}

	/** Suspend mode: drives workflow id on (again, if it is being driven now). */
	private redrive(id: string): void {
		// Closing: nothing more is driven here (it would not be stopped).
		if (this.closing) return;
		if (this.redriving.has(id)) {
			this.again.add(id);
			return;
		}
		this.redriving.add(id);
		const p = (async () => {
			try {
				for (let more = true; more; ) {
					this.again.delete(id);
					const driving = await this.driveOn(id);
					// Ended, or asked again meanwhile, in one step: no request
					// falls between (issue #286). Driven here already, it goes on
					// as that drive ends (letDriveGo).
					if (driving && this.drivingIds.has(driving)) {
						this.again.add(id);
						more = false;
					} else more = (!!driving || this.again.has(id)) && !this.closing;
				}
			} finally {
				this.redriving.delete(id);
			}
		})();
		this.redrives.add(p);
		void p.finally(() => this.redrives.delete(p));
	}

	/**
	 * Drives workflow id on, for redrive. If a drive of its run is here already
	 * (this run's, not an earlier run's of the id, ADR 0097), it does not, and
	 * returns that run's key (driveKey).
	 */
	private async driveOn(id: string): Promise<string | undefined> {
		try {
			const info = await this.backend.get(id);
			const w = workflowOf(info.input);
			if (info.plan !== PLAN_WORKFLOW || finished(info) || !w) return undefined;
			const gen = await this.generationOf(id, info);
			if (this.drivingIds.has(driveKey(id, gen))) return driveKey(id, gen);
			await this.drive(id, gen, w.name, w.input, info.parent, 0);
		} catch {
			// Suspended again, failed (recorded), cancelled, of a version not
			// here, or the store failed: what settled is in the store, and a
			// tick takes it up. Or driven elsewhere: that process sees that a
			// run settled (ADR 0107).
		}
		return undefined;
	}

	/** Counts a drive of the run of id of generation gen here, until letDriveGo: a request to drive it on meanwhile is kept for its end. */
	private holdDrive(id: string, gen: string): void {
		const key = driveKey(id, gen);
		this.drivingIds.set(key, (this.drivingIds.get(key) ?? 0) + 1);
	}

	private letDriveGo(id: string, gen: string): void {
		const key = driveKey(id, gen);
		const n = (this.drivingIds.get(key) ?? 1) - 1;
		if (n > 0) {
			this.drivingIds.set(key, n);
			return;
		}
		this.drivingIds.delete(key);
		// Of a redrive that goes on by itself, or asked during this drive.
		if (this.again.has(id) && !this.redriving.has(id)) this.redrive(id);
	}

	/**
	 * Ends this process's drive lease on workflow id (Store.endDrive). One the
	 * store did not end is ended later, until the process closes: it would keep
	 * every other from driving the workflow on until it expires.
	 */
	private async endDrive(id: string, gen: string, token: number, resume: boolean): Promise<void> {
		try {
			await this.rt!.endDrive(id, token, gen, resume);
		} catch (err) {
			this.logger.warn('kairo: ending a drive lease', { workflow: id, err });
			this.later(this.rt!.lease / 3, () => this.endDrive(id, gen, token, resume));
		}
	}

	/**
	 * Suspend mode: drives workflow id, a child started from outside, on once
	 * the lease this process has, or handed over, expired: a tick would only
	 * end that, and leave it to who started it (ADR 0065).
	 */
	private driveLater(id: string): void {
		if (this.suspend) this.later(this.rt!.lease + 50, () => this.redrive(id));
	}

	/** Does fn ms from now, unless the process closes first. */
	private later(ms: number, fn: () => Promise<void> | void): void {
		setTimeout(() => {
			if (!this.closing) void this.hold(Promise.resolve(fn()));
		}, Math.max(ms, 10)).unref();
	}

	private async plan(name: string, root: unknown, vars?: Record<string, unknown>): Promise<void> {
		if (this.planned.has(name)) return;
		await this.backend.registerPlan({ name, root, ...(vars ? { vars } : {}) });
		this.planned.add(name);
	}

	/** serve, observed (kairod's worker). */
	private async serveObserved(observer: Observer, task: Task, ctx: TaskContext): Promise<Result> {
		const step = { runId: task.run_id, action: task.action, stepId: task.step_id, attempt: task.attempt };
		observe(observer, this.logger, this.clock, { kind: 'step.started', ...step });
		const began = performance.now();
		const res = await this.serve(task, ctx);
		observe(observer, this.logger, this.clock, {
			kind: 'step.finished',
			...step,
			status: stepStatus(res),
			...(res.error ? { error: res.error } : {}),
			duration: performance.now() - began,
		});
		return res;
	}

	/** Slots taken for real steps admitted as they were dispatched (ADR 0085), by run, its generation (ADR 0097), act and attempt. */
	private readonly admittedAtOnce = new Map<string, (result: Result) => void>();

	/** Whether the real step c of the run of runId of generation gen passes its limits at once; if so, its slots are taken for it. */
	private admitNow(runId: string, gen: string, c: CoreCommand): boolean {
		const def = this.actions.get(c.action ?? '');
		if (!def) return true; // no limits here: serve answers that there is no such action
		const finish = this.tryAdmit(c.destination || def.destination || c.action!, def);
		if (!finish) return false;
		this.admittedAtOnce.set(`${runId}\0${gen}\0${c.act}\0${c.attempt}`, finish);
		return true;
	}

	private unadmit(runId: string, gen: string, c: CoreCommand): void {
		const key = `${runId}\0${gen}\0${c.act}\0${c.attempt}`;
		const finish = this.admittedAtOnce.get(key);
		this.admittedAtOnce.delete(key);
		finish?.({});
	}

	private async serve(task: Task, ctx: TaskContext): Promise<Result> {
		const input = (task.input as { in?: unknown } | null)?.in;
		switch (task.action) {
			case BUILTIN.now:
				return { output: this.clock() };
			case BUILTIN.random:
				return { output: Math.random() };
			case BUILTIN.sleep:
				// Waits in kairo, not here (ADR 0045).
				return { wait: { until: this.clock() + Number((input as { ms: number }).ms), output: null } };
		}
		const def = this.actions.get(task.action);
		const atOnce = `${task.run_id}\0${task.generation ?? ''}\0${task.act}\0${task.attempt}`;
		let finish = this.admittedAtOnce.get(atOnce);
		this.admittedAtOnce.delete(atOnce);
		if (!def) {
			finish?.({});
			return { error: `no action ${task.action} here` };
		}
		if (!finish) {
			// Over a limit, the step waits here for a slot, leased (ADR 0059).
			try {
				finish = await this.admit(task.destination || def.destination || task.action, def, ctx.signal);
			} catch (e) {
				if (isWorkflowRetry(e)) return { dispatchError: e };
				return { error: `step of ${task.action} stopped waiting for a slot`, retryable: true, errorType: 'cancelled' };
			}
			// A real step dispatched without its intent: recorded now that it
			// passed, before it acts (ADR 0085, invariant 4).
			if (this.rt && def.effect !== 'unprotected') {
				let recorded: boolean;
				try {
					recorded = await this.rt.recordIntent(task.run_id, task.act, task.attempt, task.generation ?? '');
				} catch (e) {
					// The step of an earlier run of the id (ADR 0097): not to run.
					if (e instanceof StaleRunError) recorded = false;
					else {
						finish({});
						return { dispatchError: isWorkflowRetry(e) ? e : new WorkflowRetryError(`recording the intent of ${task.run_id}: ${(e as Error)?.message ?? e}`, { cause: e }) };
					}
				}
				if (!recorded) {
					// Cancelled meanwhile, or taken up elsewhere: not this attempt's to run.
					finish({});
					return { error: `step of ${task.action} is no longer dispatched here`, errorType: 'cancelled' };
				}
			}
		}
		let weight = 0;
		const taskContext: TaskContext = { ...ctx, setWeight: (n) => {
			if (!Number.isSafeInteger(n) || n < 0) throw new Error('step weight must be a non-negative integer');
			weight = n;
		} };
		let result: Result;
		try {
			const answer = (async (): Promise<Result> => (def.url ? this.callRemote(task, def, input) : { output: (await def.handler(input, taskContext)) ?? null }))();
			result = await (this.rt ? this.rt.untilClosed(answer, () => new UnknownOutcomeError('the process closed before the step ended')) : answer);
		} catch (e) {
			result = failure(e);
		}
		if (result.weight === undefined && weight > 0) result = { ...result, weight };
		finish(result);
		return result;
	}

	/**
	 * Waits for a step of action to be let run (ADR 0059): its
	 * destination's slot and turn, then the process's slot. Returns what
	 * gives the slots back.
	 */
	private async admit(destination: string, def: ActionDef, signal: AbortSignal): Promise<(result: Result) => void> {
		const held: Slots[] = [];
		const releaseSlots = () => {
			for (const s of held.splice(0)) s.give();
		};
		let limits: DestinationLimits = { concurrency: def.limit, requestsPerMinute: def.rate, weightPerMinute: def.weightRate, shared: def.sharedLimits };
		if (this.opts.destinationLimits) {
			const dynamic = this.opts.destinationLimits(destination);
			limits = {
				concurrency: stricter(limits.concurrency, dynamic.concurrency),
				requestsPerMinute: stricter(limits.requestsPerMinute, dynamic.requestsPerMinute),
				weightPerMinute: stricter(limits.weightPerMinute, dynamic.weightPerMinute),
				shared: !!limits.shared || !!dynamic.shared,
			};
		}
		let limiter = this.limits.get(destination);
		if (!limiter) this.limits.set(destination, (limiter = new Limiter()));
		limiter.declare({ concurrency: def.limit, requestsPerMinute: def.rate, weightPerMinute: def.weightRate, shared: def.sharedLimits });
		limits = limiter.resolve(limits);
		const shared = { ...limits };
		if (limits.shared) {
			if (!this.rt?.supportsSharedRates) throw new Error('shared destination limits need an embedded runtime with a shared-rate Store');
			for (const [label, value] of [['requestsPerMinute', limits.requestsPerMinute], ['weightPerMinute', limits.weightPerMinute]] as const)
				if (value !== undefined && (!Number.isSafeInteger(value) || value < 0)) throw new Error(`shared ${label} must be a non-negative safe integer`);
			for (;;) {
				const wait = await this.rt.admitDestination({ destination, requestsPerMinute: limits.requestsPerMinute, weightPerMinute: limits.weightPerMinute });
				if (wait <= 0) break;
				await new Promise<void>((resolve, reject) => {
					const timer = setTimeout(done, wait);
					const stopped = () => done(signal.reason ?? new Error('stopped'));
					function done(error?: unknown) {
						signal.removeEventListener('abort', stopped);
						clearTimeout(timer);
						if (error) reject(error); else resolve();
					}
					signal.addEventListener('abort', stopped, { once: true });
					if (signal.aborted) stopped();
				});
			}
			limits = { concurrency: limits.concurrency, shared: true };
		}
		let admitted = false;
		try {
			await limiter.admit(limits, signal);
			admitted = true;
			if (this.slots) {
				await this.slots.take(signal);
				held.push(this.slots);
			}
			return (result) => {
				releaseSlots();
				if (limits.shared) {
					limiter!.finish(0, 0);
					const actualWeight = result.weight ?? result.tokens ?? 0;
					result.sharedRate = { destination, requestsPerMinute: shared.requestsPerMinute, weightPerMinute: shared.weightPerMinute,
						weight: Number.isSafeInteger(actualWeight) && actualWeight >= 0 ? actualWeight : 0,
						retryAfter: result.retryable && !result.unknown ? Math.max(0, Math.ceil(result.retryAfter ?? 0)) : 0 };
				} else limiter!.finish(result.weight ?? result.tokens ?? 0,
					result.retryable && !result.unknown ? result.retryAfter ?? 0 : 0);
				this.retireLimiter(destination, limiter!);
			};
		} catch (e) {
			releaseSlots();
			if (admitted) limiter.finish(0, 0);
			throw e;
		}
	}

	/**
	 * admit, without waiting: the slots of a step that passes its limits at
	 * once, or undefined. Limits shared through the store are read there,
	 * so a step with them is never taken as passing at once.
	 */
	private tryAdmit(destination: string, def: ActionDef): ((result: Result) => void) | undefined {
		let limits: DestinationLimits = { concurrency: def.limit, requestsPerMinute: def.rate, weightPerMinute: def.weightRate, shared: def.sharedLimits };
		if (this.opts.destinationLimits) {
			const dynamic = this.opts.destinationLimits(destination);
			limits = {
				concurrency: stricter(limits.concurrency, dynamic.concurrency),
				requestsPerMinute: stricter(limits.requestsPerMinute, dynamic.requestsPerMinute),
				weightPerMinute: stricter(limits.weightPerMinute, dynamic.weightPerMinute),
				shared: !!limits.shared || !!dynamic.shared,
			};
		}
		let limiter = this.limits.get(destination);
		if (!limiter) this.limits.set(destination, (limiter = new Limiter()));
		limiter.declare({ concurrency: def.limit, requestsPerMinute: def.rate, weightPerMinute: def.weightRate, shared: def.sharedLimits });
		limits = limiter.resolve(limits);
		if (limits.shared) return undefined;
		if (!limiter.tryAdmit(limits)) return undefined;
		if (this.slots && !this.slots.tryTake()) {
			limiter.finish(0, 0);
			this.retireLimiter(destination, limiter);
			return undefined;
		}
		const slots = this.slots;
		const l = limiter;
		return (result) => {
			slots?.give();
			l.finish(result.weight ?? result.tokens ?? 0, result.retryable && !result.unknown ? result.retryAfter ?? 0 : 0);
			this.retireLimiter(destination, l);
		};
	}

	private retireLimiter(destination: string, limiter: Limiter): void {
		const after = limiter.idleAfter();
		if (after === null) return;
		if (after <= 0) {
			if (this.limits.get(destination) === limiter && limiter.idleAfter() === 0) this.limits.delete(destination);
			return;
		}
		const timer = setTimeout(() => this.retireLimiter(destination, limiter), after + 1);
		timer.unref?.();
	}

	/** Calls an action over HTTP(S) (ADR 0052). */
	private async callRemote(task: Task, def: ActionDef, input: unknown): Promise<Result> {
		let callback = task.callback?.url;
		if (callback === undefined && this.rt && this.opts.callbackUrl) {
			// The generation of the step's run goes in the URL, which the
			// action posts to as given (ADR 0097): an outcome applies to that
			// run only.
			const u = new URL(this.opts.callbackUrl);
			u.searchParams.set(CALLBACK_GENERATION, task.generation ?? '');
			callback = u.toString();
		}
		const body = JSON.stringify({
			run_id: task.run_id,
			step_id: task.step_id,
			act: task.act,
			attempt: task.attempt,
			action: task.action,
			input: input ?? null,
			idempotency_key: task.idempotency_key,
			destination: task.destination ?? '',
			callback,
		});
		const leaseMs = durationMs(def.timeout) ?? 15 * 60 * 1000;
		let res;
		try {
			res = await post(def.url!, body, {
				ca: this.opts.ca,
				timeoutMs: Math.min(leaseMs, 60_000),
				headers: { 'idempotency-key': task.idempotency_key, 'kairo-signature': sign(this.opts.secret!, body) },
				maxBodyBytes: this.maxBodyBytes,
			});
		} catch (e) {
			// It may have run: unknown (invariant 5).
			return { error: `calling ${def.url}: ${(e as Error).message}`, unknown: true, retryable: true, errorType: 'http' };
		}
		if (res.status === 202) {
			if (!callback) return { error: 'the async action did not receive a callback', unknown: true, retryable: true, errorType: 'unsupported' };
			return { pending: { owner: `remote:${def.url}`, leaseMs } };
		}
		if (res.status >= 200 && res.status < 300) {
			try {
				return fromWire(JSON.parse(res.body));
			} catch {
				return { error: `${def.url}: the answer is not JSON`, unknown: true, retryable: true, errorType: 'http' };
			}
		}
		if (res.status >= 400 && res.status < 500) return { error: `${def.url}: ${res.status} ${res.body.slice(0, 200)}`, errorType: `http_${res.status}` };
		return { error: `${def.url}: ${res.status}`, unknown: true, retryable: true, errorType: `http_${res.status}` };
	}

	/**
	 * Serves actions called over HTTP(S) and takes their outcomes (ADR
	 * 0052), as a fetch-style handler: POST <base>/action runs an action's
	 * handler here; POST <base>/callback applies an outcome to its run.
	 * Both are signed with secret. GET or POST <base>/tick, with
	 * "Authorization: Bearer <tickSecret>", is a scheduler's tick (ADR
	 * 0053): it answers {"next": <unix ms> | null}.
	 */
	fetchHandler(): (req: Request) => Promise<Response> {
		const json = (status: number, v: unknown) => {
			let body = JSON.stringify(v);
			if (Buffer.byteLength(body) > this.maxBodyBytes) {
				status = 502;
				body = JSON.stringify({ error: 'response body too large' });
			}
			return new Response(body, { status, headers: { 'content-type': 'application/json' } });
		};
		const handler = async (req: Request) => {
			if (new URL(req.url).pathname.endsWith('/tick')) {
				if (!this.opts.tickSecret || !this.suspend) return json(404, { error: 'no such path' });
				if (req.method !== 'GET' && req.method !== 'POST') return json(405, { error: 'GET or POST' });
				if (!bearer(req.headers.get('authorization'), this.opts.tickSecret)) return json(401, { error: 'bad token' });
				return json(200, { next: await this.tick() });
			}
			if (req.method !== 'POST') return json(405, { error: 'POST only' });
			if (!this.opts.secret) return json(500, { error: 'no secret configured' });
			let body: string;
			try {
				body = await readBody(req, this.maxBodyBytes);
			} catch (e) {
				if (e instanceof BodyTooLargeError) return json(413, { error: e.message });
				throw e;
			}
			try {
				verify(this.opts.secret, body, req.headers.get('kairo-signature'));
			} catch (e) {
				if (e instanceof SignatureError) return json(401, { error: e.message });
				throw e;
			}
			const path = new URL(req.url).pathname;
			const m = JSON.parse(body);
			if (path.endsWith('/callback')) {
				if (!this.backend.complete) return json(501, { error: 'no embedded runtime here' });
				// A callback without the generation (made before them) applies to
				// no run: its step's lease expires, and it is taken up (ADR 0097).
				const gen = new URL(req.url).searchParams.get(CALLBACK_GENERATION) ?? '';
				try {
					await this.backend.complete(m.run_id, m.act, m.attempt, fromWire(m.result), gen);
				} catch (e) {
					if (e instanceof StaleRunError) return json(404, { error: 'no such run: the outcome is for an earlier run of the id, or for none known' });
					throw e;
				}
				if (this.suspend) {
					await this.settle();
					await this.wakeUp();
				}
				return json(200, { ok: true });
			}
			if (!path.endsWith('/action')) return json(404, { error: 'no such path' });
			const def = this.actions.get(m.action);
			if (!def) return json(404, { error: `no action ${m.action} here` });
			const run = async (): Promise<{ wire: Wire; unknown: boolean }> => {
				let weight = 0;
				try {
					return toWire({ output: (await def.handler(m.input, { signal: new AbortController().signal, emit: () => {}, setWeight: (n) => {
						if (!Number.isSafeInteger(n) || n < 0) throw new Error('step weight must be a non-negative integer');
						weight = n;
					} })) ?? null, ...(weight > 0 ? { weight } : {}) });
				} catch (e) {
					const result = failure(e);
					return toWire(weight > 0 ? { ...result, weight } : result);
				}
			};
			if (!def.async) {
				// An unknown outcome: 502, which the caller takes as unknown.
				const { wire, unknown } = await run();
				return json(unknown ? 502 : 200, wire);
			}
			// Answer now; run after, and send the outcome to the callback.
			const work = (async () => {
				const { wire: result, unknown } = await run();
				if (unknown) return; // no callback: the lease expires and the step is taken up
				const cb = JSON.stringify({ run_id: m.run_id, act: m.act, attempt: m.attempt, result });
				checkURL(m.callback, this.opts.allowInsecure);
				await post(m.callback, cb, {
					ca: this.opts.ca,
					headers: { 'kairo-signature': sign(this.opts.secret!, cb) },
					maxBodyBytes: this.maxBodyBytes,
				});
			})().catch((e) => {
				// A lost callback: the lease expires and the step is taken up.
				this.logger.warn("kairo: an action's callback", { action: m.action, err: e });
			});
			this.opts.waitUntil?.(work);
			return json(202, { accepted: true });
		};
		Object.defineProperty(handler, 'maxBodyBytes', { value: this.maxBodyBytes });
		return handler;
	}

	/**
	 * Runs workflow name as execution id, or resumes it: calls that
	 * finished return their recorded results. Returns its result. In wait
	 * mode, with the embedded runtime, the workflow is driven in the
	 * background, by this process or by whichever process drives it now
	 * (ADR 0059): a signal that aborts throws StoppedError, and the
	 * workflow goes on. In suspend mode it is driven here until it waits:
	 * Suspended. meta is kept with a new workflow (RunInfo.meta, list).
	 */
	async run<O = any>(name: string, input: unknown, opts: { id?: string; meta?: Record<string, unknown>; signal?: AbortSignal; parent?: string } = {}): Promise<O> {
		let id = opts.id ?? '';
		try {
			const begun = await this.begin(name, input, opts.id, opts.meta, opts.parent, opts.signal);
			const { token, parent, gen, value } = begun;
			id = begun.id;
			if (this.suspend) {
				try {
					return (await this.drive(id, gen, name, value, parent, token)) as O;
				} catch (e) {
					if (e instanceof DrivenElsewhere) throw new Suspended(e.message);
					throw this.lostRun(id, e);
				}
			}
			// kairod: driven here, as the caller waits.
			if (!this.rt) return (await this.drive(id, gen, name, value, parent, 0)) as O;
			this.driveBackground(id, gen, name, value, parent, token);
			// The result of the run its start made or checked the request with
			// (gen), not that of a run of the id made after it (ADR 0097, 0099).
			return await this.awaitResult<O>(id, gen, opts.signal);
		} catch (e) {
			if (opts.signal?.aborted || this.draining || this.closing) throw new StoppedError(`workflow ${id}: stopped waiting for it`);
			throw e;
		} finally {
			await this.wakeUp();
		}
	}

	/**
	 * e, unless it says that the run a request made or was checked with (the
	 * run run went on with) is no longer the run of its id: it finished, and
	 * its tree was removed. Its result is then lost: no other run's is
	 * returned for it (ADR 0099).
	 */
	private lostRun(id: string, e: unknown): unknown {
		if (this.rt && e instanceof StaleRunError)
			return lostWorkflow(id, 'the run the request was made or checked with finished, and its tree was removed', e);
		return e;
	}

	/**
	 * Starts workflow name and returns its id once the start is recorded,
	 * without waiting for it (ADR 0059): result(id) gives its result, from
	 * any process. In wait mode it is driven in the background; in suspend
	 * mode it is driven here until it waits (what it comes to is recorded:
	 * nothing is thrown). The id is an idempotency key, as in run.
	 */
	async submit(name: string, input: unknown, opts: { id?: string; meta?: Record<string, unknown>; parent?: string } = {}): Promise<string> {
		const { id, token, parent, gen, value } = await this.begin(name, input, opts.id, opts.meta, opts.parent);
		if (!this.suspend) {
			this.driveBackground(id, gen, name, value, parent, token);
			return id;
		}
		await this.drive(id, gen, name, value, parent, token).catch(() => {});
		await this.wakeUp();
		return id;
	}

	/**
	 * Workflow id's result once it has finished. In wait mode it waits; a
	 * signal that aborts, or the process closing, throws StoppedError (the
	 * workflow goes on). In suspend mode it does not wait: Suspended while
	 * the workflow has not finished.
	 */
	async result<O = any>(id: string, opts: { signal?: AbortSignal } = {}): Promise<O> {
		if (this.suspend) {
			const info = await this.backend.get(id);
			if (!finished(info)) throw new Suspended(`workflow ${id} has not finished`);
			return done(id, info) as O;
		}
		return this.awaitResult<O>(id, '', opts.signal);
	}

	/**
	 * Wait mode: workflow id's result once it has finished. Embedded, with
	 * gen, of the run of id of that generation only (ADR 0097, 0099): another
	 * run of the id is not it, and its result is lost (ResultLostError).
	 */
	private async awaitResult<O>(id: string, gen: string, given?: AbortSignal): Promise<O> {
		const signal = given ? AbortSignal.any([given, this.life.signal]) : this.life.signal;
		let info: RunInfo;
		// The workflow may be driven by a process that stopped: the sweep
		// takes it up once its lease expires. Until then the sweep's timer
		// is all that is left to keep the process alive, so it does while
		// someone waits here (and only then: a script that waits for
		// nothing still ends without close).
		if (this.awaiting++ === 0) this.sweepTimer?.ref?.();
		try {
			info = this.rt && gen ? await this.rt.waitGen(id, gen, signal) : await this.backend.wait(id, signal);
		} catch (e) {
			if (signal.aborted) throw new StoppedError(`workflow ${id}: stopped waiting for it`);
			throw this.lostRun(id, e);
		} finally {
			if (--this.awaiting === 0) this.sweepTimer?.unref?.();
		}
		return done(id, info) as O;
	}

	/**
	 * Workflows started here or elsewhere (root runs: not child workflows,
	 * not calls), in the order they were created (ADR 0059, 0068).
	 */
	async list(opts: ListOptions = {}): Promise<RunInfo[]> {
		const ms = (t: number | Date | undefined) => (t instanceof Date ? t.getTime() : t);
		return this.backend.list({ ...opts, since: ms(opts.since), until: ms(opts.until) });
	}

	/** Runs made directly by id: calls, waits and child workflows. */
	async children(id: string): Promise<RunInfo[]> {
		return this.backend.children(id);
	}

	/**
	 * Workflow id's tree (it and every run under it: its calls, waits and
	 * child workflows), each run with its recorded events (ADR 0088): the
	 * attempts, their outcomes, steps whose process stopped. Only what was
	 * recorded; it changes nothing. The embedded runtime only.
	 */
	async progress(id: string): Promise<RunProgress> {
		if (!this.rt) throw new Error('reading progress needs the embedded runtime');
		const tree = await this.rt.tree(id);
		if (!tree) throw new KairoError(404, `no run ${id}`);
		return { root: id, runs: tree.map(({ info, events }) => ({ ...info, ...progressKind(info), events: events.map(runEvent) })) };
	}

	/**
	 * Evaluates an existing embedded code workflow using saved terminal call
	 * records only. It does not run actions or child workflows, advance waits,
	 * acquire a drive, or change any run.
	 */
	async replay(id: string, opts: { signal?: AbortSignal } = {}): Promise<ReplayResult> {
		if (!this.rt) throw new Error('record-only replay needs the embedded runtime');
		if (opts.signal?.aborted) throw new StoppedError(`replay ${id}: stopped`);
		const run = await this.backend.get(id, { input: true });
		if (run.plan !== PLAN_WORKFLOW) throw new Error(`run ${id} is not a code workflow`);
		const saved = workflowOf(run.input);
		if (!saved) throw new Error(`workflow ${id} has no saved workflow input`);
		const fn = this.fnFor(saved.name, saved.version);
		if (!fn) throw notHere(saved.name, saved.version);
		// With the call-id rule its start record keeps (ADR 0101); a version
		// unknown here, nothing is evaluated: the reason is the diagnostic.
		let rule: CallIdRule;
		try {
			rule = callIdRuleOf(id, run.input);
		} catch (e) {
			if (!(e instanceof CallIdRuleError)) throw e;
			return { run, calls: [], outcome: 'boundary', error: e };
		}
		// Of the run of id read now (its generation): records of a run of the
		// id made since are not mixed in (ADR 0097, 0099).
		const drive = new ReplayDrive(this.rt, id, generationsOf(run).generation);
		const signal = opts.signal ?? new AbortController().signal;
		const ctx = new Context(this, id, signal, undefined, undefined, '', rule);
		this.replayDrives.set(ctx, drive);
		let output: unknown;
		let error: unknown;
		let failed = false;
		// ctx stays the replay's for as long as it lives (replayDrives holds it
		// weakly): a branch the evaluation did not wait for, going on after
		// the replay returned, reaches only records, never the drive's path.
		try {
			output = await fn(ctx, saved.input);
		} catch (e) {
			error = e;
			failed = true;
		}
		// Parallel reads the evaluation did not wait for are answered first.
		await drive.settled();
		if (opts.signal?.aborted) throw new StoppedError(`replay ${id}: stopped`);
		if (drive.hasFatal) throw drive.fatal;
		if (drive.boundary) {
			return {
				run,
				calls: [...drive.calls],
				outcome: 'boundary',
				boundary: drive.boundary,
				error: new ReplayBoundaryError(drive.boundary, drive.cause),
			};
		}
		if (failed) return { run, calls: [...drive.calls], outcome: 'failed', error };
		return { run, calls: [...drive.calls], outcome: 'completed', output };
	}

	/**
	 * Makes workflow name's run as id (or finds it; id undefined: a new id).
	 * A new one is leased to this process to drive, in the same transaction:
	 * its token (0: it existed, or no leases here). gen: the embedded run's
	 * generation (ADR 0097), from the same transaction. Embedded, a run of
	 * the id found is checked with this request first, in the transaction
	 * that finds it (ADR 0099): refused, nothing of it changes. value is the
	 * input as its JSON text (made once) reads; a run found is driven with
	 * its own input, not this one (runAs reads it from its row).
	 */
	private async begin(
		name: string,
		input: unknown,
		id: string | undefined,
		meta?: Record<string, unknown>,
		requestedParent?: string,
		signal?: AbortSignal,
	): Promise<{ id: string; token: number; parent?: string; gen: string; value: unknown }> {
		const version = this.currentVersion(name);
		if (version === undefined) throw new Error(`no workflow ${name}`);
		// The input is made JSON once: the run's row keeps this text, and its
		// digest is of it (ADR 0099). An input with no canonical form is not
		// submitted.
		const text = jsonText(input);
		const value = JSON.parse(text) as unknown;
		const rt = this.rt;
		// The request a run of the id was started for is checked with this one
		// (ADR 0099): with the JSON text the run's input keeps, not the call
		// ids' rounded form.
		const request = rt ? newRequest(REQUEST_WORKFLOW, name, null, text) : undefined;
		await this.plan(WORKFLOW_PLAN.name, WORKFLOW_PLAN.root, WORKFLOW_PLAN.vars);
		const data = workflowInput(name, version, exactValue(text), !!requestedParent);
		// Made under the parent run of now (ADR 0097): its generation also goes
		// on the drive lease the parent gets when this one settles. Read only:
		// a parent made before generations is given one only if a run is to be
		// made under it, not for a request a run there now refuses (ADR 0099).
		let parentGen = '';
		let needParentGen = false;
		if (requestedParent && rt) {
			const p = await rt.row(requestedParent);
			if (p) [parentGen, needParentGen] = [p.generation ?? '', !p.generation];
		} else if (requestedParent && this.backend instanceof HttpBackend) {
			// Attached under the parent run of now (ADR 0103); a parent that is
			// not there is refused by kairod.
			try {
				parentGen = (await this.backend.get(requestedParent)).generation ?? '';
			} catch (e) {
				if (!(e instanceof KairoError && e.status === 404)) throw e;
			}
		}
		const generated = id === undefined;
		for (let attempt = 0; attempt < (generated ? GENERATED_ID_ATTEMPTS : 1); attempt++) {
			const runId = id ?? randomUUID();
			const token = rt || this.backend instanceof HttpBackend ? newToken() : 0;
			const start: RunStart = {
				runId,
				vars: { started_at: this.clock() },
				workflow: name,
				...(requestedParent ? { parent: requestedParent, guardParent: true } : {}),
				...(parentGen ? { parentGen } : {}),
				...(meta ? { meta } : {}),
				...(token ? { drive: token } : {}),
				...(signal ? { signal } : {}),
				// A generated id found taken is another's: tried again, not checked.
				...(rt ? { request, check: !generated, submitted: true, needParentGen } : {}),
			};
			let started: Awaited<ReturnType<Backend['run']>>;
			try {
				try {
					started = await this.backend.run(PLAN_WORKFLOW, data, start);
				} catch (e) {
					if (!(e instanceof ParentGenNeededError)) throw e;
					// No run of the id: the parent is given its generation, and the
					// run made under it.
					start.parentGen = await rt!.ensureGeneration(requestedParent!);
					start.needParentGen = false;
					started = await this.backend.run(PLAN_WORKFLOW, data, start);
				}
			} catch (e) {
				// The parent's id was used again meanwhile.
				if (e instanceof StaleRunError && requestedParent) throw new ParentUnavailableError(`parent ${requestedParent}: it was started again`, { cause: e });
				throw e;
			}
			if (generated && started.existing) continue;
			// Of the run made or found: the embedded runtime's (ADR 0097), or
			// kairod's (ADR 0103). Its result is that run's, not a later run's of
			// the id.
			const gen = started.generation ?? '';
			if (!started.existing) return { id: runId, token, parent: requestedParent, gen, value };
			let info: RunInfo;
			try {
				// The run checked, not one of the id made since (ADR 0097, 0099).
				info = rt ? await rt.getGen(runId, gen) : await this.backend.get(runId);
			} catch (e) {
				throw this.lostRun(runId, e);
			}
			if (!rt) this.ofKairodGen(runId, info, gen);
			// Joining a run is to drive it: one unfinished of a call-id rule
			// version unknown here is refused at once, in either mode, and
			// nothing of it is written (ADR 0101). Finished, its result is
			// given; a read-only wait for it (result) still waits.
			if (!finished(info)) callIdRuleOf(runId, info.input);
			const parent = info.parent;
			if (requestedParent && requestedParent !== parent)
				throw new ParentUnavailableError(`parent ${requestedParent}: run ${runId} already belongs to parent ${JSON.stringify(parent ?? '')}`);
			if (parent && !finished(info)) {
				let p: RunInfo;
				try {
					p = await this.backend.get(parent);
				} catch (e) {
					if (e instanceof KairoError && e.status === 404) throw new ParentUnavailableError(`parent ${parent}: it does not exist`);
					throw e;
				}
				if (p.plan !== PLAN_WORKFLOW || !p.workflow) throw new ParentUnavailableError(`parent ${parent}: it is not a workflow`);
				if (finished(p)) throw new ParentUnavailableError(`parent ${parent}: it has finished`);
			}
			return { id: runId, token: 0, parent, gen: gen || (await this.generationOf(runId)), value };
		}
		throw new Error(`kairo: generating id: ${GENERATED_ID_ATTEMPTS} consecutive collisions`);
	}

	/**
	 * On kairod: throws ResultLostError unless info is of the run of id of
	 * generation gen ("": any), the run kairod made or checked the request
	 * with (ADR 0103, decision 2): another run of the id, made once that one
	 * finished and its id was free again, is not it.
	 */
	private ofKairodGen(id: string, info: RunInfo, gen: string): void {
		if (gen && (info.generation ?? '') !== gen) throw lostWorkflow(id, 'the run the request was made or checked with finished, and another run of its id was made since');
	}

	/**
	 * The generation of the run of id now, embedded (ADR 0097; "" on
	 * kairod): info's, if read, or given one first if it was made before
	 * generations.
	 */
	private async generationOf(id: string, info?: RunInfo): Promise<string> {
		if (!this.rt) return '';
		return (info && generationsOf(info).generation) || this.rt.currentGeneration(id);
	}

	/**
	 * Runs workflow id's function here, holding its drive lease (ADR 0059):
	 * token is the lease set with its start, or 0 to claim it now. What it
	 * leaves: nothing when it finished (the lease ends with it), no lease
	 * when it waits (suspend mode: what it waits for drives it on), an
	 * expired lease when it stopped otherwise (a tick takes it up).
	 *
	 * Embedded, gen is the generation of the run of id to drive ("": the run
	 * of id now). What the drive changes, it changes of that run only (ADR
	 * 0097); runAs checks it is the run of id now. On kairod, gen is the
	 * generation kairod gave ("": any): neither the result nor the drive of a
	 * later run of the id is this one's (ADR 0103).
	 */
	private async drive(id: string, gen: string, name: string, input: unknown, parent: string | undefined, token: number): Promise<unknown> {
		if (this.rt && !gen) gen = await this.rt.currentGeneration(id);
		this.holdDrive(id, gen);
		try {
			return await this.driveHeld(id, gen, name, input, parent, token);
		} finally {
			this.letDriveGo(id, gen);
		}
	}

	private async driveHeld(id: string, gen: string, name: string, input: unknown, parent: string | undefined, token: number): Promise<unknown> {
		const rt = this.rt;
		const remote = this.backend instanceof HttpBackend ? this.backend : undefined;
		if (remote) {
			const info = await this.backend.get(id, { input: true });
			this.ofKairodGen(id, info, gen);
			if (finished(info)) return done(id, info);
		}
		let claim: DriveClaim | undefined;
		try {
			claim = remote ? await remote.claimWorkflow(this.supportedWorkflows(), id, this.suspend ? 0 : 60_000) : undefined;
		} catch (e) {
			// Past kairod's retention: not driven, nothing failed (ADR 0105).
			// Reported as a stuck drive is; the caller can tell why (the cause).
			if (!(e instanceof ResumeExpiredError)) throw e;
			this.reportStuck(id, e);
			if (this.suspend) throw new Suspended(`workflow ${id}: suspended: ${e.message}`, { cause: e });
			throw new StoppedError(`workflow ${id}: stopped: ${e.message}`, { cause: e });
		}
		if (remote && !claim) throw new DrivenElsewhere(`workflow ${id} is driven by another process`);
		if (remote && claim && gen && (claim.run.generation ?? '') !== gen) {
			// Not the run kairod made or checked the request with: handed back.
			// That run gone, its result is lost; there still, the claim is the
			// stale one.
			await remote.releaseWorkflow(claim, true);
			this.ofKairodGen(id, await this.backend.get(id), gen);
			throw new StaleRunError(`kairo: the work is for an earlier run of the same id: workflow ${id}`);
		}
		let outside = !!parent; // started from outside: a child that starts with a drive of its own
		if (rt && token === 0) {
			const info = await rt.getGen(id, gen); // the run driven, not one of the id after it
			if (finished(info)) return done(id, info);
			const w = workflowOf(info.input);
			if (w && !this.fnFor(w.name, w.version)) throw notHere(w.name, w.version); // not claimed: another process's
			// Of a call-id rule version unknown here: not claimed, nothing of
			// it changed (ADR 0101); each drive of it stops so.
			try {
				callIdRuleOf(id, info.input);
			} catch (e) {
				if (e instanceof CallIdRuleError) throw this.ruleStopped(id, e);
				throw e;
			}
			token = newToken();
			outside = !!w?.externalParent;
			const claimed = await rt.claimDrive(id, token, gen).catch((e) => {
				if (outside) this.driveLater(id); // it may be claimed all the same
				throw e;
			});
			if (!claimed) throw new DrivenElsewhere(`workflow ${id} is driven by another process`);
		}
		rt?.driving(true);
		const drive: Drive | undefined = rt && { run: id, generation: gen, child: !!parent, over: false, unread: new Set() };
		try {
			return await this.runAs(name, input, id, parent ? { id: parent } : undefined, gen, claim?.run.generation ?? '', drive);
		} catch (err) {
			let e = err;
			if (drive) {
				drive.over = true;
				// Not a wait's alone: Promise.allSettled may hide what else ended it.
				if (e instanceof Suspended && isWorkflowRetry(drive.failed)) e = drive.failed;
			}
			if ((this.draining || this.closing) && remote && claim) {
				await remote.releaseWorkflow(claim, true);
				claim = undefined;
				throw new StoppedError(`workflow ${id}: not driven here any more`, { cause: e });
			}
			if (isWorkflowRetry(e)) {
				if (remote && claim) {
					const retry = releaseRetry(e);
					await remote.releaseWorkflow(claim, retry);
					claim = undefined;
					// A drive that stopped as such was reported (run.stuck): it is
					// not retried, and is not logged as if it were.
					if (retry) this.logger.warn('kairo: retrying a workflow after a transient error', { workflow: id, err: e });
					if (this.suspend) {
						const r = stopOf(e);
						if (r) throw new Suspended(`workflow ${id}: suspended: ${r.message}`, { cause: r });
						throw new Suspended(`workflow ${id}: suspended after a transient error`, { cause: e });
					}
					if (!retry) throw new StoppedError(`workflow ${id}: stopped: ${(e as Error).message}`, { cause: e });
					throw new StoppedError(`workflow ${id}: stopped for a transient error`, { cause: e });
				}
				if (!rt) {
					this.logger.warn('kairo: retrying a workflow after a transient error', { workflow: id, err: e });
					throw new StoppedError(`workflow ${id}: stopped for a transient error`, { cause: e });
				}
				const retry = rt.retryDrive(id, token, gen);
				await retry.done.catch((err) => this.logger.warn('kairo: handing over a workflow for retry', { workflow: id, err }));
				if (releaseRetry(e) && outside) this.driveLater(id);
				if (releaseRetry(e)) this.logger.warn('kairo: retrying a workflow after a transient error', { workflow: id, err: e, retryAt: retry.at });
				if (this.suspend) {
					// Stopped at a call or child made for another request (ADR
					// 0099), a child of a call-id rule unknown here (ADR 0101),
					// or a call's result lost: the caller can tell why (the
					// Suspended's cause).
					const r = stopOf(e);
					if (r) throw new Suspended(`workflow ${id}: suspended: ${r.message}`, { cause: r });
					throw new Suspended(`workflow ${id}: suspended after a transient error`, { cause: e });
				}
				throw e;
			}
			if (drive) {
				// Suspended, not having read a run it was to read: driven again,
				// as if that run had settled during it (token 0 is not its own).
				const missed = e instanceof Suspended && drive.unread.size > 0;
				if (missed) this.again.add(id);
				// Beside another drive of it here, which has the lease from now
				// on, or had it: the token tells what settled during the later one.
				const beside = this.suspend && this.drivingIds.get(driveKey(id, gen))! > 1;
				await this.endDrive(id, gen, missed ? 0 : token, missed || beside || !!drive.failed || !(e instanceof Suspended));
			}
			if (remote && claim) {
				await remote.releaseWorkflow(claim, e instanceof StoppedError);
				claim = undefined;
			}
			throw e;
		} finally {
			rt?.driving(false);
			if (remote && claim) await remote.releaseWorkflow(claim);
		}
	}

	/**
	 * Wait mode: drives workflow id in the background, unless this process
	 * drives it already. gen: the generation of the run of id (ADR 0097): a
	 * drive here of an earlier run of the id does not keep it from being
	 * driven.
	 */
	private driveBackground(id: string, gen: string, name: string, input: unknown, parent: string | undefined, token: number): void {
		const key = driveKey(id, gen);
		if (this.owned.has(key) || this.closing) return;
		this.owned.add(key);
		void this.hold(this.drive(id, gen, name, input, parent, token)
			.then(
				() => {},
				(e) => {
					// Stopped, cancelled, driven elsewhere, of a version not here,
					// or of an earlier run of the id (logged where it was found):
					// nothing to do here.
					if (e instanceof DrivenElsewhere || e instanceof StoppedError || e instanceof CancelledError || e instanceof StaleRunError) return;
					if (isWorkflowRetry(e)) return;
					if (e instanceof KairoError && e.status === 404) return;
					this.logger.warn('kairo: driving a workflow', { workflow: id, err: e });
				},
			)
			.finally(() => this.owned.delete(key)));
	}

	/**
	 * What a drive of workflow id stops with, its start record keeping a
	 * call-id rule version unknown here (ADR 0101): nothing of the run
	 * changed, and each drive of it stops so (suspend mode: Suspended; else
	 * as for a transient error).
	 */
	private ruleStopped(id: string, e: CallIdRuleError): Error {
		this.reportStuck(id, e);
		if (this.suspend) return new Suspended(`workflow ${id}: suspended: ${e.message}`, { cause: e });
		return new WorkflowRetryError(e.message, { cause: e });
	}

	/** Takes up workflow l.run, whose driver stopped: its drive lease expired (ADR 0059). */
	private async lostDrive(l: LeaseRow): Promise<void> {
		const rt = this.rt!;
		let info: RunInfo | undefined;
		try {
			info = await this.backend.get(l.run);
		} catch (e) {
			if (!(e instanceof KairoError && e.status === 404)) throw e;
		}
		if (!info || info.plan !== PLAN_WORKFLOW || finished(info) || generationsOf(info).generation !== (l.generation ?? '')) {
			// Nothing left to drive; or the lease is an earlier run's of the id
			// (ADR 0097).
			await rt.endDrive(l.run, l.attempt, l.generation ?? '', false, l.owner);
			return;
		}
		const w = workflowOf(info.input);
		if (!w) return;
		if (w.externalParent && !settledInDrive(l)) {
			// An external re-submission is this workflow's replay reach. A lease
			// left for a run that settled during a drive is not one that only
			// expired: had the drive ended before, the process the run settled in
			// would have driven it on (ADR 0107).
			await rt.endDrive(l.run, l.attempt, l.generation ?? '', false, l.owner);
			return;
		}
		if (!this.fnFor(w.name, w.version)) throw notHere(w.name, w.version); // another process's
		if (this.suspend) {
			this.redrive(l.run);
			return;
		}
		this.driveBackground(l.run, l.generation ?? '', w.name, w.input, info.parent, 0);
	}

	/**
	 * Sends a signal to the first wait for it in workflow id that has not
	 * received one. A wait the workflow has not reached yet receives it when
	 * it does (ADR 0059, 0071): signals of one name go to its waits in order.
	 */
	async signal(id: string, name: string, payload: unknown = null): Promise<void> {
		await this.sendSignal(id, name, payload);
	}

	/**
	 * Atomically sends a signal and reports which wait accepted it.
	 * onlyIfWaiting refuses to keep an early signal (ADR 0064, 0071).
	 */
	async sendSignal(
		id: string,
		name: string,
		payload: unknown = null,
		opts: { onlyIfWaiting?: boolean; signalId?: string } = {},
	): Promise<SignalReceipt> {
		const rt = this.rt;
		if (!rt && !this.backend.applySignal) throw new Error('kairod does not support durable signal receipts');
		const signalId = opts.signalId ?? randomUUID();
		if (!signalId || Buffer.byteLength(signalId) > 256) throw new Error('signalId must be non-empty and at most 256 bytes');
		await this.plan(PLAN_WAIT + name, waitRoot(name));
		let receipt: SignalReceipt | undefined;
		for (let n = 0; ; n++) {
			const runId = callId(id, PLAN_WAIT + name, null, n);
			let r: RunInfo | undefined;
			try {
				r = await this.backend.get(runId);
			} catch (e) {
				if (!(e instanceof KairoError && e.status === 404)) throw e;
			}
			if (!r) {
				// The no-op transaction is the linearization point for "not
				// present now". A wait created first accepts the signal here.
				const applied = rt
					? { applied: await rt.signalApplied(runId, name, payload, signalMeta(signalId, false, !!opts.onlyIfWaiting)), early: false }
					: await this.backend.applySignal!(runId, name, payload, signalId, !!opts.onlyIfWaiting);
				if (applied.applied) {
					receipt = { runId, index: n, early: !!applied.early };
					break;
				}
				if (opts.onlyIfWaiting) {
					let wf: RunInfo;
					try {
						wf = await this.backend.get(id);
					} catch (e) {
						if (e instanceof KairoError && e.status === 404) throw new Error(`no workflow ${id}`);
						throw e;
					}
					if (wf.plan !== PLAN_WORKFLOW) throw new Error(`no workflow ${id}`);
					throw new NotWaitingError(`workflow ${id} is not waiting for ${name}`);
				}
				if (!(await this.signalAhead(id, name, runId, payload, signalId))) {
					n--; // a concurrent wait or signal made this number; inspect it
					continue;
				}
				receipt = { runId, index: n, early: true };
				break;
			}
			if (finished(r)) {
				const recorded = recordedSignal(r.output, payload, signalId, !!opts.onlyIfWaiting);
				if (recorded !== undefined) {
					receipt = { runId, index: n, early: recorded };
					break;
				}
				continue;
			}
			const applied = rt
				? { applied: await rt.signalApplied(runId, name, payload, signalMeta(signalId, false, !!opts.onlyIfWaiting)), early: false }
				: await this.backend.applySignal!(runId, name, payload, signalId, !!opts.onlyIfWaiting);
			if (applied.applied) {
				receipt = { runId, index: n, early: !!applied.early };
				break;
			}
			// A concurrent signal, timeout or cancellation won; try the next.
		}
		if (this.suspend) {
			if (!this.rt) {
				await this.backend.wait(receipt!.runId);
				await this.tick();
			} else {
				await this.settle();
				await this.wakeUp();
			}
		}
		return receipt!;
	}

	/** Makes wait runId of workflow id, as the workflow will when it reaches it, with the signal applied in the same transaction. */
	private async signalAhead(id: string, name: string, runId: string, payload: unknown, signalId: string): Promise<boolean> {
		let wf: RunInfo;
		try {
			wf = await this.backend.get(id);
		} catch (e) {
			if (e instanceof KairoError && e.status === 404) throw new Error(`no workflow ${id}`);
			throw e;
		}
		if (wf.plan !== PLAN_WORKFLOW) throw new Error(`no workflow ${id}`);
		if (finished(wf)) throw new Error(`workflow ${id} has finished`);
		// Made under the run of id now, and only under it (ADR 0097; on
		// kairod, ADR 0103).
		const parentGen = this.rt ? await this.generationOf(id, wf) : (wf.generation ?? '');
		if (this.rt && !parentGen) throw new Error(`no workflow ${id}`); // removed meanwhile
		const r = await this.backend.run(PLAN_WAIT + name, { in: null }, {
			runId,
			parent: id,
			...(parentGen ? { parentGen } : {}),
			// Made with the request the wait's own is (ADR 0099); one there is
			// the wait's to check when the workflow reaches it.
			...(this.rt ? { request: callRequest(PLAN_WAIT + name, 'null', '') } : {}),
			...(this.rt
				? { then: [{ kind: 'signal', name, data: payload ?? null, meta: signalMeta(signalId, true, false) }] }
				: { initialSignal: { name, payload: payload ?? null, signal_id: signalId } }),
		});
		return !r.existing;
	}

	/**
	 * Cancels workflow id and waits for its durable outcome. An already
	 * cancelled workflow is an idempotent success; one already completed or
	 * failed throws RunSettledError (ADR 0061).
	 */
	async cancel(id: string): Promise<void> {
		// Stop this process's replay first, so a child cancellation cannot make
		// the function record a failure before the durable parent cancellation.
		let request = this.cancelRequests.get(id);
		const created = !request;
		if (!request) {
			let finish!: (settled: boolean) => void;
			const done = new Promise<boolean>((resolve) => (finish = resolve));
			request = { done, finish };
			this.cancelRequests.set(id, request);
		}
		this.drivingById.get(id)?.abort();
		let settled = false;
		try {
			await this.cancelTree(id, '');
			const info = await this.backend.wait(id);
			settled = true;
			if (info.status !== 'cancelled') throw new RunSettledError(`workflow ${id} is ${info.status}`);
		} finally {
			if (created) {
				request.finish(settled);
				if (this.cancelRequests.get(id) === request) this.cancelRequests.delete(id);
			}
		}
	}

	/**
	 * Settles call callId, stopped for review (blocked: a real step whose
	 * outcome was unknown) or with a real attempt out that cannot go on (its
	 * action is no longer real, ADR 0060), with the output it had: it did
	 * take effect. A weakened action's attempt can be settled only by the
	 * embedded runtime; a normal review can also be settled over kairod.
	 */
	async resolve(callId: string, output: unknown = null): Promise<void> {
		await this.settleCall(callId, output, undefined);
	}

	/** Settles call callId as resolve does, as not done: it failed with message. */
	async resolveFailed(callId: string, message = 'resolved as failed'): Promise<void> {
		await this.settleCall(callId, null, message || 'resolved as failed');
	}

	private async settleCall(callId: string, output: unknown, error: string | undefined): Promise<void> {
		if (!this.backend.resolve) throw new Error('resolve is not supported by this backend');
		await this.backend.resolve(callId, output, error);
		if (this.suspend) {
			if (this.backend instanceof HttpBackend) await this.tick();
			else {
				await this.settle();
				await this.wakeUp();
			}
		}
	}

	/**
	 * Drives workflow id here. parent: the workflow that made it, if any;
	 * with signal and cancelled when it runs inside it (a child workflow),
	 * and gen, the generation of the parent run driven. Embedded, gen is the
	 * generation of the run of id to drive ("": the run of id now; ADR 0097).
	 *
	 * driven, on kairod: the generation of the run kairod gave this process
	 * to drive (its claim). That run is found as it is, not submitted again:
	 * a submission naming the parent without its generation would reach it
	 * by the parent's id, were it unreached again by a restart (ADR 0103).
	 *
	 * drive, embedded: the drive this is, or is within.
	 */
	private async runAs(
		name: string,
		input: unknown,
		id: string,
		parent?: { id: string; gen?: string; signal?: AbortSignal; cancelled?: () => boolean; text?: string },
		gen = '',
		driven = '',
		drive?: Drive,
	): Promise<unknown> {
		// The reach of the run, once published: by the parent's replay that
		// checked or made it (mark), or by a drive of a child run (parentGen).
		// gen: the run is held as driven here (holdDrive).
		const reached: Reached = {};
		try {
			return await this.runAsReached(name, input, id, parent, gen, reached, driven, drive);
		} finally {
			if (this.rt && reached.parentGen !== undefined) this.rt.reach(id, reached.parentGen, false);
			if (this.rt && reached.mark) this.rt.unreach(id, reached.mark);
			if (reached.gen !== undefined) this.letDriveGo(id, reached.gen);
		}
	}

	private async runAsReached(
		name: string,
		input: unknown,
		id: string,
		parent: { id: string; gen?: string; signal?: AbortSignal; cancelled?: () => boolean; text?: string } | undefined,
		gen: string,
		reached: Reached,
		driven: string,
		drive: Drive | undefined,
	): Promise<unknown> {
		const current = this.currentVersion(name);
		if (current === undefined) throw new Error(`no workflow ${name}`);
		// Reached by the parent's replay (not a drive of the run of the id).
		const byParent = !!parent && !gen;
		await this.plan(WORKFLOW_PLAN.name, WORKFLOW_PLAN.root, WORKFLOW_PLAN.vars);
		// A child workflow the parent's replay reaches (embedded, gen not
		// given) is made for this request, or found and checked with it: one
		// started for another is neither driven nor its result used (ADR
		// 0099). Its input is the JSON text the parent made once.
		const text = parent?.text ?? jsonText(input);
		let request: RunRequest | undefined;
		if (this.rt && !gen) {
			request = newRequest(REQUEST_WORKFLOW, name, null, text);
			// Reached by the parent's replay once checked, or made (ADR 0062, 0099).
			if (parent) reached.mark = { gen: parent.gen ?? '', on: false, drive };
		}
		// A new run starts with the current version; one that exists goes on
		// with the version it started with (ADR 0060). Of a run of the id (gen
		// given): found only if it is still there, as that run; none is made
		// for it (ADR 0097). On kairod, a run given to drive here exists, and
		// is not submitted again (ADR 0103).
		const started = !this.rt && driven ? { run_id: id, existing: true } : await this.backend.run(
			PLAN_WORKFLOW,
			workflowInput(name, current, exactValue(text)),
			{
				runId: id,
				vars: { started_at: this.clock() },
				workflow: name,
				...(parent ? { parent: parent.id } : {}),
				...(parent?.gen ? { parentGen: parent.gen } : {}),
				...(this.rt && gen ? { existingGen: gen } : {}),
				...(parent?.signal ? { signal: parent.signal } : {}),
				...(request ? { request, check: true, ...(reached.mark ? { reach: reached.mark } : {}) } : {}),
			},
		);
		// Made before generations: given one first (ADR 0097).
		if (this.rt && !gen) gen = started.generation || (await this.rt.ensureGeneration(id));
		const info = await this.backend.get(id, { input: true });
		if (this.rt) {
			const g = generationsOf(info);
			if (g.generation !== gen || (parent?.gen && g.parentGeneration !== parent.gen))
				throw new StaleRunError(`kairo: the work is for an earlier run of the same id: workflow ${id}`);
			if (parent && !reached.mark) {
				// A drive of a child run: reached, as a child of the parent run it
				// was made under (ADR 0062, 0097); unmarked by runAs. One the
				// parent's replay reached was published as it was checked.
				this.rt.reach(id, g.parentGeneration, true);
				reached.parentGen = g.parentGeneration;
			}
		}
		// On kairod, the run of id now is the run given to drive here, or the
		// drive is for an earlier run of the id.
		if (!this.rt && driven && (info.generation ?? '') !== driven)
			throw new StaleRunError(`kairo: the work is for an earlier run of the same id: workflow ${id}`);
		if (finished(info)) return done(id, info);
		// Driven with the workflow, version and input it started with, whoever
		// drives it, embedded or on kairod: not the input of a submission that
		// found it, even when the saved one cannot be read (ADR 0099, decision 1).
		const saved = 'input' in info ? workflowOf(info.input) : undefined;
		if (!saved) throw new Error(`kairo: workflow ${id} has no saved workflow input`);
		name = saved.name;
		input = saved.input;
		const version = saved.version;
		const fn = this.fnFor(name, version);
		if (!fn) throw notHere(name, version);
		// Its call ids are made with the rule its start record keeps, to its
		// end; a version unknown here, it is not driven, and nothing of it
		// changes (ADR 0101). A child the parent's replay reached stops the
		// parent's drive (childWorkflow); another, its own (as for a
		// transient error).
		let rule: CallIdRule;
		try {
			rule = callIdRuleOf(id, info.input);
		} catch (e) {
			if (!(e instanceof CallIdRuleError)) throw e;
			this.reportStuck(id, e);
			if (byParent) throw e;
			throw new WorkflowRetryError(e.message, { cause: e });
		}
		// (Whether its calls' records may be gone is kairod's to judge, by its
		// own retention and clock, as it gives the drive and makes each call:
		// ADR 0105. The embedded runtime keeps them while it runs, ADR 0054.)
		if (reached.mark || !drive) { // else held already (drive)
			this.holdDrive(id, gen);
			reached.gen = gen;
		}
		if (reached.mark && this.suspend) {
			// A drive lease of its own, expired, asked for a replay to reach it:
			// this one, which has read nothing yet (ADR 0107).
			const l = this.rt!.takeUnreached(id);
			if (l) await this.rt!.endDrive(id, l.attempt, l.generation ?? '', false, l.owner);
		}
		// Closing: close has stopped the drives already, and would not stop
		// this one (issue #116). The workflow goes on where it is driven next.
		if (this.closing) throw new StoppedError(`workflow ${id}: not driven here any more`);
		const abort = new AbortController();
		this.driving.add(abort);
		this.drivingById.set(id, abort);
		if (this.cancelRequests.has(id) || (this.treeCancellations.get(id) ?? 0) > 0) abort.abort();
		const stop = () => abort.abort();
		parent?.signal?.addEventListener('abort', stop);
		if (parent?.signal?.aborted) abort.abort();
		// Cancelled in kairo (its run, or a workflow above it): only then
		// are its calls cancelled. Otherwise an abort only stops the driving
		// here (the process closes), and the workflow goes on later.
		let self = false;
		const cancelled = () => self || this.cancelRequests.has(id) || (this.treeCancellations.get(id) ?? 0) > 0 || (parent?.cancelled?.() ?? false);
		if (!this.suspend) {
			// The workflow's own run ends when it is cancelled: stop the calls.
			// (Suspended, a cancelled workflow stops when it is driven next.)
			void this.backend.wait(id, abort.signal).then((r) => {
				if (r.status === 'cancelled') {
					self = true;
					abort.abort();
				}
			}, () => {});
		}
		const div = new Divergence(id, () => this.backend.children(id), (r) => this.hasEffect(id, r));
		// On kairod, the generation of the run driven: its calls and children
		// are made and reached under it (ADR 0103).
		const ctx = new Context(this, id, abort.signal, cancelled, div, gen, rule, this.rt ? '' : (info.generation ?? ''), drive);
		// Left its record (ADR 0084): nothing more was made, and no outcome
		// is recorded, even if the workflow caught the error. The drive is
		// given up for a lease period, as for a transient error (ADR 0063).
		const leftRecord = (): void => {
			try {
				div.check();
			} catch (e) {
				abort.abort();
				this.reportStuck(id, e as Error);
				throw new WorkflowRetryError((e as Error).message, { cause: e });
			}
		};
		try {
			let value: unknown;
			let failed = false;
			let cause: unknown;
			try {
				// A function that throws, at once or later, fails the workflow
				// (unless what it throws comes from a cancellation, ADR 0089); one
				// that does not stop when the workflow is cancelled or the process
				// closes is left behind.
				const running = Promise.resolve().then(() => fn(ctx, input));
				running.catch(() => {});
				value = await Promise.race([running, aborted(abort.signal)]);
				leftRecord();
			} catch (e) {
				// Left its record (ADR 0084), or stopped as such (stopsDrive: a
				// call or child made for another request, a child of a call-id
				// rule unknown here, a call's result lost): given up as
				// leftRecord did.
				if (isWorkflowRetry(e) && ((e as Error).cause instanceof DivergedError || stopsDrive((e as Error).cause))) throw e;
				leftRecord();
				// Driven for an earlier run of the id: it changes nothing of the
				// run of the id now (ADR 0097).
				if (e instanceof StaleRunError) throw e;
				if (e instanceof Suspended) throw e; // goes on later
				// A child workflow whose version is not here: this one is left
				// to another process, not failed (ADR 0060).
				if (e instanceof NotHereError) throw e;
				if (e instanceof EffectWeakenedError) throw e;
				if (isWorkflowRetry(e)) throw e;
				if (abort.signal.aborted) {
					const request = this.cancelRequests.get(id);
					if (request) {
						if (await request.done) return this.workflowOutcome(id, gen, e);
						throw new StoppedError(`workflow ${id}: not driven here any more`);
					}
					if (cancelled()) {
						// Cancelled with the workflow above it: so is its run.
						if (!self) await this.backend.cancel(id, { gen }).catch(() => {});
						throw new CancelledError(`workflow ${id} cancelled`);
					}
					throw new StoppedError(`workflow ${id}: not driven here any more`);
				}
				failed = true;
				cause = e;
			}
			if (failed) {
				abort.abort();
				if (causedByCancellation(cause)) {
					// A cancellation the function did not catch cancels the
					// workflow, from whichever process it came (ADR 0089).
					await this.cancelTree(id, gen);
					return await this.workflowOutcome(id, gen, cause);
				}
				const error = String((cause as Error)?.message ?? cause);
				await this.finishWorkflow(id, gen, { ok: false, error }, reached.mark);
				return await this.workflowOutcome(id, gen, cause, reached.mark);
			}
			abort.abort();
			await this.finishWorkflow(id, gen, { ok: true, value: value ?? null }, reached.mark);
			return await this.workflowOutcome(id, gen, undefined, reached.mark);
		} finally {
			parent?.signal?.removeEventListener('abort', stop);
			this.driving.delete(abort);
			if (this.driving.size === 0) {
				for (const resolve of this.driveIdleWaiters) resolve();
				this.driveIdleWaiters.clear();
			}
			if (this.drivingById.get(id) === abort) this.drivingById.delete(id);
			abort.abort();
		}
	}

	/**
	 * Atomically finishes after the last descendant scan (ADR 0065). gen: the
	 * generation of the run of id driven (ADR 0097). reach: of the replay of its
	 * parent that drives it, and reads how it finished (none: driven on its own).
	 */
	private async finishWorkflow(id: string, gen: string, payload: unknown, reach?: Reach): Promise<void> {
		if (reach) this.rt!.reads(id, reach, true);
		for (;;) {
			await this.settleDescendants(id, gen);
			try {
				if (this.backend.finish) await this.backend.finish(id, payload, gen);
				else await this.backend.signal(id, 'done', payload, gen);
				return;
			} catch (e) {
				if (!(e instanceof ChildrenUnsettledError)) throw e;
			}
		}
	}

	/**
	 * Cancels workflow id as a tree: its unfinished descendants deepest
	 * first, then it, then what was made meanwhile (ADR 0062). Idempotent.
	 * gen: the generation of the run of id driven ("": the run of id now;
	 * ADR 0097).
	 */
	private async cancelTree(id: string, gen: string): Promise<void> {
		for (;;) {
			await this.settleDescendants(id, gen);
			try {
				await this.backend.cancel(id, { gen });
				break;
			} catch (e) {
				if (!(e instanceof ChildrenUnsettledError)) throw e;
			}
		}
		await this.settleDescendants(id, gen);
	}

	/**
	 * Cancels unfinished descendants deepest first before their parent
	 * settles. Embedded, with gen (the generation of the run of id driven),
	 * only the runs made under that run (ADR 0097).
	 */
	private async settleDescendants(id: string, gen: string): Promise<void> {
		for (;;) {
			const rows: RunInfo[] = [];
			const parentGens: string[] = [];
			const walk = async (parent: string, parentGen: string): Promise<void> => {
				for (const child of await this.backend.children(parent)) {
					const g = generationsOf(child);
					if (parentGen && g.parentGeneration !== parentGen) continue; // made under an earlier run of the parent's id
					await walk(child.run_id, g.generation);
					rows.push(child);
					parentGens.push(parentGen);
				}
			};
			await walk(id, gen);
			const marked = rows.filter((row) => !finished(row)).map((row) => row.run_id);
			for (const child of marked) {
				this.treeCancellations.set(child, (this.treeCancellations.get(child) ?? 0) + 1);
				this.drivingById.get(child)?.abort();
			}
			let unfinished = 0;
			try {
				for (const [i, row] of rows.entries()) {
					if (finished(row)) continue;
					unfinished++;
					try {
						await this.backend.cancel(row.run_id, { parentGen: parentGens[i] });
					} catch (e) {
						if (e instanceof ChildrenUnsettledError) continue;
						throw e;
					}
					await this.backend.wait(row.run_id);
				}
			} finally {
				for (const child of marked) {
					const n = (this.treeCancellations.get(child) ?? 1) - 1;
					if (n === 0) this.treeCancellations.delete(child);
					else this.treeCancellations.set(child, n);
				}
			}
			if (unfinished === 0) return;
		}
	}

	/**
	 * The durable outcome, even when cancellation beat the local function
	 * (ADR 0061). Embedded, gen is the generation of the run of id driven: its
	 * outcome, not that of a run of the id made after it (ADR 0097).
	 */
	private async workflowOutcome(id: string, gen: string, cause?: unknown, reach?: Reach): Promise<unknown> {
		const info = this.rt && gen ? await this.rt.waitGen(id, gen) : await this.backend.wait(id);
		if (reach) reach.drive?.unread.delete(reach);
		return done(id, info, cause);
	}

	/**
	 * One call of workflow ctx: a run of its own, found again by its id. text
	 * is the JSON text of the call's input, made once (its id, its digest, its
	 * row and its handler all have that text, ADR 0099).
	 */
	async callRun(plan: string, root: unknown | null, text: string, runId: string, ctx: Context, destination = ''): Promise<unknown> {
		const replay = this.replayDrives.get(ctx);
		if (replay) {
			const q = callRequest(plan, text, destination);
			if (plan.startsWith(PLAN_WAIT)) return replay.read(runId, 'wait', plan.slice(PLAN_WAIT.length).split('@', 1)[0]!, JSON.parse(text), q);
			return replay.read(runId, 'call', calledAction(plan), JSON.parse(text), q);
		}
		const kind = plan.startsWith(PLAN_WAIT) ? 'wait' : plan.startsWith(PLAN_CALL) && this.actionHasEffect(calledAction(plan)) ? 'effect' : 'call';
		await ctx.div?.enter(runId, kind);
		try {
			return await this.callRunReached(plan, root, text, runId, ctx, destination);
		} catch (e) {
			// Its result lost: the drive stops with it, as one that left its
			// record (ADR 0084), even if the workflow catches it: the workflow
			// is not failed, and nothing more is made (ADR 0099).
			if (e instanceof ResultLostError && e.lost === 'call' && ctx.div) throw ctx.div.fix(e);
			throw e;
		} finally {
			ctx.div?.leave(runId);
		}
	}

	/** Whether action acts outside: not unprotected, or not declared here (ADR 0084). */
	private actionHasEffect(action: string): boolean {
		if ((Object.values(BUILTIN) as string[]).includes(action)) return false;
		return this.actions.get(action)?.effect !== 'unprotected';
	}

	/** Whether recorded child r of workflow is a call with an effect (ADR 0084, decision 4). */
	private hasEffect(workflow: string, r: RunInfo): boolean {
		// Only runs the workflow's calls made: <workflow>/<24 hex>.…
		if (!/^[0-9a-f]{24}\./.test(r.run_id.startsWith(workflow + '/') ? r.run_id.slice(workflow.length + 1) : '')) return false;
		if (r.plan === PLAN_WORKFLOW) return !workflowOf(r.input)?.externalParent;
		if (!r.plan?.startsWith(PLAN_CALL)) return false;
		return this.actionHasEffect(r.plan.slice(PLAN_CALL.length));
	}

	/** Logs and observes a workflow that cannot go on now. */
	private reportStuck(runId: string, e: Error): void {
		if (this.rt) {
			this.rt.recordStuck(runId, e);
			return;
		}
		this.logger.warn('kairo: a run cannot go on', { run: runId, err: e });
		if (this.opts.observe) observe(this.opts.observe, this.logger, this.clock, { kind: 'run.stuck', runId, error: e.message });
	}

	private async callRunReached(plan: string, root: unknown | null, text: string, runId: string, ctx: Context, destination: string): Promise<unknown> {
		if (ctx.signal.aborted) throw new StoppedError(`call ${runId}: stopped before it started`);
		if (this.draining) {
			// Draining: no new call starts here (its step would be
			// dispatched); one already made is waited for as before.
			try {
				await this.backend.get(runId);
			} catch (e) {
				if (e instanceof KairoError && e.status === 404) throw new StoppedError(`call ${runId}: stopped (draining)`);
				throw e;
			}
		}
		if (root) await this.plan(plan, root);
		const rt = this.rt;
		// Made for this request, or found and checked with it: call ids do not
		// tell all inputs apart (ADR 0099). Reached by this replay once it is
		// checked, or made: not before, so that a call made for another
		// request is not recovered (ADR 0062, 0099).
		const request = rt ? callRequest(plan, text, destination) : undefined;
		const reach: Reach | undefined = rt ? { gen: ctx.gen, on: false, drive: ctx.drive } : undefined;
		const parentGen = parentGenOf(ctx, !!rt);
		try {
			// Kept and removed with the workflow that makes it (ADR 0054), made
			// only under the run driven (ADR 0097, 0103).
			let made: Awaited<ReturnType<Backend['run']>>;
			try {
				made = await this.backend.run(plan, { in: exactValue(text), ...(destination ? { destination } : {}) },
					{ runId, parent: ctx.id, signal: ctx.signal, ...(parentGen ? { parentGen } : {}), ...(request ? { request, check: true, reach } : {}) });
			} catch (e) {
				// A call this replay reached was made for another request: neither
				// it goes on nor its result is used, and the drive stops with it,
				// as one that left its record (ADR 0084, 0099). Or the workflow is
				// past kairod's retention: the call is not made (ADR 0105).
				if ((refused(e) || e instanceof ResumeExpiredError) && ctx.div) throw ctx.div.fix(e);
				throw e;
			}
			// One made before is resumed only if made under this run; and only
			// what is of the run checked (ADR 0097): gone, its result is lost.
			try {
				await rt?.resumeReached(runId, made.existing ? ctx.gen : '', made.generation ?? '');
			} catch (e) {
				throw await this.lostCallRun(runId, ctx, e);
			}
			// The outcome of the call made or checked, not of another run of its
			// id (ADR 0097, 0099).
			return await this.callOutcome(plan, runId, ctx, made.generation ?? '', reach);
		} finally {
			if (reach) rt!.unreach(runId, reach);
		}
	}

	/** The outcome of call runId of ctx: of its run of generation gen ("": whichever run has the id), the embedded runtime's or kairod's (ADR 0103). */
	private async callOutcome(plan: string, runId: string, ctx: Context, gen: string, reach?: Reach): Promise<unknown> {
		const rt = this.rt;
		let r: RunInfo;
		if (this.suspend) {
			// Whatever this process can do for the call is done once its run
			// is idle here; a call still going then waits for a timer or a signal.
			if (this.backend instanceof HttpBackend) r = await this.backend.waitQuiescent(runId, ctx.signal);
			else {
				await (rt && reach ? rt.idleOf(runId, reach) : this.backend.idle!());
				try {
					r = rt && gen ? await rt.getGen(runId, gen) : await this.backend.get(runId);
					if (reach) reach.drive?.unread.delete(reach);
				} catch (e) {
					throw await this.lostCallRun(runId, ctx, e);
				}
			}
			// Waiting, or stopped for review until it is resolved (ADR 0058).
			if (!rt) await this.ofKairodCall(runId, ctx, r, gen);
			if (!finished(r)) throw new Suspended(`call ${runId} waits`);
		} else {
			try {
				// A call stopped for review waits for it (ADR 0058, 0066).
				if (rt && gen) r = await rt.waitDoneGen(runId, gen, ctx.signal);
				else r = this.backend.waitDone ? await this.backend.waitDone(runId, ctx.signal) : await this.backend.wait(runId, ctx.signal);
			} catch (e) {
				if (ctx.signal.aborted) {
					// The workflow was cancelled in kairo: so is the call. If not,
					// the workflow is only no longer driven here: the call goes on
					// in kairo, and the workflow resumes it later.
					if (ctx.cancelled()) {
						await this.backend.cancel(runId, { parentGen: ctx.gen }).catch(() => {});
						throw new CallError(runId, calledAction(plan), 'cancelled');
					}
					throw new StoppedError(`call ${runId}: stopped waiting for it`);
				}
				throw await this.lostCallRun(runId, ctx, e);
			}
			if (!rt) await this.ofKairodCall(runId, ctx, r, gen);
		}
		return callResult(runId, plan, r);
	}

	/** On kairod: the call's result lost unless r is of its run of generation gen ("": any), the one kairod made or checked (ADR 0103). */
	private async ofKairodCall(runId: string, ctx: Context, r: RunInfo, gen: string): Promise<void> {
		if (gen && (r.generation ?? '') !== gen)
			throw await this.lostCallRun(runId, ctx, new StaleRunError(`kairo: the work is for an earlier run of the same id: call ${runId}`));
	}

	/**
	 * e, unless it says that the run of call runId made or checked is not
	 * the run of its id any more while the run of workflow ctx driven still
	 * is: then the call's result is lost (ADR 0099). Not another run's
	 * result, and not the workflow's failure; the call is not made again.
	 */
	private async lostCallRun(runId: string, ctx: Context, e: unknown): Promise<unknown> {
		if (!(e instanceof StaleRunError)) return e;
		if (!this.rt) {
			// On kairod (ADR 0103): unless the workflow's own run is gone too.
			if (!ctx.kairodGen) return e;
			const w = await this.backend.get(ctx.id).catch(() => undefined);
			if (!w || (w.generation ?? '') !== ctx.kairodGen) return e;
			return lostCall(runId, ctx.id, 'the run of it made or checked finished, and another run of its id was made since', e);
		}
		const w = await this.rt.row(ctx.id).catch(() => undefined);
		if (!w || (w.generation ?? '') !== ctx.gen) return e; // the workflow's drive is the stale one
		return lostCall(runId, ctx.id, 'the run of it made or checked was removed, and another run of its id may be there now', e);
	}

	/** Child workflow name of ctx with input text (its JSON text, made once: ADR 0099), as run id. */
	async childWorkflow(name: string, text: string, id: string, ctx: Context): Promise<unknown> {
		const replay = this.replayDrives.get(ctx);
		if (replay) return replay.read(id, 'workflow', name, JSON.parse(text), newRequest(REQUEST_WORKFLOW, name, null, text));
		await ctx.div?.enter(id, 'effect');
		try {
			return await this.childWorkflowReached(name, text, id, ctx);
		} catch (e) {
			// The child not made, or not driven, past kairod's retention (ADR
			// 0105): this workflow, older than it, stops too, even if it
			// catches it. Its own drive tells it as what it stopped for.
			const expired = resumeExpiredOf(e);
			if (expired && ctx.div) throw ctx.div.fix(expired);
			// The child's result lost is a call's result lost (ADR 0099).
			const err =
				e instanceof ResultLostError && e.lost === 'workflow' && e.runId === id
					? lostCall(id, ctx.id, e.reason || 'the child workflow finished, but its result is no longer kept', e)
					: await this.lostCallRun(id, ctx, e);
			// The child reached was started for another request (ADR 0099), is
			// of a call-id rule unknown here (ADR 0101), or its result is lost:
			// the drive stops with it. One its own drive refused comes as a
			// retry of it, and is its.
			if (stopsDrive(err) && ctx.div) throw ctx.div.fix(err);
			throw err;
		} finally {
			ctx.div?.leave(id);
		}
	}

	private async childWorkflowReached(name: string, text: string, id: string, ctx: Context): Promise<unknown> {
		if (this.backend instanceof HttpBackend) {
			const version = this.currentVersion(name);
			if (version === undefined) throw new Error(`no workflow ${name}`);
			await this.plan(WORKFLOW_PLAN.name, WORKFLOW_PLAN.root, WORKFLOW_PLAN.vars);
			const made = await this.backend.run(PLAN_WORKFLOW, workflowInput(name, version, exactValue(text)), {
				runId: id,
				parent: ctx.id,
				...(ctx.kairodGen ? { parentGen: ctx.kairodGen } : {}),
				signal: ctx.signal,
				vars: { started_at: this.clock() },
				drive: newToken(),
			});
			// Of the child run kairod made or checked: not a later run of its
			// id (ADR 0103).
			return this.drive(id, made.generation ?? '', name, JSON.parse(text), ctx.id, 0);
		}
		// Close stops the parent's drive, which leaves this one behind.
		return this.hold(this.runAs(name, JSON.parse(text), id, { id: ctx.id, gen: ctx.gen, signal: ctx.signal, cancelled: ctx.cancelled, text }, '', '', ctx.drive));
	}
}

/**
 * The generation of the run ctx drives, as the runs it makes or reaches
 * name their parent's: embedded, the store's (ADR 0097); on kairod,
 * kairod's (ADR 0103).
 */
function parentGenOf(ctx: Context, embedded: boolean): string {
	return embedded ? ctx.gen : ctx.kairodGen;
}

/** What a runAs of a run undoes as it ends. */
interface Reached {
	parentGen?: string;
	mark?: Reach;
	gen?: string;
}

/**
 * Keys what this process keeps of a drive of the run of id of generation
 * gen (ADR 0097): a run of the id made again is another.
 */
function driveKey(id: string, gen: string): string {
	return `${id}\0${gen}`;
}

/** The callback URL's query parameter that carries the generation of the step's run (ADR 0097). */
const CALLBACK_GENERATION = 'kairo_generation';

/** Rejects when signal aborts. */
function aborted(signal: AbortSignal): Promise<never> {
	return new Promise((_, rej) => {
		if (signal.aborted) return rej(signal.reason);
		signal.addEventListener('abort', () => rej(signal.reason), { once: true });
	});
}

/** Resolves after ms, or rejects when signal aborts first. */
function delay(ms: number, signal: AbortSignal): Promise<void> {
	return new Promise((res, rej) => {
		if (signal.aborted) return rej(signal.reason);
		const stop = () => {
			clearTimeout(t);
			rej(signal.reason);
		};
		const t = setTimeout(() => {
			signal.removeEventListener('abort', stop);
			res();
		}, ms);
		signal.addEventListener('abort', stop, { once: true });
	});
}

/** Slots taken and given back; a slot given back goes to the step waiting longest (no polling). */
class Slots {
	private free: number;
	private readonly queue: Array<() => void> = [];
	readonly size: number;

	constructor(size: number) {
		this.size = size;
		this.free = size;
	}

	/** Takes a slot if one is free and nobody waits for one. */
	tryTake(): boolean {
		if (this.free > 0 && this.queue.length === 0) {
			this.free--;
			return true;
		}
		return false;
	}

	/** Takes a slot, waiting for one; rejects when signal aborts first. */
	take(signal: AbortSignal): Promise<void> {
		if (this.free > 0 && this.queue.length === 0) {
			this.free--;
			return Promise.resolve();
		}
		return new Promise((res, rej) => {
			if (signal.aborted) return rej(signal.reason);
			const go = () => {
				signal.removeEventListener('abort', stop);
				res();
			};
			const stop = () => {
				const i = this.queue.indexOf(go);
				if (i >= 0) this.queue.splice(i, 1);
				rej(signal.reason);
			};
			this.queue.push(go);
			signal.addEventListener('abort', stop, { once: true });
		});
	}

	give(): void {
		const next = this.queue.shift();
		if (next) next();
		else this.free++;
	}
}

function stricter(a: number | undefined, b: number | undefined): number | undefined {
	if (!a || a <= 0) return b && b > 0 ? b : undefined;
	if (!b || b <= 0) return a;
	return Math.min(a, b);
}

/** Process-local limits of one runtime destination (ADR 0059, 0077). */
class Limiter {
	private declared: DestinationLimits = {};
	private active = 0;
	private concurrency = 0;
	private every = 0;
	private next = 0;
	private weightRate = 0;
	private weightCapacity = 0;
	private weight = 0;
	private weightAt = 0;
	private pauseUntil = 0;
	private changed = new Set<() => void>();

	declare(v: DestinationLimits): void {
		this.declared = {
			concurrency: stricter(this.declared.concurrency, v.concurrency),
			requestsPerMinute: stricter(this.declared.requestsPerMinute, v.requestsPerMinute),
			weightPerMinute: stricter(this.declared.weightPerMinute, v.weightPerMinute),
			shared: !!this.declared.shared || !!v.shared,
		};
	}

	resolve(v: DestinationLimits): DestinationLimits {
		return {
			concurrency: stricter(this.declared.concurrency, v.concurrency),
			requestsPerMinute: stricter(this.declared.requestsPerMinute, v.requestsPerMinute),
			weightPerMinute: stricter(this.declared.weightPerMinute, v.weightPerMinute),
			shared: !!this.declared.shared || !!v.shared,
		};
	}

	configure(v: DestinationLimits): void {
		v = {
			concurrency: stricter(this.declared.concurrency, v.concurrency),
			requestsPerMinute: v.shared ? v.requestsPerMinute : stricter(this.declared.requestsPerMinute, v.requestsPerMinute),
			weightPerMinute: v.shared ? v.weightPerMinute : stricter(this.declared.weightPerMinute, v.weightPerMinute),
			shared: v.shared,
		};
		const now = Date.now();
		this.refill(now);
		this.concurrency = Math.max(0, Math.floor(v.concurrency ?? 0));
		this.every = v.requestsPerMinute && v.requestsPerMinute > 0 ? 60_000 / v.requestsPerMinute : 0;
		if (this.every === 0) this.next = 0;
		if (!v.weightPerMinute || v.weightPerMinute <= 0) {
			this.weightRate = this.weightCapacity = this.weight = 0;
			this.weightAt = now;
			return;
		}
		const capacity = Math.max(1, v.weightPerMinute / 6);
		if (this.weightRate === 0) this.weight = capacity;
		else this.weight = Math.min(this.weight, capacity);
		this.weightRate = v.weightPerMinute / 60_000;
		this.weightCapacity = capacity;
		this.weightAt = now;
	}

	private refill(now: number): void {
		if (this.weightRate <= 0) return;
		if (this.weightAt === 0) this.weightAt = now;
		this.weight = Math.min(this.weightCapacity, this.weight + Math.max(0, now - this.weightAt) * this.weightRate);
		this.weightAt = now;
	}

	private wake(): void {
		const waiters = [...this.changed];
		this.changed.clear();
		for (const wake of waiters) wake();
	}

	private wait(ms: number | undefined, signal: AbortSignal): Promise<void> {
		return new Promise((resolve, reject) => {
			if (signal.aborted) return reject(signal.reason);
			let timer: ReturnType<typeof setTimeout> | undefined;
			const finish = (err?: unknown) => {
				if (timer) clearTimeout(timer);
				this.changed.delete(changed);
				signal.removeEventListener('abort', stopped);
				err === undefined ? resolve() : reject(err);
			};
			const changed = () => finish();
			const stopped = () => finish(signal.reason);
			this.changed.add(changed);
			signal.addEventListener('abort', stopped, { once: true });
			if (ms !== undefined) timer = setTimeout(changed, Math.max(0, ms));
		});
	}

	/** admit, if the step may start now and nobody waits before it. */
	tryAdmit(v: DestinationLimits): boolean {
		if (this.changed.size > 0) return false;
		this.configure(v);
		const now = Date.now();
		this.refill(now);
		let at = Math.max(now, this.pauseUntil, this.next);
		if (this.weightRate > 0 && this.weight < 0) at = Math.max(at, now + (-this.weight / this.weightRate));
		if ((this.concurrency > 0 && this.active >= this.concurrency) || at > now) return false;
		this.active++;
		if (this.every > 0) this.next = now + this.every;
		return true;
	}

	async admit(v: DestinationLimits, signal: AbortSignal): Promise<void> {
		for (;;) {
			this.configure(v);
			const now = Date.now();
			this.refill(now);
			let at = Math.max(now, this.pauseUntil, this.next);
			if (this.weightRate > 0 && this.weight < 0) at = Math.max(at, now + (-this.weight / this.weightRate));
			const full = this.concurrency > 0 && this.active >= this.concurrency;
			if (!full && at <= now) {
				this.active++;
				if (this.every > 0) this.next = now + this.every;
				return;
			}
			await this.wait(full ? undefined : at - now, signal);
		}
	}

	finish(weight: number, retryAfter: number): void {
		const now = Date.now();
		this.refill(now);
		if (Number.isSafeInteger(weight) && weight > 0 && this.weightRate > 0) this.weight -= weight;
		if (retryAfter > 0) this.pauseUntil = Math.max(this.pauseUntil, now + retryAfter);
		if (this.active > 0) this.active--;
		this.wake();
	}

	idleAfter(): number | null {
		const now = Date.now();
		this.refill(now);
		if (this.active > 0) return null;
		let after = Math.max(0, this.pauseUntil - now, this.next - now);
		if (this.weightRate > 0 && this.weight < this.weightCapacity)
			after = Math.max(after, (this.weightCapacity - this.weight) / this.weightRate);
		return after;
	}
}

/**
 * Whether a function ended with a cancellation it did not catch: following
 * the causes of what it threw reaches a CancelledError (ADR 0089).
 */
function causedByCancellation(e: unknown): boolean {
	for (let i = 0; i < 64 && e instanceof Error; i++, e = e.cause) {
		if (e instanceof CancelledError) return true;
	}
	return false;
}

/**
 * What a finished call r returns. An abandoned run (kairod, ADR 0094) is
 * told apart from a run whose result is no longer kept, though kairod
 * reports it trimmed too.
 * @internal
 */
export function callResult(runId: string, plan: string, r: RunInfo): unknown {
	if (r.error_code === CODE_RUN_ABANDONED) throw new CallError(runId, calledAction(plan), r.status, r.error ?? '', CODE_RUN_ABANDONED);
	if (r.trimmed) throw lostCall(runId, r.parent ?? '', 'it finished, but kairo no longer keeps its result');
	if (r.status !== 'completed') throw new CallError(runId, calledAction(plan), r.status, r.error ?? '');
	return r.output;
}

/**
 * What a finished child workflow run returns (done).
 * @internal
 */
export function workflowResult(id: string, info: RunInfo): unknown {
	return done(id, info);
}

/** The result of a finished workflow run. */
function done(id: string, info: RunInfo, cause?: unknown): unknown {
	if (info.error_code === CODE_RUN_ABANDONED) throw new WorkflowError(id, `${info.status}: ${info.error ?? ''}`, { code: CODE_RUN_ABANDONED });
	if (info.trimmed) throw lostWorkflow(id, 'it finished, but kairo no longer keeps its result');
	if (info.status === 'cancelled') throw new CancelledError(`workflow ${id} cancelled`);
	const out = (info.output as { payload?: { ok: boolean; value?: unknown; error?: string } } | undefined)?.payload;
	if (!out) throw new WorkflowError(id, `${info.status}: ${info.error ?? ''}`);
	if (!out.ok) {
		const error = out.error ?? '';
		const same = cause !== undefined && String((cause as Error)?.message ?? cause) === error;
		throw new WorkflowError(id, error, same ? { cause } : undefined);
	}
	return out.value;
}

/** A call's run id: the workflow's, the call's kind and input, and how many such calls came before. */
function callId(workflow: string, kind: string, input: unknown, n: number): string {
	const h = createHash('sha256').update(kind + '\0' + canonical(input)).digest('hex').slice(0, 24);
	return `${workflow}/${h}.${n}`;
}

/** What a workflow function calls. */
export class Context {
	readonly id: string;
	/** Aborts when the workflow is cancelled, and when it stops being driven here (the process closes). */
	readonly signal: AbortSignal;
	/** Whether the workflow (or one above it) was cancelled in kairo: only then are its calls cancelled. */
	readonly cancelled: () => boolean;
	private readonly k: Kairo;
	private readonly seen = new Map<string, number>();
	/** Checks that this drive's replay keeps to its record (ADR 0084); none in replay(). */
	readonly div: Divergence | undefined;
	/**
	 * The generation of the run of id driven (ADR 0097; embedded): what the
	 * drive makes and changes, it makes and changes of that run only.
	 * @internal
	 */
	readonly gen: string;
	/**
	 * The call-id rule of the run, from its start to its end (ADR 0101): of
	 * the JSON text of an input made once (json, rule version 1), or, of a
	 * run whose start record keeps no version, of the input as given, its
	 * own keys walked (oldTS). Either way, the digest, the row and the
	 * handler have the JSON text.
	 * @internal
	 */
	readonly rule: CallIdRule;
	/**
	 * On kairod, the generation of the run of id driven: sent as the parent
	 * generation of the runs it makes or reaches (ADR 0103).
	 * @internal
	 */
	readonly kairodGen: string;
	/**
	 * Embedded: the drive the replay is within.
	 * @internal
	 */
	readonly drive: Drive | undefined;

	constructor(k: Kairo, id: string, signal: AbortSignal, cancelled: () => boolean = () => false, div?: Divergence, gen = '', rule: CallIdRule = 'json', kairodGen = '', drive?: Drive) {
		this.k = k;
		this.id = id;
		this.signal = signal;
		this.cancelled = cancelled;
		this.div = div;
		this.gen = gen;
		this.rule = rule;
		this.kairodGen = kairodGen;
		this.drive = drive;
	}

	/**
	 * Makes a call. What ended it, if neither an outcome nor a wait (refused
	 * by a drain, a transient error), is kept for the end of the drive; not
	 * once the function ended, or its drive is stopped, which ends it so.
	 */
	private async ask<T>(call: () => Promise<T>): Promise<T> {
		try {
			return await this.last(call);
		} catch (e) {
			const retry = isWorkflowRetry(e) && !(e instanceof Suspended);
			if (this.drive && !this.signal.aborted && (retry || (e instanceof StoppedError && !this.drive.failed))) this.drive.failed = e as Error;
			throw e;
		}
	}

	/** Calls under way: not answered, nor waiting in last. */
	private calls = 0;
	private lastWaits: (() => void)[] = [];

	/**
	 * Makes call; one that suspends does so last, once no other call of this
	 * replay is under way (embedded, suspend mode). Promise.all rejects with
	 * the first: the drive would end with a branch beside it that has its step's
	 * outcome, and has not made its next call. What a branch awaits of its own
	 * between two calls is not seen, and not waited for. Any other error is
	 * thrown at once, and ends the function; so does an abort (runAs).
	 */
	private async last<T>(call: () => Promise<T>): Promise<T> {
		if (!this.drive || !this.k.suspend) return call();
		this.calls++;
		let suspended: Suspended;
		try {
			return await call();
		} catch (e) {
			if (!(e instanceof Suspended)) throw e;
			suspended = e;
		} finally {
			this.calls--;
			for (const look of this.lastWaits.splice(0)) look();
		}
		do {
			if (this.calls > 0) await new Promise<void>((r) => this.lastWaits.push(r));
			// What the calls answered lead to is called in microtasks.
			await new Promise((r) => setImmediate(r));
		} while (this.calls > 0);
		throw suspended;
	}

	/** What the id of a call of input, made JSON as text, is of: by the run's rule. */
	private idValue(input: unknown, text: string): unknown {
		return this.rule === 'json' ? JSON.parse(text) : input;
	}

	private next(kind: string, input: unknown): string {
		const key = kind + '\0' + canonical(input);
		const n = this.seen.get(key) ?? 0;
		this.seen.set(key, n + 1);
		return callId(this.id, kind, input, n);
	}

	/** Runs action with input (once, however often the workflow runs again). */
	async call<O = any>(action: string, input: unknown = null, opts: { destination?: string } = {}): Promise<O> {
		const destination = opts.destination ?? '';
		const kind = PLAN_CALL + action + (destination ? `\0destination:${destination}` : '');
		// The input is made JSON once: its id (by the run's rule, ADR 0101),
		// digest, row and handler all have this text (ADR 0099).
		const text = jsonText(input);
		const id = this.next(kind, this.idValue(input, text));
		return (await this.ask(() => this.k.callRun(PLAN_CALL + action, null, text, id, this, destination))) as O;
	}

	/** Runs the calls at once; their results in order. */
	parallel<T extends readonly (() => Promise<unknown>)[]>(fns: T): Promise<{ [K in keyof T]: Awaited<ReturnType<T[K]>> }> {
		return Promise.all(fns.map((f) => f())) as any;
	}

	/**
	 * Waits for signal name (see Kairo.signal); returns its payload. With
	 * timeout (ms), throws TimedOutError if no signal comes in time; the
	 * timeout is kept in kairo (ADR 0059).
	 */
	async waitFor<P = any>(name: string, opts: { timeout?: number } = {}): Promise<P> {
		// The timeout is the plan's, not the call's: the id is the same with
		// or without one, so a signal sent ahead finds it (ADR 0059).
		const id = this.next(PLAN_WAIT + name, null);
		const ms = Math.floor(opts.timeout ?? 0);
		const plan = ms > 0 ? `${PLAN_WAIT}${name}@${ms}` : PLAN_WAIT + name;
		const out = (await this.ask(() => this.k.callRun(plan, waitRoot(name, ms), 'null', id, this))) as { timed_out?: boolean; payload: P };
		if (out.timed_out) throw new TimedOutError(`wait for ${name} timed out`);
		return out.payload;
	}

	/** Waits ms milliseconds, in kairo (the process may stop meanwhile). */
	async sleep(ms: number): Promise<void> {
		await this.call(BUILTIN.sleep, { ms });
	}

	/** The time (unix ms), the same each time the workflow runs again. */
	now(): Promise<number> {
		return this.call(BUILTIN.now);
	}

	/** A random number in [0, 1), the same each time the workflow runs again. */
	random(): Promise<number> {
		return this.call(BUILTIN.random);
	}

	/** Runs workflow name as a child of this one. */
	async workflow<O = any>(name: string, input: unknown = null): Promise<O> {
		const text = jsonText(input); // made once (ADR 0099)
		const id = this.next('kairo.workflow/' + name, this.idValue(input, text));
		return (await this.ask(() => this.k.childWorkflow(name, text, id, this))) as O;
	}
}
