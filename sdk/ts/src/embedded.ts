// The embedded runtime (ADR 0051): kairo without a resident server. The
// pure core (WASM) runs in this process; runs live in a database (Store).
// Each event is one transaction: lock the run, apply the event, append it,
// replace the state, arm or disarm timers. The commands are carried out
// after the commit: a real step only once its intent was committed with it
// (invariant 4).
//
// A step dispatched here is leased to this process while it runs. A
// process that stops leaves its leases to expire; whoever finds an expired
// lease applies an unknown outcome to the step, as kairod does when a
// worker goes away: an unprotected step runs again, a real one stops for
// review (invariant 5). Expired leases and due timers are looked for when
// the runtime opens, along the way of its work (at most once a lease
// period) and on tick(): no polling.

import { fileURLToPath } from 'node:url';

import { Core, type Compiled, type CoreCommand, type CoreEvent, type Inspection } from './core.ts';
import { KairoError, type NodeSpec, type RunInfo } from './client.ts';
import type { Result, Task } from './protocol.ts';
import { randomBytes, randomInt, randomUUID } from 'node:crypto';

import { consoleLogger, observe, stepStatus, type Logger, type Observation, type Observer } from './observe.ts';
import { isWorkflowRetry, ParentUnavailableError, retryingStore, StaleRunError, type Changes, type LeaseRow, type ListFilter, type RunRow, type SharedRateRequest, type SharedRateSettlement, type Store, type TimerRow } from './store.ts';
import { INPUT_DIGEST_VERSION, inputRequest, refused, verifyRequest, type RunRequest } from './identity.ts';
import type { Liveness } from './liveness.ts';
import type { TaskContext } from './worker.ts';

/** Runs the actions of dispatched steps in this process. */
export type ActionHandler = (task: Task, ctx: TaskContext) => Promise<Result>;

export interface EmbeddedOptions {
	store: Store;
	/** kairo.wasm (cmd/kairo-wasm): a path or its bytes. Default: the one in this package (npm run build:wasm). */
	wasm?: string | Uint8Array;
	now?: () => number;
	/** How long a step is leased to this process without renewal (ms; default 30 s). */
	leaseMs?: number;
	/**
	 * How often a resident process checks whether the owners of other
	 * leases are gone (ms; default: a sixth of leaseMs, at least 1 s), to
	 * take their work up before their leases expire (ADR 0086). Only where
	 * the store can tell (SQLite files, PostgreSQL).
	 */
	ownerCheckMs?: number;
	/**
	 * This process's name in the leases (default: random). A process that
	 * gives the name its earlier self had takes that self's steps as
	 * stopped when it opens, without waiting for the leases to expire.
	 */
	owner?: string;
	/**
	 * How long a finished tree of runs is kept before tick removes it (ms;
	 * ADR 0054). Infinity keeps it. Default: KAIRO_KEEP_FINISHED ("30m",
	 * "24h", "7d", "forever"), or 24 hours.
	 */
	keepFinished?: number;
	/** Takes what goes wrong in the runtime's background work (lease renewals, sweeps, timers; default: the console). */
	logger?: Logger;
	/**
	 * Given each Observation as it happens: runs that start and settle,
	 * steps' attempts that start and finish. Called in the runtime, as it
	 * works: it must not block.
	 */
	observe?: Observer;
	/**
	 * Timers are kept in the store but not armed in this process: only
	 * tick fires them. For tests on a clock they move (createTestEnv), and
	 * for schedulers that own time.
	 */
	manualTimers?: boolean;
}

/** Finished trees removed per tick at most (ADR 0054); the rest next time. */
const REMOVE_PER_TICK = 100;

/** keepFinished from the options, or KAIRO_KEEP_FINISHED, or 24 hours (ADR 0054). */
export function keepFinished(opt: number | undefined, env = process.env.KAIRO_KEEP_FINISHED): number {
	if (opt !== undefined) return opt;
	if (!env) return 24 * 3600 * 1000;
	if (env === 'forever') return Infinity;
	const m = /^(\d+(?:\.\d+)?)(ms|s|m|h|d)$/.exec(env);
	if (!m) throw new Error(`KAIRO_KEEP_FINISHED=${env}: a duration such as 30m, 24h, 7d, or forever`);
	return Number(m[1]) * { ms: 1, s: 1000, m: 60_000, h: 3_600_000, d: 86_400_000 }[m[2] as 'ms' | 's' | 'm' | 'h' | 'd'];
}

const DONE = new Set(['completed', 'failed', 'cancelled']);
/** A run that will not go on by itself: finished, or stopped for review. */
const SETTLED = new Set([...DONE, 'blocked']);
const OUTCOMES = new Set(['step_ok', 'step_err', 'step_wait']);

class ParentNotReached extends Error {}

/**
 * The run is to be made under a parent made before generations, which is
 * given one first (ADR 0097), then the start tried again. Nothing was
 * written.
 * @internal
 */
export class ParentGenNeededError extends Error {
	override name = 'ParentGenNeededError';
}

/**
 * A call's action is no longer real while a real attempt of it is out (ADR
 * 0060). The call waits: restore the action, or settle the call with
 * resolve, resolveFailed or cancel.
 */
export class EffectWeakenedError extends KairoError {
	override name = 'EffectWeakenedError';
	constructor(message: string) {
		super(409, message);
	}
}

/** EffectWeakenedError's message, without the run. */
export const EFFECT_WEAKENED = 'a real attempt is out and its action is no longer real';

const PLAN_WORKFLOW = 'kairo.workflow';

/**
 * A drive here that claimed workflow run's drive lease: the replays within it
 * (of run, and of the child workflows it reaches) run under that lease.
 */
export interface Drive {
	run: string;
	generation: string;
	/** The run is a child itself: a replay of its parent may drive it, too, under another lease. */
	child: boolean;
	/** It ended: nothing more is read by it. */
	over: boolean;
	/** Runs whose drive-on was left out for this drive to read them (Changes.readBy), not read yet (ADR 0107). */
	readonly unread: Set<Reach>;
	/** What a call within it ended with that is neither an outcome nor a wait: stopped, or (kept first) a transient error. */
	failed?: Error;
}

/** The reach of a child run by a replay of its parent run of generation gen (on: published). */
export interface Reach {
	gen: string;
	on: boolean;
	/** The drive the replay is within. */
	drive?: Drive;
	/** The replay settles the run itself, and then reads it. */
	settles?: boolean;
}

export class Embedded {
	private readonly core: Core;
	private readonly store: Store;
	/** The runtime's clock (unix ms): EmbeddedOptions.now, or Date.now. */
	readonly now: () => number;
	private readonly manualTimers: boolean;
	private readonly plans = new Map<string, Compiled>();
	private handler?: ActionHandler;
	private readonly waiters = new Map<string, Set<(r: RunInfo) => void>>();
	/** Called with each run that settles in this process. */
	private readonly settledHooks = new Set<(r: RunInfo, read: boolean) => void>();
	/** Called with each run heard of settling in another process. */
	private readonly heardHooks = new Set<(runId: string) => void>();
	private readonly timers = new Map<string, ReturnType<typeof setTimeout>>();
	private readonly running = new Map<string, AbortController>();
	private readonly reached = new Map<string, number>();
	/** Suspend mode: the replays here yet to read how a child run settles, by the run (reachKey). */
	private readonly readers = new Map<string, Set<Reach>>();
	/**
	 * Expired drive leases of child workflows the last tick left, as no replay
	 * had reached them, by workflow id. The replay that reaches one ends its
	 * lease: it reads what settled before (ADR 0107).
	 */
	private readonly unreached = new Map<string, LeaseRow>();
	/** Work started by this runtime (steps, timers): close waits for it. */
	private readonly busy = new Set<Promise<unknown>>();
	/** Of which, by the run it is for. */
	private readonly busyOf = new Map<string, Set<Promise<unknown>>>();
	/** Transactions under way, whoever began them: each may start a step (quiet). */
	private readonly writing = new Set<Promise<unknown>>();
	private closed = false;
	/** No real step starts here any more (stop). */
	private stopping = false;
	/** Draining (Kairo.drain): no timer is armed here and no sweep runs; the steps already dispatched run to their end. */
	private draining = false;
	readonly owner: string;
	private readonly leaseMs: number;
	readonly ownerCheckMs: number;
	private readonly keepMs: number;
	private renewal?: ReturnType<typeof setInterval>;
	/** A renewal is under way. */
	private renewing = false;
	/** One more came due meanwhile. */
	private renewalDue = false;
	private lastSweep = 0;
	private unlisten?: () => Promise<void>;
	/** Workflows driven by this process now: their drive leases are renewed with its steps' (ADR 0059). */
	private drives = 0;
	/**
	 * Set by Kairo (ADR 0059). leaseParents: a run that settles leaves in its
	 * parent's drive lease that it is to be driven on (suspend mode).
	 * lostDrive takes up a drive lease whose owner stopped. drivesHeld gives
	 * the workflows driven here, whose leases are renewed. planFor gives
	 * the definition of a plan not registered here (a wait made elsewhere).
	 */
	leaseParents = false;
	lostDrive?: (l: LeaseRow) => Promise<void>;
	drivesHeld: () => string[] = () => [];
	/**
	 * Wakes the drive that can reach a child its parent's replay has not reached: the root's in wait mode, its
	 * parent's in suspend mode (ADR 0062, decision 1).
	 */
	wakeTree?: (parent: string, root: string) => void;
	planFor?: (name: string) => { name: string; [k: string]: unknown } | undefined;
	/** Set by Kairo when given (KairoOptions.logger, observe). */
	logger: Logger;
	observer?: Observer;

	/** The store as given. */
	private readonly given: Store;

	private constructor(core: Core, opts: EmbeddedOptions) {
		this.core = core;
		this.given = opts.store;
		this.store = retryingStore(opts.store);
		this.now = opts.now ?? Date.now;
		this.manualTimers = !!opts.manualTimers;
		this.owner = opts.owner ?? randomUUID();
		this.leaseMs = opts.leaseMs ?? 30_000;
		this.ownerCheckMs = opts.ownerCheckMs ?? Math.max(1000, Math.floor(this.leaseMs / 6));
		this.keepMs = keepFinished(opts.keepFinished);
		this.logger = opts.logger ?? consoleLogger;
		this.observer = opts.observe;
	}

	private observe(o: Omit<Observation, 'at'>): void {
		observe(this.observer, this.logger, this.now, o);
	}

	/** Tracks background work p, for run (none: ""), logging what goes wrong in it (but a run whose plan is another process's). */
	private background(p: Promise<unknown>, msg: string, run = ''): void {
		const work = this.track(p.catch((e) => {
			if (e instanceof ParentNotReached) return;
			try {
				skipUnknownPlan(e);
			} catch {
				this.logger.warn(msg, { ...(run ? { run } : {}), err: e });
			}
		}));
		if (!run) return;
		const of = this.busyOf.get(run) ?? new Set();
		this.busyOf.set(run, of.add(work));
		void work.finally(() => {
			of.delete(work);
			if (of.size === 0 && this.busyOf.get(run) === of) this.busyOf.delete(run);
		});
	}

	static async open(opts: EmbeddedOptions): Promise<Embedded> {
		const core = await Core.load(opts.wasm ?? fileURLToPath(new URL('../wasm/kairo.wasm', import.meta.url)));
		const e = new Embedded(core, opts);
		await e.store.init();
		// A process of the same name that stopped: its steps are not running.
		if (opts.owner) await e.store.expireLeases(opts.owner, e.now());
		// Its mark, held while it lives (ADR 0086).
		const live = e.store.liveness?.();
		if (live) {
			await live.hold(e.owner);
			e.live = live;
		}
		// Runs that settle in other processes wake the waits here.
		if (e.store.listen) e.unlisten = await e.store.listen((id) => e.settledElsewhere(id));
		return e;
	}

	private settledElsewhere(runId: string): void {
		for (const h of this.heardHooks) h(runId);
		const ws = this.waiters.get(runId);
		if (!ws || ws.size === 0) return;
		this.track(this.get(runId).then((r) => {
			if (SETTLED.has(r.status)) for (const w of this.waiters.get(runId) ?? []) w(r);
		}));
	}

	/**
	 * Calls hook with the id of each run heard of settling in another
	 * process (the store's notifications, when it has them: a hint only);
	 * returns how to stop.
	 */
	onSettledElsewhere(hook: (runId: string) => void): () => void {
		this.heardHooks.add(hook);
		return () => this.heardHooks.delete(hook);
	}

	/** Calls hook with each run that settles in this process, and whether a replay here is sure to read it (Changes.read); returns how to stop. */
	onSettled(hook: (r: RunInfo, read: boolean) => void): () => void {
		this.settledHooks.add(hook);
		return () => this.settledHooks.delete(hook);
	}

	/** Returns once the work started here (steps, timers that fired) is done. */
	async idle(): Promise<void> {
		while (this.busy.size > 0) await Promise.allSettled([...this.busy]);
	}

	/**
	 * idle, for the work of run runId alone: the replay of reach reads the run
	 * next, under a drive lease that keeps other processes from driving. What
	 * settles the run from now on, it may miss (ADR 0107).
	 */
	async idleOf(runId: string, reach: Reach): Promise<void> {
		for (let of; (of = this.busyOf.get(runId)); ) await Promise.allSettled([...of]);
		this.unreads(runId, reach);
	}

	/** idle, and no transaction is under way either: no step is about to start. */
	async quiet(): Promise<void> {
		while (this.busy.size + this.writing.size > 0) await Promise.allSettled([...this.busy, ...this.writing]);
	}

	/**
	 * Drains (Kairo.drain): arms no timer here and runs no sweep from now
	 * on, and drops the timers armed here: they stay in the database, for a
	 * tick (here or elsewhere) to fire.
	 */
	drain(): void {
		this.draining = true;
		for (const t of this.timers.values()) clearTimeout(t);
		this.timers.clear();
	}

	/**
	 * Begins to stop (Kairo.close): as drain, and no step starts here from
	 * now on, but one whose intent is recorded already: that one always
	 * does, so that none is taken for one that may have run when it never
	 * did (issue #277). Those that run go on until close.
	 */
	stop(): void {
		this.stopping = true;
		this.drain();
	}

	/** Registers node specs and the handler that runs their steps here. */
	registerActions(specs: NodeSpec[], handler: ActionHandler): void {
		this.core.register(specs);
		this.handler = handler;
	}

	get supportsSharedRates(): boolean {
		return typeof this.store.admitDestination === 'function';
	}

	async admitDestination(request: SharedRateRequest): Promise<number> {
		if (!this.store.admitDestination) throw new Error('store does not support shared destination limits');
		return this.store.admitDestination(request);
	}

	/** Compiles a plan; runs of it name it. */
	registerPlan(definition: { name: string; [k: string]: unknown }): Compiled {
		const c = this.core.compile(definition);
		this.plans.set(c.name, c);
		return c;
	}

	/** Plan name, registered here, or made now from planFor. */
	private plan(name: string): Compiled | undefined {
		const c = this.plans.get(name);
		if (c || !this.planFor) return c;
		const def = this.planFor(name);
		return def ? this.registerPlan(def) : undefined;
	}

	/**
	 * Whether runs of plan name can be applied events here: its plan is
	 * registered, or made from planFor (ADR 0088: the run viewer checks it
	 * before an operation, so as not to apply one in part).
	 */
	knowsPlan(name: string): boolean {
		return this.plan(name) !== undefined;
	}

	/** The lease period (ms). */
	get lease(): number {
		return this.leaseMs;
	}

	/**
	 * Starts a run of plan, or finds it: a run id is an idempotency key, and
	 * a run that exists (running or finished) is not started again. parent:
	 * the run that makes this one, which it is kept and removed with (ADR 0054).
	 * generation: that of the run made or found (ADR 0097; "" for one made
	 * before generations).
	 */
	async run(plan: string, input: unknown, opts: RunStart): Promise<{ run_id: string; existing: boolean; generation: string }> {
		const p = this.plan(plan);
		if (!p) throw new KairoError(404, `no plan ${plan}`);
		const at = this.now();
		const ev: CoreEvent = { kind: 'start', at, data: input ?? null, ...(opts.vars ? { vars: opts.vars } : {}) };
		const then = (opts.then ?? []).map((e) => ({ ...e, at }) as CoreEvent);
		const events = [ev, ...then];
		const start = { ...opts, plan: p, at };
		try {
			const r = await this.processReported(opts.runId, ANY_RUN, events, start);
			return { run_id: opts.runId, existing: r.existing, generation: r.generation };
		} catch (e) {
			// Two processes starting one id at once: the one that lost finds it,
			// in a transaction of its own, where it is checked with the run it
			// finds (ADR 0099), not taken as its own. Not for an earlier run of
			// the id (the row found is another's), a request refused, or a
			// parent to be given its generation first.
			if (e instanceof StaleRunError || refused(e) || e instanceof ParentGenNeededError) throw e;
			const row = await this.store.get(opts.runId).catch(() => undefined);
			if (!row) throw e;
			const r = await this.processReported(opts.runId, ANY_RUN, events, start);
			return { run_id: opts.runId, existing: r.existing, generation: r.generation };
		}
	}

	/**
	 * The store this runtime was given (not wrapped for retries).
	 * @internal
	 */
	givenStore(): Store {
		return this.given;
	}

	/** Run runId's row as the store keeps it (undefined: none). Reads only. */
	row(runId: string): Promise<RunRow | undefined> {
		return this.store.get(runId);
	}

	/**
	 * Run runId of generation gen, the one a request was checked with or
	 * made (ADR 0097, 0099): another run of the id there, or none, is not it
	 * (StaleRunError).
	 */
	async getGen(runId: string, gen: string): Promise<RunInfo> {
		const row = await this.store.get(runId);
		if (!row || (row.generation ?? '') !== gen) throw new StaleRunError(`kairo: the work is for an earlier run of the same id: ${runId}`);
		return info(row);
	}

	/**
	 * Claims workflow run's drive lease with token for this process (ADR
	 * 0059): whether no other process holds it. Only for the run of
	 * generation gen (ADR 0097).
	 */
	claimDrive(run: string, token: number, gen: string): Promise<boolean> {
		const now = this.now();
		return this.store.claimDrive({ run, act: 0, attempt: token, owner: this.owner, until: now + this.leaseMs, generation: gen }, now);
	}

	/**
	 * Ends the drive lease of the run of generation gen (this process's,
	 * unless owner is given): removed, or (resume) left expired.
	 */
	endDrive(run: string, token: number, gen: string, resume: boolean, owner = this.owner): Promise<void> {
		return this.store.endDrive({ run, act: 0, attempt: token, owner, until: 0, generation: gen }, this.now(), resume);
	}

	/** Leaves a drive of the run of generation gen ownerless until its ordinary lease expiry (ADR 0063). */
	retryDrive(run: string, token: number, gen: string): { at: number; done: Promise<void> } {
		const at = this.now() + this.leaseMs;
		return { at, done: this.store.handOver({ run, act: 0, attempt: token, owner: '', until: at, generation: gen }) };
	}

	/**
	 * The generation of run runId ("" if there is no such run), giving one
	 * first to a run made before generations (ADR 0097), with its leases
	 * and timers.
	 */
	ensureGeneration(runId: string): Promise<string> {
		return this.store.withRun(runId, (row) => {
			if (!row) return { events: [], result: '' };
			if (row.generation) return { events: [], result: row.generation };
			const gen = newGeneration();
			return { events: [], row: adopted(row, gen), adoptGeneration: true, generation: gen, result: gen };
		});
	}

	/** The generation of the run of runId now ("": none), given one first if it was made before generations (ADR 0097). */
	async currentGeneration(runId: string): Promise<string> {
		const row = await this.store.get(runId);
		if (!row) return '';
		return row.generation || this.ensureGeneration(runId);
	}

	/** Counts a workflow driven here (its lease renewed) while it is. */
	driving(on: boolean): void {
		this.drives += on ? 1 : -1;
		this.renew();
	}

	/** Root runs in creation order (ADR 0059). */
	async list(f: ListFilter): Promise<RunInfo[]> {
		return (await this.store.list(f)).map(info);
	}

	/**
	 * Run runId and every run under it, each with its recorded events, read
	 * in one transaction (ADR 0088); undefined if there is no such run.
	 * Reads only.
	 */
	async tree(runId: string): Promise<{ info: RunInfo; events: CoreEvent[] }[] | undefined> {
		if (!this.store.tree) throw new Error("this store cannot read runs' events");
		return (await this.store.tree(runId))?.map((t) => ({ info: info(t.run), events: t.events }));
	}

	/** Direct children of runId (ADR 0054, 0062). */
	async children(runId: string): Promise<RunInfo[]> {
		return (await this.store.children(runId)).map(info);
	}

	/**
	 * Marks (on) or unmarks the reach of child run runId by a replay of the
	 * parent run of generation parentGen (ADR 0062, 0097): a replay of an
	 * earlier run of the parent's id does not reach the child made under the
	 * parent run now.
	 */
	reach(runId: string, parentGen: string, on: boolean): void {
		const key = reachKey(runId, parentGen);
		const n = this.reached.get(key) ?? 0;
		if (on) this.reached.set(key, n + 1);
		else if (n <= 1) this.reached.delete(key);
		else this.reached.set(key, n - 1);
	}

	/** Ends the reach of child run runId by the replay of reach, if it was published. */
	unreach(runId: string, reach: Reach): void {
		this.unreads(runId, reach);
		if (reach.on) this.reach(runId, reach.gen, false);
	}

	/**
	 * Notes that the replay of reach is yet to read how child run runId
	 * settles, if a step this process runs settles it; or (settles) if the
	 * replay does itself, a child workflow it drives.
	 */
	reads(runId: string, reach: Reach, settles: boolean): void {
		if (!this.leaseParents) return;
		reach.settles = settles;
		const key = reachKey(runId, reach.gen);
		const of = this.readers.get(key);
		if (of) of.add(reach);
		else this.readers.set(key, new Set([reach]));
	}

	private unreads(runId: string, reach: Reach): void {
		const key = reachKey(runId, reach.gen);
		const of = this.readers.get(key);
		if (of?.delete(reach) && of.size === 0) this.readers.delete(key);
	}

	/**
	 * The drive lease of a replay sure to read that child run runId, made
	 * under parent's run of generation parentGen, settles now. own: by the
	 * outcome of a step this process runs, which the replay waits for (idle).
	 */
	private readerOf(runId: string, parent: string, parentGen: string, own: boolean): Changes<unknown>['readBy'] {
		for (const r of this.readers.get(reachKey(runId, parentGen)) ?? []) {
			if (!r.drive || r.drive.over || !(own || r.settles)) continue;
			r.drive.unread.add(r);
			return { run: r.drive.run, generation: r.drive.generation, owner: this.owner, nested: r.drive.child || r.drive.run !== parent };
		}
		return undefined;
	}

	/** The lease the last tick left of child workflow id, as no replay had reached it; once. */
	takeUnreached(id: string): LeaseRow | undefined {
		const l = this.unreached.get(id);
		this.unreached.delete(id);
		return l;
	}

	/**
	 * Whether a replay of the parent run of generation parentGen reached
	 * child run runId.
	 * @internal
	 */
	reachedBy(runId: string, parentGen: string): boolean {
		return this.reached.has(reachKey(runId, parentGen));
	}

	/**
	 * Whether run runId may go on now (advance): a run with a parent only
	 * once a replay of the parent run it was made under reached it (ADR
	 * 0062). As advance, one whose parent is gone is cancelled, and a parent
	 * that has not reached it is woken.
	 * @internal
	 */
	async mayAdvance(runId: string): Promise<boolean> {
		try {
			return (await this.advance(runId, async () => true)) === true;
		} catch (e) {
			if (e instanceof ParentNotReached) return false;
			throw e;
		}
	}

	/**
	 * Processes this child's recovery work after its parent replay reaches
	 * it. parentGen is the generation of the parent run whose replay reached
	 * it, and gen the child run's (ADR 0097): a run of the id made under
	 * another parent run is not resumed, and only what is of the child run
	 * checked is (one made again after the check is another, which this
	 * replay did not reach). parentGen "": not checked (the run was made just
	 * now, under that run); gen "": read with the check.
	 */
	async resumeReached(runId: string, parentGen = '', gen = ''): Promise<void> {
		if (this.stopping) return; // the next process's to resume
		await this.track(this.resume(runId, parentGen, gen), this.writing);
	}

	private async resume(runId: string, parentGen: string, gen: string): Promise<void> {
		if (!gen || parentGen) {
			const row = await this.store.get(runId);
			if (!row) return;
			if (parentGen && (row.parentGeneration ?? '') !== parentGen)
				throw new StaleRunError(`kairo: the work is for an earlier run of the same id: ${runId} is not a child of this run of ${row.parent}`);
			if (gen && (row.generation ?? '') !== gen) throw new StaleRunError(`kairo: the work is for an earlier run of the same id: ${runId}`);
			// Made before generations: given one first.
			gen = row.generation || (await this.ensureGeneration(runId));
		}
		const all = await this.store.recoverable(runId, this.now());
		const pending = { leases: all.leases.filter((l) => l.generation === gen), timers: all.timers.filter((t) => t.generation === gen) };
		for (const l of pending.leases) {
			try {
				await this.recover(l);
			} catch (e) {
				this.recordStuck(runId, e);
				await this.store.handOver({ ...l, owner: '', until: this.now() + this.leaseMs })
					.catch((putOff) => this.logger.warn('kairo: putting off a lease', { run: runId, err: putOff }));
				throw e;
			}
		}
		for (const t of pending.timers) {
			try {
				await this.fire(t);
			} catch (e) {
				this.recordStuck(runId, e);
				await this.putOff(t);
				throw e;
			}
		}
	}

	/** Fallback for absent or lost process notifications (ADR 0059, 0079). */
	async recheck(): Promise<void> {
		for (const id of [...this.waiters.keys()]) {
			const r = await this.get(id).catch(() => undefined);
			if (r && SETTLED.has(r.status)) for (const w of this.waiters.get(id) ?? []) w(r);
		}
	}

	async get(runId: string): Promise<RunInfo> {
		const row = await this.store.get(runId);
		if (!row) throw new KairoError(404, `no run ${runId}`);
		return info(row);
	}

	/**
	 * Waits until the run has finished or stopped for review (in this
	 * process's view); with until DONE, only until it has finished.
	 */
	async wait(runId: string, signal?: AbortSignal, until: ReadonlySet<string> = SETTLED, gen = ''): Promise<RunInfo> {
		let resolve!: (r: RunInfo) => void;
		let reject!: (e: unknown) => void;
		const done = new Promise<RunInfo>((res, rej) => ((resolve = res), (reject = rej)));
		done.catch(() => {});
		const wake = (r: RunInfo) => {
			// Another run of the id settled: the one waited for is gone (ADR 0097, 0099).
			if (gen && generationsOf(r).generation !== gen) reject(new StaleRunError(`kairo: the work is for an earlier run of the same id: ${runId}`));
			else if (until.has(r.status)) resolve(r);
		};
		let set = this.waiters.get(runId);
		if (!set) this.waiters.set(runId, (set = new Set()));
		set.add(wake);
		try {
			// Registered first, then read: an end between the two still wakes us.
			const now = gen ? await this.getGen(runId, gen) : await this.get(runId);
			if (until.has(now.status)) return now;
			if (!signal) return await done;
			return await new Promise<RunInfo>((res, rej) => {
				const abort = () => rej(signal.reason ?? new Error('aborted'));
				if (signal.aborted) return abort();
				signal.addEventListener('abort', abort, { once: true });
				done.then(
					(r) => {
						signal.removeEventListener('abort', abort);
						res(r);
					},
					(e) => {
						signal.removeEventListener('abort', abort);
						rej(e);
					},
				);
			});
		} finally {
			set.delete(wake);
			if (set.size === 0) this.waiters.delete(runId);
		}
	}

	/** Waits until the run has finished: one stopped for review waits for its review (ADR 0058). */
	waitDone(runId: string, signal?: AbortSignal): Promise<RunInfo> {
		return this.wait(runId, signal, DONE);
	}

	/**
	 * wait and waitDone of the run of runId of generation gen, the one a
	 * request was checked with or made (ADR 0097, 0099): another run of the
	 * id there (or none) is not it, and its outcome is not this run's
	 * (StaleRunError).
	 */
	waitGen(runId: string, gen: string, signal?: AbortSignal): Promise<RunInfo> {
		return this.wait(runId, signal, SETTLED, gen);
	}

	waitDoneGen(runId: string, gen: string, signal?: AbortSignal): Promise<RunInfo> {
		return this.wait(runId, signal, DONE, gen);
	}

	async signal(runId: string, name: string, payload: unknown = null): Promise<void> {
		await this.signalApplied(runId, name, payload);
	}

	/**
	 * Applies a signal and says whether its event was recorded (ADR 0064).
	 * meta, if any, is kept in the wait's outcome as "_kairo_signal" (ADR 0071).
	 */
	async signalApplied(runId: string, name: string, payload: unknown = null, meta?: unknown): Promise<boolean> {
		const ev: CoreEvent = { kind: 'signal', at: this.now(), name, data: payload };
		if (meta !== undefined) ev.meta = meta;
		return (await this.processReported(runId, ANY_RUN, [ev])).applied;
	}

	/** Applies signal name to the run of runId of generation gen (ADR 0097; "": whichever run has the id). */
	async signalGen(runId: string, gen: string, name: string, payload: unknown = null): Promise<void> {
		await this.processReported(runId, orAny(gen), [{ kind: 'signal', at: this.now(), name, data: payload }]);
	}

	async cancel(runId: string): Promise<void> {
		await this.cancelGen(runId, '');
	}

	/** Cancels the run of runId of generation gen (ADR 0097; "": whichever run has the id). */
	async cancelGen(runId: string, gen: string): Promise<void> {
		await this.process(runId, orAny(gen), [{ kind: 'cancel', at: this.now(), error: 'cancelled' }]);
	}

	/**
	 * Cancels run runId if it is a child of the parent run of generation
	 * parentGen (ADR 0097): one made for an earlier run of the parent's id
	 * is not this parent's. parentGen "": any.
	 */
	async cancelChild(runId: string, parentGen: string): Promise<void> {
		if (!parentGen) return this.cancel(runId);
		await this.processReported(runId, ANY_RUN, [{ kind: 'cancel', at: this.now(), error: 'cancelled' }], undefined, [],
			(row) => !!row && (row.parentGeneration ?? '') === parentGen);
	}

	/**
	 * Settles a step stopped for review (ADR 0058), or a real attempt out
	 * that cannot go on (its action is no longer real, ADR 0060): it took
	 * effect (with output), or it did not (error; the run fails).
	 */
	async resolve(runId: string, output: unknown, error?: string): Promise<void> {
		const row = await this.store.get(runId);
		if (!row) throw new KairoError(404, `no run ${runId}`);
		const ins = this.core.inspect(row.state);
		// Stopped for review; or a real attempt out that cannot go on because
		// its action is no longer real (ADR 0060): only then, not one out as
		// usual (unknown marks it so to the core).
		let acts = ins.review ?? [];
		let out = false;
		if (acts.length === 0 && ins.intents?.length) {
			const plan = this.plan(row.plan);
			if (plan && row.hash !== plan.hash && this.effectWeakened(plan, row)) [acts, out] = [ins.intents, true];
		}
		if (acts.length === 0) throw new KairoError(409, `run ${runId} has no step stopped for review`);
		const ev: CoreEvent = {
			kind: 'resolve',
			at: this.now(),
			act: acts[0],
			...(out ? { unknown: true } : {}),
			...(error !== undefined ? { error } : { data: output ?? null }),
		};
		await this.process(runId, orAny(row.generation), [ev]);
	}

	/**
	 * Takes up what no process is doing: steps whose lease expired (their
	 * process stopped) and timers that are due (also those armed by other
	 * processes). Runs whose plan is not registered here are left alone. One
	 * run that cannot go on does not stop the others (ADR 0060): it is
	 * logged and observed (run.stuck), and put off a lease period, so that it
	 * does not stay first of what each tick takes up. Throws only when the
	 * store fails.
	 */
	async tick(): Promise<void> {
		await this.checkOwners().catch((e) => this.logger.warn('kairo: checking owners', { err: e }));
		this.lastSweep = this.now();
		let leases = await this.store.expiredLeases(this.now(), 1000);
		// Of runs made before generations: given theirs first, and read again (ADR 0097).
		if (await this.adoptRuns(leases.filter((l) => !l.generation).map((l) => l.run))) leases = await this.store.expiredLeases(this.now(), 1000);
		this.unreached.clear();
		for (const l of leases) {
			if (this.stopping) return;
			if (l.act === 0) this.unreached.set(l.run, l); // before what may reach it is driven
			// A workflow's driver stopped (ADR 0059).
			const p = l.act === 0
				? this.advance(l.run, async () => {
					this.unreached.delete(l.run);
					await this.lostDrive?.(l);
				}, true)
				: this.recover(l);
			if (await this.stuck(l.run, p))
				await this.store.handOver({ ...l, owner: '', until: this.now() + this.leaseMs }).catch((e) => this.logger.warn('kairo: putting off a lease', { run: l.run, err: e }));
		}
		let timers = await this.store.dueTimers(this.now(), 1000);
		if (await this.adoptRuns(timers.filter((t) => !t.generation).map((t) => t.run))) timers = await this.store.dueTimers(this.now(), 1000);
		for (const t of timers) {
			if (this.stopping) return;
			if (await this.stuck(t.run, this.fire(t))) await this.putOff(t);
		}
		// Finished trees past the time they are kept (ADR 0054).
		if (Number.isFinite(this.keepMs)) await this.store.removeFinished(this.now() - this.keepMs, REMOVE_PER_TICK);
		await this.store.pruneDestinationRates?.(REMOVE_PER_TICK);
	}

	/**
	 * Gives runs made before generations theirs, with their leases and
	 * timers (ADR 0097); whether some were, so what was read of them is to be
	 * read again (it now carries the generation).
	 */
	private async adoptRuns(runs: string[]): Promise<boolean> {
		const seen = new Set(runs);
		for (const id of seen) await this.ensureGeneration(id);
		return seen.size > 0;
	}

	/**
	 * Arms due timer t a lease period later: a run that cannot go on does
	 * not stay first of what each tick takes up. A timer of an earlier run of
	 * the id (ADR 0097) is removed instead.
	 */
	private async putOff(t: TimerRow): Promise<void> {
		const gen = t.generation ?? '';
		const later: TimerRow = { ...t, at: this.now() + this.leaseMs };
		await this.store
			.withRun(t.run, (row) => {
				if (!row) return { events: [], result: undefined };
				if ((row.generation ?? '') !== gen) return { events: [], generation: gen, deleteTimers: [t.timer], result: undefined };
				return { events: [], generation: gen, setTimers: [later], result: undefined };
			})
			.catch((e) => this.logger.warn('kairo: putting off a timer', { run: t.run, err: e }));
	}

	/**
	 * Awaits p; logs and observes the run if it could not go on now (but one
	 * whose plan is another process's, and work for an earlier run of the id,
	 * which is logged where it is found, ADR 0097): whether it could not.
	 */
	private async stuck(runId: string, p: Promise<unknown> | undefined): Promise<boolean> {
		try {
			await p;
			return false;
		} catch (e) {
			if (e instanceof ParentNotReached) return false;
			if (e instanceof StaleRunError) return true;
			try {
				skipUnknownPlan(e);
				return false;
			} catch {
				this.recordStuck(runId, e);
				return true;
			}
		}
	}

	/** Logs and observes a run that could not go on now. */
	recordStuck(runId: string, e: unknown): void {
		this.logger.warn('kairo: a run cannot go on', { run: runId, err: e });
		this.observe({ kind: 'run.stuck', runId, error: String((e as Error)?.message ?? e) });
	}

	/**
	 * The process that had l's step stopped. A real step whose intent was
	 * recorded may have acted: its outcome is unknown. One without its
	 * intent was still waiting to pass its limits and never acted (ADR
	 * 0085): the core's recovery dispatches it again, once no step of its
	 * run is still out elsewhere (it recovers the whole run). Any other
	 * step records no intent and may have acted: its attempt's outcome is
	 * unknown too. That waits for its backoff, and a second recovery of the
	 * same attempt finds it stale (issue #192).
	 */
	private async recover(l: LeaseRow): Promise<boolean> {
		const row = await this.store.get(l.run);
		if (row) {
			const ins = this.inspectRun(row);
			if (ins.waiting?.includes(l.act)) {
				const { leases } = await this.store.recoverable(l.run, this.now());
				const lost = new Set(leases.filter((x) => x.act !== 0).map((x) => x.act));
				if (!(ins.dispatched ?? []).every((a) => lost.has(a))) return false; // another step of the run is still out: later
				// Steps of the run that may have acted (all but those waiting)
				// are settled as unknown first (their leases end with it); then
				// the rest go again.
				for (const x of leases) {
					if (x.act !== 0 && !ins.waiting?.includes(x.act)) await this.unknownOutcome(x);
				}
				// Still never acted: another recovery (this process's replay, or
				// another process) may have dispatched it again meanwhile, its
				// intent recorded; that one is not recovered twice.
				return this.advance(l.run, async () => (await this.processReported(l.run, l.generation ?? '', [{ kind: 'recover', at: this.now() }], undefined, [], (r) => {
					if (!r) return false;
					return !!this.inspectRun(r).waiting?.includes(l.act);
				})).existing);
			}
		}
		return this.unknownOutcome(l);
	}

	/**
	 * Inspects row with what its plan tells. A step without its intent never acted only if it was real when its attempt started: the
	 * plan here tells that only if it is the one the run goes on under (same hash). A plan changed since (an action declared real now,
	 * issue #192 review) or not here tells nothing. Only the SDK's plans adopt a changed plan, and of those only a call's has steps,
	 * one: an event applied under the new plan either settles its attempt out or was its intent.
	 */
	private inspectRun(row: RunRow): Inspection {
		const plan = this.plan(row.plan);
		return plan && plan.hash === row.hash ? this.core.inspectRun(plan.plan, row.state) : this.core.inspect(row.state);
	}

	/**
	 * Of the steps acts whose outcomes came, those whose leases end. An outcome the core applied ends its attempt's lease; a stale one
	 * (ignored) ends it only if no attempt of its step is out in state. A step's lease is written with its dispatch, in the same
	 * transaction as the state, so one of a step with an attempt out is that attempt's.
	 */
	private endedLeases(acts: number[], applied: Set<number>, state: Uint8Array): number[] {
		let out: number[] | undefined;
		return acts.filter((a) => {
			if (applied.has(a)) return true;
			out ??= state.length ? (this.core.inspect(state).dispatched ?? []) : [];
			return !out.includes(a);
		});
	}

	private unknownOutcome(l: LeaseRow): Promise<boolean> {
		return this.advance(l.run, () => this.process(l.run, l.generation ?? '', [{ kind: 'step_err', at: this.now(), act: l.act, attempt: l.attempt, unknown: true, retryable: true,
			error: 'the process running the step stopped', error_type: 'process_lost' }]));
	}

	/**
	 * Applies apply to run runId if it may go on: one with a parent only once
	 * a replay of the parent run it was made under reached it (ADR 0062,
	 * 0097). One whose parent (or a run above it) is gone, finished, or made
	 * again since is cancelled instead. drive: it is for its drive lease. No
	 * replay reaches a child started from outside: that lease is lostDrive's to
	 * judge (ADR 0065).
	 */
	private async advance<T>(runId: string, apply: () => Promise<T>, drive = false): Promise<T | false> {
		const row = await this.store.get(runId);
		if (!row?.parent) return apply();
		let root = row.parent;
		let parentGen = row.parentGeneration ?? ''; // of the parent run each one was made under
		for (let parent: string | null = row.parent; parent; ) {
			const p = await this.store.get(parent);
			// Gone, finished, or made again since (ADR 0097): the run each one
			// was made under is gone.
			if (!p || DONE.has(p.status) || (parentGen && p.generation && p.generation !== parentGen)) {
				await this.cancelGen(runId, row.generation ?? '');
				return false;
			}
			root = parent;
			parent = p.parent;
			parentGen = p.parentGeneration ?? '';
		}
		// Reached by a replay of the parent run it was made under, not of an
		// earlier run of the parent's id (ADR 0097).
		if (!this.reachedBy(runId, row.parentGeneration ?? '') && !(drive && startedOutside(row))) {
			this.wakeTree?.(row.parent, root);
			throw new ParentNotReached('the parent replay has not reached this child');
		}
		return apply();
	}

	/**
	 * Stops, as a process that stops: no new step starts, timers are
	 * dropped (they stay in the database), steps running here are aborted
	 * and left behind (untilClosed). Returns once what this runtime was
	 * writing is written.
	 */
	async close(): Promise<void> {
		this.stop();
		this.closed = true;
		for (const a of this.running.values()) a.abort();
		this.running.clear();
		for (const leave of this.leaving) leave();
		this.renew();
		await this.quiet();
		await this.unlisten?.();
		await this.live?.close();
		await this.store.close();
	}

	/** What gives up each function untilClosed waits for. */
	private readonly leaving = new Set<() => void>();

	/**
	 * What p, a function of the application's, comes to; or throws left once
	 * this runtime closes: it may never answer, and close does not wait for
	 * it (ADR 0059, 0073).
	 */
	untilClosed<T>(p: Promise<T>, left: () => Error): Promise<T> {
		return new Promise<T>((resolve, reject) => {
			const leave = () => reject(left());
			this.leaving.add(leave);
			if (this.closed) leave();
			const answered = () => this.leaving.delete(leave);
			p.then((v) => (answered(), resolve(v)), (e) => (answered(), reject(e)));
		});
	}

	/** This process's liveness mark (ADR 0086), if the store has one. */
	private live: Liveness | undefined;
	/** Told when this process lost its mark: it must stop (ADR 0086). */
	onLost?: () => void;

	/**
	 * Takes up the leases of owners whose mark is provably gone, without
	 * waiting for them to expire (ADR 0086): whether there were any. A
	 * process that lost its own mark is told to stop (onLost).
	 */
	async checkOwners(): Promise<boolean> {
		const live = this.live;
		if (!live || this.closed || !this.store.leaseOwners) return false;
		if (live.lost()) {
			this.onLost?.();
			return false;
		}
		let took = false;
		for (const o of await this.store.leaseOwners(this.now())) {
			if (o === this.owner || !(await live.gone(o))) continue;
			await this.store.expireLeases(o, this.now());
			took = true;
		}
		if (live.lost()) this.onLost?.();
		return took;
	}

	/** Renews this process's leases while it runs steps; one timer for all of them. */
	private renew(): void {
		if ((this.running.size > 0 || this.drives > 0) && !this.closed) {
			this.renewal ??= setInterval(() => this.renewNow(), Math.max(this.leaseMs / 3, 10));
			return;
		}
		clearInterval(this.renewal);
		this.renewal = undefined;
	}

	/**
	 * Renews them once, one renewal at a time: those that come due while the
	 * store is slow to answer are one more after it, not a queue of updates
	 * of the same rows (issue #280).
	 */
	private renewNow(): void {
		if (this.renewing) {
			this.renewalDue = true;
			return;
		}
		this.renewing = true;
		this.renewalDue = false;
		const once = async () => {
			try {
				await this.store.renewLeases(this.owner, this.now() + this.leaseMs, this.drivesHeld());
			} finally {
				this.renewing = false;
				if (this.renewalDue && this.renewal) this.renewNow();
			}
		};
		this.background(once(), 'kairo: renewing leases');
	}

	private track<T>(p: Promise<T>, among = this.busy): Promise<T> {
		among.add(p);
		void p.catch(() => {}).finally(() => among.delete(p));
		return p;
	}

	/**
	 * Applies events to run id in one transaction, then carries out the
	 * commands. With start, a new run of that plan (or the existing one: the
	 * answer says which).
	 *
	 * gen is the generation of the run the events are for (ADR 0097): they
	 * apply to that run only, checked in the same transaction; ANY_RUN for
	 * whichever run has the id; "" (work that carries none) for no run.
	 * Work for another run changes nothing of it, and throws StaleRunError.
	 */
	private async process(runId: string, gen: string, events: CoreEvent[], start?: RunStart & { plan: Compiled; at: number }): Promise<boolean> {
		return (await this.processReported(runId, gen, events, start)).existing;
	}

	/**
	 * Set by the runtime's host (the SDK's Kairo): whether a real step being
	 * dispatched passes its limits at once, its slots then taken for it.
	 * Its intent is recorded with its dispatch only then; one that is to
	 * wait records it once it passes (recordIntent, ADR 0085). Without it,
	 * every real step's intent goes with its dispatch.
	 */
	admitNow?: (runId: string, gen: string, c: CoreCommand) => boolean;
	/** Gives back what admitNow took for a step that is not carried out. */
	unadmit?: (runId: string, gen: string, c: CoreCommand) => void;

	/**
	 * Records the intent of a real step that passed its limits after it was
	 * dispatched (ADR 0085): whether it was (not if the step is no longer
	 * that attempt's, cancelled or taken up elsewhere). gen: the generation
	 * of the step's run (ADR 0097). Throws, and records nothing, once the
	 * runtime stops.
	 */
	async recordIntent(runId: string, act: number, attempt: number, gen: string): Promise<boolean> {
		const { applied } = await this.processReported(runId, gen, [{ kind: 'intent', at: this.now(), act, attempt }], undefined, [], () => !this.stopping);
		if (!applied && this.stopping) throw new Error('kairo: the runtime stops');
		return applied;
	}

	/** process, telling more. Tracked to its end: a step whose intent it records is then handed over (carryOut). */
	private processReported(...args: Parameters<Embedded['processNow']>): ReturnType<Embedded['processNow']> {
		return this.track(this.processNow(...args), this.writing);
	}

	private async processNow(
		runId: string,
		gen: string,
		events: CoreEvent[],
		start?: RunStart & { plan: Compiled; at: number },
		sharedRates: SharedRateSettlement[] = [],
		when?: (row: RunRow | undefined) => boolean,
		own = false,
	): Promise<{ existing: boolean; applied: boolean; generation: string }> {
		// Steps admitted at once, in any try of the transaction below: given
		// back unless carried out.
		const admitted = new Map<string, { c: CoreCommand; gen: string }>();
		let out: Awaited<ReturnType<Embedded["transact"]>>;
		try {
			out = await this.transact(runId, gen, events, start, sharedRates, admitted, when, own);
		} catch (e) {
			for (const a of admitted.values()) this.unadmit?.(runId, a.gen, a.c);
			throw e;
		}
		const carried = new Set(out.stale ? [] : out.commands.filter((c) => c.intent).map((c) => `${c.act}\0${c.attempt}`));
		for (const [k, a] of admitted) if (!carried.has(k)) this.unadmit?.(runId, a.gen, a.c);
		if (out.stale) {
			this.logger.warn('kairo: work for an earlier run of the id changed nothing (ADR 0097)', { run: runId });
			throw new StaleRunError(`kairo: the work is for an earlier run of the same id: ${runId}`);
		}
		if (out.reached && start?.reach && !start.reach.on) {
			// Committed: the reach is published (ADR 0062, 0099), before what
			// the run does next (its step, carried out below) can settle it or
			// be recovered.
			this.reach(runId, start.reach.gen, true);
			start.reach.on = true;
			if (!start.workflow) this.reads(runId, start.reach, false);
		}
		return { ...this.afterTransaction(runId, out), generation: out.generation };
	}

	/** own: events are the outcome of a step this process ran (dispatch). Until its transaction ends, the step is under way (idle). */
	private async transact(
		runId: string,
		gen: string,
		events: CoreEvent[],
		start: (RunStart & { plan: Compiled; at: number }) | undefined,
		sharedRates: SharedRateSettlement[],
		admitted: Map<string, { c: CoreCommand; gen: string }>,
		when: ((row: RunRow | undefined) => boolean) | undefined,
		own: boolean,
	) {
		const written: { changes?: Changes<unknown> } = {};
		const out = await this.store.withRun(runId, (row) => {
			// Of a drive that stopped with the runtime: it makes nothing more.
			if (this.stopping && start?.signal?.aborted && !start.submitted) throw new Error('kairo: the runtime stops');
			// A step's outcome ends its lease; a stale one only if no attempt of
			// its step is out now, as the lease then is a newer attempt's (issue
			// #192 review).
			const endLeases = events.filter((e) => OUTCOMES.has(e.kind) && e.act !== undefined).map((e) => e.act!);
			const nothing = { existing: false, applied: false, started: false, settled: false, stale: false, reached: false, commands: [] as CoreCommand[], row, generation: '' };
			// The run driven is gone, or made again since: no other is made for it.
			if (start?.existingGen && (!row || (row.generation ?? '') !== start.existingGen)) return { events: [], result: { ...nothing, stale: true } };
			if (row && start) {
				let found = row.generation ?? '';
				let adoption = {};
				if (start.check) {
					// The run found was made for this request, or nothing of it
					// changes (ADR 0099).
					if (!start.request) throw new Error(`kairo: run ${runId} checked without a request`);
					verifyRequest(runId, row, start.request);
					if (start.submitted && start.parent && row.parent !== start.parent) {
						// Under another parent: refused as the request is, before
						// anything is written (ADR 0065, 0099).
						throw new ParentUnavailableError(`parent ${start.parent}: run ${runId} already belongs to parent ${JSON.stringify(row.parent ?? '')}`);
					}
					if (!found) {
						// Joined, a run made before generations is given its own in
						// the same transaction (ADR 0097): what the request goes on
						// with is this run, not one of the id made after (ADR 0099).
						// A submission's only if its parent can still have it
						// (ADR 0065): refused otherwise, and this is not written.
						found = newGeneration();
						adoption = { row: adopted(row, found), adoptGeneration: true, generation: found,
							...(start.submitted && row.parent && !DONE.has(row.status) ? { guardParent: row.parent } : {}) };
					}
				}
				return { events: [], ...adoption, result: { ...nothing, existing: true, reached: true, generation: found } };
			}
			// The parent has no generation yet: a run is not made under it here,
			// but one there is checked (above).
			if (!row && start?.needParentGen) throw new ParentGenNeededError(`kairo: parent ${start.parent} is given a generation first`);
			// The run's generation; a run made before them is given one now.
			let runGen = '';
			let adopt = false;
			if (row) {
				runGen = row.generation ?? '';
				if (!runGen) [runGen, adopt] = [newGeneration(), true];
			} else if (start) runGen = newGeneration();
			const adoption = adopt ? { row: adopted(row!, runGen), adoptGeneration: true } : {};
			if (!row && !start && gen === ANY_RUN) return { events: [], result: nothing }; // no run of the id
			if (gen !== ANY_RUN && ((!row && !start) || (row && gen !== runGen))) {
				// For an earlier run of the id (or for none known): nothing of
				// this run changes. The leases of its own generation, if any
				// are left, are that earlier run's, and end. With no run of the
				// id, leases left without generation are of none, and end too
				// (a run made since has its own).
				const ends = gen || !row ? { generation: gen, endLeases } : {};
				return { events: [], ...ends, ...adoption, result: { ...nothing, stale: true } };
			}
			// Applied only if the run is still as it was seen.
			if (when && !when(row)) return { events: [], ...(adopt ? { ...adoption, generation: runGen } : {}), result: { ...nothing, existing: !!row, generation: runGen } };
			const plan = start ? start.plan : this.plan(row!.plan);
			if (!plan) throw new KairoError(404, `run ${runId}: plan ${row!.plan} is not registered here`);
			// Goes on under the current plan, if it may (ADR 0060): next has its hash.
			if (row && row.hash !== plan.hash) this.adoptable(runId, plan, row, events);
			let state = row?.state ?? new Uint8Array();
			const recorded: CoreEvent[] = [];
			const commands: CoreCommand[] = [];
			let res = { status: row?.status ?? 'running', output: row?.output ? JSON.parse(row.output) : undefined, error: row?.error ?? undefined };
			const appliedOutcome = new Set<number>();
			const apply = (ev: CoreEvent) => {
				const [s, r] = this.core.apply(plan.plan, runId, state, ev);
				if (r.ignored) return;
				if (OUTCOMES.has(ev.kind) && ev.act !== undefined) appliedOutcome.add(ev.act);
				state = s;
				recorded.push(ev);
				res = { status: r.status, output: r.output, error: r.error };
				for (const c of r.commands) {
					commands.push(c);
					// A real step's intent, committed with what dispatched it if
					// it passes its limits at once; else once it does (ADR 0085).
					// None once the runtime stops: the step is left as one that
					// waits for its limits, to start in the next process.
					if (c.kind === 'dispatch' && c.effect === 'real' && !this.stopping) {
						const k = `${c.act}\0${c.attempt}`;
						if (!this.admitNow || admitted.has(k) || this.admitNow(runId, runGen, c)) {
							if (this.admitNow) admitted.set(k, { c, gen: runGen });
							c.intent = true;
							apply({ kind: 'intent', at: ev.at, act: c.act, attempt: c.attempt });
						}
					}
				}
			};
			for (const ev of events) apply(ev);
			const ended = this.endedLeases(endLeases, appliedOutcome, state);
			if (recorded.length === 0) return { events: [], endLeases: ended, generation: runGen, ...adoption, result: { ...nothing, commands, generation: runGen } };
			const at = start?.at ?? this.now();
			// Every run of an SDK plan is made with its request's digest (ADR
			// 0099): the one given, or (a run made through this runtime
			// directly) the one of the input its row keeps.
			const request = !row && start ? (start.request ?? inputRequest(plan.name, JSON.stringify(events[0]?.data ?? null))) : undefined;
			const next: RunRow = {
				id: runId,
				plan: plan.name,
				hash: plan.hash,
				state,
				input: row ? row.input : JSON.stringify(events[0]?.data ?? null),
				status: res.status,
				output: res.output === undefined ? null : JSON.stringify(res.output),
				error: res.error || null,
				seq: 0, // set by the store
				createdOrder: row?.createdOrder ?? 0, // assigned by the store on first creation
				createdAt: row?.createdAt ?? at,
				updatedAt: at,
				parent: row ? row.parent : (start?.parent ?? null),
				workflow: row ? row.workflow : (start?.workflow ?? null),
				meta: row ? row.meta : start?.meta !== undefined ? JSON.stringify(start.meta) : null,
				generation: runGen,
				parentGeneration: row ? (row.parentGeneration ?? '') : (start?.parentGen ?? ''),
				// Set when the run is made only: kept as they are after (ADR 0099).
				inputDigestVersion: row ? (row.inputDigestVersion ?? 0) : request ? INPUT_DIGEST_VERSION : 0,
				inputDigest: row ? (row.inputDigest ?? '') : (request?.digest ?? ''),
			};
			const setTimers: TimerRow[] = [];
			const deleteTimers: number[] = [];
			const setLeases: LeaseRow[] = [];
			for (const c of commands) {
				if (c.kind === 'timer') setTimers.push({ run: runId, timer: c.timer!, act: c.act ?? 0, at: c.at!, generation: runGen });
				if (c.kind === 'cancel_timer') deleteTimers.push(c.timer!);
				// Dispatched to this process: leased to it while it runs.
				if (c.kind === 'dispatch') setLeases.push({ run: runId, act: c.act!, attempt: c.attempt ?? 0, owner: this.owner, until: at + this.leaseMs, generation: runGen });
			}
			const done = DONE.has(res.status);
			// Driven by this process from its start (ADR 0059).
			if (!row && start?.drive && !done) setLeases.push({ run: runId, act: 0, attempt: start.drive, owner: this.owner, until: at + this.leaseMs, generation: runGen });
			const settled = SETTLED.has(res.status) && res.status !== row?.status;
			// Its workflow is to be driven on: by this process, or, if it
			// stops first, by whichever takes the lease up (ADR 0059). Left out
			// only if a replay here is sure to read it, under a drive lease that
			// is still this process's (ADR 0107).
			let readBy: Changes<unknown>['readBy'];
			if (settled && next.parent && this.leaseParents) {
				setLeases.push({ run: next.parent, act: 0, attempt: newToken(), owner: '', until: at + this.leaseMs, generation: next.parentGeneration });
				readBy = this.readerOf(runId, next.parent, next.parentGeneration ?? '', own);
			}
			const changes = {
				notify: settled,
				events: recorded,
				row: next,
				...(!row && start?.guardParent && start.parent ? { guardParent: start.parent } : {}),
				...(!row && start?.parentGen ? { guardParentGeneration: start.parentGen } : {}),
				...(next.workflow && done ? { guardTreeSettled: true } : {}),
				setTimers,
				deleteTimers,
				clearTimers: done,
				endLeases: ended,
				setLeases,
				...(readBy ? { readBy } : {}),
				generation: runGen,
				adoptGeneration: adopt,
				// A retry after an ambiguously successful COMMIT sees the outcome
				// ignored above, so its shared settlement is not applied twice.
				sharedRates,
				result: { ...nothing, applied: true, started: !row, reached: !row && !!start, settled, commands, row: next, generation: runGen },
			};
			written.changes = changes;
			return changes;
		});
		return { ...out, read: !!written.changes?.read };
	}

	private afterTransaction(runId: string, out: Awaited<ReturnType<Embedded['transact']>>): { existing: boolean; applied: boolean } {
		const row = out.row;
		if (out.started && row && !this.closed) this.observe({ kind: 'run.started', runId, ...runAttrs(row) });
		for (const c of out.commands) this.carryOut(runId, out.generation, c);
		if (this.closed) return { existing: out.existing, applied: out.applied };
		// Settled by this transaction (not a run found settled already).
		if (out.settled && row) {
			this.observe({ kind: 'run.settled', runId, ...runAttrs(row), status: row.status, ...(row.error ? { error: row.error } : {}) });
			const r = info(row);
			for (const w of this.waiters.get(runId) ?? []) w(r);
			for (const h of this.settledHooks) h(r, out.read);
		}
		// Along the way: what no process is doing (at most once a lease period).
		if (this.now() - this.lastSweep >= this.leaseMs && !this.draining) this.background(this.tick(), 'kairo: sweeping');
		return { existing: out.existing, applied: out.applied };
	}

	/**
	 * Throws unless run row, which started under another version of plan,
	 * may go on under the current one (ADR 0060). Only the SDK's own plans
	 * (one node each) may; and not while a real attempt is out whose action
	 * the current plan does not treat as real (it would be retried on an
	 * unknown outcome, invariant 5), unless the events are safe under any
	 * settings (an outcome that is in, cancel, resolve).
	 */
	private adoptable(runId: string, plan: Compiled, row: RunRow, events: CoreEvent[]): void {
		if (!sdkPlan(plan.name)) throw new KairoError(409, `run ${runId}: plan ${row.plan} changed since it started`);
		if (events.length > 0 && events.every((e) => SAFE.has(e.kind))) return;
		if (this.effectWeakened(plan, row)) throw new EffectWeakenedError(`run ${runId}: ${EFFECT_WEAKENED} (${row.plan})`);
	}

	/** Run row, of an SDK plan, has a real attempt out whose action plan does not treat as real (ADR 0060). */
	private effectWeakened(plan: Compiled, row: RunRow): boolean {
		return sdkPlan(plan.name) && !strictlyReal(plan) && this.core.inspect(row.state).intent_durable;
	}

	/**
	 * Carries out command c of the run of runId of generation gen. What
	 * this process keeps of it is keyed by both: a run of the id made again
	 * is another (ADR 0097).
	 */
	private carryOut(runId: string, gen: string, c: CoreCommand): void {
		const key = `${runId}\0${gen}\0${c.act ?? 0}`;
		switch (c.kind) {
			case 'dispatch':
				if (this.stopping && !c.intent) return;
				this.background(this.dispatch(runId, gen, c), "kairo: applying a step's outcome", runId);
				return;
			case 'timer': {
				if (this.manualTimers || this.draining) return; // fired by tick only, or by another process
				const tk = `${runId}\0${gen}\0t${c.timer}`;
				clearTimeout(this.timers.get(tk));
				const t: TimerRow = { run: runId, timer: c.timer!, act: c.act ?? 0, at: c.at!, generation: gen };
				this.timers.set(tk, setTimeout(() => {
					this.timers.delete(tk);
					if (!this.closed) this.background(this.fire(t), 'kairo: firing a timer', runId);
				}, Math.max(0, c.at! - this.now())));
				return;
			}
			case 'cancel_timer': {
				const tk = `${runId}\0${gen}\0t${c.timer}`;
				clearTimeout(this.timers.get(tk));
				this.timers.delete(tk);
				return;
			}
			case 'abort':
				this.running.get(key)?.abort();
				return;
		}
	}

	/** Fires timer t, for the run of its generation only (ADR 0097). */
	private async fire(t: TimerRow): Promise<void> {
		await this.advance(t.run, () => this.process(t.run, t.generation ?? '', [{ kind: 'timer', at: this.now(), act: t.act, timer: t.timer }])).then(() => {});
	}

	/** Runs a dispatched step of the run of runId of generation gen here and applies its outcome. */
	private async dispatch(runId: string, gen: string, c: CoreCommand): Promise<void> {
		if (!this.handler) return;
		const key = `${runId}\0${gen}\0${c.act}`;
		const abort = new AbortController();
		this.running.set(key, abort);
		if (this.closed) abort.abort();
		this.renew();
		const task = {
			run_id: runId,
			step_id: c.step_id ?? '',
			act: c.act ?? 0,
			attempt: c.attempt ?? 0,
			idempotency_key: c.idempotency_key ?? '',
			action: c.action ?? '',
			destination: c.destination ?? c.action ?? '',
			input: c.input ?? null,
			generation: gen,
		} as Task;
		const step = { runId, action: task.action, stepId: task.step_id, attempt: task.attempt };
		const finishRunning = () => {
			this.running.delete(key);
			this.renew();
		};
		this.observe({ kind: 'step.started', ...step });
		const began = performance.now();
		let res: Result;
		let weight = 0;
		for (;;) {
			try {
				res = await this.handler(task, { signal: abort.signal, emit: () => {}, setWeight: (n) => {
					if (!Number.isSafeInteger(n) || n < 0) throw new Error('step weight must be a non-negative integer');
					weight = n;
				} });
				if (res.dispatchError && isWorkflowRetry(res.dispatchError)) {
					if (this.stopping) return finishRunning(); // not started, and its intent not recorded
					this.logger.warn('kairo: admitting a step', { run: runId, err: res.dispatchError });
					await new Promise<void>((resolve, reject) => {
						const stopped = () => done(abort.signal.reason);
						const timer = setTimeout(done, 100);
						function done(error?: unknown) {
							abort.signal.removeEventListener('abort', stopped);
							clearTimeout(timer);
							if (error) reject(error); else resolve();
						}
						abort.signal.addEventListener('abort', stopped, { once: true });
						if (abort.signal.aborted) stopped();
					});
					if (!this.closed) continue;
				}
				if (res.weight === undefined && weight > 0) res = { ...res, weight };
			} catch (e) {
				res = { error: String((e as Error)?.message ?? e), errorType: (e as Error)?.name };
			}
			break;
		}
		this.observe({ kind: 'step.finished', ...step, status: stepStatus(res), ...(res.error ? { error: res.error } : {}), duration: performance.now() - began });
		if (this.closed) {
			finishRunning();
			return;
		}
		if (res.pending) {
			// It runs elsewhere (ADR 0052): its lease goes there, until its
			// outcome comes (complete) or the lease expires. An outcome that
			// came first ended the lease; then nothing is handed over.
			const lease = { run: runId, act: c.act!, attempt: c.attempt ?? 0, owner: res.pending.owner, until: this.now() + res.pending.leaseMs, generation: gen };
			await this.store.handOver(lease).catch((e) => this.logger.warn('kairo: handing over a lease', { run: runId, err: e }));
			finishRunning();
			return;
		}
		const ev = outcome(res, c.act!, c.attempt ?? 0, this.now());
		for (let delay = 100; !this.closed; delay = Math.min(delay * 2, 5000)) {
			try {
				await this.processReported(runId, gen, [ev], undefined, res.sharedRate ? [res.sharedRate] : [], undefined, true);
				break;
			} catch (e) {
				// For an earlier run of the id: it changed nothing, and is not tried again (ADR 0097).
				if (e instanceof StaleRunError) break;
				if (!isWorkflowRetry(e)) {
					finishRunning();
					throw e;
				}
				this.logger.warn('kairo: retrying a step outcome', { run: runId, err: e });
				await new Promise((resolve) => setTimeout(resolve, delay));
			}
		}
		finishRunning();
	}

	/** When something is next to do: the earliest timer or lease expiry (ADR 0053). */
	nextWake(): Promise<number | null> {
		return this.store.nextWake();
	}

	/**
	 * Applies the outcome of a step that ran elsewhere (ADR 0052), to the
	 * run of generation gen only (ADR 0097; "": to none). One of an attempt
	 * no longer out is ignored; one for another run throws StaleRunError.
	 */
	async complete(runId: string, act: number, attempt: number, res: Result, gen = ''): Promise<void> {
		this.observe({ kind: 'step.finished', runId, attempt, status: stepStatus(res), ...(res.error ? { error: res.error } : {}) });
		await this.process(runId, gen, [outcome(res, act, attempt, this.now())]);
	}
}

/** The event of a step's outcome. */
function outcome(res: Result, act: number, attempt: number, at: number): CoreEvent {
	if (res.error !== undefined || res.unknown) {
		return { kind: 'step_err', at, act, attempt, error: res.error || 'outcome unknown', retryable: !!res.retryable, unknown: !!res.unknown,
			...(res.errorType ? { error_type: res.errorType } : {}),
			...(res.retryable && !res.unknown && res.retryAfter ? { retry_after_ms: Math.floor(res.retryAfter) } : {}) };
	}
	if (res.wait) return { kind: 'step_wait', at, act, attempt, deadline: Math.floor(res.wait.until), data: res.wait.output ?? null };
	return { kind: 'step_ok', at, act, attempt, data: res.output ?? null };
}

/** What observations of a run say of it. */
function runAttrs(row: RunRow): { parent?: string; plan: string; workflow?: string } {
	return { plan: row.plan, ...(row.parent ? { parent: row.parent } : {}), ...(row.workflow ? { workflow: row.workflow } : {}) };
}

/** What a new run starts with, besides its plan and input. */
export interface RunStart {
	runId: string;
	/** Stops only confirmation of this start; the run may already exist durably. */
	signal?: AbortSignal;
	vars?: Record<string, unknown>;
	/** The run that makes this one: kept and removed with it (ADR 0054). */
	parent?: string;
	/** Atomically require parent to be an unfinished workflow when creating this run (ADR 0065). */
	guardParent?: boolean;
	/**
	 * For a run a workflow's drive makes: the generation of the parent run it
	 * drives. The run is made only under that run (ADR 0097; embedded). On
	 * kairod, kairod's generation of the parent run, which kairod makes and
	 * reaches the run under (ADR 0103).
	 */
	parentGen?: string;
	/**
	 * For a drive of a run of the id: the run of this generation is found,
	 * and none is made (ADR 0097). Gone, or made again since: StaleRunError,
	 * checked in the transaction that would make it. Embedded.
	 */
	existingGen?: string;
	/** A workflow run's workflow, and what the application gave it (ADR 0059). Set once. */
	workflow?: string;
	meta?: Record<string, unknown>;
	/** A workflow run: its drive lease for this process, set with its start (a token; ADR 0059). */
	drive?: number;
	/** Events applied in the start's transaction (a signal received before its wait, ADR 0059). */
	then?: Array<Omit<CoreEvent, 'at'>>;
	/** kairod: creates an early wait and its first signal as one recoverable unit (ADR 0071). */
	initialSignal?: { name: string; payload: unknown; signal_id: string; only_if_waiting?: boolean };
	/**
	 * What the run is made for (ADR 0099; embedded): a new run's row keeps
	 * its digest. With check, a run of the id found is checked with it, in
	 * the transaction that finds it: one made for another request (or that
	 * cannot be checked) is refused, and nothing changes.
	 */
	request?: RunRequest;
	check?: boolean;
	/**
	 * The reach of this run by its parent's replay (ADR 0062; embedded):
	 * published once the transaction that checked the run with request, or
	 * made it, has committed (on); not before, and not if it did not. In that
	 * transaction the start itself says the parent's replay reached it.
	 */
	reach?: Reach;
	/**
	 * A submission from outside a drive (run, submit; embedded). A run it
	 * finds is refused, before anything of it is written, if it is under
	 * another parent than parent (when one is given); and a run made before
	 * generations it joins is given one only if its parent, while it runs,
	 * can still have it (guardParent): every refusal of the submission leaves
	 * it as it was (ADR 0065, 0099).
	 */
	submitted?: boolean;
	/** The parent has no generation yet: a run is not made under it here (ParentGenNeededError), but one there is checked. */
	needParentGen?: boolean;
}

/**
 * Keys a replay's reach of child run runId made under the parent run of
 * generation parentGen (ADR 0097).
 */
function reachKey(runId: string, parentGen: string): string {
	return `${runId}\0${parentGen}`;
}

/** Whether drive lease l was left by a drive that ended, a run having settled during it (Store.endDrive, ADR 0107). */
export function settledInDrive(l: LeaseRow): boolean {
	return l.owner === '' && l.attempt === 0;
}

/** Whether workflow run row joined its parent from outside a workflow (ADR 0065). */
function startedOutside(row: RunRow): boolean {
	return (JSON.parse(row.input ?? 'null') as { external_parent?: unknown } | null)?.external_parent === true;
}

/** A drive lease's token: a nonzero int32 (ADR 0059). */
export function newToken(): number {
	for (;;) {
		const t = randomInt(-0x80000000, 0x80000000);
		if (t !== 0) return t;
	}
}

/**
 * As the generation work is for: work addressed to whichever run has the
 * id now (the application's signal, cancel, resolve), not work begun for a
 * run (ADR 0097).
 */
const ANY_RUN = '\0any';

/** gen, or ANY_RUN for a run read without one (made before generations: given one as the work applies). */
function orAny(gen: string | undefined): string {
	return gen ? gen : ANY_RUN;
}

/** A run's generation (ADR 0097): 128 random bits, in hex. */
function newGeneration(): string {
	return randomBytes(16).toString('hex');
}

/** row given generation gen (ADR 0097): written as it is, with Changes.adoptGeneration. */
function adopted(row: RunRow, gen: string): RunRow {
	return { ...row, generation: gen };
}

/** Where a RunInfo keeps its run's generations, out of sight: not enumerable, not in its JSON (ADR 0097). */
const GENERATIONS = Symbol('kairo.generations');

/**
 * Run r's generation, and its parent's when it was made (ADR 0097; "" when
 * none, or from kairod).
 * @internal
 */
export function generationsOf(r: RunInfo): { generation: string; parentGeneration: string } {
	const g = (r as unknown as Record<symbol, { generation: string; parentGeneration: string } | undefined>)[GENERATIONS];
	return g ?? { generation: '', parentGeneration: '' };
}

/** Events applied under the current plan whatever it is (ADR 0060): an outcome that is in, cancel, resolve. */
const SAFE = new Set(['cancel', 'resolve', 'step_ok', 'step_wait']);

/** The SDK's own plans (one node each), which go on under the current version (ADR 0060). */
function sdkPlan(name: string): boolean {
	return name === PLAN_WORKFLOW || name.startsWith('kairo.call/') || name.startsWith('kairo.wait/');
}

/** Every action of plan is real and not retried on an unknown outcome (ADR 0060). */
function strictlyReal(plan: Compiled): boolean {
	const effects = Object.entries(plan.effects ?? {});
	return effects.length > 0 && effects.every(([a, e]) => e === 'real' && !plan.idempotent?.[a]);
}

/** A run whose plan this process does not have is another process's to take up. */
function skipUnknownPlan(e: unknown): void {
	if (!(e instanceof KairoError && e.status === 404)) throw e;
}

/**
 * What a run's row tells as RunInfo.
 * @internal
 */
export function info(row: RunRow): RunInfo {
	// A workflow run's version (ADR 0060).
	const version = row.plan === PLAN_WORKFLOW && row.input !== null ? (JSON.parse(row.input) as { version?: unknown } | null)?.version : undefined;
	const r: RunInfo = {
		run_id: row.id,
		plan: row.plan,
		tenant: 'default',
		status: row.status,
		...(row.input !== null ? { input: JSON.parse(row.input) } : {}),
		...(row.output !== null ? { output: JSON.parse(row.output) } : {}),
		...(row.error ? { error: row.error } : {}),
		...(row.parent ? { parent: row.parent } : {}),
		...(row.workflow ? { workflow: row.workflow } : {}),
		...(typeof version === 'string' && version ? { version } : {}),
		...(row.meta !== null ? { meta: JSON.parse(row.meta) } : {}),
		createdAt: row.createdAt,
		updatedAt: row.updatedAt,
	};
	Object.defineProperty(r, GENERATIONS, { value: { generation: row.generation ?? '', parentGeneration: row.parentGeneration ?? '' } });
	return r;
}
