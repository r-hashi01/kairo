// Where the embedded runtime keeps runs (ADR 0051): per run its state (the
// core's encoding) and its events (appended only), and the timers armed.
// Applying an event is one transaction: lock the run's row, then append
// the events, replace the state and arm or disarm timers.

import type { CoreEvent } from './core.ts';
import { refused } from './identity.ts';
import { PgLiveness, SQLiteLiveness, type Liveness } from './liveness.ts';
import { createHash, randomBytes } from 'node:crypto';
import { mkdir, readdir, realpath, rm, rmdir } from 'node:fs/promises';
import { dirname, join } from 'node:path';
import { createConnection, createServer, type Server } from 'node:net';
import { tmpdir } from 'node:os';

/**
 * Stops the current workflow drive without recording an outcome, so the
 * same run can be replayed later (ADR 0063). This is not an action's
 * RetryableError.
 */
export class WorkflowRetryError extends Error {
	override name = 'WorkflowRetryError';
}

/** A run cannot safely be added to the requested parent's tree (ADR 0065). */
export class ParentUnavailableError extends Error {
	override name = 'ParentUnavailableError';
}

/** A child appeared or remained unfinished while its workflow was settling. */
export class ChildrenUnsettledError extends Error {
	override name = 'ChildrenUnsettledError';
}

/**
 * Work for an earlier run of an id, the id since used again by another run
 * (ADR 0097). It changed nothing of the current run.
 */
export class StaleRunError extends Error {
	override name = 'StaleRunError';
}

/** Whether error or one of its causes asks for workflow replay. */
export function isWorkflowRetry(error: unknown): boolean {
	const seen = new Set<unknown>();
	for (let e = error; e instanceof Error && !seen.has(e); e = e.cause) {
		if (e instanceof WorkflowRetryError) return true;
		seen.add(e);
	}
	return false;
}

export interface RunRow {
	id: string;
	plan: string;
	hash: string;
	state: Uint8Array;
	/** The run's input (JSON). */
	input: string | null;
	status: string;
	output: string | null; // JSON
	error: string | null;
	/** Events recorded so far (the next one gets this number). */
	seq: number;
	/** Store-local ordinal for Children and List; zero identifies a legacy row (ADR 0083). */
	createdOrder?: number;
	createdAt: number;
	updatedAt: number;
	/** The run that made this one (a workflow, of its calls): removed with it (ADR 0054). */
	parent: string | null;
	/** The workflow of a workflow run (null for a call), and what it was started with (JSON; ADR 0059). */
	workflow: string | null;
	meta: string | null;
	/**
	 * Tells this run apart from earlier runs of the same id (ADR 0097):
	 * random, set when the run is made. Empty: a run made before
	 * generations, given one before it goes on.
	 */
	generation?: string;
	/** parent's generation when this run was made under it (empty: no parent, or made before generations). */
	parentGeneration?: string;
	/**
	 * The form of inputDigest (ADR 0099): 1, the digest of the request the
	 * run was made for (its kind, name and input), 64 lowercase hex digits;
	 * 0, a row of the form before it (written by an SDK that knows neither
	 * column), with no digest, checked by the input it keeps. Both are set
	 * when the run is made and never changed: a row's later writes keep
	 * them, and nothing writes them back.
	 */
	inputDigestVersion?: number;
	/** Empty: NULL. */
	inputDigest?: string;
}

/** Root runs for list (ADR 0059): of workflow, in status, created in [since, until), after the run after, at most limit. */
export interface ListFilter {
	workflow?: string;
	status?: string;
	since?: number;
	until?: number;
	after?: string;
	limit?: number;
}

/**
 * A step dispatched to a process, held while it runs (ADR 0051). Act 0 (no
 * step has it) is a workflow's drive lease (ADR 0059): the process that
 * runs the workflow's function, with a token in attempt.
 */
export interface LeaseRow {
	run: string;
	act: number;
	attempt: number;
	owner: string;
	/** Unix ms: past it, the owner is taken to have stopped. */
	until: number;
	/** The generation of the run the lease is for (ADR 0097). */
	generation?: string;
}

export interface TimerRow {
	run: string;
	timer: number;
	act: number;
	at: number;
	/** The generation of the run that armed it (ADR 0097). */
	generation?: string;
}

/** What a transaction on a run writes; computed from the row as read. */
export interface Changes<T> {
	events: CoreEvent[];
	row?: RunRow;
	/** Atomically require this unfinished workflow before writing a new child. */
	guardParent?: string;
	/**
	 * Atomically require the new child's parent (row.parent) to be the run of
	 * this generation (ADR 0097): a workflow driven for an earlier run of its
	 * id makes no child of the current one.
	 */
	guardParentGeneration?: string;
	/** Require every descendant to be finished before writing a terminal workflow state. */
	guardTreeSettled?: boolean;
	setTimers?: TimerRow[];
	/** Timers of generation that are removed. */
	deleteTimers?: number[];
	/** Drop every timer and lease of the run (it ended). */
	clearTimers?: boolean;
	/**
	 * row gives a run made before generations its generation (ADR 0097). Its
	 * timers and leases, and its children's parentGeneration, that have none
	 * take it in the same transaction: kept while the run is (removed with
	 * it), they are its.
	 */
	adoptGeneration?: boolean;
	/**
	 * Written over the leases there, of the same generation. The drive lease
	 * (act 0) of another run than the one changed is different: the run
	 * settled, and its parent is to be driven on (ADR 0107). If a process holds
	 * that lease (its owner is not empty), expired or not, only its attempt
	 * changes: its drive, as it ends, sees that a run settled meanwhile
	 * (endDrive). So it is, too, for each drive lease held on a workflow above
	 * that parent, whose replay drives the parent within its own. Held by none,
	 * it is written with no owner and attempt 0, which any process may claim at
	 * once (claimDrive); one there ends no later than it did.
	 */
	setLeases?: LeaseRow[];
	/**
	 * The drive lease (run, generation, owner) of a replay that is sure to
	 * read that the run settled. If that owner still holds it, read in this
	 * transaction once the run's row is locked, the parent's lease in
	 * setLeases is left out, and read set (ADR 0107): but every other lease held
	 * on that parent and above it is noted as in setLeases, for its replay may
	 * have missed it. nested: there may be such, as that parent is a child
	 * itself. A store that knows nothing of it writes the lease each time. The
	 * replay of a process that took the lease over finds the run by withRun,
	 * and so waits for the transactions on it that did not see the lease move.
	 */
	readBy?: Pick<LeaseRow, 'run' | 'generation' | 'owner'> & { nested?: boolean };
	/** Set by the store: readBy was found held. */
	read?: boolean;
	/** Steps (acts) whose leases end: their outcome is in. Only leases of generation end (ADR 0097). */
	endLeases?: number[];
	/** The generation of the run the changes are for (ADR 0097). */
	generation?: string;
	/** The run settled (finished, or stopped for review): tell the listeners at commit. */
	notify?: boolean;
	sharedRates?: SharedRateSettlement[];
	result: T;
}

/** A run of a tree and its events (Store.tree, ADR 0088). */
export interface TreeRun {
	run: RunRow;
	events: CoreEvent[];
}

export interface SharedRateRequest {
	destination: string;
	requestsPerMinute?: number;
	weightPerMinute?: number;
}

export interface SharedRateSettlement extends SharedRateRequest {
	weight?: number;
	retryAfter?: number;
}

export interface Store {
	init(): Promise<void>;
	/** Locks run id's row (absent: undefined), computes and atomically writes changes including their parent/tree guards. */
	withRun<T>(id: string, fn: (row: RunRow | undefined) => Changes<T>): Promise<T>;
	get(id: string): Promise<RunRow | undefined>;
	children(parent: string): Promise<RunRow[]>;
	/** Timers due at now, oldest first. */
	dueTimers(now: number, limit: number): Promise<TimerRow[]>;
	/** Leases past their time at now: steps whose process stopped. */
	expiredLeases(now: number, limit: number): Promise<LeaseRow[]>;
	/** This run's recovery work, read when its parent replay reaches it (ADR 0062). */
	recoverable(run: string, now: number): Promise<{ leases: LeaseRow[]; timers: TimerRow[] }>;
	/**
	 * When something is next to do (ADR 0053): the earliest timer, or the
	 * earliest lease to expire; null if neither.
	 */
	nextWake(): Promise<number | null>;
	/**
	 * Removes finished trees of runs (ADR 0054): a run with no parent (or
	 * whose parent is gone) that finished before cutoff, with every run
	 * under it, finished or not, and their events, timers and leases. One
	 * transaction per tree; at most limit trees. Returns how many.
	 */
	removeFinished(cutoff: number, limit: number): Promise<number>;
	/**
	 * Extends owner's leases to until: its steps', and the drive leases (act 0)
	 * of the workflows drives, which it drives now. Another drive lease in its
	 * name (of a process before it, or whose claim's answer was lost) ends, for
	 * a tick to take up (ADR 0107). One that ends later (taken since this was
	 * sent) keeps its end.
	 */
	renewLeases(owner: string, until: number, drives: string[]): Promise<void>;
	/**
	 * Hands a step's lease to l.owner until l.until (ADR 0052: the step runs
	 * elsewhere). Nothing if the lease is gone (its outcome is in already),
	 * or is of another generation than l.generation (ADR 0097).
	 */
	handOver(l: LeaseRow): Promise<void>;
	/** Ends owner's leases now (a process that knows its earlier self stopped). */
	expireLeases(owner: string, now: number): Promise<void>;
	/**
	 * What tells owners' liveness (ADR 0086), if this store can: a process
	 * holds its mark while it lives, and a gone owner's leases are taken up
	 * without waiting for them to expire. Absent: by time only.
	 */
	liveness?(): Liveness | undefined;
	/** Owners of leases not expired at now (ADR 0086). */
	leaseOwners?(now: number): Promise<string[]>;
	/**
	 * Calls settled with the id of each run that settles in any process
	 * (Changes.notify), until the returned function is called. Absent:
	 * runs settled in other processes are not heard of.
	 */
	listen?(settled: (runId: string) => void): Promise<() => Promise<void>>;
	/**
	 * Sets the drive lease l (act 0) unless another owner holds it unexpired
	 * at now; whether it did (ADR 0059). Only for the run of l.generation,
	 * checked in the same statement; a lease of another generation is an
	 * earlier run's, and does not hold it (ADR 0097). Nor does one with no
	 * owner and attempt 0: a run settled, and none drives its workflow on yet
	 * (ADR 0107).
	 */
	claimDrive(l: LeaseRow, now: number): Promise<boolean>;
	/**
	 * Ends the drive lease l (run, owner, attempt: its token, and
	 * generation, all as held): removed, or (resume) left expired and
	 * ownerless at now, for a tick to take up. If the owner holds it with
	 * another attempt, a run settled during the drive (Changes.setLeases): it
	 * is left expired in either case, with attempt 0 (ADR 0107).
	 */
	endDrive(l: LeaseRow, now: number, resume: boolean): Promise<void>;
	/** Root runs (no parent) in creation order (ADR 0059). */
	list(f: ListFilter): Promise<RunRow[]>;
	/**
	 * Run id and every run under it, each with its events in the order
	 * recorded, read in one read-only transaction (ADR 0088): the root
	 * first, then the others in creation order. Undefined if id is absent.
	 * Absent: this store cannot read runs' events.
	 */
	tree?(id: string): Promise<TreeRun[] | undefined>;
	/** Optional capability for ADR 0078 shared destination limits. */
	admitDestination?(request: SharedRateRequest): Promise<number>;
	pruneDestinationRates?(limit: number): Promise<number>;
	close(): Promise<void>;
}

/**
 * Marks failures of Store operations for workflow replay. An error thrown
 * by withRun's pure callback is a Kairo semantic error and passes through
 * unchanged (ADR 0063).
 */
export function retryingStore(store: Store): Store {
	return new Proxy(store, {
		get(target, prop) {
			const value = Reflect.get(target, prop, target) as unknown;
			if (typeof value !== 'function') return value;
			// Not a store operation: what tells liveness (ADR 0086), as it is.
			if (prop === 'liveness') return value.bind(target);
			return async (...given: unknown[]) => {
				const args = [...given];
				let callbackError: unknown;
				if (prop === 'withRun' && typeof args[1] === 'function') {
					const fn = args[1] as (...a: unknown[]) => unknown;
					args[1] = (...a: unknown[]) => {
						try {
							return fn(...a);
						} catch (e) {
							callbackError = e;
							throw e;
						}
					};
				}
				try {
					return await Reflect.apply(value, target, args);
				} catch (e) {
					if (e === callbackError || e instanceof ParentUnavailableError || e instanceof ChildrenUnsettledError || e instanceof StaleRunError || refused(e) || isWorkflowRetry(e)) throw e;
					throw new WorkflowRetryError(`kairo store: ${String((e as Error)?.message ?? e)}`, { cause: e });
				}
			};
		},
	});
}

const DDL = (p: string, blob: string, big: string) => [
	`CREATE TABLE IF NOT EXISTS ${p}run (id TEXT PRIMARY KEY, plan TEXT NOT NULL, hash TEXT NOT NULL, state ${blob} NOT NULL,
	  input TEXT, status TEXT NOT NULL, output TEXT, error TEXT, seq ${big} NOT NULL, created_order ${big} NOT NULL DEFAULT 0,
	  created_at ${big} NOT NULL, updated_at ${big} NOT NULL)`,
	`CREATE TABLE IF NOT EXISTS ${p}counter (name TEXT PRIMARY KEY, value ${big} NOT NULL)`,
	`CREATE TABLE IF NOT EXISTS ${p}event (run TEXT NOT NULL, seq ${big} NOT NULL, body TEXT NOT NULL, PRIMARY KEY (run, seq))`,
	`CREATE TABLE IF NOT EXISTS ${p}timer (run TEXT NOT NULL, timer ${big} NOT NULL, act ${big} NOT NULL, at ${big} NOT NULL, PRIMARY KEY (run, timer))`,
	`CREATE INDEX IF NOT EXISTS ${p}timer_at ON ${p}timer (at)`,
	`CREATE TABLE IF NOT EXISTS ${p}lease (run TEXT NOT NULL, act ${big} NOT NULL, attempt ${big} NOT NULL, owner TEXT NOT NULL,
	  until ${big} NOT NULL, PRIMARY KEY (run, act))`,
	`CREATE INDEX IF NOT EXISTS ${p}lease_until ON ${p}lease (until)`,
	`CREATE INDEX IF NOT EXISTS ${p}lease_owner ON ${p}lease (owner)`,
	`CREATE TABLE IF NOT EXISTS ${p}rate (destination TEXT PRIMARY KEY, rpm ${big} NOT NULL, wpm ${big} NOT NULL,
	  next_at ${big} NOT NULL, weight REAL NOT NULL, weight_at ${big} NOT NULL, pause_until ${big} NOT NULL, expires_at ${big} NOT NULL)`,
	`CREATE INDEX IF NOT EXISTS ${p}rate_expires ON ${p}rate (expires_at)`,
];

interface SharedRateRow {
	destination: string;
	rpm: number;
	wpm: number;
	nextAt: number;
	weight: number;
	weightAt: number;
	pauseUntil: number;
	expiresAt: number;
}

const rateCap = (wpm: number) => (wpm > 0 ? Math.max(1, wpm / 6) : 0);
const strictRate = (a: number, b: number) => (a <= 0 ? Math.max(b, 0) : b <= 0 ? a : Math.min(a, b));

function validateSharedRate(v: SharedRateRequest | SharedRateSettlement): void {
	if (!v.destination) throw new Error('shared rate destination is empty');
	for (const [name, n] of [['requestsPerMinute', v.requestsPerMinute], ['weightPerMinute', v.weightPerMinute],
		['weight', 'weight' in v ? v.weight : undefined], ['retryAfter', 'retryAfter' in v ? v.retryAfter : undefined]] as const) {
		if (n !== undefined && (!Number.isSafeInteger(n) || n < 0)) throw new Error(`shared ${name} must be a non-negative safe integer`);
	}
}

function configureRate(row: SharedRateRow, now: number, request: SharedRateRequest): SharedRateRow {
	let r = row.expiresAt <= now ? { destination: row.destination, rpm: 0, wpm: 0, nextAt: 0, weight: 0, weightAt: 0, pauseUntil: 0, expiresAt: 0 } : { ...row };
	if (r.wpm > 0 && r.weightAt > 0 && now > r.weightAt) r.weight = Math.min(rateCap(r.wpm), r.weight + (now - r.weightAt) * r.wpm / 60_000);
	const oldWpm = r.wpm;
	r.rpm = strictRate(r.rpm, request.requestsPerMinute ?? 0);
	r.wpm = strictRate(r.wpm, request.weightPerMinute ?? 0);
	if (r.wpm <= 0) r.weight = 0;
	else if (oldWpm <= 0) r.weight = rateCap(r.wpm);
	else r.weight = Math.min(r.weight, rateCap(r.wpm));
	r.weightAt = now;
	return r;
}

function rateExpiry(r: SharedRateRow, now: number): number {
	let expires = Math.max(r.nextAt, r.pauseUntil);
	if (r.wpm > 0 && r.weight < rateCap(r.wpm)) expires = Math.max(expires, now + Math.ceil((rateCap(r.wpm) - r.weight) * 60_000 / r.wpm));
	return expires;
}

/**
 * Columns added to tables made before them (table, column, type): parent
 * (ADR 0054), workflow and meta (ADR 0059), created_order (ADR 0083), the
 * generations (ADR 0097; NULL: made before them), the input digest and its
 * form (ADR 0099; 0 and NULL: a row of the form before it, which an SDK that
 * does not know the columns still writes). The same columns as the Go and
 * Python SDKs'.
 */
const ADDED = (big: string): [string, string, string][] => [
	['run', 'parent', 'TEXT'], ['run', 'workflow', 'TEXT'], ['run', 'meta', 'TEXT'], ['run', 'created_order', `${big} NOT NULL DEFAULT 0`],
	['run', 'generation', 'TEXT'], ['run', 'parent_generation', 'TEXT'], ['timer', 'generation', 'TEXT'], ['lease', 'generation', 'TEXT'],
	['run', 'input_digest_version', 'INTEGER NOT NULL DEFAULT 0'], ['run', 'input_digest', 'TEXT'],
];

/** After the tables (and the columns added to older ones): the indexes for removal (ADR 0054) and listing (ADR 0059). */
const DDL_REMOVAL = (p: string) => [
	`CREATE INDEX IF NOT EXISTS ${p}run_parent ON ${p}run (parent)`,
	`CREATE INDEX IF NOT EXISTS ${p}run_done ON ${p}run (updated_at) WHERE status IN ${DONE_SQL}`,
	`CREATE INDEX IF NOT EXISTS ${p}run_roots ON ${p}run (created_at, id) WHERE parent IS NULL`,
	`CREATE INDEX IF NOT EXISTS ${p}run_roots_order ON ${p}run (created_order, created_at, id) WHERE parent IS NULL`,
];

const RUN_COLS = 'id, plan, hash, state, input, status, output, error, seq, created_at, updated_at, parent, workflow, meta, created_order, generation, parent_generation, input_digest_version, input_digest';
const RUN_ORDER = 'created_order, created_at, id';
const MAX_CREATION_ORDER = Number.MAX_SAFE_INTEGER;

/**
 * A new run's row, or the changes to it: workflow, meta, the parent's
 * generation and the input digest and its form are set once (ADR 0059,
 * 0097, 0099: an update does not set them); the generation is given to a
 * run made before generations (the store keeps one already set).
 */
const PUT = (p: string, ph: (i: number) => string) =>
	`INSERT INTO ${p}run (${RUN_COLS}) VALUES (${Array.from({ length: 19 }, (_, i) => ph(i + 1)).join(', ')})
	 ON CONFLICT (id) DO UPDATE SET state = excluded.state, status = excluded.status, output = excluded.output, error = excluded.error,
	 seq = excluded.seq, updated_at = excluded.updated_at, generation = excluded.generation`;

/**
 * One statement: of two processes claiming at once, one wins. Only for the
 * run of the lease's generation; a lease of another generation is an
 * earlier run's (ADR 0097). Parameters: run, attempt, owner, until,
 * generation, run, generation, now. The selected ones are typed: PostgreSQL
 * takes an untyped parameter in a select list as text.
 */
const CLAIM = (p: string, ph: (i: number) => string) =>
	`INSERT INTO ${p}lease (run, act, attempt, owner, until, generation)
	 SELECT CAST(${ph(1)} AS TEXT), 0, CAST(${ph(2)} AS BIGINT), CAST(${ph(3)} AS TEXT), CAST(${ph(4)} AS BIGINT), CAST(${ph(5)} AS TEXT) WHERE EXISTS (SELECT 1 FROM ${p}run WHERE id = ${ph(6)} AND generation = ${ph(7)})
	 ON CONFLICT (run, act) DO UPDATE SET attempt = excluded.attempt, owner = excluded.owner, until = excluded.until, generation = excluded.generation
	 WHERE ${p}lease.owner = excluded.owner OR ${p}lease.until < ${ph(8)} OR (${p}lease.owner = '' AND ${p}lease.attempt = 0) OR COALESCE(${p}lease.generation, '') <> excluded.generation`;

/** Parameters: run, owner, generation. */
const DRIVE_WHERE = (ph: (i: number) => string, from: number) =>
	`WHERE run = ${ph(from)} AND act = 0 AND owner = ${ph(from + 1)} AND COALESCE(generation, '') = ${ph(from + 2)}`;

/** Ends a drive (endDrive), but for one during which a run settled. Parameters: run, owner, generation, attempt. */
const END_DRIVE = (p: string, ph: (i: number) => string) => `DELETE FROM ${p}lease ${DRIVE_WHERE(ph, 1)} AND attempt = ${ph(4)}`;

/** Leaves a drive to be driven on: asked to, or a run settled during it. Parameters: until, attempt, run, owner, generation. */
const RESUME_DRIVE = (p: string, ph: (i: number) => string) =>
	`UPDATE ${p}lease SET until = ${ph(1)}, owner = '', attempt = CASE WHEN attempt = ${ph(2)} THEN attempt ELSE 0 END ${DRIVE_WHERE(ph, 3)}`;

/** A workflow (its parameter) and those above it by parent, a CTE. */
const ABOVE = (p: string, run: string) => `above(id, depth) AS (
	SELECT CAST(${run} AS TEXT), 0
	UNION ALL SELECT r.parent, a.depth + 1 FROM ${p}run r JOIN above a ON r.id = a.id WHERE r.parent IS NOT NULL
)`;

/** The drive leases (act 0) processes hold, but the one of a run (its parameter). */
const HELD_BUT = (run: string) => `act = 0 AND owner <> '' AND run <> ${run}`;

/**
 * Whether Changes.readBy is held (parameters: run, owner, generation); and
 * for a nested one (parameters: the parent, those three, run) whether another
 * drive lease is, on the parent or above. The transaction holds the lock of
 * the run's row by then, and the statement sees what was committed before it
 * began (PostgreSQL: READ COMMITTED). So if another process took the lease
 * over, or has one of the others, and its replay found the run before that
 * lock, it sees so; a replay that finds the run after waits for the lock, and
 * reads how the run settled (ADR 0107). cte: one before, whose parameters
 * end before from.
 */
const READ_BY = (p: string, ph: (i: number) => string, nested: boolean, from = 1, cte = '') => {
	const at = nested ? from + 1 : from;
	const ctes = [...(cte ? [cte] : []), ...(nested ? [ABOVE(p, ph(from))] : [])];
	return `${ctes.length > 0 ? `WITH RECURSIVE ${ctes.join(', ')} ` : ''}SELECT EXISTS (SELECT 1 FROM ${p}lease ${DRIVE_WHERE(ph, at)}) AS held${
		nested ? `, EXISTS (SELECT 1 FROM ${p}lease WHERE ${HELD_BUT(ph(at + 3))} AND run IN (SELECT id FROM above)) AS others` : ''}`;
};

/** Tells the drives that hold a lease on a workflow or above it that a run settled (Changes.setLeases). Parameters: workflow, attempt, but (a run). */
const NOTE_HELD = (p: string, ph: (i: number) => string) =>
	`WITH RECURSIVE ${ABOVE(p, ph(1))} ${NOTE(p, ph)} AND run IN (SELECT id FROM above)`;

const NOTE = (p: string, ph: (i: number) => string) => `UPDATE ${p}lease SET attempt = ${ph(2)} WHERE ${HELD_BUT(ph(3))}`;

/**
 * Leaves that a workflow is to be driven on in its drive lease (Changes.setLeases).
 * One of another generation is not replaced (ADR 0097). Parameters: run,
 * until, generation, attempt.
 */
const DRIVE_ON = (p: string, ph: (i: number) => string, from = 1) =>
	`INSERT INTO ${p}lease (run, act, attempt, owner, until, generation)
	 SELECT CAST(${ph(from)} AS TEXT), 0, 0, '', CAST(${ph(from + 1)} AS BIGINT), CAST(${ph(from + 2)} AS TEXT) WHERE true
	 ON CONFLICT (run, act) DO UPDATE SET attempt = CASE WHEN ${p}lease.owner = '' THEN 0 ELSE ${ph(from + 3)} END,
	  until = CASE WHEN ${p}lease.owner = '' AND ${p}lease.until > excluded.until THEN excluded.until ELSE ${p}lease.until END
	 WHERE COALESCE(${p}lease.generation, '') = COALESCE(excluded.generation, '')`;

/**
 * NOTE_HELD, its leases locked from the workflow up before any is written, as
 * each settlement in the tree does: none waits for another in a circle. put:
 * a CTE done first, whose parameters begin at 4. PostgreSQL only.
 */
const PG_NOTE_HELD = (p: string, put = '') => `WITH RECURSIVE ${put ? `put AS (${put} RETURNING run), ` : ''}${ABOVE(p, '$1')}, locked AS MATERIALIZED (
	SELECT l.run FROM ${put ? '(SELECT count(*) FROM put) first, ' : ''}${p}lease l JOIN above a ON l.run = a.id
	WHERE l.act = 0 AND l.owner <> '' AND l.run <> $3 ORDER BY a.depth FOR UPDATE OF l
) ${NOTE(p, dollar)} AND run IN (SELECT run FROM locked)`;

/**
 * DRIVE_ON and NOTE_HELD in one statement. The workflow's own lease first,
 * though there be none yet: locked after those above it, it would be waited
 * for in a circle. Parameters: workflow, attempt, workflow, and those of
 * DRIVE_ON.
 */
const PG_DRIVE_ON = (p: string) => PG_NOTE_HELD(p, DRIVE_ON(p, dollar, 4));

/** A step's or drive's lease, written with its generation; one of another generation is not replaced (ADR 0097). */
const SET_LEASE = (p: string, ph: (i: number) => string) =>
	`INSERT INTO ${p}lease (run, act, attempt, owner, until, generation) VALUES (${ph(1)}, ${ph(2)}, ${ph(3)}, ${ph(4)}, ${ph(5)}, ${ph(6)})
	 ON CONFLICT (run, act) DO UPDATE SET attempt = excluded.attempt, owner = excluded.owner, until = excluded.until
	 WHERE COALESCE(${p}lease.generation, '') = COALESCE(excluded.generation, '')`;

const SET_TIMER = (p: string, ph: (i: number) => string) =>
	`INSERT INTO ${p}timer (run, timer, act, at, generation) VALUES (${ph(1)}, ${ph(2)}, ${ph(3)}, ${ph(4)}, ${ph(5)})
	 ON CONFLICT (run, timer) DO UPDATE SET act = excluded.act, at = excluded.at, generation = excluded.generation`;

/** What a run made before generations keeps with it takes the generation it is given (ADR 0097): parameters generation, run. */
const ADOPT = (p: string, ph: (i: number) => string) => [
	`UPDATE ${p}timer SET generation = ${ph(1)} WHERE run = ${ph(2)} AND generation IS NULL`,
	`UPDATE ${p}lease SET generation = ${ph(1)} WHERE run = ${ph(2)} AND generation IS NULL`,
	`UPDATE ${p}run SET parent_generation = ${ph(1)} WHERE parent = ${ph(2)} AND parent_generation IS NULL`,
];

/** A generation as the tables keep it: none is NULL (ADR 0097). */
const nullGen = (g: string | undefined): string | null => (g ? g : null);

/** The query of list, and its parameters. */
function listQuery(p: string, f: ListFilter, ph: (i: number) => string, after?: RunRow): [string, unknown[]] {
	let q = `SELECT ${RUN_COLS} FROM ${p}run WHERE parent IS NULL`;
	const args: unknown[] = [];
	const add = (cond: (x: string) => string, v: unknown) => {
		args.push(v);
		q += ` AND ${cond(ph(args.length))}`;
	};
	if (f.workflow) add((x) => `workflow = ${x}`, f.workflow);
	if (f.status) add((x) => `status = ${x}`, f.status);
	if (f.since) add((x) => `created_at >= ${x}`, f.since);
	if (f.until) add((x) => `created_at < ${x}`, f.until);
	if (after) {
		if ((after.createdOrder ?? 0) === 0) {
			args.push(after.createdAt, after.createdAt, after.id);
			const n = args.length;
			q += ` AND (created_order > 0 OR (created_order = 0 AND (created_at > ${ph(n - 2)} OR (created_at = ${ph(n - 1)} AND id > ${ph(n)}))))`;
		} else add((x) => `created_order > ${x}`, after.createdOrder);
	}
	q += ` ORDER BY ${RUN_ORDER}`;
	if (f.limit && f.limit > 0) {
		args.push(f.limit);
		q += ` LIMIT ${ph(args.length)}`;
	}
	return [q, args];
}

const qmark = () => '?';
const dollar = (i: number) => `$${i}`;

/** A run row as the database gives it. */
function runRow(r: any): RunRow | undefined {
	if (!r) return undefined;
	return { id: r.id, plan: r.plan, hash: r.hash, state: new Uint8Array(r.state), input: r.input ?? null, status: r.status, output: r.output, error: r.error,
		seq: Number(r.seq), createdOrder: Number(r.created_order), createdAt: Number(r.created_at), updatedAt: Number(r.updated_at), parent: r.parent ?? null,
		workflow: r.workflow ?? null, meta: r.meta ?? null, generation: r.generation ?? '', parentGeneration: r.parent_generation ?? '',
		inputDigestVersion: Number(r.input_digest_version ?? 0), inputDigest: r.input_digest ?? '' };
}

/** A timer row as the database gives it. */
function timerRow(t: any): TimerRow {
	return { run: t.run, timer: Number(t.timer), act: Number(t.act), at: Number(t.at), generation: t.generation ?? '' };
}

const DONE_SQL = `('completed', 'failed', 'cancelled')`;
const DONE = new Set(['completed', 'failed', 'cancelled']);

/**
 * A child is made for the parent run of generation gen only (ADR 0097):
 * parentGen is parentId's, read in the transaction ("": none, or no such run).
 */
function checkParentGeneration(parentGen: string, parentId: string, gen: string): void {
	if (parentGen !== gen) throw new StaleRunError(`kairo: the work is for an earlier run of the same id: ${parentId}`);
}

function checkParent(parent: RunRow | undefined, parentId: string, childId: string): void {
	let reason: string | undefined;
	if (parentId === childId) reason = 'a run cannot be its own parent';
	else if (!parent) reason = 'it does not exist';
	else if (parent.plan !== 'kairo.workflow' || !parent.workflow) reason = 'it is not a workflow';
	else if (DONE.has(parent.status)) reason = 'it has finished';
	if (reason) throw new ParentUnavailableError(`parent ${parentId}: ${reason}`);
}

function checkTreeSettled(db: { prepare(sql: string): any }, p: string, id: string): void {
	const q = `WITH RECURSIVE tree(id) AS (
		SELECT id FROM ${p}run WHERE parent = ?
		UNION SELECT r.id FROM ${p}run r JOIN tree t ON r.parent = t.id
	) SELECT 1 AS found FROM ${p}run WHERE id IN (SELECT id FROM tree) AND status NOT IN ${DONE_SQL} LIMIT 1`;
	if (db.prepare(q).get(id)) throw new ChildrenUnsettledError(`workflow ${id}: children changed while it settled`);
}

/** Roots of finished trees: no parent, or its parent gone (oldest first). */
const ROOTS = (p: string, at: string, lim: string) =>
	`SELECT id FROM ${p}run r WHERE status IN ${DONE_SQL} AND updated_at < ${at}
	 AND (parent IS NULL OR NOT EXISTS (SELECT 1 FROM ${p}run x WHERE x.id = r.parent)) ORDER BY updated_at LIMIT ${lim}`;

/** Whether run id is (still) the root of a finished tree. */
const IS_ROOT = (p: string, id: string, at: string) =>
	`SELECT 1 AS ok FROM ${p}run r WHERE id = ${id} AND status IN ${DONE_SQL} AND updated_at < ${at}
	 AND (parent IS NULL OR NOT EXISTS (SELECT 1 FROM ${p}run x WHERE x.id = r.parent))`;

/** The ids of a tree: its root and every run under it. */
const TREE = (p: string, root: string) =>
	`WITH RECURSIVE tree(id) AS (SELECT ${root} UNION SELECT r.id FROM ${p}run r JOIN tree t ON r.parent = t.id) SELECT id FROM tree`;

/** The queries of Store.tree: the tree's runs, and their events in order. */
const TREE_RUNS = (p: string, ph: string) => `SELECT ${RUN_COLS} FROM ${p}run WHERE id IN (${TREE(p, ph)}) ORDER BY ${RUN_ORDER}`;
const TREE_EVENTS = (p: string, ph: string) => `SELECT run, seq, body FROM ${p}event WHERE run IN (${TREE(p, ph)}) ORDER BY run, seq`;

/** Store.tree's result from the rows read: the root first. */
function treeRuns(id: string, runs: any[], events: any[]): TreeRun[] | undefined {
	const byRun = new Map<string, CoreEvent[]>();
	for (const e of events) {
		let list = byRun.get(e.run);
		if (!list) byRun.set(e.run, (list = []));
		list.push(JSON.parse(e.body) as CoreEvent);
	}
	const out = runs.map((r) => ({ run: runRow(r)!, events: byRun.get(r.id) ?? [] }));
	const i = out.findIndex((t) => t.run.id === id);
	if (i < 0) return undefined;
	return [out[i]!, ...out.slice(0, i), ...out.slice(i + 1)];
}

function checkPrefix(p: string): string {
	if (!/^[a-z][a-z0-9_]{0,30}$/.test(p)) throw new Error(`table prefix ${p}: letters, digits and _ only`);
	return p;
}

/** SQLite through node:sqlite: a file, or ":memory:" (tests). */
export class SQLiteStore implements Store {
	private db: any;
	private readonly path: string;
	private readonly p: string;
	private readonly sync: string;
	private readonly notifier?: SQLiteNotifier;
	private q: Record<string, any> = {};
	readonly listen?: (settled: (runId: string) => void) => Promise<() => Promise<void>>;

	constructor(path: string, opts: { prefix?: string; synchronous?: 'FULL' | 'NORMAL'; notify?: boolean } = {}) {
		this.path = path;
		this.p = checkPrefix(opts.prefix ?? 'kairo_');
		this.sync = opts.synchronous ?? 'FULL';
		if (opts.notify) {
			if (path === ':memory:') throw new Error('SQLite notifications require a file');
			this.notifier = new SQLiteNotifier(path, this.p);
			this.listen = (settled) => this.notifier!.listen(settled);
		}
	}

	async init(): Promise<void> {
		// node:sqlite (Node 22.5+), loaded only when used.
		const sqlite = 'node:sqlite';
		const { DatabaseSync } = (await import(sqlite)) as any;
		this.db = new DatabaseSync(this.path);
		// First, so every statement after it (WAL included) waits for another
		// process's write lock instead of failing with "database is locked",
		// as the Go (busy_timeout) and Python (sqlite3's timeout) stores do.
		this.db.exec('PRAGMA busy_timeout=5000');
		if (this.path !== ':memory:') this.db.exec('PRAGMA journal_mode=WAL');
		this.db.exec(`PRAGMA synchronous=${this.sync}`);
		// Processes initializing one file at once take turns: the look at the
		// columns and the adding of them are one transaction holding the
		// write lock, so two do not both add a column (duplicate column name).
		this.db.exec('BEGIN IMMEDIATE');
		try {
			for (const q of DDL(this.p, 'BLOB', 'INTEGER')) this.db.exec(q);
			for (const [table, col, type] of ADDED('INTEGER')) {
				const cols = this.db.prepare(`PRAGMA table_info(${this.p}${table})`).all() as { name: string }[];
				if (!cols.some((c) => c.name === col)) this.db.exec(`ALTER TABLE ${this.p}${table} ADD COLUMN ${col} ${type}`);
			}
			this.db.exec(`INSERT INTO ${this.p}counter (name, value) VALUES ('run_order', 0) ON CONFLICT (name) DO NOTHING`);
			for (const q of DDL_REMOVAL(this.p)) this.db.exec(q);
			this.db.exec('COMMIT');
		} catch (e) {
			this.db.exec('ROLLBACK');
			throw e;
		}
		const p = this.p;
		this.q = {
			get: this.db.prepare(`SELECT ${RUN_COLS} FROM ${p}run WHERE id = ?`),
			children: this.db.prepare(`SELECT ${RUN_COLS} FROM ${p}run WHERE parent = ? ORDER BY ${RUN_ORDER}`),
			generation: this.db.prepare(`SELECT generation FROM ${p}run WHERE id = ?`),
			recoverableTimers: this.db.prepare(`SELECT run, timer, act, at, COALESCE(generation, '') AS generation FROM ${p}timer WHERE run = ? AND at <= ? ORDER BY at`),
			recoverableLeases: this.db.prepare(`SELECT run, act, attempt, owner, until, COALESCE(generation, '') AS generation FROM ${p}lease
				WHERE run = ? AND act <> 0 AND until < ? ORDER BY until`),
			put: this.db.prepare(PUT(p, qmark)),
			adopt: ADOPT(p, qmark).map((q) => this.db.prepare(q)),
			claim: this.db.prepare(CLAIM(p, qmark)),
			endDrive: this.db.prepare(END_DRIVE(p, qmark)),
			resumeDrive: this.db.prepare(RESUME_DRIVE(p, qmark)),
			readBy: this.db.prepare(READ_BY(p, qmark, false)),
			readNested: this.db.prepare(READ_BY(p, qmark, true)),
			noteHeld: this.db.prepare(NOTE_HELD(p, qmark)),
			driveOn: this.db.prepare(DRIVE_ON(p, qmark)),
			event: this.db.prepare(`INSERT INTO ${p}event (run, seq, body) VALUES (?, ?, ?)`),
			setTimer: this.db.prepare(SET_TIMER(p, qmark)),
			delTimer: this.db.prepare(`DELETE FROM ${p}timer WHERE run = ? AND timer = ? AND COALESCE(generation, '') = ?`),
			clearTimers: this.db.prepare(`DELETE FROM ${p}timer WHERE run = ?`),
			due: this.db.prepare(`SELECT run, timer, act, at, COALESCE(generation, '') AS generation FROM ${p}timer WHERE at <= ? ORDER BY at LIMIT ?`),
			setLease: this.db.prepare(SET_LEASE(p, qmark)),
			endLease: this.db.prepare(`DELETE FROM ${p}lease WHERE run = ? AND act = ? AND COALESCE(generation, '') = ?`),
			clearLeases: this.db.prepare(`DELETE FROM ${p}lease WHERE run = ?`),
			expired: this.db.prepare(`SELECT run, act, attempt, owner, until, COALESCE(generation, '') AS generation FROM ${p}lease WHERE until < ? ORDER BY until LIMIT ?`),
			renew: this.db.prepare(`UPDATE ${p}lease SET until = ? WHERE owner = ? AND until < ? AND (act <> 0 OR run IN (SELECT value FROM json_each(?)))`),
			expire: this.db.prepare(`UPDATE ${p}lease SET until = ? WHERE owner = ?`),
			leaseOwners: this.db.prepare(`SELECT DISTINCT owner FROM ${p}lease WHERE until >= ? AND owner <> ''`),
			nextTimer: this.db.prepare(`SELECT MIN(at) AS t FROM ${p}timer`),
			nextLease: this.db.prepare(`SELECT MIN(until) AS t FROM ${p}lease`),
			handOver: this.db.prepare(`UPDATE ${p}lease SET owner = ?, until = ? WHERE run = ? AND act = ? AND attempt = ? AND COALESCE(generation, '') = ?`),
			roots: this.db.prepare(ROOTS(p, '?', '?')),
			isRoot: this.db.prepare(IS_ROOT(p, '?', '?')),
			rmEvents: this.db.prepare(`DELETE FROM ${p}event WHERE run IN (${TREE(p, '?')})`),
			rmTimers: this.db.prepare(`DELETE FROM ${p}timer WHERE run IN (${TREE(p, '?')})`),
			rmLeases: this.db.prepare(`DELETE FROM ${p}lease WHERE run IN (${TREE(p, '?')})`),
			rmRuns: this.db.prepare(`DELETE FROM ${p}run WHERE id IN (${TREE(p, '?')})`),
			treeRuns: this.db.prepare(TREE_RUNS(p, '?')),
			treeEvents: this.db.prepare(TREE_EVENTS(p, '?')),
		};
	}

	private row(r: any): RunRow | undefined {
		return runRow(r);
	}

	async removeFinished(cutoff: number, limit: number): Promise<number> {
		let n = 0;
		for (const { id } of this.q.roots.all(cutoff, limit) as { id: string }[]) {
			this.db.exec('BEGIN IMMEDIATE');
			try {
				// Still a finished root (not resubmitted, not removed by another process)?
				if (this.q.isRoot.get(id, cutoff)) {
					// The tree's rows first, the runs (which the tree is found by) last.
					for (const q of [this.q.rmEvents, this.q.rmTimers, this.q.rmLeases, this.q.rmRuns]) q.run(id);
					n++;
				}
				this.db.exec('COMMIT');
			} catch (e) {
				this.db.exec('ROLLBACK');
				throw e;
			}
		}
		return n;
	}

	async withRun<T>(id: string, fn: (row: RunRow | undefined) => Changes<T>): Promise<T> {
		// Synchronous from BEGIN to COMMIT: nothing else runs on this
		// connection meanwhile.
		this.db.exec('BEGIN IMMEDIATE');
		try {
			const before = this.row(this.q.get.get(id));
			const c = fn(before);
			if (c.guardParent) {
				const parent = this.row(this.q.get.get(c.guardParent));
				checkParent(parent, c.guardParent, id);
				if (!before && c.row && parent) c.row.parentGeneration = parent.generation;
			}
			if (c.guardParentGeneration && c.row) {
				// The parent is not removed while the child is made: this
				// transaction holds the write lock (ADR 0097).
				const parentId = c.row.parent ?? '';
				const gen: string = (this.q.generation.get(parentId) as { generation: string | null } | undefined)?.generation ?? '';
				checkParentGeneration(gen, parentId, c.guardParentGeneration);
				if (!before) c.row.parentGeneration = gen;
			}
			if (c.guardTreeSettled) checkTreeSettled(this.db, this.p, id);
			let seq = before?.seq ?? 0;
			for (const ev of c.events) this.q.event.run(id, seq++, JSON.stringify(ev));
			if (c.row) {
				const r = c.row;
				if (before) {
					r.createdOrder = before.createdOrder;
					r.parentGeneration = before.parentGeneration;
					r.inputDigestVersion = before.inputDigestVersion;
					r.inputDigest = before.inputDigest;
					if (before.generation) r.generation = before.generation;
				} else if (r.parent || r.workflow) {
					const next = this.db.prepare(`UPDATE ${this.p}counter SET value = value + 1 WHERE name = 'run_order' AND value < ? RETURNING value`).get(MAX_CREATION_ORDER);
					if (!next) throw new Error('kairo: creation order exhausted');
					r.createdOrder = Number(next.value);
				}
				this.q.put.run(r.id, r.plan, r.hash, r.state, r.input, r.status, r.output, r.error, seq, r.createdAt, r.updatedAt, r.parent, r.workflow, r.meta, r.createdOrder ?? 0,
					nullGen(r.generation), nullGen(r.parentGeneration), r.inputDigestVersion ?? 0, nullGen(r.inputDigest));
				if (c.adoptGeneration && r.generation) for (const q of this.q.adopt) q.run(r.generation, id);
			}
			if (c.clearTimers) {
				this.q.clearTimers.run(id);
				this.q.clearLeases.run(id);
			}
			const by = c.readBy;
			const found = by && (by.nested
				? this.q.readNested.get(c.row!.parent, by.run, by.owner, by.generation ?? '', by.run)
				: this.q.readBy.get(by.run, by.owner, by.generation ?? ''));
			if (found) c.read = !!found.held;
			for (const t of c.deleteTimers ?? []) this.q.delTimer.run(id, t, c.generation ?? '');
			for (const t of c.setTimers ?? []) this.q.setTimer.run(t.run, t.timer, t.act, t.at, nullGen(t.generation));
			for (const a of c.endLeases ?? []) this.q.endLease.run(id, a, c.generation ?? '');
			for (const l of c.setLeases ?? []) {
				if (l.act !== 0 || l.run === id) this.q.setLease.run(l.run, l.act, l.attempt, l.owner, l.until, nullGen(l.generation));
				else if (!c.read) {
					this.q.noteHeld.run(l.run, l.attempt, l.run);
					this.q.driveOn.run(l.run, l.until, nullGen(l.generation), l.attempt);
				} else if (found.others) this.q.noteHeld.run(l.run, l.attempt, by!.run);
			}
			if (c.sharedRates?.length) {
				const now = this.storeNow();
				for (const rate of [...c.sharedRates].sort((a, b) => a.destination.localeCompare(b.destination))) this.settleRate(rate, now);
			}
			this.db.exec('COMMIT');
			if (c.notify) await this.notifier?.publish(id);
			return c.result;
		} catch (e) {
			this.db.exec('ROLLBACK');
			throw e;
		}
	}

	private storeNow(): number {
		return Number(this.db.prepare(`SELECT CAST((julianday('now') - 2440587.5) * 86400000 AS INTEGER) AS now`).get().now);
	}

	private readRate(destination: string): SharedRateRow {
		const v = this.db.prepare(`SELECT destination, rpm, wpm, next_at, weight, weight_at, pause_until, expires_at FROM ${this.p}rate WHERE destination = ?`).get(destination);
		return v ? { destination: v.destination, rpm: Number(v.rpm), wpm: Number(v.wpm), nextAt: Number(v.next_at), weight: Number(v.weight), weightAt: Number(v.weight_at), pauseUntil: Number(v.pause_until), expiresAt: Number(v.expires_at) }
			: { destination, rpm: 0, wpm: 0, nextAt: 0, weight: 0, weightAt: 0, pauseUntil: 0, expiresAt: 0 };
	}

	private writeRate(r: SharedRateRow, now: number): void {
		r.expiresAt = rateExpiry(r, now);
		if (r.expiresAt <= now) {
			this.db.prepare(`DELETE FROM ${this.p}rate WHERE destination = ?`).run(r.destination);
			return;
		}
		this.db.prepare(`INSERT INTO ${this.p}rate (destination, rpm, wpm, next_at, weight, weight_at, pause_until, expires_at)
			VALUES (?, ?, ?, ?, ?, ?, ?, ?) ON CONFLICT (destination) DO UPDATE SET rpm=excluded.rpm, wpm=excluded.wpm,
			next_at=excluded.next_at, weight=excluded.weight, weight_at=excluded.weight_at, pause_until=excluded.pause_until, expires_at=excluded.expires_at`)
			.run(r.destination, r.rpm, r.wpm, r.nextAt, r.weight, r.weightAt, r.pauseUntil, r.expiresAt);
	}

	private settleRate(v: SharedRateSettlement, now: number): void {
		validateSharedRate(v);
		const r = configureRate(this.readRate(v.destination), now, v);
		if ((v.weight ?? 0) > 0 && r.wpm > 0) r.weight -= v.weight!;
		if ((v.retryAfter ?? 0) > 0) r.pauseUntil = Math.max(r.pauseUntil, now + v.retryAfter!);
		this.writeRate(r, now);
	}

	async admitDestination(request: SharedRateRequest): Promise<number> {
		validateSharedRate(request);
		this.db.exec('BEGIN IMMEDIATE');
		try {
			const now = this.storeNow();
			const r = configureRate(this.readRate(request.destination), now, request);
			let at = Math.max(r.nextAt, r.pauseUntil);
			if (r.wpm > 0 && r.weight < 0) at = Math.max(at, now + Math.ceil(-r.weight * 60_000 / r.wpm));
			const wait = Math.max(0, at - now);
			if (wait === 0 && r.rpm > 0) r.nextAt = now + Math.ceil(60_000 / r.rpm);
			this.writeRate(r, now);
			this.db.exec('COMMIT');
			return wait;
		} catch (e) {
			this.db.exec('ROLLBACK');
			throw e;
		}
	}

	async pruneDestinationRates(limit: number): Promise<number> {
		if (limit <= 0) return 0;
		const r = this.db.prepare(`DELETE FROM ${this.p}rate WHERE destination IN (SELECT destination FROM ${this.p}rate
			WHERE expires_at <= CAST((julianday('now') - 2440587.5) * 86400000 AS INTEGER) ORDER BY expires_at LIMIT ?)` ).run(limit);
		return Number(r.changes);
	}

	async get(id: string): Promise<RunRow | undefined> {
		return this.row(this.q.get.get(id));
	}

	async children(parent: string): Promise<RunRow[]> {
		return this.q.children.all(parent).map((r: any) => runRow(r)!);
	}

	async tree(id: string): Promise<TreeRun[] | undefined> {
		// Synchronous from BEGIN to COMMIT, and one snapshot of the file (WAL)
		// for both reads: a run and its events agree.
		this.db.exec('BEGIN');
		try {
			const runs = this.q.treeRuns.all(id);
			const events = this.q.treeEvents.all(id);
			return treeRuns(id, runs, events);
		} finally {
			this.db.exec('COMMIT');
		}
	}

	async dueTimers(now: number, limit: number): Promise<TimerRow[]> {
		return this.q.due.all(now, limit).map(timerRow);
	}

	async expiredLeases(now: number, limit: number): Promise<LeaseRow[]> {
		return this.q.expired.all(now, limit).map(lease);
	}

	async recoverable(run: string, now: number): Promise<{ leases: LeaseRow[]; timers: TimerRow[] }> {
		return {
			leases: this.q.recoverableLeases.all(run, now).map(lease),
			timers: this.q.recoverableTimers.all(run, now).map(timerRow),
		};
	}

	async renewLeases(owner: string, until: number, drives: string[]): Promise<void> {
		this.q.renew.run(until, owner, until, JSON.stringify(drives));
	}

	async nextWake(): Promise<number | null> {
		return earliest((this.q.nextTimer.get() as any)?.t, (this.q.nextLease.get() as any)?.t);
	}

	async handOver(l: LeaseRow): Promise<void> {
		this.q.handOver.run(l.owner, l.until, l.run, l.act, l.attempt, l.generation ?? '');
	}

	async expireLeases(owner: string, now: number): Promise<void> {
		this.q.expire.run(now - 1, owner);
	}

	liveness(): Liveness | undefined {
		return this.path === ':memory:' ? undefined : new SQLiteLiveness(this.path);
	}

	async leaseOwners(now: number): Promise<string[]> {
		return this.q.leaseOwners.all(now).map((r: any) => String(r.owner));
	}

	async claimDrive(l: LeaseRow, now: number): Promise<boolean> {
		const gen = l.generation ?? '';
		return Number(this.q.claim.run(l.run, l.attempt, l.owner, l.until, gen, l.run, gen, now).changes) > 0;
	}

	async endDrive(l: LeaseRow, now: number, resume: boolean): Promise<void> {
		const gen = l.generation ?? '';
		if (!resume && Number(this.q.endDrive.run(l.run, l.owner, gen, l.attempt).changes) > 0) return;
		this.q.resumeDrive.run(now - 1, l.attempt, l.run, l.owner, gen);
	}

	async list(f: ListFilter): Promise<RunRow[]> {
		const after = f.after ? await this.get(f.after) : undefined;
		if (f.after && !after) return [];
		const [q, args] = listQuery(this.p, f, qmark, after);
		return this.db.prepare(q).all(...args).map((r: any) => runRow(r)!);
	}

	async close(): Promise<void> {
		this.db?.close();
	}
}

const NOTIFY_MAX = 64 << 10;

class SQLiteNotifier {
	private readonly path: string;
	private readonly namespace: string;
	private dir = '';
	private socket = '';
	private server?: Server;

	constructor(path: string, namespace: string) {
		this.path = path;
		this.namespace = namespace;
	}

	async listen(settled: (runId: string) => void): Promise<() => Promise<void>> {
		const path = await realpath(this.path);
		const key = createHash('sha256').update(path).update('\0').update(this.namespace).digest('hex').slice(0, 16);
		this.dir = join(await realpath(tmpdir()), `.kairo-n-${key}`);
		await mkdir(this.dir, { recursive: true, mode: 0o700 });
		this.socket = join(this.dir, `${randomBytes(4).toString('hex')}.sock`);
		this.server = createServer((conn) => {
			const chunks: Buffer[] = [];
			let size = 0;
			conn.on('data', (chunk: Buffer) => {
				size += chunk.length;
				if (size > NOTIFY_MAX) conn.destroy();
				else chunks.push(chunk);
			});
			conn.on('end', () => {
				try {
					const m = JSON.parse(Buffer.concat(chunks).toString('utf8'));
					if (m.v === 1 && m.namespace === this.namespace && typeof m.run_id === 'string' && m.run_id) settled(m.run_id);
				} catch { /* a notification is only a hint */ }
			});
		});
		await new Promise<void>((resolve, reject) => {
			this.server!.once('error', reject);
			this.server!.listen(this.socket, () => {
				this.server!.off('error', reject);
				resolve();
			});
		});
		return async () => {
			if (this.server) await new Promise<void>((resolve) => this.server!.close(() => resolve()));
			await rm(this.socket, { force: true }).catch(() => {});
			await rmdir(this.dir).catch(() => {});
		};
	}

	async publish(runId: string): Promise<void> {
		if (!this.dir) return;
		const data = Buffer.from(JSON.stringify({ v: 1, namespace: this.namespace, run_id: runId }));
		if (data.length > NOTIFY_MAX) return;
		const entries = await readdir(this.dir, { withFileTypes: true }).catch(() => []);
		await Promise.all(entries.filter((e) => !e.isDirectory() && e.name.endsWith('.sock')).map(async (e) => {
			const path = join(this.dir, e.name);
			if (path === this.socket) return;
			await new Promise<void>((resolve) => {
				const conn = createConnection(path);
				const timer = setTimeout(() => conn.destroy(), 100);
				conn.once('connect', () => conn.end(data));
				conn.once('error', () => { rm(path, { force: true }).catch(() => {}); });
				conn.once('close', () => { clearTimeout(timer); resolve(); });
			});
		}));
	}
}

/** The earlier of two times as the database gives them (null, number, bigint or numeric text). */
function earliest(a: unknown, b: unknown): number | null {
	const ts = [a, b].filter((v) => v !== null && v !== undefined).map(Number);
	return ts.length ? Math.min(...ts) : null;
}

function lease(l: any): LeaseRow {
	return { run: l.run, act: Number(l.act), attempt: Number(l.attempt), owner: l.owner, until: Number(l.until), generation: l.generation ?? '' };
}

/** A client of the pool (node-postgres's pg.Client fits). */
export interface PgClient {
	query(text: string, params?: unknown[]): Promise<{ rows: any[] }>;
	/** err: the client is not put back in the pool (node-postgres destroys it). */
	release(err?: Error): void;
	on?(event: 'notification', listener: (msg: { channel: string; payload?: string }) => void): unknown;
}

/** The little of a PostgreSQL pool the store uses (node-postgres's pg.Pool fits). */
export interface PgPool {
	connect(): Promise<PgClient>;
	query(text: string, params?: unknown[]): Promise<{ rows: any[] }>;
}

/** PostgreSQL through a pool the application gives (no dependency here). */
export class PostgresStore implements Store {
	private readonly pool: PgPool;
	private readonly p: string;

	constructor(pool: PgPool, opts: { prefix?: string } = {}) {
		this.pool = pool;
		this.p = checkPrefix(opts.prefix ?? 'kairo_');
	}

	async init(): Promise<void> {
		// Processes initializing one database at once take turns: two
		// sessions making the same table at once can both find it missing.
		// One session holds an advisory lock of the prefix's while it
		// initializes, and each statement is a transaction of its own, so no
		// table lock is held from one statement to the next (holding them,
		// initialization deadlocks with a process already running on the
		// tables).
		const key = `hashtextextended('kairo.schema:' || $1::text, 0)`;
		const c = await this.pool.connect();
		let unlocked = false;
		try {
			await c.query(`SELECT pg_advisory_lock(${key})`, [this.p]);
			try {
				for (const q of DDL(this.p, 'BYTEA', 'BIGINT')) await c.query(q);
				for (const [table, col, type] of ADDED('BIGINT')) await c.query(`ALTER TABLE ${this.p}${table} ADD COLUMN IF NOT EXISTS ${col} ${type}`);
				await c.query(`INSERT INTO ${this.p}counter (name, value) VALUES ('run_order', 0) ON CONFLICT (name) DO NOTHING`);
				for (const q of DDL_REMOVAL(this.p)) await c.query(q);
			} finally {
				unlocked = await c.query(`SELECT pg_advisory_unlock(${key})`, [this.p]).then(() => true, () => false);
			}
		} finally {
			// A session that could not let go of the lock is not put back in
			// the pool: closed, it lets go.
			c.release(unlocked ? undefined : new Error('kairo: the schema lock was not let go'));
		}
	}

	async removeFinished(cutoff: number, limit: number): Promise<number> {
		const p = this.p;
		const roots = await this.pool.query(ROOTS(p, '$1', '$2'), [cutoff, limit]);
		let n = 0;
		for (const { id } of roots.rows as { id: string }[]) {
			const c = await this.pool.connect();
			try {
				await c.query('BEGIN');
				// Lock the root, then check it is still a finished root (not
				// resubmitted, not removed by another process).
				await c.query(`SELECT 1 FROM ${p}run WHERE id = $1 FOR UPDATE`, [id]);
				const still = await c.query(IS_ROOT(p, '$1', '$2'), [id, cutoff]);
				if (still.rows.length) {
					for (const t of ['event', 'timer', 'lease']) await c.query(`DELETE FROM ${p}${t} WHERE run IN (${TREE(p, '$1::text')})`, [id]);
					await c.query(`DELETE FROM ${p}run WHERE id IN (${TREE(p, '$1::text')})`, [id]);
					n++;
				}
				await c.query('COMMIT');
			} catch (e) {
				await c.query('ROLLBACK').catch(() => {});
				throw e;
			} finally {
				c.release();
			}
		}
		return n;
	}

	private row(r: any): RunRow | undefined {
		return runRow(r);
	}

	async withRun<T>(id: string, fn: (row: RunRow | undefined) => Changes<T>): Promise<T> {
		const c = await this.pool.connect();
		const p = this.p;
		let xid: string | undefined; // the transaction's id, once it writes the run
		let committing: { result: T } | undefined;
		let failed: unknown;
		try {
			await c.query('BEGIN');
			const before = this.row((await c.query(`SELECT ${RUN_COLS} FROM ${p}run WHERE id = $1 FOR UPDATE`, [id])).rows[0]);
			const ch = fn(before);
			if (ch.guardParent) {
				const parent = this.row((await c.query(`SELECT ${RUN_COLS} FROM ${p}run WHERE id = $1 FOR UPDATE`, [ch.guardParent])).rows[0]);
				checkParent(parent, ch.guardParent, id);
				if (!before && ch.row && parent) ch.row.parentGeneration = parent.generation;
			}
			if (ch.guardParentGeneration && ch.row) {
				// The parent is not removed while the child is made: this
				// transaction shares the parent row's lock (ADR 0097).
				const parentId = ch.row.parent ?? '';
				const gen: string = (await c.query(`SELECT generation FROM ${p}run WHERE id = $1 FOR SHARE`, [parentId])).rows[0]?.generation ?? '';
				checkParentGeneration(gen, parentId, ch.guardParentGeneration);
				if (!before) ch.row.parentGeneration = gen;
			}
			if (ch.guardTreeSettled) {
				const unsettled = (await c.query(`WITH RECURSIVE tree(id) AS (
					SELECT id FROM ${p}run WHERE parent = $1
					UNION SELECT r.id FROM ${p}run r JOIN tree t ON r.parent = t.id
				) SELECT 1 FROM ${p}run WHERE id IN (SELECT id FROM tree) AND status NOT IN ${DONE_SQL} LIMIT 1`, [id])).rows[0];
				if (unsettled) throw new ChildrenUnsettledError(`workflow ${id}: children changed while it settled`);
			}
			let seq = before?.seq ?? 0;
			for (const ev of ch.events) await c.query(`INSERT INTO ${p}event (run, seq, body) VALUES ($1, $2, $3)`, [id, seq++, JSON.stringify(ev)]);
			if (ch.row) {
				const r = ch.row;
				if (before) {
					r.createdOrder = before.createdOrder;
					r.parentGeneration = before.parentGeneration;
					r.inputDigestVersion = before.inputDigestVersion;
					r.inputDigest = before.inputDigest;
					if (before.generation) r.generation = before.generation;
				} else if (r.parent || r.workflow) {
					const next = (await c.query(`UPDATE ${p}counter SET value = value + 1 WHERE name = 'run_order' AND value < $1 RETURNING value`, [MAX_CREATION_ORDER])).rows[0];
					if (!next) throw new Error('kairo: creation order exhausted');
					r.createdOrder = Number(next.value);
				}
				// A new run's row: two submissions racing for one id insert it
				// once; the loser's insert fails and its transaction rolls back.
				// The input digest and its form are written when it is made
				// only: an update does not set them (ADR 0099).
				const put = await c.query(`${PUT(p, dollar)} RETURNING txid_current()::text AS xid`,
					[r.id, r.plan, r.hash, Buffer.from(r.state), r.input, r.status, r.output, r.error, seq, r.createdAt, r.updatedAt, r.parent, r.workflow, r.meta, r.createdOrder ?? 0,
						nullGen(r.generation), nullGen(r.parentGeneration), r.inputDigestVersion ?? 0, nullGen(r.inputDigest)]);
				xid = put.rows[0]?.xid;
				if (ch.adoptGeneration && r.generation) for (const q of ADOPT(p, dollar)) await c.query(q, [r.generation, id]);
			}
			const by = ch.readBy;
			const nested = !!by?.nested;
			const byArgs = by && [...(nested ? [ch.row!.parent] : []), by.run, by.owner, by.generation ?? '', ...(nested ? [by.run] : [])];
			let found: { held: boolean; others?: boolean } | undefined;
			if (ch.clearTimers) {
				await c.query(`DELETE FROM ${p}timer WHERE run = $1`, [id]);
				const clear = `DELETE FROM ${p}lease WHERE run = $1`;
				// Read with the same statement: no round trip of its own.
				if (byArgs) found = (await c.query(READ_BY(p, dollar, nested, 2, `ended AS (${clear})`), [id, ...byArgs])).rows[0];
				else await c.query(clear, [id]);
			} else if (byArgs) found = (await c.query(READ_BY(p, dollar, nested), byArgs)).rows[0];
			if (found) ch.read = found.held;
			for (const t of ch.deleteTimers ?? [])
				await c.query(`DELETE FROM ${p}timer WHERE run = $1 AND timer = $2 AND COALESCE(generation, '') = $3`, [id, t, ch.generation ?? '']);
			for (const t of ch.setTimers ?? []) await c.query(SET_TIMER(p, dollar), [t.run, t.timer, t.act, t.at, nullGen(t.generation)]);
			for (const a of ch.endLeases ?? []) await c.query(`DELETE FROM ${p}lease WHERE run = $1 AND act = $2 AND COALESCE(generation, '') = $3`, [id, a, ch.generation ?? '']);
			for (const l of ch.setLeases ?? []) {
				if (l.act !== 0 || l.run === id) await c.query(SET_LEASE(p, dollar), [l.run, l.act, l.attempt, l.owner, l.until, nullGen(l.generation)]);
				else if (!ch.read) await c.query(PG_DRIVE_ON(p), [l.run, l.attempt, l.run, l.run, l.until, nullGen(l.generation), l.attempt]);
				else if (found!.others) await c.query(PG_NOTE_HELD(p), [l.run, l.attempt, by!.run]);
			}
			if (ch.sharedRates?.length) {
				const now = await this.storeNow(c);
				for (const rate of [...ch.sharedRates].sort((a, b) => a.destination.localeCompare(b.destination))) await this.settleRate(c, rate, now);
			}
			if (ch.notify) await c.query('SELECT pg_notify($1, $2)', [`${p}settled`, id]);
			committing = ch;
			await c.query('COMMIT');
			return ch.result;
		} catch (e) {
			await c.query('ROLLBACK').catch(() => {});
			if (!committing || !xid) throw e;
			failed = e;
		} finally {
			c.release();
		}
		if (await this.committed(xid)) return committing.result;
		throw failed;
	}

	/**
	 * Whether transaction xid, the answer to whose COMMIT was lost (a timeout
	 * of the client's, a connection cut), was committed all the same. Taken
	 * for failed, a real step whose intent it recorded would never start
	 * (issue #277). False if the database does not tell in a few seconds.
	 */
	private async committed(xid: string): Promise<boolean> {
		for (let delay = 100; ; delay *= 2) {
			const status = await this.pool.query('SELECT txid_status($1::bigint) AS status', [xid]).then((r) => r.rows[0]?.status, () => undefined);
			if (status === 'committed') return true;
			if (status === 'aborted' || delay > 1600) return false;
			await new Promise((r) => setTimeout(r, delay)); // under way still, or not to be reached
		}
	}

	private async storeNow(c: PgClient): Promise<number> {
		return Number((await c.query(`SELECT CAST(EXTRACT(EPOCH FROM clock_timestamp()) * 1000 AS BIGINT) AS now`)).rows[0].now);
	}

	private async readRate(c: PgClient, destination: string): Promise<SharedRateRow> {
		await c.query(`INSERT INTO ${this.p}rate (destination, rpm, wpm, next_at, weight, weight_at, pause_until, expires_at)
			VALUES ($1, 0, 0, 0, 0, 0, 0, 0) ON CONFLICT (destination) DO NOTHING`, [destination]);
		const v = (await c.query(`SELECT destination, rpm, wpm, next_at, weight, weight_at, pause_until, expires_at
			FROM ${this.p}rate WHERE destination = $1 FOR UPDATE`, [destination])).rows[0];
		return { destination: v.destination, rpm: Number(v.rpm), wpm: Number(v.wpm), nextAt: Number(v.next_at), weight: Number(v.weight), weightAt: Number(v.weight_at), pauseUntil: Number(v.pause_until), expiresAt: Number(v.expires_at) };
	}

	private async writeRate(c: PgClient, r: SharedRateRow, now: number): Promise<void> {
		r.expiresAt = rateExpiry(r, now);
		if (r.expiresAt <= now) {
			await c.query(`DELETE FROM ${this.p}rate WHERE destination = $1`, [r.destination]);
			return;
		}
		await c.query(`INSERT INTO ${this.p}rate (destination, rpm, wpm, next_at, weight, weight_at, pause_until, expires_at)
			VALUES ($1,$2,$3,$4,$5,$6,$7,$8) ON CONFLICT (destination) DO UPDATE SET rpm=excluded.rpm, wpm=excluded.wpm,
			next_at=excluded.next_at, weight=excluded.weight, weight_at=excluded.weight_at, pause_until=excluded.pause_until, expires_at=excluded.expires_at`,
			[r.destination, r.rpm, r.wpm, r.nextAt, r.weight, r.weightAt, r.pauseUntil, r.expiresAt]);
	}

	private async settleRate(c: PgClient, v: SharedRateSettlement, now: number): Promise<void> {
		validateSharedRate(v);
		const r = configureRate(await this.readRate(c, v.destination), now, v);
		if ((v.weight ?? 0) > 0 && r.wpm > 0) r.weight -= v.weight!;
		if ((v.retryAfter ?? 0) > 0) r.pauseUntil = Math.max(r.pauseUntil, now + v.retryAfter!);
		await this.writeRate(c, r, now);
	}

	async admitDestination(request: SharedRateRequest): Promise<number> {
		validateSharedRate(request);
		const c = await this.pool.connect();
		try {
			await c.query('BEGIN');
			const now = await this.storeNow(c);
			const r = configureRate(await this.readRate(c, request.destination), now, request);
			let at = Math.max(r.nextAt, r.pauseUntil);
			if (r.wpm > 0 && r.weight < 0) at = Math.max(at, now + Math.ceil(-r.weight * 60_000 / r.wpm));
			const wait = Math.max(0, at - now);
			if (wait === 0 && r.rpm > 0) r.nextAt = now + Math.ceil(60_000 / r.rpm);
			await this.writeRate(c, r, now);
			await c.query('COMMIT');
			return wait;
		} catch (e) {
			await c.query('ROLLBACK').catch(() => {});
			throw e;
		} finally { c.release(); }
	}

	async pruneDestinationRates(limit: number): Promise<number> {
		if (limit <= 0) return 0;
		const r = await this.pool.query(`DELETE FROM ${this.p}rate WHERE destination IN (SELECT destination FROM ${this.p}rate
			WHERE expires_at <= CAST(EXTRACT(EPOCH FROM clock_timestamp()) * 1000 AS BIGINT) ORDER BY expires_at LIMIT $1) RETURNING destination`, [limit]);
		return r.rows.length;
	}

	async get(id: string): Promise<RunRow | undefined> {
		return this.row((await this.pool.query(`SELECT ${RUN_COLS} FROM ${this.p}run WHERE id = $1`, [id])).rows[0]);
	}

	async children(parent: string): Promise<RunRow[]> {
		return (await this.pool.query(`SELECT ${RUN_COLS} FROM ${this.p}run WHERE parent = $1 ORDER BY ${RUN_ORDER}`, [parent])).rows.map((r: any) => runRow(r)!);
	}

	async tree(id: string): Promise<TreeRun[] | undefined> {
		const c = await this.pool.connect();
		try {
			// One snapshot for both reads: a run and its events agree.
			await c.query('BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY');
			try {
				const runs = (await c.query(TREE_RUNS(this.p, '$1::text'), [id])).rows;
				const events = (await c.query(TREE_EVENTS(this.p, '$1::text'), [id])).rows;
				return treeRuns(id, runs, events);
			} finally {
				await c.query('COMMIT');
			}
		} finally {
			c.release();
		}
	}

	async dueTimers(now: number, limit: number): Promise<TimerRow[]> {
		const r = await this.pool.query(`SELECT run, timer, act, at, COALESCE(generation, '') AS generation FROM ${this.p}timer WHERE at <= $1 ORDER BY at LIMIT $2`, [now, limit]);
		return r.rows.map(timerRow);
	}

	async expiredLeases(now: number, limit: number): Promise<LeaseRow[]> {
		const r = await this.pool.query(`SELECT run, act, attempt, owner, until, COALESCE(generation, '') AS generation FROM ${this.p}lease WHERE until < $1 ORDER BY until LIMIT $2`,
			[now, limit]);
		return r.rows.map(lease);
	}

	async recoverable(run: string, now: number): Promise<{ leases: LeaseRow[]; timers: TimerRow[] }> {
		const leases = await this.pool.query(
			`SELECT run, act, attempt, owner, until, COALESCE(generation, '') AS generation FROM ${this.p}lease WHERE run = $1 AND act <> 0 AND until < $2 ORDER BY until`,
			[run, now],
		);
		const timers = await this.pool.query(
			`SELECT run, timer, act, at, COALESCE(generation, '') AS generation FROM ${this.p}timer WHERE run = $1 AND at <= $2 ORDER BY at`,
			[run, now],
		);
		return { leases: leases.rows.map(lease), timers: timers.rows.map(timerRow) };
	}

	async renewLeases(owner: string, until: number, drives: string[]): Promise<void> {
		// It waits for no lease while it holds others (PG_DRIVE_ON): those locked
		// now are left out, and renewed after, each by itself.
		const lease = `${this.p}lease`;
		const mine = `owner = $2 AND until < $1 AND (act <> 0 OR run IN (SELECT jsonb_array_elements_text($3::jsonb)))`;
		const { rows } = await this.pool.query(`WITH free AS MATERIALIZED (SELECT run, act FROM ${lease} WHERE ${mine} FOR UPDATE SKIP LOCKED),
			 renewed AS (UPDATE ${lease} l SET until = $1 FROM free WHERE l.run = free.run AND l.act = free.act)
			SELECT run, act FROM ${lease} WHERE ${mine} EXCEPT SELECT run, act FROM free`, [until, owner, JSON.stringify(drives)]);
		for (const l of rows) await this.pool.query(`UPDATE ${lease} SET until = $1 WHERE run = $2 AND act = $3 AND owner = $4 AND until < $1`, [until, l.run, l.act, owner]);
	}

	async expireLeases(owner: string, now: number): Promise<void> {
		await this.pool.query(`UPDATE ${this.p}lease SET until = $1 WHERE owner = $2`, [now - 1, owner]);
	}

	liveness(): Liveness {
		return new PgLiveness(this.pool);
	}

	async leaseOwners(now: number): Promise<string[]> {
		const r = await this.pool.query(`SELECT DISTINCT owner FROM ${this.p}lease WHERE until >= $1 AND owner <> ''`, [now]);
		return r.rows.map((x: any) => String(x.owner));
	}

	async claimDrive(l: LeaseRow, now: number): Promise<boolean> {
		const gen = l.generation ?? '';
		const r = await this.pool.query(`${CLAIM(this.p, dollar)} RETURNING run`, [l.run, l.attempt, l.owner, l.until, gen, l.run, gen, now]);
		return r.rows.length > 0;
	}

	async endDrive(l: LeaseRow, now: number, resume: boolean): Promise<void> {
		const gen = l.generation ?? '';
		if (!resume && (await this.pool.query(`${END_DRIVE(this.p, dollar)} RETURNING run`, [l.run, l.owner, gen, l.attempt])).rows.length > 0) return;
		await this.pool.query(RESUME_DRIVE(this.p, dollar), [now - 1, l.attempt, l.run, l.owner, gen]);
	}

	async list(f: ListFilter): Promise<RunRow[]> {
		const after = f.after ? await this.get(f.after) : undefined;
		if (f.after && !after) return [];
		const [q, args] = listQuery(this.p, f, dollar, after);
		return (await this.pool.query(q, args)).rows.map((r: any) => runRow(r)!);
	}

	async nextWake(): Promise<number | null> {
		const t = await this.pool.query(`SELECT MIN(at) AS t FROM ${this.p}timer`);
		const l = await this.pool.query(`SELECT MIN(until) AS t FROM ${this.p}lease`);
		return earliest(t.rows[0]?.t, l.rows[0]?.t);
	}

	async handOver(l: LeaseRow): Promise<void> {
		await this.pool.query(`UPDATE ${this.p}lease SET owner = $1, until = $2 WHERE run = $3 AND act = $4 AND attempt = $5 AND COALESCE(generation, '') = $6`,
			[l.owner, l.until, l.run, l.act, l.attempt, l.generation ?? '']);
	}

	/** One connection of the pool, kept to LISTEN for settled runs. */
	async listen(settled: (runId: string) => void): Promise<() => Promise<void>> {
		const c = await this.pool.connect();
		if (!c.on) {
			c.release();
			return async () => {};
		}
		c.on('notification', (msg) => {
			if (msg.channel === `${this.p}settled` && msg.payload) settled(msg.payload);
		});
		await c.query(`LISTEN ${this.p}settled`);
		return async () => {
			await c.query(`UNLISTEN ${this.p}settled`).catch(() => {});
			c.release();
		};
	}

	async close(): Promise<void> {}
}
