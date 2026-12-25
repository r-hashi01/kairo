// Kairo.close against the work under way (issue #277): no real step is left
// recorded as one that may have run when its handler never started, and
// nothing works in the background once close has returned. The orders are
// made by gates in the store. SQLite, and PostgreSQL (KAIRO_SDK_PG_DSN, and
// KAIRO_SDK_PG_MODULE where "pg" is installed); needs go (to build
// kairo.wasm from this repository).

import assert from 'node:assert/strict';
import { spawnSync } from 'node:child_process';
import { mkdtempSync, rmSync } from 'node:fs';
import { createRequire } from 'node:module';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import { after, before, describe, test } from 'node:test';

import { EmbeddedBackend } from './backend.ts';
import { finished } from './client.ts';
import type { Observation } from './observe.ts';
import { PostgresStore, SQLiteStore, type Changes, type PgClient, type PgPool, type RunRow, type Store } from './store.ts';
import type { TaskContext } from './worker.ts';
import { Kairo, RetryableError, StoppedError, type Context, type KairoOptions } from './workflow.ts';

const repo = resolve(import.meta.dirname, '../../..');
const dir = mkdtempSync(join(tmpdir(), 'kairo-close-'));
const hasGo = spawnSync('go', ['version']).status === 0;
// Built by scripts/check.sh (KAIRO_WASM), or here.
const wasm = process.env.KAIRO_WASM || join(dir, 'kairo.wasm');

before(() => {
	if (!hasGo || process.env.KAIRO_WASM) return;
	const r = spawnSync('go', ['build', '-buildmode=c-shared', '-o', wasm, './cmd/kairo-wasm'], {
		cwd: repo,
		stdio: 'inherit',
		env: { ...process.env, GOOS: 'wasip1', GOARCH: 'wasm' },
	});
	assert.equal(r.status, 0, 'building kairo.wasm');
});

// What the runtime leaves (its timers, a function that never answers) does not
// keep the process: a test that waits for it does.
const alive = setInterval(() => {}, 1000);

after(() => {
	clearInterval(alive);
	rmSync(dir, { recursive: true, force: true });
});

const WRITES = new Set(['withRun', 'claimDrive', 'endDrive', 'handOver', 'expireLeases', 'renewLeases', 'removeFinished']);

/** What a store is asked: its operation, the run it names, and (of a transaction that has run) what it writes. */
interface Asked {
	op: string;
	run: string;
	changes?: Changes<unknown>;
}

interface Gate {
	/** Resolves once an operation is held here. */
	held: Promise<void>;
	open(): void;
}

/** A store that keeps its writes as they end, and holds the operations a test chooses. */
class Journal {
	readonly store: Store;
	/** Writes that ended after close returned (closing). */
	readonly late: string[] = [];
	private closed = false;
	private readonly underway = new Set<Promise<unknown>>();
	private readonly gates: { at: 'before' | 'after'; match: (a: Asked) => boolean; enter: () => void; go: Promise<void> }[] = [];

	constructor(inner: Store) {
		this.store = new Proxy(inner, {
			get: (target, prop) => {
				const v = Reflect.get(target, prop, target) as unknown;
				if (typeof v !== 'function') return v;
				if (prop === 'liveness' || prop === 'listen' || prop === 'close') return v.bind(target);
				return (...args: unknown[]) => {
					const p = this.ask(prop as string, args, (a) => Reflect.apply(v, target, a) as Promise<unknown>);
					this.underway.add(p);
					void p.catch(() => {}).finally(() => this.underway.delete(p));
					return p;
				};
			},
		});
	}

	private async ask(op: string, args: unknown[], call: (args: unknown[]) => Promise<unknown>): Promise<unknown> {
		const asked: Asked = { op, run: typeof args[0] === 'string' ? args[0] : ((args[0] as { run?: string })?.run ?? '') };
		if (op === 'withRun') {
			const fn = args[1] as (row: RunRow | undefined) => Changes<unknown>;
			args = [args[0], (row: RunRow | undefined) => (asked.changes = fn(row))];
		}
		await this.pass('before', asked);
		const out = await call(args);
		const c = asked.changes;
		if (this.closed && WRITES.has(op) && (!c || c.row || c.events.length || c.setTimers?.length)) this.late.push(`${op} ${asked.run}`);
		await this.pass('after', asked);
		return out;
	}

	private async pass(at: 'before' | 'after', asked: Asked): Promise<void> {
		const i = this.gates.findIndex((g) => g.at === at && g.match(asked));
		if (i < 0) return;
		const [g] = this.gates.splice(i, 1);
		g!.enter();
		await g!.go;
	}

	/** Holds the next operation that match says, before it begins or once it is done. */
	hold(at: 'before' | 'after', match: (a: Asked) => boolean): Gate {
		let enter!: () => void;
		let open!: () => void;
		const held = new Promise<void>((r) => (enter = r));
		const go = new Promise<void>((r) => (open = r));
		this.gates.push({ at, match, enter, go });
		return { held, open };
	}

	/**
	 * Closes k, and opens gate meanwhile: once its runtime closes, unless
	 * what is held there is what Kairo.close waits for first (a drive).
	 * Either way a close that does not wait is given the time to return.
	 * Returns once what was under way in the store as close returned is over.
	 */
	async closing(k: Kairo, gate?: Gate, held: 'by the runtime' | 'by a drive' = 'by the runtime'): Promise<void> {
		const runtime = k.backend as EmbeddedBackend;
		const close = runtime.close.bind(runtime);
		const reached = new Promise<void>((r) => (runtime.close = () => (r(), close())));
		const closed = k.close().then(() => void (this.closed = true));
		if (held === 'by the runtime') await reached;
		await Promise.race([closed, this.turns()]);
		gate?.open();
		await closed;
		await this.settled();
	}

	/** Returns once nothing is under way in the store, nor is begun by what goes on here. */
	async settled(): Promise<void> {
		while (this.underway.size > 0 || (await this.turns(), this.underway.size > 0)) await Promise.allSettled([...this.underway]);
	}

	/** Many turns of the event loop: whatever is not held goes as far as it can. */
	private async turns(): Promise<void> {
		for (let i = 0; i < 500; i++) await new Promise((r) => setImmediate(r));
	}
}

/** Of a run under workflow id (a call), its transaction that records the intent of a real step. */
const intentOf = (id: string) => (a: Asked) => a.op === 'withRun' && a.run.startsWith(`${id}/`) && !!a.changes?.events.some((e) => e.kind === 'intent');
/** The transaction that makes a run under workflow id. */
const makes = (id: string) => (a: Asked) => a.op === 'withRun' && a.run.startsWith(`${id}/`);

/** For what would hang: the tests that are about returning at all (ms). */
const TIMEOUT = 10_000;

const quiet = { warn() {}, error() {} };

/** One database (store: a new store on it), and the processes on it: what pay did in all of them, and their clock. */
class World {
	readonly store: () => Store;
	skew = 0;

	constructor(store: () => Store) {
		this.store = store;
	}

	/** Whether each start of pay's handler found its signal aborted. */
	readonly started: boolean[] = [];
	pay: (ctx: TaskContext) => Promise<string> = async () => 'paid';

	/** The workflow w. */
	w: (ctx: Context) => Promise<unknown> = (ctx) => ctx.call<string>('pay', null);

	async process(opts: KairoOptions & { store?: Store; ownerCheckMs?: number } = {}, declare?: (k: Kairo) => void): Promise<Kairo> {
		const { store, ownerCheckMs, ...rest } = opts;
		const backend = await EmbeddedBackend.open({ store: store ?? this.store(), wasm, now: () => Date.now() + this.skew, ownerCheckMs, logger: quiet });
		const k = new Kairo({ backend, mode: 'suspend', ...rest });
		k.defineAction('pay', { effect: 'real', maxAttempts: 2, backoff: '1h', handler: async (_: null, ctx) => {
			this.started.push(ctx.signal.aborted);
			return this.pay(ctx);
		} });
		k.workflow('w', (ctx) => this.w(ctx));
		declare?.(k);
		await k.start();
		return k;
	}

	/** Takes w up in the next process, once the leases have expired: how it ends there ("blocked": its call stopped for review). */
	async next(declare?: (k: Kairo) => void): Promise<string> {
		const k = await this.process({}, declare);
		try {
			for (let i = 0; i < 10; i++) {
				this.skew += 2 * 3600_000;
				await k.tick();
				if ((await k.children('w')).some((c) => c.status === 'blocked')) return 'blocked';
				const w = await k.backend.get('w');
				if (finished(w)) return w.status;
			}
			return 'running';
		} finally {
			await k.close();
		}
	}
}

/** The tests, on stores of one new database for each (fresh). */
function suite(fresh: () => () => Store): void {
	for (const mode of ['wait', 'suspend'] as const) {
		test(`a real step whose intent is being committed is started before close returns (${mode})`, async () => {
			const world = new World(fresh());
			const j = new Journal(world.store());
			const k = await world.process({ store: j.store, mode });
			const committed = j.hold('after', intentOf('w'));
			const ran = k.run('w', null, { id: 'w' }).catch(() => {});
			await committed.held;
			await j.closing(k, committed);
			assert.deepEqual(world.started, [true], 'the handler starts, told to stop');
			await ran;
			// Started and cut off: it may have acted (invariant 5).
			assert.equal(await world.next(), 'blocked');
			assert.equal(world.started.length, 1);
		});

		test(`a call being made as the process closes is left to the next one (${mode})`, async () => {
			const world = new World(fresh());
			const j = new Journal(world.store());
			const k = await world.process({ store: j.store, mode });
			const making = j.hold('before', makes('w'));
			const ran = k.run('w', null, { id: 'w' }).catch(() => {});
			await making.held;
			await j.closing(k, making);
			await ran;
			assert.deepEqual(j.late.filter((w) => w.startsWith('withRun')), [], 'written after close returned');
			assert.deepEqual(world.started, []);
			assert.equal(await world.next(), 'completed');
			assert.equal(world.started.length, 1);
		});

		test(`a step cut off by close is left for review (${mode})`, async () => {
			const world = new World(fresh());
			const j = new Journal(world.store());
			const k = await world.process({ store: j.store, mode });
			let entered!: () => void;
			const running = new Promise<void>((r) => (entered = r));
			world.pay = (ctx) => new Promise((_, reject) => {
				ctx.signal.addEventListener('abort', () => reject(new Error('stopped')), { once: true });
				entered();
			});
			const ran = k.run('w', null, { id: 'w' }).catch(() => {});
			await running;
			await j.closing(k);
			await ran;
			world.pay = async () => 'paid';
			assert.equal(await world.next(), 'blocked');
			assert.equal(world.started.length, 1);
		});
	}

	// The observer runs as the transaction ends, before the step is handed over.
	for (const by of ['Kairo', 'the backend'] as const) {
		test(`close from an observer of a run (${by})`, { timeout: TIMEOUT }, async () => {
			const world = new World(fresh());
			const j = new Journal(world.store());
			let closing!: (closed: Promise<void>) => void;
			const observed = new Promise<{ closed: Promise<void> }>((r) => (closing = (closed) => r({ closed })));
			const k: Kairo = await world.process({ store: j.store, observe: (o: Observation) => {
				if (o.kind === 'run.started' && o.action === 'pay') closing(by === 'Kairo' ? k.close() : k.backend.close());
			} });
			world.pay = () => new Promise(() => {});
			const ran = k.run('w', null, { id: 'w' }).catch(() => {});
			await (await observed).closed;
			assert.equal(world.started.length, 1, 'close returned with a step recorded as started that was not');
			await ran;
			assert.equal(await world.next(), 'blocked');
			assert.equal(world.started.length, 1);
		});
	}

	// Functions that ignore their signal (ADR 0059, 0073): close leaves them
	// behind, and what they do when they answer after all changes nothing.
	for (const mode of ['wait', 'suspend'] as const) {
		for (const driven of ['by run', 'in the background'] as const) {
			for (const what of ['handler', 'workflow function', 'child workflow function'] as const) {
				test(`close does not wait for a ${what} that does not answer (${mode}, ${driven})`, { timeout: TIMEOUT }, async () => {
					const world = new World(fresh());
					const j = new Journal(world.store());
					let reached!: () => void;
					const stuck = new Promise<void>((r) => (reached = r));
					let answer!: () => void;
					const answering = new Promise<void>((r) => (answer = r));
					let still = true;
					const hang = async () => {
						if (!still) return;
						reached();
						await answering;
					};
					if (what === 'handler') world.pay = async () => (await hang(), 'paid');
					const body = async (ctx: Context) => {
						if (what !== 'handler') await hang();
						return ctx.call<string>('pay', null).catch((e) => {
							if (e instanceof StoppedError) return ctx.call<string>('pay', 'again');
							throw e;
						});
					};
					world.w = async (ctx) => {
						if (driven === 'in the background') await ctx.waitFor('go');
						return what === 'child workflow function' ? ctx.workflow('child', null) : body(ctx);
					};
					const declare = (k: Kairo) => k.workflow('child', body);
					const k = await world.process({ store: j.store, mode }, declare);
					const called: Promise<unknown>[] = [];
					if (driven === 'by run') called.push(k.run('w', null, { id: 'w' }));
					else {
						await k.submit('w', null, { id: 'w' });
						called.push(k.signal('w', 'go'));
					}
					for (const c of called) c.catch(() => {});
					await stuck;
					await j.closing(k);
					await Promise.allSettled(called);
					const started = world.started.length;
					answer();
					await j.settled();
					assert.deepEqual(j.late.filter((w) => w !== 'endDrive w'), [], 'written after close returned');
					assert.equal(world.started.length, started, 'a step started after close returned');
					still = false;
					// A handler that started may have acted; a function left at its step's edge goes on.
					assert.equal(await world.next(declare), what === 'handler' ? 'blocked' : 'completed');
					assert.equal(world.started.length, 1);
				});
			}
		}
	}

	test("close from an action's handler returns", { timeout: TIMEOUT }, async () => {
		const world = new World(fresh());
		const k = await world.process();
		let closed!: () => void;
		const returned = new Promise<void>((r) => (closed = r));
		world.pay = async () => (await k.close(), closed(), 'paid');
		const ran = k.run('w', null, { id: 'w' }).catch(() => {});
		await returned;
		await ran;
		assert.equal(await world.next(), 'blocked');
		assert.equal(world.started.length, 1);
	});

	// A retry whose backoff ends as the process closes: a tick of the
	// application's fires it.
	test('a retry dispatched as the process closes is left to the next one', async () => {
		const world = new World(fresh());
		const j = new Journal(world.store());
		const k = await world.process({ store: j.store });
		world.pay = async () => {
			throw new RetryableError('busy');
		};
		await k.run('w', null, { id: 'w' }).catch(() => {});
		await k.tick();
		world.pay = async () => 'paid';
		world.skew += 2 * 3600_000;
		const firing = j.hold('before', makes('w'));
		const ticked = k.tick().catch(() => {});
		await firing.held;
		await j.closing(k, firing);
		await ticked;
		assert.equal(await world.next(), 'completed');
		assert.equal(world.started.length, 2, 'the attempt that failed, and one more');
	});

	// The intent is recorded on its own once the step passes its limits (ADR 0085).
	describe('a step that waited for its limits', () => {
		const declare = (k: Kairo) => {
			k.defineAction('hold', { effect: 'unprotected', handler: async () => null });
			k.workflow('holder', async (ctx) => ctx.call('hold', null));
		};

		/** w's call made and waiting for the process's one slot, which free lets go. */
		const waiting = async () => {
			const world = new World(fresh());
			const j = new Journal(world.store());
			let free!: () => void;
			const busy = new Promise<void>((r) => (free = r));
			let taken!: () => void;
			const holding = new Promise<void>((r) => (taken = r));
			const k = await world.process({ store: j.store, mode: 'wait', concurrency: 1 }, (k) => {
				declare(k);
				k.defineAction('hold', { effect: 'unprotected', handler: async () => (taken(), await busy, null) });
			});
			const ran = [k.run('holder', null, { id: 'holder' })];
			await holding;
			const made = j.hold('after', makes('w'));
			ran.push(k.run('w', null, { id: 'w' }));
			for (const r of ran) r.catch(() => {});
			await made.held;
			return { world, j, k, made, free };
		};

		test('does not start if close comes while it waits', { timeout: TIMEOUT }, async () => {
			const { world, j, k, made } = await waiting();
			made.open();
			await j.closing(k);
			assert.deepEqual(world.started, []);
			assert.equal(await world.next(declare), 'completed');
			assert.equal(world.started.length, 1);
		});

		test('does not start if its intent is not recorded yet', { timeout: TIMEOUT }, async () => {
			const { world, j, k, made, free } = await waiting();
			const intent = j.hold('before', makes('w'));
			made.open();
			free();
			await intent.held;
			await j.closing(k, intent);
			assert.deepEqual(world.started, []);
			assert.equal(await world.next(declare), 'completed');
			assert.equal(world.started.length, 1);
		});

		test('is started if its intent is being committed', { timeout: TIMEOUT }, async () => {
			const { world, j, k, made, free } = await waiting();
			const intent = j.hold('after', intentOf('w'));
			made.open();
			free();
			await intent.held;
			await j.closing(k, intent);
			assert.deepEqual(world.started, [true]);
			assert.equal(await world.next(declare), 'blocked');
			assert.equal(world.started.length, 1);
		});

		test('is left behind if it does not answer', { timeout: TIMEOUT }, async () => {
			const { world, j, k, made, free } = await waiting();
			let reached!: () => void;
			const stuck = new Promise<void>((r) => (reached = r));
			world.pay = () => (reached(), new Promise(() => {}));
			made.open();
			free();
			await stuck;
			await j.closing(k);
			assert.deepEqual(j.late, []);
			assert.equal(await world.next(declare), 'blocked');
			assert.equal(world.started.length, 1);
		});
	});

	// drain is to keep a step from being cut off: one whose intent is being
	// committed is a step that runs here.
	test('drain waits for a step whose intent is being committed', async () => {
		const world = new World(fresh());
		const j = new Journal(world.store());
		const k = await world.process({ store: j.store, mode: 'wait' });
		const committed = j.hold('after', intentOf('w'));
		const ran = k.run('w', null, { id: 'w' }).catch(() => {});
		await committed.held;
		let drained = false;
		const draining = k.drain().then(() => (drained = true));
		for (let i = 0; i < 50 && !drained; i++) await new Promise((r) => setImmediate(r));
		const early = drained;
		committed.open();
		await draining;
		assert.equal(early, false, 'drain returned with a step still to start');
		await k.close();
		await ran;
		assert.equal(await world.next(), 'completed');
		assert.equal(world.started.length, 1);
	});

	// What a drive that close stopped leaves going on.
	describe('nothing is written in the background after close returns', () => {
		test('a call of a stopped process being taken up', async () => {
			const world = new World(fresh());
			world.w = (ctx) => ctx.call<string>('look', null);
			let entered!: () => void;
			const running = new Promise<void>((r) => (entered = r));
			const a = await world.process({ mode: 'wait' }, (k) => {
				k.defineAction('look', { effect: 'unprotected', handler: async (_: null, ctx) => {
					entered();
					await new Promise((r) => ctx.signal.addEventListener('abort', r, { once: true }));
				} });
			});
			const first = a.run('w', null, { id: 'w' }).catch(() => {});
			await running;
			await a.close();
			await first;
			world.skew += 3600_000;
			const j = new Journal(world.store());
			const reading = j.hold('before', (o) => o.op === 'recoverable' && o.run.startsWith('w/'));
			const b = await world.process({ store: j.store, mode: 'wait' }, (k) => {
				k.defineAction('look', { effect: 'unprotected', handler: async () => 'seen' });
			});
			const ran = b.run('w', null, { id: 'w' }).catch(() => {});
			await reading.held;
			await j.closing(b, reading);
			await ran;
			assert.deepEqual(j.late, []);
		});

		test('a child workflow that finishes', async () => {
			const world = new World(fresh());
			const j = new Journal(world.store());
			world.w = (ctx) => ctx.workflow('child', null);
			const k = await world.process({ store: j.store, mode: 'wait' }, (k) => k.workflow('child', async () => 'done'));
			const finishing = j.hold('before', (o) => o.op === 'children' && o.run.startsWith('w/'));
			const ran = k.run('w', null, { id: 'w' }).catch(() => {});
			await finishing.held;
			await j.closing(k, finishing, 'by a drive');
			await ran;
			assert.deepEqual(j.late, []);
		});

		test('the leases of an owner that is gone', async () => {
			const world = new World(fresh());
			const j = new Journal(world.store());
			const k = await world.process({ store: j.store, mode: 'wait', ownerCheckMs: 1 });
			// Another process leaves a step leased to it, its mark gone.
			const gone = await world.process({ mode: 'wait' });
			let entered!: () => void;
			const running = new Promise<void>((r) => (entered = r));
			world.pay = (ctx) => new Promise((resolve) => {
				ctx.signal.addEventListener('abort', () => resolve(''), { once: true });
				entered();
			});
			const ran = gone.run('w', null, { id: 'w' }).catch(() => {});
			await running;
			const checking = j.hold('before', (o) => o.op === 'expireLeases');
			// On SQLite, its lock goes and its file stays, as with a process that ends.
			const live = (gone.backend as any).runtime.live;
			live.held?.close();
			live.held = undefined;
			await gone.close();
			await ran;
			await checking.held;
			await j.closing(k, checking, 'by a drive');
			assert.deepEqual(j.late, []);
		});
	});
}

describe('close and the work under way, on SQLite', { skip: !hasGo }, () => {
	let n = 0;
	suite(() => {
		const path = join(dir, `${n++}.db`);
		return () => new SQLiteStore(path);
	});
});

const dsn = process.env.KAIRO_SDK_PG_DSN;
const pgDir = process.env.KAIRO_SDK_PG_MODULE;
describe('close and the work under way, on PostgreSQL', { skip: !hasGo || !dsn || !pgDir }, () => {
	let pool: any;
	let small: any; // of a liveness mark, a listener, and one transaction at a time
	const prefixes: string[] = [];
	before(() => {
		const pg = createRequire(join(pgDir!, 'x.js'))('pg');
		pool = new pg.Pool({ connectionString: dsn, max: 12 });
		small = new pg.Pool({ connectionString: dsn, max: 3 });
	});
	after(async () => {
		for (const p of prefixes) for (const t of ['run', 'counter', 'event', 'timer', 'lease', 'rate']) await pool.query(`DROP TABLE IF EXISTS ${p}${t}`);
		await Promise.all([pool.end(), small.end()]);
	});
	const fresh = () => {
		const prefix = `kc${process.pid}_${prefixes.length}_`;
		prefixes.push(prefix);
		return (over: PgPool = pool) => new PostgresStore(over, { prefix });
	};
	suite(fresh);

	/**
	 * A pool, but the answer to the COMMIT that records a real step's intent is
	 * lost, once: the transaction is committed, rolled back, or committed
	 * only after the store has asked what became of it.
	 */
	const losing = (what: 'committed' | 'rolled back' | 'committed late'): PgPool => {
		let lost = false;
		let asked!: () => void;
		const asking = new Promise<void>((r) => (asked = r));
		const watch = (q: { query: PgPool['query'] }) => async (text: string, params?: unknown[]) => {
			const out = await q.query(text, params);
			if (text.includes('txid_status')) asked();
			return out;
		};
		return {
			query: watch(small),
			connect: async () => {
				const c = await small.connect();
				const query = watch(c);
				let intent = false;
				let ending: Promise<unknown> | undefined;
				return {
					query: async (text: string, params?: unknown[]) => {
						if (params?.some((p) => typeof p === 'string' && p.includes('"kind":"intent"'))) intent = true;
						if (text === 'COMMIT' && intent && !lost) {
							lost = true;
							if (what === 'committed late') ending = asking.then(() => c.query('COMMIT'));
							else await c.query(what === 'committed' ? 'COMMIT' : 'ROLLBACK');
							throw new Error('the answer was lost');
						}
						if (ending) return { rows: [] }; // the connection is gone
						return query(text, params);
					},
					release: (err?: Error) => void (ending ?? Promise.resolve()).then(() => c.release(err)),
				} as PgClient;
			},
		};
	};

	for (const what of ['committed', 'committed late'] as const) {
		test(`an intent ${what}, the answer to its COMMIT lost, has its step started`, async () => {
			const store = fresh();
			const world = new World(store);
			const k = await world.process({ store: store(losing(what)) });
			assert.equal(await k.run('w', null, { id: 'w' }), 'paid');
			await k.close();
			assert.equal(world.started.length, 1);
		});
	}

	test('an intent recorded on its own, the answer to its COMMIT lost, has its step started', async () => {
		const store = fresh();
		const world = new World(store);
		world.w = (ctx) => Promise.all([ctx.call('wait', null), ctx.call('pay', null)]);
		const k: Kairo = await world.process({ store: store(losing('committed')), concurrency: 1 }, (k) => k.defineAction('wait', { effect: 'unprotected', handler: async () => {
			// Until pay's call is made: it waits for the one slot.
			while ((await k.children('w')).length < 2) await new Promise((r) => setImmediate(r));
			return 'waited';
		} }));
		assert.deepEqual(await k.run('w', null, { id: 'w' }), ['waited', 'paid']);
		await k.close();
		assert.equal(world.started.length, 1);
	});

	test('an intent rolled back, the answer to its COMMIT lost, is of no step started', async () => {
		const store = fresh();
		const world = new World(store);
		const k = await world.process({ store: store(losing('rolled back')) });
		await k.run('w', null, { id: 'w' }).catch(() => {});
		assert.equal(world.started.length, 0);
		await k.close();
		assert.equal(await world.next(), 'completed');
		assert.equal(world.started.length, 1);
	});
});
