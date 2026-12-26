// ADR 0107: a workflow whose call settled is driven on, whatever drives it as
// it settles, and whichever process stops or loses its drive lease; the same
// scenarios as sdk/go/kairotest/driveon.go. The orders are made by gates in
// the store and a clock the test moves. SQLite in memory and in a file, and
// PostgreSQL (KAIRO_SDK_PG_DSN, and KAIRO_SDK_PG_MODULE where "pg" is
// installed); needs go (to build kairo.wasm from this repository).

import assert from 'node:assert/strict';
import { spawnSync } from 'node:child_process';
import { mkdtempSync, rmSync } from 'node:fs';
import { createRequire } from 'node:module';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import { after, before, describe, test, type TestContext } from 'node:test';

import { EmbeddedBackend } from './backend.ts';
import { PostgresStore, SQLiteStore, type Changes, type LeaseRow, type RunRow, type Store } from './store.ts';
import { Kairo, RetryableError, Suspended, type Context } from './workflow.ts';

const repo = resolve(import.meta.dirname, '../../..');
const dir = mkdtempSync(join(tmpdir(), 'kairo-drive-on-'));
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

const alive = setInterval(() => {}, 1000);
after(() => {
	clearInterval(alive);
	rmSync(dir, { recursive: true, force: true });
});

/** One that passes. */
const SHORT = 150;
const LEASE = 60_000;
/** A scenario that hangs fails, and lets the others run. */
const BOUND = { timeout: 60_000 };

/** One database: each call gives a store on it. */
type Opener = () => Store;

interface Gate {
	held: Promise<void>;
	open(): void;
}

function gate(): Gate & { enter(): void; go: Promise<void> } {
	let enter!: () => void;
	let open!: () => void;
	const held = new Promise<void>((r) => (enter = r));
	const go = new Promise<void>((r) => (open = r));
	return { held, open, enter, go };
}

async function within<T>(what: string, p: Promise<T>): Promise<T> {
	let timer!: ReturnType<typeof setTimeout>;
	const late = new Promise<never>((_, rej) => (timer = setTimeout(() => rej(new Error(`not reached: ${what}`)), 15_000)));
	try {
		return await Promise.race([p, late]);
	} finally {
		clearTimeout(timer);
	}
}

async function until(what: () => string | Promise<string>, cond: () => boolean | Promise<boolean>): Promise<void> {
	for (const end = Date.now() + 10_000; !(await cond()); await new Promise((r) => setTimeout(r, 5)))
		if (Date.now() > end) throw new Error(`not reached: ${await what()}`);
}

class StoreFailed extends Error {
	override name = 'StoreFailed';
}

type Op = 'get' | 'commit' | 'find' | 'recover';
type Match = (op: Op, row: RunRow) => boolean;

/** A store that holds the first operation on a run a hold matches, once it is done (find: a transaction that changed nothing of it; recover: what a replay that reaches it takes up); once dead, it fails all. */
class Held {
	readonly store: Store;
	dead = false;
	/** endDrive fails this many times. */
	failEnd = 0;
	/** Holds each endDrive, before it is done. */
	ending?: ReturnType<typeof gate>;
	/** The answer of claimDrive is lost this many times. */
	loseClaim = 0;
	ends = 0;
	/** Drive leases that runs that settled left their parents. */
	parents = 0;
	private readonly gates: { match: Match; then: 'go on' | 'fail' | 'die'; g: ReturnType<typeof gate> }[] = [];
	private readonly all: Gate[] = [];

	constructor(inner: Store) {
		const own: Record<string, (...args: any[]) => Promise<unknown>> = {
			get: async (id: string) => {
				const row = await inner.get(id);
				await this.at('get', row);
				return row;
			},
			withRun: async (id: string, fn: (row: RunRow | undefined) => Changes<unknown>) => {
				let wrote: Changes<unknown> | undefined;
				let found: RunRow | undefined;
				const out = await inner.withRun(id, (row) => ((found = row), (wrote = fn(row))));
				if (wrote?.setLeases?.some((l) => l.act === 0 && l.run !== id) && !wrote.read) this.parents++;
				await (wrote?.row ? this.at('commit', wrote.row) : this.at('find', found));
				return out;
			},
			recoverable: async (run: string, now: number) => {
				const out = await inner.recoverable(run, now);
				await this.at('recover', await inner.get(run));
				return out;
			},
			claimDrive: async (l: LeaseRow, now: number) => {
				const out = await inner.claimDrive(l, now);
				if (this.loseClaim-- > 0) throw new StoreFailed();
				return out;
			},
			endDrive: async (l: LeaseRow, now: number, resume: boolean) => {
				this.ends++;
				this.ending?.enter();
				await this.ending?.go;
				if (this.failEnd-- > 0) throw new StoreFailed();
				return inner.endDrive(l, now, resume);
			},
		};
		this.store = new Proxy(inner, {
			get: (target, prop) => {
				const v = Reflect.get(target, prop, target) as unknown;
				if (typeof v !== 'function') return v;
				if (prop === 'liveness' || prop === 'close' || prop === 'listen') return v.bind(target);
				const ask = own[prop as string] ?? ((...args: unknown[]) => Reflect.apply(v, target, args));
				return async (...args: unknown[]) => {
					if (this.dead) throw new StoreFailed();
					const out = await ask(...args);
					if (this.dead) throw new StoreFailed();
					return out;
				};
			},
		});
	}

	/** Holds the first operation match says; let go, it answers, fails, or (the process dying there) all fail. */
	hold(match: Match, then: 'go on' | 'fail' | 'die' = 'go on'): Gate {
		const g = gate();
		this.gates.push({ match, then, g });
		this.all.push(g);
		return g;
	}

	letAllGo(): void {
		this.ending?.open();
		this.gates.length = 0;
		for (const g of this.all) g.open();
	}

	private async at(op: Op, row: RunRow | undefined): Promise<void> {
		const i = row ? this.gates.findIndex((g) => g.match(op, row)) : -1;
		if (i < 0) return;
		const [hit] = this.gates.splice(i, 1);
		if (hit!.then === 'die') this.dead = true;
		hit!.g.enter();
		await hit!.g.go;
		if (hit!.then === 'fail') throw new StoreFailed();
	}
}

/** Matches op on the run of a call or child workflow named name. */
function callOf(name: string, op: Op, settled: boolean): Match {
	return (o, r) => o === op && !!r.parent && (r.plan.includes(name) || r.workflow === name) && (r.status !== 'running') === settled;
}

type Define = (k: Kairo) => void;

/** One database, the processes on it, and their clock. */
class World {
	readonly open: Opener;
	/** The test's own look at the database. */
	readonly look: Store;
	private skew = 0;
	private readonly t: TestContext;
	/** How often each thing ran. */
	readonly runs: Record<string, number> = {};

	private constructor(t: TestContext, open: Opener) {
		this.t = t;
		this.open = open;
		this.look = open();
	}

	static async on(t: TestContext, open: Opener): Promise<World> {
		const w = new World(t, open);
		await w.look.init();
		t.after(() => w.look.close());
		return w;
	}

	now = (): number => Date.now() + this.skew;

	pass(ms: number): void {
		this.skew += ms;
	}

	ran(what: string): number {
		return (this.runs[what] = (this.runs[what] ?? 0) + 1);
	}

	async leases(by = Number.MAX_SAFE_INTEGER): Promise<LeaseRow[]> {
		return (await this.look.expiredLeases(by, 100)).filter((l) => l.act === 0);
	}

	/** A process named owner with what def defines, on a store of its own that the test can hold. */
	async process(owner: string, def: Define, leaseMs = LEASE, start = true): Promise<{ k: Kairo; s: Held; close: () => Promise<void> }> {
		const s = new Held(this.open());
		const k = new Kairo({
			backend: await EmbeddedBackend.open({ store: s.store, wasm, owner, leaseMs, now: this.now, manualTimers: true }),
			mode: 'suspend',
			logger: { warn: () => {}, error: () => {} },
		});
		def(k);
		if (start) await k.start();
		let closed: Promise<void> | undefined;
		const close = () => (closed ??= k.close());
		this.t.after(async () => {
			s.letAllGo();
			await within('the close', close());
		});
		return { k, s, close };
	}

	async status(id: string): Promise<string | undefined> {
		return (await this.look.get(id))?.status;
	}

	/** Workflow id completes with no tick and no run. */
	goesOn(id: string): Promise<void> {
		return until(async () => `${id} driven on: ${JSON.stringify(await this.leases())}`, async () => (await this.status(id)) === 'completed');
	}

	/** Workflow id completes by what ticks of k find, a lease period having passed. */
	async tickedOn(k: Kairo, id: string): Promise<void> {
		this.pass(2 * LEASE);
		for (let i = 0; i < 4; i++) {
			await k.tick();
			if ((await this.status(id)) === 'completed') return;
		}
		assert.fail(`no tick drives ${id} on: ${JSON.stringify(await this.leases())}`);
	}

	/** The one drive lease tells that a run settled, and is no process's. */
	async settledUndriven(): Promise<void> {
		assert.deepEqual((await this.leases()).map((l) => [l.run, l.owner, l.attempt]), [['w1', '', 0]]);
	}

	/** No drive of owner's holds a lease any more. */
	ended(owner: string): Promise<void> {
		return until(async () => `${owner} no longer drives: ${JSON.stringify(await this.leases())}`, async () => !(await this.leases()).some((l) => l.owner === owner));
	}

	/**
	 * Defines w: at once a wait for "go", and a step that runs until let go,
	 * begun once the replay has read the wait. inChild: the two are of a
	 * child workflow.
	 */
	waitAndStep(inChild = false): { def: (owner: string) => Define; stepLetGo: () => void; running: Promise<void> } {
		const step = gate();
		this.t.after(step.open);
		let first = true;
		const def = (owner: string) => (k: Kairo) => {
			k.defineAction('step', { effect: 'real', handler: async () => {
				this.ran('step');
				step.enter();
				await step.go;
				return 'stepped';
			} });
			const both = async (ctx: Context) => {
				this.ran(`w at ${owner}`);
				const mine = first;
				first = false;
				const wait = ctx.waitFor('go');
				await allOf([wait, (async () => {
					if (mine) await wait.catch(() => {});
					await ctx.call('step');
				})()]);
				return 'both';
			};
			k.workflow(inChild ? 'both' : 'w', both);
			if (inChild) k.workflow('w', (ctx) => ctx.workflow('both'));
		};
		return { def, stepLetGo: step.open, running: step.held };
	}
}

/** Waits for every branch, then throws what the first that failed threw (as the Go SDK's Parallel does). */
async function allOf(branches: Promise<unknown>[]): Promise<void> {
	for (const r of await Promise.allSettled(branches)) if (r.status === 'rejected') throw r.reason;
}

const waits = (name: string): Define => (k) => k.workflow('w', (ctx) => ctx.waitFor(name));

/** p, what it comes to being asked later. */
function started<T>(p: Promise<T>): Promise<T> {
	p.catch(() => {});
	return p;
}

const suspends = (p: Promise<unknown>) => within('the end of the drive', assert.rejects(p, Suspended));

async function onlyChild(k: Kairo, id: string): Promise<string> {
	const kids = await k.children(id);
	assert.equal(kids.length, 1);
	return kids[0]!.run_id;
}

function suite(fresh: () => Opener): void {
	const scenario = (name: string, fn: (t: TestContext, open: Opener) => Promise<void>) => test(name, BOUND, (t) => fn(t, fresh()));

	// The signal settles the wait after the replay of the application's own run
	// read it: the request to drive on comes during that drive.
	scenario('DriveOnAfterASignal', async (t, open) => {
		const w = await World.on(t, open);
		const { k, s } = await w.process('p', waits('go'));
		const read = s.hold(callOf('go', 'get', false));
		const res = started(k.run('w', null, { id: 'w1' }));
		await within("the replay's read", read.held);
		await k.signal('w1', 'go', 's');
		read.open();
		await suspends(res);
		await w.goesOn('w1');
	});

	scenario('DriveOnAfterATimer', async (t, open) => {
		const w = await World.on(t, open);
		const { k, s } = await w.process('p', (k) => k.workflow('w', async (ctx) => {
			await ctx.sleep(3600_000);
			return 'slept';
		}));
		const read = s.hold((op, r) => op === 'get' && r.parent === 'w1' && r.status === 'running');
		const res = started(k.run('w', null, { id: 'w1' }));
		await within("the replay's read", read.held);
		w.pass(2 * 3600_000);
		await k.tick();
		read.open();
		await suspends(res);
		await w.goesOn('w1');
	});

	// The drive ends as it does, the signal's transaction committed; then the
	// process stops, before anything in it drives on.
	scenario('DriveOnAfterAStop', async (t, open) => {
		const w = await World.on(t, open);
		const { k, s } = await w.process('p', waits('go'));
		const read = s.hold(callOf('go', 'get', false));
		const signalled = s.hold(callOf('go', 'commit', true));
		const res = started(k.run('w', null, { id: 'w1' }));
		await within("the replay's read", read.held);
		started(k.signal('w1', 'go', 's'));
		await within("the signal's commit", signalled.held);
		read.open();
		await suspends(res);
		s.dead = true;
		const next = await w.process('q', waits('go'));
		await w.tickedOn(next.k, 'w1');
	});

	// The child workflow, driven on its own, finishes; the process stops.
	scenario('DriveOnAfterAChildAndAStop', async (t, open) => {
		const w = await World.on(t, open);
		const def: Define = (k) => {
			k.workflow('kid', (ctx) => ctx.waitFor('go'));
			k.workflow('w', (ctx) => ctx.workflow('kid'));
		};
		const { k, s } = await w.process('p', def);
		await suspends(k.run('w', null, { id: 'w1' }));
		const kid = await onlyChild(k, 'w1');
		const died = s.hold(callOf('kid', 'commit', true), 'die');
		started(k.signal(kid, 'go', 's'));
		await within("the child's end", died.held);
		const next = await w.process('q', def);
		await w.tickedOn(next.k, 'w1');
	});

	// A step's second attempt settles it after the replay read it between the
	// two: that replay does not read the outcome.
	scenario('DriveOnAfterARetry', async (t, open) => {
		const w = await World.on(t, open);
		const { k, s } = await w.process('p', (k) => {
			k.defineAction('step', { effect: 'unprotected', maxAttempts: 3, backoff: `${LEASE / 2}ms`, handler: async () => {
				if (w.ran('step') === 1) throw new RetryableError('again');
				return 'done';
			} });
			k.workflow('w', (ctx) => ctx.call('step'));
		});
		const read = s.hold(callOf('step', 'get', false));
		const res = started(k.run('w', null, { id: 'w1' }));
		await within("the replay's read", read.held);
		w.pass((LEASE * 3) / 4); // past the backoff, within the drive's lease
		await k.tick();
		await until(() => 'the second attempt settled', async () => (await w.look.children('w1'))[0]?.status === 'completed');
		read.open();
		await suspends(res);
		await w.goesOn('w1');
		assert.equal(w.runs.step, 2);
	});

	// A signal comes to another process while this one drives the workflow, its
	// replay past the wait: that process does not take the lease, nor drive.
	scenario('DriveOnAcrossProcesses', async (t, open) => {
		const w = await World.on(t, open);
		const { def, stepLetGo, running } = w.waitAndStep();
		const p = await w.process('p', def('p'));
		const q = await w.process('q', def('q'));
		const res = started(p.k.run('w', null, { id: 'w1' }));
		await within('the step', running);
		const [before] = await w.leases();
		await q.k.signal('w1', 'go', 's');
		const now = await w.leases();
		assert.equal(now.length, 1);
		assert.notEqual(now[0]!.attempt, before!.attempt);
		assert.deepEqual({ ...now[0]!, attempt: 0 }, { ...before!, attempt: 0, owner: 'p' });
		assert.equal(w.runs['w at q'], undefined, 'q drove the workflow p drives');
		stepLetGo();
		await suspends(res);
		await w.ended('p');
		await w.tickedOn(q.k, 'w1');
		assert.equal(w.runs.step, 1);
	});

	// The same, the wait and the step being a child workflow's, replayed within
	// the drive of its parent. The process the signal came to drives the child
	// alone, and reads the step unfinished: each replay misses one of the two.
	scenario('DriveOnAcrossProcessesInAChild', async (t, open) => {
		const w = await World.on(t, open);
		const { def, stepLetGo, running } = w.waitAndStep(true);
		const p = await w.process('p', def('p'));
		const q = await w.process('q', def('q'));
		const res = started(p.k.run('w', null, { id: 'w1' }));
		await within('the step', running);
		await q.k.signal(await onlyChild(p.k, 'w1'), 'go', 's');
		stepLetGo();
		await suspends(res);
		await w.ended('p');
		await w.tickedOn(q.k, 'w1');
		assert.equal(w.runs.step, 1);
	});

	// The process that runs the step lost its drive lease, and knows nothing of
	// it: the one that took it over read the step unfinished, and suspended.
	scenario('DriveOnAfterALostLease', async (t, open) => {
		const w = await World.on(t, open);
		const { def, stepLetGo, running } = w.waitAndStep();
		const p = await w.process('p', def('p'));
		const q = await w.process('q', def('q'));
		started(p.k.run('w', null, { id: 'w1' }));
		await within('the step', running);
		await q.k.signal('w1', 'go', 's');
		// Only the drive lease is over: the step's was written later, and is
		// renewed apart.
		const [l] = await w.leases();
		assert.equal(l?.owner, 'p');
		await w.look.handOver({ ...l, until: w.now() - 1 });
		await q.k.tick();
		assert.ok(w.runs['w at q'], 'q did not take the drive over');
		assert.deepEqual(await w.leases(), []);
		// p dies as its step has settled: nothing in it drives on.
		const died = p.s.hold(callOf('step', 'commit', true), 'die');
		stepLetGo();
		await within("the step's outcome", died.held);
		await w.tickedOn(q.k, 'w1');
		assert.equal(w.runs.step, 1);
	});

	// A child workflow started from outside is not driven for a lease that only
	// expired (ADR 0065), but for a run that settled during its drive it is.
	scenario('DriveOnExternalChild', async (t, open) => {
		const w = await World.on(t, open);
		const { def, stepLetGo, running } = w.waitAndStep();
		const defs = (owner: string): Define => (k) => {
			def(owner)(k);
			k.workflow('root', (ctx) => ctx.waitFor('end'));
		};
		const p = await w.process('p', defs('p'));
		const q = await w.process('q', defs('q'));
		await suspends(p.k.run('root', null, { id: 'root1' }));
		const res = started(p.k.run('w', null, { id: 'w1', parent: 'root1' }));
		await within('the step', running);
		await q.k.signal('w1', 'go', 's');
		stepLetGo();
		await suspends(res);
		await w.ended('p');
		await w.tickedOn(q.k, 'w1');
	});

	// The process the signal came to cannot drive the workflow: the lease it
	// leaves is no process's, and one that can takes it at once.
	scenario('DriveOnWithoutTheWorkflow', async (t, open) => {
		const w = await World.on(t, open);
		const p = await w.process('p', waits('go'));
		await suspends(p.k.run('w', null, { id: 'w1' }));
		const other = await w.process('other', (k) => k.workflow('x', async () => ''));
		await other.k.signal('w1', 'go', 's');
		await w.settledUndriven();
		assert.equal(await p.k.run('w', null, { id: 'w1' }), 's');
	});

	// A drive lease the store did not end is ended later: the process, alive,
	// would renew it, and no other would drive the workflow on.
	scenario('DriveOnAfterAFailedEnd', async (t, open) => {
		const w = await World.on(t, open);
		const { k, s } = await w.process('p', waits('go'), SHORT);
		s.failEnd = 1;
		await suspends(k.run('w', null, { id: 'w1' }));
		await until(async () => `no lease: ${JSON.stringify(await w.leases())}`, async () => (await w.leases()).length === 0);
		assert.equal(s.ends, 2);
	});

	// The drive lease of a child workflow whose process stopped is ended by the
	// replay of its parent that reaches it: it does not call for ticks for ever.
	scenario('ExpiredChildDriveIsEnded', async (t, open) => {
		const w = await World.on(t, open);
		const def: Define = (k) => {
			k.workflow('kid', async (ctx) => {
				w.ran('kid');
				await ctx.waitFor('one');
				return ctx.waitFor('two');
			});
			k.workflow('w', (ctx) => ctx.workflow('kid'));
		};
		const p = await w.process('p', def);
		await suspends(p.k.run('w', null, { id: 'w1' }));
		const kid = await onlyChild(p.k, 'w1');
		const died = p.s.hold(callOf('one', 'commit', true), 'die');
		started(p.k.signal(kid, 'one', 's'));
		await within("the signal's commit", died.held);
		const next = await w.process('q', def);
		w.pass(2 * LEASE);
		for (let i = 0; i < 3; i++) await next.k.tick();
		assert.deepEqual(await w.leases(), []);
		const n = w.runs.kid!;
		assert.ok(n >= 2, 'the child was not replayed');
		await next.k.tick();
		assert.equal(w.runs.kid, n);
		await next.k.signal(kid, 'two', 's');
		await w.goesOn('w1');
	});

	// A drive reads the outcomes of the steps it runs, its child workflows' too:
	// they write no drive lease, and ask for no other drive.
	scenario('StepsOfADriveWriteNoDriveLease', async (t, open) => {
		const w = await World.on(t, open);
		const { k, s } = await w.process('p', (k) => {
			k.defineAction('step', { effect: 'real', handler: async () => 'done' });
			const steps = async (ctx: Context) => {
				await ctx.call('step', 1);
				await ctx.parallel([() => ctx.call('step', 2), () => ctx.call('step', 3)]);
			};
			k.workflow('kid', steps);
			k.workflow('w', async (ctx) => {
				w.ran('w');
				await steps(ctx);
				await ctx.workflow('kid');
				return ctx.waitFor('go');
			});
		});
		await suspends(k.run('w', null, { id: 'w1' }));
		assert.deepEqual([s.parents, await w.leases(), w.runs.w], [0, [], 1]);
		// The signal comes after the drive: one lease, one more drive.
		await k.signal('w1', 'go', 's');
		await w.goesOn('w1');
		assert.deepEqual([s.parents, w.runs.w], [1, 2]);
	});

	// The store's part, each rule by itself.
	scenario('SettledRunLeavesTheParentsLease', async (_t, open) => {
		const s = open();
		await s.init();
		const put = async (id: string, parent: string | null, ch: Partial<Changes<undefined>> = {}): Promise<boolean> => {
			const row: RunRow = { id, plan: 'p', hash: 'h', state: new Uint8Array([1]), input: null, status: 'running', output: null, error: null, seq: 0,
				createdAt: 0, updatedAt: 0, parent, workflow: 'w', meta: null, generation: 'g' };
			const changes: Changes<undefined> = { events: [], ...ch, row, generation: 'g', result: undefined };
			await s.withRun(id, () => changes);
			return !!changes.read;
		};
		await put('top', null);
		await put('mid', 'top');
		await put('call', 'mid');
		const lease = (run: string, owner: string, attempt: number, until: number): LeaseRow => ({ run, act: 0, attempt, owner, until, generation: 'g' });
		const settle = (owner: string, attempt: number, readBy?: LeaseRow, clearTimers = false, until = 500) =>
			put('call', 'mid', { setLeases: [lease('mid', owner, attempt, until)], clearTimers, ...(readBy ? { readBy } : {}) });
		const held = async (...want: LeaseRow[]) => {
			const byRun = (a: LeaseRow, b: LeaseRow) => (a.run < b.run ? -1 : 1);
			assert.deepEqual((await s.expiredLeases(Number.MAX_SAFE_INTEGER, 100)).sort(byRun), want.sort(byRun));
		};
		const claim = async (l: LeaseRow, now: number, want: boolean) => assert.equal(await s.claimDrive(l, now), want, `claim ${JSON.stringify(l)} at ${now}`);
		const end = (l: LeaseRow, resume: boolean) => s.endDrive(l, 101, resume);
		// None there: written, no process's.
		await settle('p', 1);
		await held(lease('mid', '', 0, 500));
		// Never put off, by those that settle after.
		await settle('p', 1, undefined, false, 900);
		await held(lease('mid', '', 0, 500));
		await settle('p', 1, undefined, false, 400);
		await held(lease('mid', '', 0, 400));
		// So any claims it at once.
		await claim(lease('mid', 'p', 2, 600), 100, true);
		// Held, by whichever process, it stays so, and one above; the token tells.
		await claim(lease('top', 'q', 2, 300), 100, true);
		await settle('r', 3);
		await held(lease('mid', 'p', 3, 600), lease('top', 'q', 3, 300));
		// Expired, too.
		await claim(lease('top', 'q', 4, 50), 100, true);
		await settle('p', 5);
		await held(lease('mid', 'p', 5, 600), lease('top', 'q', 5, 50));
		// Of another generation, it is left alone.
		await put('call', 'mid', { setLeases: [{ ...lease('mid', 'r', 5, 900), generation: 'other' }] });
		await held(lease('mid', 'p', 5, 600), lease('top', 'q', 5, 50));
		// Read by the replay under a lease its owner holds: nothing written,
		// whether the run's own leases are cleared with it or not.
		for (const clear of [false, true]) {
			assert.equal(await settle('p', 6, lease('mid', 'p', 0, 0), clear), true, 'not read under a lease held');
			await held(lease('mid', 'p', 5, 600), lease('top', 'q', 5, 50));
		}
		// Another's above is noted, if the replay's may not be the only one.
		for (const [i, clear] of [false, true].entries()) {
			assert.equal(await settle('p', 20 + i, { ...lease('mid', 'p', 0, 0), nested: true } as LeaseRow, clear), true, 'not read under a lease held');
			await held(lease('mid', 'p', 5, 600), lease('top', 'q', 20 + i, 50));
			assert.equal(await settle('p', 22 + i, { ...lease('top', 'q', 0, 0), nested: true } as LeaseRow, clear), true, 'not read under a lease above');
			await held(lease('mid', 'p', 22 + i, 600), lease('top', 'q', 20 + i, 50));
			await claim(lease('mid', 'p', 5, 600), 100, true);
		}
		await claim(lease('top', 'q', 5, 50), 100, true);
		assert.equal(await settle('p', 6, { ...lease('mid', 'p', 0, 0), generation: 'other' }), false, "read under another run's lease");
		for (const clear of [false, true]) assert.equal(await settle('p', 6, lease('top', 'p', 0, 0), clear), false, 'read under a lease lost');
		await held(lease('mid', 'p', 6, 600), lease('top', 'q', 6, 50));
		// Ended: kept, expired and owned by none, if a run settled meanwhile.
		await end(lease('mid', 'p', 5, 0), false);
		await held(lease('mid', '', 0, 100), lease('top', 'q', 6, 50));
		await end(lease('top', 'p', 6, 0), false); // not its owner
		await held(lease('mid', '', 0, 100), lease('top', 'q', 6, 50));
		await end(lease('top', 'q', 6, 0), false);
		await held(lease('mid', '', 0, 100));
		// Held, it is claimed by its owner only; expired, by any.
		await claim(lease('mid', 'r', 8, 200), 100, true);
		await claim(lease('mid', 'p', 8, 600), 100, false);
		await claim(lease('mid', 'r', 8, 200), 100, true);
		await claim(lease('mid', 'p', 9, 600), 201, true);
		// Left to be driven later (a transient error), it is until then; a run
		// that settles ends that wait.
		await s.handOver(lease('mid', '', 9, 700));
		await claim(lease('mid', 'q', 10, 600), 101, false);
		await settle('p', 10);
		await held(lease('mid', '', 0, 500));
		await claim(lease('mid', 'q', 11, 600), 101, true);
		await end(lease('mid', 'q', 11, 0), true);
		await held(lease('mid', '', 11, 100));
		await claim(lease('mid', 'q', 12, 600), 101, true);
		await end(lease('mid', 'q', 12, 0), false);
		await held();
		// Renewed: of the drive leases, those of the workflows named.
		await claim(lease('mid', 'q', 13, 600), 101, true);
		await claim(lease('top', 'q', 14, 600), 101, true);
		await s.renewLeases('q', 800, ['mid', 'call']);
		await s.renewLeases('r', 900, ['mid', 'top']);
		await held(lease('mid', 'q', 13, 800), lease('top', 'q', 14, 600));
		await s.close();
	});

	// A process busy with another workflow's step drives one up to its wait: the
	// lease ends then, not with that step, and keeps no other from driving.
	scenario('DriveEndsInABusyProcess', async (t, open) => {
		const w = await World.on(t, open);
		const long = gate();
		t.after(long.open);
		const p = await w.process('p', (k) => {
			waits('go')(k);
			k.defineAction('long', { effect: 'unprotected', handler: async () => {
				long.enter();
				await long.go;
			} });
			k.workflow('busy', (ctx) => ctx.call('long'));
		});
		const q = await w.process('q', waits('go'));
		const busy = started(p.k.run('busy', null, { id: 'b1' }));
		await within('the long step', long.held);
		await suspends(p.k.run('w', null, { id: 'w1' }));
		assert.deepEqual((await w.leases()).map((l) => l.run), ['b1']);
		await q.k.signal('w1', 'go', 's');
		await w.goesOn('w1');
		assert.equal(await w.status('b1'), 'running');
		long.open();
		await busy;
	});

	// Two processes replay one child workflow, each under a lease of its own: q
	// drives the child, which got a signal, and p its parent, run again. Each
	// runs one of its two steps, and reads the other's while it runs. No replay
	// reads both, and no process stops. Both steps settle at once, or one once
	// the drive that read the other's is over.
	for (const first of ['', 'x', 'y']) scenario(`DriveOnAfterHalvesOfAChild${first && `, ${first} first`}`, async (t, open) => {
		const w = await World.on(t, open);
		const g = { x: gate(), y: gate() };
		const goes = { x: gate(), y: gate() };
		for (const one of [...Object.values(g), ...Object.values(goes)]) t.after(one.open);
		const def = (owner: 'p' | 'q'): Define => (k) => {
			for (const a of ['x', 'y'] as const) k.defineAction(a, { effect: 'real', handler: async () => {
				w.ran(a);
				g[a].open();
				await goes[a].go;
			} });
			// The step of the other process is reached once it runs there.
			const step = async (ctx: Context, a: 'x' | 'y', by: string) => {
				if (owner !== by) await g[a].go;
				await ctx.call(a);
			};
			k.workflow('kid', async (ctx) => {
				await ctx.waitFor('begin');
				await allOf([step(ctx, 'x', 'q'), step(ctx, 'y', 'p')]);
			});
			k.workflow('w', (ctx) => ctx.workflow('kid'));
		};
		const p = await w.process('p', def('p'));
		const q = await w.process('q', def('q'));
		await suspends(p.k.run('w', null, { id: 'w1' }));
		const left = [[p, 'x'], [q, 'y']].map(([by, a]) => {
			// Reaching a call made already, a replay gets it once before it reads it.
			(by as typeof p).s.hold(callOf(`call/${a}`, 'get', false)).open();
			return (by as typeof p).s.hold(callOf(`call/${a}`, 'get', false));
		});
		const sent = started(q.k.signal(await onlyChild(p.k, 'w1'), 'begin', 's'));
		await within('the step q runs', g.x.go);
		const res = started(p.k.run('w', null, { id: 'w1' }));
		for (const read of left) await within("the read of the other's step", read.held);
		for (const read of left) read.open();
		if (first !== 'y') goes.x.open();
		if (first === 'x') await w.ended('q');
		goes.y.open();
		await suspends(res);
		goes.x.open();
		await sent;
		await w.ended('q');
		await w.tickedOn(p.k, 'w1');
		assert.deepEqual([w.runs.x, w.runs.y], [1, 1]);
	});

	// The lease of a workflow is renewed as long as it is driven, also in a
	// process that runs it before its start.
	for (const when of ['', 'BeforeStart']) {
		scenario(`DriveLeaseIsRenewed${when}`, async (t, open) => {
			const w = await World.on(t, open);
			const own = gate();
			t.after(own.open);
			const { k } = await w.process('p', (k) => k.workflow('w', async () => {
				own.enter();
				await own.go;
			}), SHORT, !when);
			const res = started(k.run('w', null, { id: 'w1' }));
			await within('the workflow', own.held);
			const [first] = await w.leases();
			await until(() => 'a renewal', async () => (await w.leases())[0]!.until > first!.until);
			own.open();
			await res;
		});
	}

	// The answer of the signal's commit is lost. The process, which lives, has
	// no lease in its name that it does not drive under.
	scenario('DriveOnAfterALostCommit', async (t, open) => {
		const w = await World.on(t, open);
		const p = await w.process('p', waits('go'));
		const q = await w.process('q', waits('go'));
		await suspends(p.k.run('w', null, { id: 'w1' }));
		p.s.hold(callOf('wait', 'commit', true), 'fail').open();
		await assert.rejects(p.k.signal('w1', 'go', 's'));
		await w.settledUndriven();
		await w.tickedOn(q.k, 'w1');
	});

	// A process has a drive lease it does not drive under: the answer of its
	// claim was lost, or of the start, or an earlier process of its name
	// stopped. It lives, busy with other work, and renews its leases, but not
	// that one.
	for (const [name, leave] of [
		['DriveOnAfterALostClaim', async (_w, p) => {
			p.s.loseClaim = 1;
			await assert.rejects(p.k.run('w', null, { id: 'w1' }));
		}],
		['DriveOnAfterALostStart', async (_w, p) => {
			// And of the read that looks for it then.
			for (const at of ['commit', 'get']) p.s.hold((op, r) => op === at && r.id === 'w1', 'fail').open();
			await assert.rejects(p.k.run('w', null, { id: 'w1' }));
		}],
		['DriveOnAfterALeaseNotDriven', async (w) => {
			const generation = (await w.look.get('w1'))!.generation;
			assert.ok(await w.look.claimDrive({ run: 'w1', act: 0, attempt: 1, owner: 'p', until: w.now() + SHORT, generation }, w.now()));
		}],
	] as [string, (w: World, p: Awaited<ReturnType<World['process']>>) => Promise<void>][]) {
		scenario(name, async (t, open) => {
			const w = await World.on(t, open);
			const long = gate();
			t.after(long.open);
			const p = await w.process('p', (k) => {
				waits('go')(k);
				k.defineAction('long', { effect: 'unprotected', handler: async () => {
					long.enter();
					await long.go;
				} });
				k.workflow('busy', (ctx) => ctx.call('long'));
			}, SHORT);
			const q = await w.process('q', waits('go'), SHORT);
			if (name !== 'DriveOnAfterALostStart') await suspends(p.k.run('w', null, { id: 'w1' }));
			const busy = started(p.k.run('busy', null));
			await within('other work', long.held);
			await leave(w, p);
			assert.deepEqual((await w.leases()).filter((l) => l.run === 'w1').map((l) => l.owner), ['p']);
			await q.k.signal('w1', 'go', 's');
			await until(async () => `w1 driven on: ${JSON.stringify(await w.leases())}`, async () => {
				await q.k.tick();
				return (await w.status('w1')) === 'completed';
			});
			long.open();
			await busy;
		});
	}

	// Beside a wait: a, then x, then ask. The function gives what its first
	// branch threw (allOf), the wait, though a call of the other was stopped or
	// failed: its drive does not end as one that waits.
	const approval = (w: World, x: Gate & { enter(): void; go: Promise<void> }): Define => (k) => {
		for (const a of ['a', 'ask']) k.defineAction(a, { effect: 'real', handler: async () => w.ran(a) });
		k.defineAction('x', { effect: 'real', handler: async () => {
			w.ran('x');
			x.enter();
			await x.go;
		} });
		k.workflow('w', async (ctx) => {
			await allOf([ctx.waitFor('go'), (async () => {
				for (const a of ['a', 'x', 'ask']) await ctx.call(a);
			})()]);
		});
	};
	const asked = (w: World) => assert.deepEqual([w.runs.a, w.runs.x, w.runs.ask], [1, 1, 1]);
	/** ask runs by what ticks of k find. */
	const asksOn = async (w: World, k: Kairo) => {
		w.pass(2 * LEASE);
		for (let i = 0; i < 4 && !w.runs.ask; i++) await k.tick();
		asked(w);
	};

	scenario('DriveOnAfterADrain', async (t, open) => {
		const w = await World.on(t, open);
		const x = gate();
		t.after(x.open);
		const p = await w.process('p', approval(w, x));
		const res = started(p.k.run('w', null, { id: 'w1' }));
		await within('x', x.held);
		const drained = p.k.drain();
		x.open();
		await within('the drain', drained);
		await assert.rejects(res);
		await p.close();
		await asksOn(w, (await w.process('q', approval(w, x))).k);
	});

	// A signal comes to a process that drains: the drive that begins is refused
	// its next call.
	scenario('DriveOnAfterASignalToADrainingProcess', async (t, open) => {
		const w = await World.on(t, open);
		const def: Define = (k) => {
			k.defineAction('step', { effect: 'real', handler: async () => w.ran('step') });
			k.workflow('w', async (ctx) => {
				w.ran('w');
				await allOf([ctx.waitFor('end'), ctx.waitFor('go').then(() => ctx.call('step'))]);
			});
		};
		const p = await w.process('p', def);
		const q = await w.process('q', def);
		await suspends(p.k.run('w', null, { id: 'w1' }));
		await p.k.drain();
		await p.k.signal('w1', 'go');
		await until(() => 'a drive there', () => w.runs.w === 2);
		await p.close();
		w.pass(2 * LEASE);
		await q.k.tick();
		assert.deepEqual(w.runs, { w: 3, step: 1 });
	});

	// The caller stops waiting: the drive goes on.
	scenario('DriveOnAfterACallerLeft', async (t, open) => {
		const w = await World.on(t, open);
		const x = gate();
		t.after(x.open);
		const { k } = await w.process('p', approval(w, x));
		const caller = new AbortController();
		const res = started(k.run('w', null, { id: 'w1', signal: caller.signal }));
		await within('x', x.held);
		caller.abort();
		x.open();
		await assert.rejects(res);
		asked(w);
	});

	scenario('DriveOnAfterAFailedRead', async (t, open) => {
		const w = await World.on(t, open);
		const x = gate();
		x.open();
		const { k, s } = await w.process('p', approval(w, x));
		s.hold(callOf('call/x', 'get', true), 'fail').open();
		await suspends(k.run('w', null, { id: 'w1' }));
		assert.equal(w.runs.ask, undefined);
		// As after any transient error: later (ADR 0063).
		await k.tick();
		assert.equal(w.runs.ask, undefined);
		await asksOn(w, k);
	});

	// Two drives of one run at once here. Each read one of two steps between its
	// attempts, and the other's outcome. The one whose token the lease has ends
	// first.
	scenario('DriveOnAfterTwoDrivesInOne', async (t, open) => {
		const w = await World.on(t, open);
		const steps: Record<string, ReturnType<typeof gate>> = { x: gate(), y: gate() };
		const [firstGoesOn, secondGoesOn, firstEnds] = [gate(), gate(), gate()];
		for (const g of [steps.x!, steps.y!, firstGoesOn, secondGoesOn, firstEnds]) t.after(g.open);
		const { k, s } = await w.process('p', (k) => {
			for (const a of ['x', 'y']) k.defineAction(a, { effect: 'unprotected', maxAttempts: 3, backoff: `${LEASE / 4}ms`, handler: async () => {
				if (w.ran(a) === 1) throw new RetryableError('again');
				steps[a]!.enter();
				await steps[a]!.go;
			} });
			k.workflow('w', async (ctx) => {
				const n = w.ran('w');
				await allOf([(async () => {
					if (n === 2) await secondGoesOn.go;
					await ctx.call('x');
				})(), (async () => {
					if (n === 1) await firstGoesOn.go;
					await ctx.call('y');
				})()]).finally(() => (n === 1 ? firstEnds.go : undefined));
			});
		});
		const drives: Promise<unknown>[] = [];
		for (const a of ['x', 'y']) {
			const read = s.hold(callOf(`call/${a}`, 'get', false));
			drives.push(started(k.run('w', null, { id: 'w1' })));
			await within(`the read of ${a}`, read.held);
			read.open();
		}
		w.pass(LEASE / 2); // past the backoffs, within the drives' lease
		// Each reaches the other's step, whose next attempt is due.
		firstGoesOn.open();
		secondGoesOn.open();
		for (const a of ['x', 'y']) {
			await within(a, steps[a]!.held);
			steps[a]!.open();
		}
		await suspends(drives[1]!);
		assert.equal(s.parents, 0); // each read by a drive here
		firstEnds.open();
		await suspends(drives[0]!);
		await w.tickedOn(k, 'w1');
		assert.deepEqual([w.runs.x, w.runs.y], [2, 2]);
	});

	// A child workflow started from outside. Its drive lease never wakes its
	// parent: expired, it is ended; left for a run that settled, taken up.
	scenario('DriveOnExternalChildAfterAStop', async (t, open) => {
		const w = await World.on(t, open);
		const def: Define = (k) => {
			k.workflow('w', (ctx) => {
				w.ran('w');
				return ctx.waitFor('go');
			});
			k.workflow('root', (ctx) => {
				w.ran('root');
				return ctx.waitFor('end');
			});
		};
		const p = await w.process('p', def);
		const q = await w.process('q', def);
		await suspends(p.k.run('root', null, { id: 'root1' }));
		await suspends(p.k.run('w', null, { id: 'w1', parent: 'root1' }));
		const generation = (await w.look.get('w1'))!.generation;
		assert.ok(await w.look.claimDrive({ run: 'w1', act: 0, attempt: 1, owner: 'gone', until: w.now(), generation }, w.now()));
		w.pass(LEASE);
		const replays = w.runs.w;
		assert.equal(await q.k.tick(), null);
		assert.deepEqual(await w.leases(), []);
		assert.equal(w.runs.w, replays); // ended, not driven
		p.s.hold(callOf('wait', 'commit', true), 'die').open();
		await assert.rejects(p.k.signal('w1', 'go', 's'));
		await w.settledUndriven();
		await w.tickedOn(q.k, 'w1');
		assert.equal(w.runs.root, 1);
	});

	// A transient error as it is driven on, or the answer of its claim lost: no
	// replay reaches it, so the process drives it again itself.
	for (const what of ['AnError', 'ALostClaim'] as const) {
		scenario(`DriveOnExternalChildAfter${what}`, async (t, open) => {
			const w = await World.on(t, open);
			const { k, s } = await w.process('p', (k) => {
				waits('go')(k);
				k.workflow('root', (ctx) => ctx.waitFor('end'));
			}, SHORT);
			await suspends(k.run('root', null, { id: 'root1' }));
			await suspends(k.run('w', null, { id: 'w1', parent: 'root1' }));
			if (what === 'ALostClaim') s.loseClaim = 1;
			else s.hold(callOf('wait', 'get', true), 'fail').open();
			await k.signal('w1', 'go', 's');
			await w.goesOn('w1');
		});
	}

	// Another workflow is left to a tick after a transient error: its process
	// does not replay it by itself.
	scenario('ChildAfterATransientErrorWaitsForATick', async (t, open) => {
		const w = await World.on(t, open);
		const { k, s } = await w.process('p', (k) => {
			k.workflow('kid', (ctx) => {
				w.ran('kid');
				return ctx.waitFor('go');
			});
			k.workflow('w', (ctx) => ctx.workflow('kid'));
		}, SHORT);
		await suspends(k.run('w', null, { id: 'w1' }));
		const kid = await onlyChild(k, 'w1');
		s.hold(callOf('wait', 'get', true), 'fail').open();
		await k.signal(kid, 'go', 's');
		await until(() => 'the drive that failed', async () => (await w.leases()).some((l) => l.run === kid && l.owner === '' && l.attempt !== 0));
		const ran = w.runs.kid;
		await until(() => 'its lease over', async () => (await w.leases(Date.now() - 2 * SHORT)).length === 1);
		assert.equal(w.runs.kid, ran);
		await k.tick();
		await w.goesOn('w1');
	});

	// Nor is one started from outside, if it stopped for good: at a call made
	// for another request.
	scenario('StuckExternalChildIsNotDrivenAgain', async (t, open) => {
		const w = await World.on(t, open);
		const def = (input: number): Define => (k) => {
			k.defineAction('step', { effect: 'real', handler: async () => null });
			k.workflow('root', (ctx) => ctx.waitFor('end'));
			k.workflow('w', async (ctx) => {
				w.ran('w');
				await ctx.call('step', input);
				await ctx.waitFor('go');
			});
		};
		const p = await w.process('p', def(1), SHORT);
		await suspends(p.k.run('root', null, { id: 'root1' }));
		await suspends(p.k.run('w', null, { id: 'w1', parent: 'root1' }));
		const { k } = await w.process('q', def(2), SHORT);
		await k.signal('w1', 'go', 's');
		await until(() => 'the drive that stopped', async () => (await w.leases()).some((l) => l.run === 'w1' && l.owner === '' && l.attempt !== 0));
		const ran = w.runs.w;
		await until(() => 'its lease over', async () => (await w.leases(Date.now() - 2 * SHORT)).length === 1);
		assert.equal(w.runs.w, ran);
	});

	// The function does not wait for a step it started, and throws what its wait
	// threw: what was left out for the read of that step is made up for.
	scenario('a drive that did not read a step that settled is followed by another', async (t, open) => {
		const w = await World.on(t, open);
		const { k, s } = await w.process('p', (k) => {
			k.defineAction('step', { effect: 'real', handler: async () => w.ran('step') });
			k.workflow('w', async (ctx) => {
				const n = w.ran('w');
				const e = await ctx.waitFor('go').catch((e) => e);
				const step = ctx.call('step').then(() => w.ran('went on'));
				if (n > 1) await step;
				step.catch(() => {});
				await settled.held;
				throw e;
			});
		});
		const settled = s.hold(callOf('step', 'commit', true));
		await suspends(k.run('w', null, { id: 'w1' }));
		assert.equal(s.parents, 0);
		settled.open();
		await until(async () => `another drive: ${JSON.stringify(await w.leases())}`, async () => w.runs.w === 2 && (await w.leases()).length === 0);
		assert.equal(w.runs.step, 1);
	});

	// The step settles as its drive ends, which does not read it any more.
	scenario('a step that settles as the drive ends is read by another', async (t, open) => {
		const w = await World.on(t, open);
		const step = gate();
		t.after(step.open);
		const { k, s } = await w.process('p', (k) => {
			k.defineAction('step', { effect: 'real', handler: async () => {
				w.ran('step');
				step.enter();
				await step.go;
			} });
			k.workflow('w', async (ctx) => {
				const n = w.ran('w');
				const e = await ctx.waitFor('go').catch((e) => e);
				const call = ctx.call('step');
				if (n > 1) await call;
				call.catch(() => {});
				await step.held;
				throw e;
			});
		});
		s.ending = gate();
		const res = started(k.run('w', null, { id: 'w1' }));
		await within('the end of the drive', s.ending.held);
		step.open();
		await until(() => 'the step settled', async () => (await w.look.children('w1')).some((r) => r.plan.includes('step') && r.status === 'completed'));
		s.ending.open();
		await suspends(res);
		await until(async () => `another drive: ${JSON.stringify(await w.leases())}`, async () => w.runs.w === 2 && (await w.leases()).length === 0);
		assert.equal(w.runs.step, 1);
	});

	// A call that suspends waits for the others of its replay (not in the ADR).

	const three = (w: World, ctx: Context) => ['a', 'b', 'c'].reduce<Promise<unknown>>((p, a) => p.then(() => ctx.call(a)), Promise.resolve()).then(() => w.ran('went on'));
	const defineThree = (w: World, k: Kairo) => {
		for (const a of ['a', 'b', 'c']) k.defineAction(a, { effect: 'real', handler: async () => w.ran(a) });
	};

	// Promise.all rejects as its first branch does. No signal comes: the steps
	// beside the waits (two, which do not wait for each other) go on to their end.
	for (const inChild of [false, true]) {
		scenario(`the steps beside a wait go on${inChild ? ', in a child workflow' : ''}`, async (t, open) => {
			const w = await World.on(t, open);
			const { k, s } = await w.process('p', (k) => {
				defineThree(w, k);
				k.workflow('both', async (ctx) => {
					w.ran('both');
					await Promise.all([ctx.waitFor('go'), ctx.waitFor('on'), three(w, ctx)]);
				});
				k.workflow('w', (ctx) => Promise.all([ctx.waitFor('go'), ctx.workflow('both')]));
			});
			await suspends(k.run(inChild ? 'w' : 'both', null, { id: 'w1' }));
			assert.deepEqual(w.runs, { both: 1, a: 1, b: 1, c: 1, 'went on': 1 });
			assert.deepEqual([s.parents, await w.leases()], [0, []]);
			const both = inChild ? (await k.children('w1')).find((r) => r.workflow)!.run_id : 'w1';
			for (const name of ['go', 'on']) await k.signal(both, name);
			if (inChild) await k.signal('w1', 'go');
			await w.goesOn('w1');
			assert.deepEqual([w.runs.a, w.runs.b, w.runs.c], [1, 1, 1]);
		});
	}

	// A branch that awaits something of its own between two calls is not seen.
	// The drive ends without it, and no tick replays the workflow for it.
	scenario('a branch that awaits something of its own is not waited for', async (t, open) => {
		const w = await World.on(t, open);
		const own = gate();
		t.after(own.open);
		const { k } = await w.process('p', (k) => {
			defineThree(w, k);
			k.workflow('w', async (ctx) => {
				w.ran('w');
				await Promise.all([ctx.waitFor('go'), ctx.call('a').then(() => own.go).then(() => ctx.call('b'))]);
			});
		});
		await suspends(k.run('w', null, { id: 'w1' }));
		w.pass(2 * LEASE);
		for (let i = 0; i < 3; i++) assert.equal(await k.tick(), null);
		assert.deepEqual([w.runs, await w.leases()], [{ w: 1, a: 1 }, []]);
		own.open();
		await k.signal('w1', 'go');
		await w.goesOn('w1');
		assert.deepEqual([w.runs.a, w.runs.b], [1, 1]);
	});

	// An error beside a wait fails the workflow at once, another step running.
	scenario('an error of the workflow does not wait', async (t, open) => {
		const w = await World.on(t, open);
		const step = gate();
		t.after(step.open);
		const { k } = await w.process('p', (k) => {
			k.defineAction('step', { effect: 'unprotected', handler: async (_i, ctx) => {
				step.enter();
				await Promise.race([step.go, new Promise((r) => ctx.signal.addEventListener('abort', r))]);
			} });
			k.workflow('w', (ctx) => Promise.all([ctx.waitFor('go'), ctx.call('step'), step.held.then(() => { throw new Error('no'); })]));
		});
		await within('the failure', assert.rejects(k.run('w', null, { id: 'w1' }), /no/));
		assert.equal(await w.status('w1'), 'completed'); // with the failure
	});

	// Neither waits for what is beside a wait, a child workflow that awaits
	// something of its own: the drive ends at once.
	for (const how of ['close', 'cancel'] as const) {
		scenario(`${how} does not wait for the steps beside a wait`, async (t, open) => {
			const w = await World.on(t, open);
			const own = gate();
			t.after(own.open);
			const { k, close } = await w.process('p', (k) => {
				k.workflow('kid', async () => {
					own.enter();
					await own.go;
				});
				k.workflow('w', (ctx) => Promise.all([ctx.waitFor('go'), ctx.workflow('kid')]));
			});
			const begun = started(k.submit('w', null, { id: 'w1' }));
			await within('the child', own.held);
			await within(how, how === 'close' ? close() : k.cancel('w1'));
			await within('the end of the drive', begun.catch(() => {})); // closed, the store refuses what submit asks last
			assert.deepEqual((await w.leases()).map((l) => [l.run, l.owner, l.until < w.now()]), how === 'close' ? [['w1', '', true]] : []);
		});
	}
}

describe('driving on (ADR 0107), in memory', { skip: !hasGo }, () => {
	suite(() => {
		// One database in memory is one store, shared by its processes.
		const db = new SQLiteStore(':memory:');
		let init: Promise<void> | undefined;
		const shared = new Proxy(db as Store, {
			get: (target, prop) => {
				if (prop === 'init') return () => (init ??= db.init());
				if (prop === 'close') return async () => {};
				const v = Reflect.get(target, prop, target) as unknown;
				return typeof v === 'function' ? v.bind(target) : v;
			},
		});
		return () => shared;
	});
});

describe('driving on (ADR 0107), on SQLite', { skip: !hasGo }, () => {
	let n = 0;
	suite(() => {
		const path = join(dir, `${n++}.db`);
		return () => new SQLiteStore(path);
	});
});

const dsn = process.env.KAIRO_SDK_PG_DSN;
const pgDir = process.env.KAIRO_SDK_PG_MODULE;
describe('driving on (ADR 0107), on PostgreSQL', { skip: !hasGo || !dsn || !pgDir }, () => {
	let pool: any;
	const prefixes: string[] = [];
	before(() => {
		pool = new (createRequire(join(pgDir!, 'x.js'))('pg').Pool)({ connectionString: dsn, max: 16 });
	});
	after(async () => {
		for (const p of prefixes) {
			for (const t of ['run', 'counter', 'event', 'timer', 'lease', 'rate']) await pool.query(`DROP TABLE IF EXISTS ${p}${t}`);
			await pool.query(`DROP FUNCTION IF EXISTS ${p}hold()`);
		}
		await pool.end();
	});
	const prefix = () => {
		prefixes.push(`kdo${process.pid}_${prefixes.length}_`);
		return prefixes.at(-1)!;
	};
	suite(() => {
		const p = prefix();
		return () => new PostgresStore(pool, { prefix: p });
	});

	/** w on two processes, p driving it, its step running; and the COMMIT that settles a call, held by the test. */
	async function commits(t: TestContext) {
		const p = prefix();
		const w = await World.on(t, () => new PostgresStore(pool, { prefix: p }));
		const { def, stepLetGo, running } = w.waitAndStep();
		const key = process.pid * 2 ** 20 + prefixes.length;
		const holder = await pool.connect();
		const letCommit = () => holder.query('SELECT pg_advisory_unlock_all()');
		// Before the processes close: nothing is left to wait for.
		t.after(async () => {
			stepLetGo();
			await letCommit();
			holder.release();
		});
		const a = await w.process('p', def('p'));
		const b = await w.process('q', def('q'));
		const res = started(a.k.run('w', null, { id: 'w1' }));
		await within('the step', running);
		const some = async (from: string, ...args: unknown[]) => (await pool.query(`SELECT 1 FROM ${from} LIMIT 1`, args)).rows.length > 0;
		return {
			w, p: a.k, s: a.s, q: b.k, res, stepLetGo, letCommit, prefix: p,
			/** Has the COMMIT that settles a call of plan wait, until letCommit. */
			holdCommit: async (plan: string) => {
				await holder.query(`SELECT pg_advisory_lock(${key})`);
				await holder.query(`CREATE FUNCTION ${p}hold() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN PERFORM pg_advisory_xact_lock(${key}); RETURN NULL; END $$`);
				await holder.query(`CREATE CONSTRAINT TRIGGER hold AFTER UPDATE ON ${p}run DEFERRABLE INITIALLY DEFERRED
					FOR EACH ROW WHEN (NEW.status = 'completed' AND NEW.plan LIKE '%${plan}%') EXECUTE FUNCTION ${p}hold()`);
			},
			committing: () => until(() => 'a COMMIT that waits', () =>
				some(`pg_locks WHERE locktype = 'advisory' AND NOT granted AND ((classid::bigint << 32) | objid::bigint) = $1`, key)),
			/** Whether a statement on the store's table waits for a transaction. */
			blocked: (table: string) => some(`pg_stat_activity WHERE wait_event_type = 'Lock' AND wait_event = 'transactionid' AND query LIKE '%' || $1 || '%'`, p + table),
		};
	}

	// A process takes a drive lease over while the outcome of a step, run by
	// the process that had it, is being committed: that transaction found the
	// lease held, and left out what tells to drive on. The replay of the process
	// that took over waits for it, and reads the outcome.
	test('PostgresTakeOverReadsTheOutcomeUnderWay', BOUND, async (t) => {
		const c = await commits(t);
		await c.q.signal('w1', 'go', 's');
		await c.holdCommit('step');
		c.stepLetGo();
		await c.committing();
		// The drive lease alone is over, and q takes it.
		await pool.query(`UPDATE ${c.prefix}lease SET until = 1 WHERE run = 'w1' AND act = 0`);
		let ticked = false;
		const tick = started(c.q.tick().then(() => (ticked = true)));
		await until(() => "q's replay waiting for the outcome", async () => {
			assert.equal(ticked, false, "q's tick did not wait");
			return c.blocked('run');
		});
		await c.letCommit();
		await tick;
		await c.w.goesOn('w1');
	});

	/** A store of its own, to write runs of no workflow's into. */
	async function rows() {
		const at = prefix();
		const s = new PostgresStore(pool, { prefix: at });
		await s.init();
		const put = (id: string, parent: string | null, setLeases: LeaseRow[] = []) => s.withRun(id, () => ({ events: [], setLeases, generation: 'g', result: undefined,
			row: { id, plan: 'p', hash: 'h', state: new Uint8Array([1]), input: null, status: 'running', output: null, error: null, seq: 0,
				createdAt: 0, updatedAt: 0, parent, workflow: 'w', meta: null, generation: 'g' } }));
		const claim = async (run: string, attempt: number) =>
			assert.ok(await s.claimDrive({ run, act: 0, attempt, owner: 'q', until: 10, generation: 'g' }, 1));
		return { at, s, put, claim };
	}

	// Two runs of one workflow, whose drive lease is made between them, settle
	// while the lease above is locked: they do not wait for each other in a
	// circle.
	test('PostgresSettlementsWithNoLeaseYetDoNotDeadlock', BOUND, async (t) => {
		const { at, put, claim } = await rows();
		for (const [id, parent] of [['top', null], ['mid', 'top'], ['a', 'mid'], ['b', 'mid']] as const) await put(id, parent);
		await claim('top', 1);
		const other = await pool.connect();
		t.after(() => other.release(true));
		await other.query('BEGIN');
		await other.query(`SELECT 1 FROM ${at}lease WHERE run = 'top' FOR UPDATE`);
		const waiting = (n: number) => until(() => `${n} waiting`, async () =>
			Number((await pool.query(`SELECT count(*) AS n FROM pg_stat_activity WHERE wait_event_type = 'Lock' AND query LIKE '%' || $1 || '%'`, [`${at}lease`])).rows[0].n) === n);
		const settle = (id: string) => put(id, 'mid', [{ run: 'mid', act: 0, attempt: 7, owner: '', until: 5, generation: 'g' }]);
		const first = started(settle('a'));
		await waiting(1);
		const second = started(claim('mid', 1).then(() => settle('b')));
		await waiting(2);
		await other.query('COMMIT');
		await Promise.all([first, second]);
	});

	// Settlements all over a tree whose workflows another process drives and
	// renews the leases of: each locks several of those, and none waits for
	// another in a circle. Each renewal takes, however many settle.
	test('PostgresSettlementsAndRenewalsDoNotDeadlock', BOUND, async () => {
		const { s, put, claim } = await rows();
		const tree = ['top', 'mid', 'low'];
		for (const [i, id] of tree.entries()) {
			await put(id, tree[i - 1] ?? null);
			await claim(id, i + 1);
		}
		let settling = true;
		const settles = tree.flatMap((parent, i) => [0, 1].map(async (j) => {
			for (let n = 1; n <= 150; n++) await put(`${parent}/${j}`, parent, [{ run: parent, act: 0, attempt: n * 10 + i * 2 + j, owner: '', until: 5, generation: 'g' }]);
		}));
		const renews = (async () => {
			for (let until = 11; settling; until++) {
				await s.renewLeases('q', until, tree);
				for (const l of await s.expiredLeases(Number.MAX_SAFE_INTEGER, 100)) assert.equal(l.until, until, `${l.run} not renewed`);
			}
		})();
		const done = await Promise.allSettled([Promise.all(settles).finally(() => (settling = false)), renews]);
		assert.deepEqual(done.map((r) => (r.status === 'rejected' ? String(r.reason) : 'done')), ['done', 'done']);
	});

	// A signal is being committed as a replay that reached the wait is about to
	// read it: the signal is not to be read by it for that.
	test('PostgresSignalUnderWayAsTheReplayReads', BOUND, async (t) => {
		const c = await commits(t);
		c.stepLetGo();
		await suspends(c.res);
		const reached = c.s.hold(callOf('go', 'recover', false));
		const res = started(c.p.run('w', null, { id: 'w1' }));
		await within('the wait reached', reached.held);
		await c.holdCommit('go');
		const sent = started(c.p.signal('w1', 'go', 's'));
		await c.committing();
		reached.open();
		// The replay read the wait, unsettled: its drive ends, or waits to end
		// for the lease the signal's transaction wrote.
		let ended = false;
		void res.catch((e) => (ended = e instanceof Suspended));
		await until(() => 'the end of the drive', async () => ended || c.blocked('lease'));
		await c.letCommit();
		await sent;
		await c.w.goesOn('w1');
	});
});
