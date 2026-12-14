// ADR 0097: an id used again, after its earlier run's tree was removed
// (ADR 0054), is another run. What was begun for the earlier run and comes
// late (a handler's outcome, a callback, a timer, a recovery read before,
// the earlier run's workflow drive) changes nothing of the new run. The
// same cases as sdk/go/generation_internal_test.go and kairotest's
// EarlierRunsLateOutcome. SQLite (and PostgreSQL, when given); needs go.

import assert from 'node:assert/strict';
import { spawnSync } from 'node:child_process';
import { mkdtempSync, rmSync } from 'node:fs';
import { createRequire } from 'node:module';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import { after, before, describe, test } from 'node:test';

import { EmbeddedBackend } from './backend.ts';
import type { RunInfo } from './client.ts';
import { Embedded, generationsOf } from './embedded.ts';
import { sign } from './http.ts';
import { WORKFLOW_PLAN } from './plans.ts';
import { PostgresStore, SQLiteStore, StaleRunError, type LeaseRow, type Store } from './store.ts';
import { Kairo, RetryableError, type KairoOptions } from './workflow.ts';

const repo = resolve(import.meta.dirname, '../../..');
const dir = mkdtempSync(join(tmpdir(), 'kairo-generation-'));
const hasGo = spawnSync('go', ['version']).status === 0;
// Built by scripts/check.sh (KAIRO_WASM), or here.
const wasm = process.env.KAIRO_WASM || join(dir, 'kairo.wasm');
const HOUR = 3600 * 1000;
const ID = 'reused';

before(() => {
	if (!hasGo || process.env.KAIRO_WASM) return;
	const r = spawnSync('go', ['build', '-buildmode=c-shared', '-o', wasm, './cmd/kairo-wasm'], {
		cwd: repo,
		stdio: 'inherit',
		env: { ...process.env, GOOS: 'wasip1', GOARCH: 'wasm' },
	});
	assert.equal(r.status, 0, 'building kairo.wasm');
});

after(() => rmSync(dir, { recursive: true, force: true }));

const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));

async function waitUntil(cond: () => boolean | Promise<boolean>): Promise<void> {
	for (let i = 0; i < 400; i++) {
		if (await cond()) return;
		await sleep(25);
	}
	throw new Error('condition not reached');
}

const quiet = { warn: () => {}, error: () => {} };

/** A promise let go from outside. */
function gate<T = void>(): { p: Promise<T>; open: (v: T) => void } {
	let open!: (v: T) => void;
	const p = new Promise<T>((r) => (open = r));
	return { p, open };
}

/** A process whose clock the test moves on. */
interface Process {
	k: Kairo;
	rt: Embedded;
	store: Store;
	clock: { skew: number };
	/** What the runtime logged. */
	logged: string[];
}

/**
 * A process whose finished trees are removed an hour after they finish,
 * with leases that do not expire in a test (nor sweeps run).
 */
async function reuse(store: Store, opts: KairoOptions = {}): Promise<Process> {
	const clock = { skew: 0 };
	const logged: string[] = [];
	const backend = await EmbeddedBackend.open({ store, wasm, now: () => Date.now() + clock.skew, keepFinished: HOUR, leaseMs: 10 * HOUR });
	const k = new Kairo({ backend, logger: { warn: (m) => logged.push(m), error: (m) => logged.push(m) }, ...opts });
	return { k, rt: backend.runtime, store, clock, logged };
}

/**
 * Cancels workflow ID's run, lets its tree be removed, and starts workflow
 * w again with the same id and input (through the public API).
 */
async function again(p: Process): Promise<void> {
	await p.k.cancel(ID);
	p.clock.skew += 2 * HOUR;
	await p.k.backend.tick!();
	await assert.rejects(p.k.backend.get(ID), /no run/, 'the earlier run was not removed');
	await p.k.submit('w', 'x', { id: ID });
}

/** Workflow ID's one call. */
async function onlyCall(k: Kairo): Promise<RunInfo> {
	const kids = await k.children(ID);
	assert.equal(kids.length, 1, `calls of the run: ${JSON.stringify(kids)}`);
	return kids[0]!;
}

async function stepLease(store: Store, run: string): Promise<LeaseRow> {
	const l = (await store.expiredLeases(Number.MAX_SAFE_INTEGER, 100)).find((x) => x.run === run && x.act !== 0);
	assert.ok(l, `no step lease of ${run}`);
	return l;
}

/** The first attempt (the earlier run's) returns what old gives, and ignores cancellation; the later ones what next gives. */
function gated(calls: { n: number }, old: Promise<string>, next: Promise<string>) {
	return async () => (++calls.n === 1 ? old : next);
}

/**
 * The earlier run's handler, returning late, does not settle the new run's
 * call: it is reported, and the new run goes on (kairotest's
 * EarlierRunsLateOutcome, through the public API).
 */
async function lateOutcome(store: Store): Promise<void> {
	const p = await reuse(store);
	const calls = { n: 0 };
	const old = gate<string>();
	const next = gate<string>();
	p.k.defineAction('held', { effect: 'unprotected', handler: gated(calls, old.p, next.p) });
	p.k.workflow('w', async (ctx, x: string) => ctx.call<string>('held', x));
	await p.k.start();
	try {
		await p.k.submit('w', 'x', { id: ID });
		await waitUntil(() => calls.n === 1);
		await again(p);
		await waitUntil(() => calls.n === 2);
		const call = await onlyCall(p.k);
		const held = await stepLease(p.store, call.run_id);
		old.open('old'); // the earlier run's handler returns now
		await waitUntil(() => p.logged.some((m) => m.includes('earlier run')));
		assert.equal((await onlyCall(p.k)).status, 'running', "the new run's call after the earlier outcome");
		assert.deepEqual(await stepLease(p.store, call.run_id), held, "the new attempt's lease");
		next.open('new');
		assert.equal(await p.k.result(ID), 'new');
		assert.equal(calls.n, 2, 'handler calls');
	} finally {
		old.open('');
		next.open('');
		await p.k.close();
	}
}

describe('late work of an earlier run of an id (ADR 0097)', { skip: !hasGo }, () => {
	test("a late handler outcome changes nothing of the new run (SQLite)", async () => {
		await lateOutcome(new SQLiteStore(join(dir, 'outcome.db')));
	});

	test('a callback of the earlier run, or of none, changes nothing; the new run takes its own', async () => {
		const secret = 's3cret';
		const p = await reuse(new SQLiteStore(join(dir, 'callback.db')), { secret });
		const calls = { n: 0 };
		const old = gate<string>();
		const next = gate<string>();
		p.k.defineAction('held', { effect: 'unprotected', handler: gated(calls, old.p, next.p) });
		p.k.workflow('w', async (ctx, x: string) => ctx.call<string>('held', x));
		await p.k.start();
		try {
			await p.k.submit('w', 'x', { id: ID });
			await waitUntil(() => calls.n === 1);
			const oldGen = generationsOf(await onlyCall(p.k)).generation;
			await again(p);
			await waitUntil(() => calls.n === 2);
			const call = await onlyCall(p.k);
			const gen = generationsOf(call).generation;
			assert.ok(gen && oldGen && gen !== oldGen, `generations: earlier ${oldGen}, new ${gen}`);
			const { act, attempt } = await stepLease(p.store, call.run_id);
			const handler = p.k.fetchHandler();
			const callback = async (g: string, output: string): Promise<number> => {
				const body = JSON.stringify({ run_id: call.run_id, act, attempt, result: { output } });
				const url = 'http://localhost/kairo/callback' + (g ? `?kairo_generation=${g}` : '');
				const res = await handler(new Request(url, { method: 'POST', body, headers: { 'kairo-signature': sign(secret, body) } }));
				return res.status;
			};
			// The earlier run's (a callback URL made for it), and one made
			// before generations (no generation): neither applies.
			for (const g of [oldGen, '']) {
				assert.equal(await callback(g, 'old'), 404, `callback of generation ${JSON.stringify(g)}`);
				assert.equal((await onlyCall(p.k)).status, 'running', `the new run's call after a callback of generation ${JSON.stringify(g)}`);
			}
			// The new run's own applies.
			assert.equal(await callback(gen, 'cb'), 200);
			assert.equal(await p.k.result(ID), 'cb');
		} finally {
			old.open('');
			next.open('');
			await p.k.close();
		}
	});

	test("a timer of the earlier run, fired late, changes nothing of the new run's", async () => {
		const store = new SQLiteStore(join(dir, 'timer.db'));
		const p = await reuse(store);
		let calls = 0;
		p.k.defineAction('flaky', { effect: 'unprotected', maxAttempts: 3, backoff: '1h', handler: async () => {
			calls++;
			throw new RetryableError('not yet');
		} });
		p.k.workflow('w', async (ctx, x: string) => ctx.call<string>('flaky', x));
		await p.k.start();
		try {
			const timers = () => store.dueTimers(Number.MAX_SAFE_INTEGER, 100);
			await p.k.submit('w', 'x', { id: ID });
			await waitUntil(async () => (await timers()).length === 1);
			const [earlier] = await timers();
			await again(p);
			await waitUntil(async () => calls === 2 && (await timers()).some((t) => t.generation !== earlier!.generation));
			const armed = await timers();
			assert.equal(armed.length, 1, `the new run's backoff timers: ${JSON.stringify(armed)}`);
			assert.equal(armed[0]!.timer, earlier!.timer);
			// The earlier run's timer, fired late (as its process held it).
			await assert.rejects((p.rt as any).fire(earlier), StaleRunError);
			await p.k.backend.idle!();
			assert.equal(calls, 2, "attempts (the new run's second started early)");
			assert.deepEqual(await timers(), armed, "the new run's timer");
		} finally {
			await p.k.close();
		}
	});

	test("a recovery read for the earlier run changes nothing of the new run's lease", async () => {
		const store = new SQLiteStore(join(dir, 'recovery.db'));
		const p = await reuse(store);
		const calls = { n: 0 };
		const old = gate<string>();
		const next = gate<string>();
		p.k.defineAction('held', { effect: 'unprotected', handler: gated(calls, old.p, next.p) });
		p.k.workflow('w', async (ctx, x: string) => ctx.call<string>('held', x));
		await p.k.start();
		try {
			await p.k.submit('w', 'x', { id: ID });
			await waitUntil(() => calls.n === 1);
			// A sweep read the earlier run's step lease (as expired) ...
			const read = await stepLease(store, (await onlyCall(p.k)).run_id);
			await again(p);
			await waitUntil(() => calls.n === 2);
			const held = await stepLease(store, read.run);
			assert.notEqual(held.generation, read.generation, 'the leases share a generation');
			// ... and takes it up only now, or puts it off.
			await assert.rejects((p.rt as any).recover(read), StaleRunError);
			await store.handOver({ ...read, owner: '', until: 1 });
			assert.deepEqual(await stepLease(store, read.run), held, "the new attempt's lease");
			assert.equal((await onlyCall(p.k)).status, 'running');
			assert.equal(calls.n, 2);
			next.open('new');
			assert.equal(await p.k.result(ID), 'new');
		} finally {
			old.open('');
			next.open('');
			await p.k.close();
		}
	});

	// The earlier run is cancelled and removed by another process, so the
	// drive here goes on past its run's end (nothing here tells it).
	test("the earlier run's drive makes and changes nothing of the new run, which is driven meanwhile", async () => {
		const path = join(dir, 'drive.db');
		const p = await reuse(new SQLiteStore(path));
		let drives = 0;
		let calls = 0;
		let oldErr: unknown;
		const oldDrive = gate();
		const newDrive = gate();
		const release = gate();
		p.k.defineAction('a', { effect: 'unprotected', handler: async (x: string) => {
			calls++;
			await release.p;
			return `from ${x}`;
		} });
		p.k.workflow('w', async (ctx) => {
			if (++drives === 1) {
				await oldDrive.p; // the earlier run's drive, past its run's end
				try {
					return await ctx.call<string>('a', 'earlier');
				} catch (e) {
					oldErr = e;
					throw e;
				}
			}
			await newDrive.p;
			return ctx.call<string>('a', 'new');
		});
		await p.k.start();
		try {
			await p.k.submit('w', 'x', { id: ID });
			await waitUntil(() => drives === 1);
			const oldGen = generationsOf(await p.k.backend.get(ID)).generation;
			assert.ok(oldGen);
			// Another process cancels the run, and removes its tree.
			let skew = 0;
			const other = await Embedded.open({ store: new SQLiteStore(path), wasm, now: () => Date.now() + skew, keepFinished: HOUR, leaseMs: 10 * HOUR, logger: quiet });
			other.registerPlan(WORKFLOW_PLAN);
			await other.cancel(ID);
			skew = 2 * HOUR;
			await other.tick();
			await other.close();
			await assert.rejects(p.k.backend.get(ID), /no run/);
			await p.k.submit('w', 'x', { id: ID });
			await waitUntil(() => drives === 2); // not kept from it by the earlier run's drive
			const gen = generationsOf(await p.k.backend.get(ID)).generation;
			assert.ok(gen && gen !== oldGen);

			oldDrive.open();
			await waitUntil(() => oldErr !== undefined);
			assert.ok(oldErr instanceof StaleRunError, `the earlier run's drive's call: ${oldErr}`);
			assert.deepEqual(await p.k.children(ID), [], "children of the new run made by the earlier run's drive");
			assert.equal((await p.k.backend.get(ID)).status, 'running');
			assert.equal(calls, 0);
			// What that drive does when it ends: it finishes, cancels, settles
			// the tree of the run it drove, not of the new one.
			await assert.rejects(p.rt.signalGen(ID, oldGen, 'done', { ok: true, value: 'earlier' }), StaleRunError);
			await assert.rejects(p.rt.cancelGen(ID, oldGen), StaleRunError);
			await assert.rejects(p.rt.run('kairo.call/a', { in: 'earlier' }, { runId: `${ID}/made-by-earlier`, parent: ID, parentGen: oldGen }), StaleRunError);
			assert.equal((await p.k.backend.get(ID)).status, 'running');

			newDrive.open();
			await waitUntil(() => calls === 1);
			const call = await onlyCall(p.k);
			await (p.k as any).settleDescendants(ID, oldGen);
			assert.equal((await onlyCall(p.k)).status, call.status, "the new run's call after settling the earlier run's tree");
			release.open();
			assert.equal(await p.k.result(ID), 'from new');
		} finally {
			oldDrive.open();
			newDrive.open();
			release.open();
			await p.k.close();
		}
	});

	test('a run made before generations takes one, with what it holds, and goes on', async () => {
		const path = join(dir, 'legacy.db');
		// A process of a version before generations made the run, and
		// stopped with its call's step out.
		const k1 = new Kairo({ backend: await EmbeddedBackend.open({ store: new SQLiteStore(path), wasm, owner: 'k1', leaseMs: 60_000 }) });
		let started = false;
		k1.defineAction('held', { effect: 'unprotected', handler: (_x: string, ctx) => {
			started = true;
			return new Promise((_, reject) => ctx.signal.addEventListener('abort', () => reject(new Error('stopped'))));
		} });
		k1.workflow('w', async (ctx, x: string) => ctx.call<string>('held', x));
		await k1.start();
		await k1.submit('w', 'x', { id: ID });
		await waitUntil(() => started);
		const call = await onlyCall(k1);
		await k1.close();
		const name = 'node:sqlite';
		const { DatabaseSync } = (await import(name)) as any;
		const db = new DatabaseSync(path);
		try {
			db.prepare('UPDATE kairo_run SET generation = NULL, parent_generation = NULL WHERE id IN (?, ?)').run(ID, call.run_id);
			for (const t of ['timer', 'lease']) db.prepare(`UPDATE kairo_${t} SET generation = NULL WHERE run IN (?, ?)`).run(ID, call.run_id);
		} finally {
			db.close();
		}

		// Without liveness, as kairotest's: the stopped process's leases go
		// by time only.
		const s2 = new SQLiteStore(path);
		const store = new Proxy(s2, {
			get(target, prop) {
				if (prop === 'liveness') return undefined;
				const v = Reflect.get(target, prop, target);
				return typeof v === 'function' ? v.bind(target) : v;
			},
		});
		let skew = 0;
		const logged: string[] = [];
		const k2 = new Kairo({ backend: await EmbeddedBackend.open({ store, wasm, owner: 'k2', leaseMs: 60_000, now: () => Date.now() + skew }),
			logger: { warn: (m) => logged.push(m), error: (m) => logged.push(m) } });
		let calls = 0;
		k2.defineAction('held', { effect: 'unprotected', handler: async () => (calls++, 'done') });
		k2.workflow('w', async (ctx, x: string) => ctx.call<string>('held', x));
		await k2.start();
		try {
			// A callback the earlier version made carries no generation: it
			// applies to no run. The call is given its generation, with its
			// lease.
			const { act } = await stepLease(s2, call.run_id);
			await assert.rejects(k2.backend.complete!(call.run_id, act, 1, { output: 'old' }, ''), StaleRunError);
			assert.ok(logged.some((m) => m.includes('earlier run')), `logged: ${logged}`);
			const row = await s2.get(call.run_id);
			assert.ok(row?.generation, `the call after: ${JSON.stringify(row)}`);
			assert.equal(row.status, 'running');
			assert.equal((await stepLease(s2, call.run_id)).generation, row.generation, 'its lease');
			// The leases of the stopped process expire. The sweep gives the
			// workflow its generation (and its call its parent's), drives it,
			// and its replay takes the call's step up.
			skew = 2 * 60_000;
			await k2.backend.tick!();
			assert.equal(await k2.result(ID), 'done');
			const wf = await s2.get(ID);
			assert.ok(wf?.generation, `the workflow: ${JSON.stringify(wf)}`);
			const c = await onlyCall(k2);
			assert.equal(generationsOf(c).parentGeneration, wf.generation, 'its call: parent generation');
			assert.equal(c.output, 'done');
			assert.equal(calls, 1, 'attempts here');
		} finally {
			await k2.close();
		}
	});

	// A lease without generation whose run is gone is of no run: the sweep
	// ends it, and does not put it off for ever.
	test('a lease without generation of no run ends', async () => {
		const path = join(dir, 'orphan.db');
		const store = new SQLiteStore(path);
		const rt = await Embedded.open({ store, wasm, leaseMs: 10 * HOUR, logger: quiet });
		try {
			const name = 'node:sqlite';
			const { DatabaseSync } = (await import(name)) as any;
			const db = new DatabaseSync(path);
			db.exec(`INSERT INTO kairo_lease (run, act, attempt, owner, until) VALUES ('gone', 1, 1, 'stopped', 1)`);
			db.close();
			await rt.tick();
			assert.deepEqual((await store.expiredLeases(Number.MAX_SAFE_INTEGER, 100)).filter((l) => l.run === 'gone'), []);
		} finally {
			await rt.close();
		}
	});

	// A workflow started under a parent from outside is made under the
	// parent run of now: a parent made before generations is given one first.
	test('a workflow started under a parent from outside takes the parent run of now', async () => {
		const path = join(dir, 'external.db');
		const store = new SQLiteStore(path);
		const k = new Kairo({ backend: await EmbeddedBackend.open({ store, wasm, logger: quiet }), mode: 'suspend' });
		k.workflow('hold', async (ctx) => ctx.waitFor<string>('go'));
		k.workflow('quick', async (_ctx, x: string) => x);
		await k.start();
		try {
			await k.submit('hold', null, { id: 'parent' });
			const name = 'node:sqlite';
			const { DatabaseSync } = (await import(name)) as any;
			const db = new DatabaseSync(path);
			db.exec(`UPDATE kairo_run SET generation = NULL WHERE id = 'parent'`);
			db.close();
			await k.submit('quick', 'x', { id: 'child', parent: 'parent' });
			const parent = await store.get('parent');
			assert.ok(parent?.generation, 'the parent was given a generation');
			assert.equal((await store.get('child'))?.parentGeneration, parent.generation);
			assert.equal(await k.result('child'), 'x');
		} finally {
			await k.close();
		}
	});

	// A child is advanced only once its parent's replay reached it (ADR
	// 0062), and reaching it for an earlier run of the parent's id is not
	// reaching it for the run now (ADR 0097). Process A drives the earlier
	// run: its drive stays at the call (suspend mode: it waits for this
	// process to be idle, and the earlier call's handler goes on), marked as
	// reaching it. B removes that tree, runs the id again under a version of
	// w that A has not (so A cannot replay it), and stops with the new call's
	// step out. A's sweep must not take the new call up: no replay of the
	// new run reached it.
	test("a reach of an earlier run does not advance the new run", async () => {
		const path = join(dir, 'reach.db');
		const open = async (owner: string, version: string, clock: { skew: number }, held: (x: string, ctx: { signal: AbortSignal }) => Promise<string>) => {
			const k = new Kairo({ backend: await EmbeddedBackend.open({ store: new SQLiteStore(path), wasm, owner, leaseMs: 60_000, keepFinished: HOUR,
				now: () => Date.now() + clock.skew, logger: quiet }), mode: 'suspend', logger: quiet });
			k.defineAction('held', { effect: 'unprotected', handler: held });
			k.workflow('w', async (ctx, x: string) => ctx.call<string>('held', x), { version });
			await k.start();
			return k;
		};
		const earlier = gate();
		let heldInA = 0;
		const clockA = { skew: 0 };
		const a = await open('a', 'v1', clockA, async () => {
			if (++heldInA === 1) await earlier.p; // the earlier run's handler: goes on past its run
			return 'from a';
		});
		try {
			void a.run('w', 'x', { id: ID }).catch(() => {});
			await waitUntil(() => heldInA === 1);

			let heldInB = false;
			const clockB = { skew: 0 };
			const b = await open('b', 'v2', clockB, (_x, ctx) => {
				heldInB = true; // runs until b stops
				return new Promise((_, reject) => ctx.signal.addEventListener('abort', () => reject(new Error('stopped'))));
			});
			await b.cancel(ID);
			clockB.skew = 2 * HOUR;
			await b.backend.tick!();
			await assert.rejects(b.backend.get(ID), /no run/, 'the earlier run was not removed');
			void b.run('w', 'x', { id: ID }).catch(() => {});
			await waitUntil(() => heldInB);
			const call = await onlyCall(b);
			await b.close();

			const name = 'node:sqlite';
			const { DatabaseSync } = (await import(name)) as any;
			const events = (): number => {
				const db = new DatabaseSync(path, { readOnly: true });
				try {
					return Number(db.prepare('SELECT COUNT(*) AS n FROM kairo_event WHERE run = ?').get(call.run_id).n);
				} finally {
					db.close();
				}
			};
			const before = events();
			clockA.skew = 3 * HOUR; // b's leases expire
			await a.backend.tick!();
			assert.equal(events(), before, "the new run's call, which no replay of the new run reached, went on");
			assert.equal(heldInA, 1, 'held ran again in a');
		} finally {
			earlier.open();
			await a.close();
		}
	});

	// A drive begun for a run of an id (its generation given) that goes on
	// after that run's tree was removed makes no run of the id: what it
	// would make is a new run, which the drive is not of. Its run's existence
	// and generation are checked in the transaction that would make one. The
	// id is then free for a new run as usual.
	test('the drive of a removed run makes no run of its id', async () => {
		const p = await reuse(new SQLiteStore(join(dir, 'removed-drive.db')));
		let drives = 0;
		p.k.workflow('w', async (_ctx, x: string) => (drives++, `done ${x}`));
		await p.k.start();
		try {
			assert.equal(await p.k.run('w', 'x', { id: ID }), 'done x');
			const earlierGen = generationsOf(await p.k.backend.get(ID)).generation;
			assert.ok(earlierGen);
			p.clock.skew += 2 * HOUR;
			await p.k.backend.tick!();
			await assert.rejects(p.k.backend.get(ID), /no run/, 'the earlier run was not removed');
			// The earlier run's drive goes on now (as one begun with its start,
			// holding the drive lease's token).
			await assert.rejects((p.k as any).drive(ID, earlierGen, 'w', 'x', undefined, 1), StaleRunError);
			await assert.rejects(p.k.backend.get(ID), /no run/, "the earlier run's drive made a run of the id");
			assert.equal(drives, 1, 'the workflow ran again');
			// A new run of the id is made and goes on as usual.
			assert.equal(await p.k.run('w', 'y', { id: ID }), 'done y');
			const gen = generationsOf(await p.k.backend.get(ID)).generation;
			assert.ok(gen && gen !== earlierGen, `the new run's generation: ${gen}`);
		} finally {
			await p.k.close();
		}
	});
});

// PostgreSQL (KAIRO_SDK_PG_DSN, and KAIRO_SDK_PG_MODULE where "pg" is
// installed): the late outcome, in its SQL.
const dsn = process.env.KAIRO_SDK_PG_DSN;
const pgDir = process.env.KAIRO_SDK_PG_MODULE;
describe('late work of an earlier run of an id on PostgreSQL (ADR 0097)', { skip: !hasGo || !dsn || !pgDir }, () => {
	let pool: any;
	const prefix = `kg${process.pid}_`;
	before(() => {
		const pg = createRequire(join(pgDir!, 'x.js'))('pg');
		pool = new pg.Pool({ connectionString: dsn, max: 8 });
	});
	after(async () => {
		for (const t of ['run', 'counter', 'event', 'timer', 'lease', 'rate']) await pool.query(`DROP TABLE IF EXISTS ${prefix}${t}`);
		await pool.end();
	});

	test('a late handler outcome changes nothing of the new run (PostgreSQL)', async () => {
		await lateOutcome(new PostgresStore(pool, { prefix }));
	});
});
