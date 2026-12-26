// The embedded runtime's gaps filled (ADR 0059): drive leases, signals
// before their waits, limits, wait timeouts, listing and submitting; the
// same behaviour as sdk/go/kairotest. SQLite; needs go (to build
// kairo.wasm from this repository).

import assert from 'node:assert/strict';
import { spawn, spawnSync } from 'node:child_process';
import { mkdtempSync, readdirSync, rmSync, writeFileSync } from 'node:fs';
import { createRequire } from 'node:module';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import { pathToFileURL } from 'node:url';
import { after, before, describe, test } from 'node:test';

import { EmbeddedBackend } from './backend.ts';
import { finished } from './client.ts';
import { PostgresStore, SQLiteStore, WorkflowRetryError, type LeaseRow, type Store } from './store.ts';
import { ObservationKind, type Observation } from './observe.ts';
import { CallError, CancelledError, Kairo, NotWaitingError, RetryAfterError, RetryableError, StoppedError, Suspended, TimedOutError, WorkflowError, type KairoOptions, type SignalReceipt } from './workflow.ts';
import { EFFECT_WEAKENED } from './embedded.ts';

const repo = resolve(import.meta.dirname, '../../..');
const dir = mkdtempSync(join(tmpdir(), 'kairo-driving-'));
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

after(() => rmSync(dir, { recursive: true, force: true }));

const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));

async function waitUntil(cond: () => boolean | Promise<boolean>): Promise<void> {
	for (let i = 0; i < 400; i++) {
		if (await cond()) return;
		await sleep(25);
	}
	throw new Error('condition not reached');
}

/** A process on the database at path (or on store). */
async function open(path: string, opts: KairoOptions & { leaseMs?: number; store?: Store } = {}): Promise<Kairo> {
	const { leaseMs, store, ...rest } = opts;
	return new Kairo({ backend: await EmbeddedBackend.open({ store: store ?? new SQLiteStore(path), wasm, leaseMs }), ...rest });
}

/** Rows of the database at path, as another process would read them. */
async function query(path: string, sql: string, ...args: unknown[]): Promise<any[]> {
	const sqlite = 'node:sqlite';
	const { DatabaseSync } = (await import(sqlite)) as any;
	const db = new DatabaseSync(path, { readOnly: true });
	try {
		return db.prepare(sql).all(...args);
	} finally {
		db.close();
	}
}

async function children(path: string, id: string): Promise<string[]> {
	return (await query(path, 'SELECT id FROM kairo_run WHERE parent = ? ORDER BY created_at, id', id)).map((r) => r.id);
}

/**
 * A store that stops answering, as the database does for a process that
 * stopped without closing: its leases are not renewed any more.
 */
function dying(store: Store): [Store, { dead: boolean }] {
	const state = { dead: false };
	const cut = new Set(['withRun', 'renewLeases', 'expiredLeases', 'dueTimers', 'endDrive']);
	const proxy = new Proxy(store, {
		get(target, prop) {
			const v = (target as any)[prop];
			if (typeof v !== 'function') return v;
			if (cut.has(prop as string))
				return (...args: unknown[]) => (state.dead ? Promise.reject(new Error('the process stopped')) : v.apply(target, args));
			return v.bind(target);
		},
	});
	return [proxy, state];
}

/**
 * Once armed, fails one transition: the one that creates the next call of
 * workflow parent (a run under parent that does not exist yet). Other
 * writes pass, so the failure lands on the same boundary however the work
 * interleaves (issue #84).
 */
function failingOnce(store: Store, parent: string): [Store, { fail: boolean; handed: Set<string> }] {
	// handed: workflows whose drive was given up (handed to nobody); from
	// then on, their lease expires when the test moves the clock past it.
	const state = { fail: false, handed: new Set<string>() };
	return [new Proxy(store, {
		get(target, prop) {
			const v = (target as any)[prop];
			if (typeof v !== 'function') return v;
			if (prop === 'withRun') return async (...args: unknown[]) => {
				const id = args[0] as string;
				if (state.fail && id.startsWith(parent + '/') && (await target.get(id)) === undefined && state.fail) {
					state.fail = false;
					throw new Error('store busy');
				}
				return v.apply(target, args);
			};
			if (prop === 'handOver') return async (l: LeaseRow) => {
				await v.call(target, l);
				if (l.act === 0 && l.owner === '') state.handed.add(l.run);
			};
			return v.bind(target);
		},
	}), state];
}

describe('driving workflows (ADR 0059)', { skip: !hasGo }, () => {
	// A caller that stops waiting does not cancel the workflow: its calls
	// stay, and it goes on when it is run again.
	test('stopping waiting is not cancelling', async () => {
		const path = join(dir, 'stop.db');
		const k = await open(path);
		k.workflow('inner', async (ctx) => ctx.waitFor<string>('go'));
		k.workflow('outer', async (ctx) => ctx.workflow<string>('inner', null));
		await k.start();
		const stop = new AbortController();
		const first = k.run('outer', null, { id: 'stop-1', signal: stop.signal });
		let inner = '';
		await waitUntil(async () => {
			inner = (await children(path, 'stop-1'))[0] ?? '';
			return inner !== '' && (await children(path, inner)).length > 0;
		});
		stop.abort();
		await assert.rejects(first, StoppedError);
		for (const id of ['stop-1', inner]) assert.ok(!['completed', 'failed', 'cancelled'].includes((await k.backend.get(id)).status), id);
		const again = k.run('outer', null, { id: 'stop-1' });
		await k.signal(inner, 'go', 'on');
		assert.equal(await again, 'on');
		await k.close();
	});

	test('cancelling a workflow cancels the workflows it made, and their calls', async () => {
		const path = join(dir, 'tree.db');
		const k = await open(path);
		let started = false;
		let stopped = false;
		k.defineAction('slow', {
			effect: 'unprotected',
			handler: async (_i, ctx) => {
				started = true;
				await new Promise<void>((r) => ctx.signal.addEventListener('abort', () => r()));
				stopped = true;
				return null;
			},
		});
		k.workflow('inner', async (ctx) => ctx.call('slow', null));
		k.workflow('outer', async (ctx) => ctx.workflow('inner', null));
		await k.start();
		const res = k.run('outer', null, { id: 'tree-1' });
		await waitUntil(() => started);
		const rejected = assert.rejects(res, CancelledError); // it may reject before cancel answers
		await k.cancel('tree-1');
		const kids = await children(path, 'tree-1');
		assert.equal(kids.length, 1);
		const grandkids = await children(path, kids[0]!);
		assert.equal(grandkids.length, 1);
		for (const id of [kids[0]!, grandkids[0]!]) assert.equal((await k.backend.get(id)).status, 'cancelled', id);
		await rejected;
		await waitUntil(() => stopped);
		await k.close();
	});

	// Cancelled from another process, the workflow ends cancelled, not
	// failed by its driver seeing a cancelled call first (issue #128, ADR
	// 0089). The canceller's steps are taken one at a time: its wait first,
	// as cancel settles the descendants; the driver, notified, sees it
	// before the root is cancelled; then the root.
	test('cancelling from another process cancels the workflow', async () => {
		const path = join(dir, 'cancel-elsewhere.db');
		const a = await open(path, { store: new SQLiteStore(path, { notify: true }) });
		const b = await open(path, { store: new SQLiteStore(path, { notify: true }) });
		try {
			for (const k of [a, b]) k.workflow('held', async (ctx) => ctx.waitFor<string>('go'));
			await a.start();
			await b.start();
			const res = a.run('held', null, { id: 'elsewhere-1' });
			const rejected = assert.rejects(res, CancelledError);
			let wait = '';
			await waitUntil(async () => (wait = (await children(path, 'elsewhere-1'))[0] ?? '') !== '');
			await b.cancel(wait);
			await waitUntil(async () => finished(await b.backend.get('elsewhere-1')));
			await b.cancel('elsewhere-1');
			await rejected;
			assert.equal((await b.backend.get('elsewhere-1')).status, 'cancelled');
			for (const id of await children(path, 'elsewhere-1')) assert.equal((await b.backend.get(id)).status, 'cancelled', id);
			await b.cancel('elsewhere-1'); // idempotent
		} finally {
			await a.close();
			await b.close();
		}
	});

	// Cancelling only a child: a parent that does not catch it ends
	// cancelled too; one that catches it ends as it returns (ADR 0089).
	for (const caught of [false, true]) {
		test(`a cancelled child ${caught ? 'caught' : 'not caught'} by its parent`, async () => {
			const path = join(dir, `child-cancel-${caught}.db`);
			const k = await open(path);
			k.workflow('inner', async (ctx) => ctx.waitFor<string>('go'));
			k.workflow('outer', async (ctx) => {
				try {
					return await ctx.workflow<string>('inner', null);
				} catch (e) {
					if (caught && e instanceof CancelledError) return 'caught';
					throw e;
				}
			});
			await k.start();
			const id = `child-cancel-${caught}`;
			const res = k.run('outer', null, { id });
			let inner = '';
			await waitUntil(async () => {
				inner = (await children(path, id))[0] ?? '';
				return inner !== '' && (await children(path, inner)).length > 0;
			});
			await k.cancel(inner);
			if (caught) {
				assert.equal(await res, 'caught');
				assert.equal((await k.backend.get(id)).status, 'completed');
			} else {
				await assert.rejects(res, CancelledError);
				assert.equal((await k.backend.get(id)).status, 'cancelled');
			}
			assert.equal((await k.backend.get(inner)).status, 'cancelled');
			await k.close();
		});
	}

	// A replay that takes another path cancels the child left by the stopped
	// process without recovering its action first (ADR 0062).
	for (const outcome of ['success', 'failure'] as const) {
		test(`an unreached child is cancelled before parent ${outcome}`, async () => {
			const path = join(dir, `unreached-${outcome}.db`);
			let attempts = 0;
			let skip = false;
			const start = async () => {
				const k = await open(path, { mode: 'suspend' });
				k.defineAction('old', {
					effect: 'unprotected',
					handler: async (_input, ctx) => {
						attempts++;
						await new Promise<void>((resolve) => ctx.signal.addEventListener('abort', () => resolve(), { once: true }));
						throw new Error('stopped');
					},
				});
				k.workflow('parent', async (ctx) => {
					if (skip) {
						if (outcome === 'failure') throw new Error('guard failed');
						return 'new path';
					}
					return ctx.call<string>('old');
				});
				await k.start();
				return k;
			};

			let k = await start();
			const first = k.run('parent', null, { id: `unreached-${outcome}` });
			await waitUntil(() => attempts === 1);
			await k.close();
			await assert.rejects(first, StoppedError);

			skip = true;
			k = await start();
			if (outcome === 'failure') await assert.rejects(k.run('parent', null, { id: `unreached-${outcome}` }), WorkflowError);
			else assert.equal(await k.run('parent', null, { id: `unreached-${outcome}` }), 'new path');
			assert.equal(attempts, 1);
			const [child] = await children(path, `unreached-${outcome}`);
			assert.equal((await k.backend.get(child)).status, 'cancelled');
			assert.ok(finished(await k.backend.get(`unreached-${outcome}`)));
			await k.close();
		});
	}

	test('a workflow that throws fails; the process goes on', async () => {
		const k = await open(join(dir, 'bad.db'));
		let runs = 0;
		k.workflow('bad', ((): never => {
			runs++;
			throw new TypeError('boom'); // at once, not in a promise
		}) as any);
		await k.start();
		await assert.rejects(k.run('bad', null, { id: 'bad-1' }), /boom/);
		// Recorded as failed: run again, it fails at once, without running.
		await assert.rejects(k.run('bad', null, { id: 'bad-1' }), /boom/);
		assert.equal(runs, 1);
		await k.close();
	});

	// Real steps that wait for a slot have no intent yet: a process that
	// stops leaves for review only the steps it was running; the others go
	// again elsewhere (ADR 0085, issue #114).
	test('steps waiting for a slot are not left for review when the process stops', async () => {
		const path = join(dir, 'waiting-slots.db');
		const started = new Set<number>();
		const start = async (store: Store, hang: boolean) => {
			const k = await open(path, { store, leaseMs: 200, concurrency: 2 });
			k.defineAction('write', { effect: 'real', handler: async (n: number, ctx) => {
				started.add(n);
				// As a process that stops mid-call (until it is closed).
				if (hang) await new Promise((resolve) => ctx.signal.addEventListener('abort', resolve, { once: true }));
				return n;
			} });
			k.workflow('w', async (ctx) => Promise.all(Array.from({ length: 10 }, (_, i) => ctx.call<number>('write', i))));
			await k.start();
			return k;
		};
		const [store, state] = dying(new SQLiteStore(path));
		const k1 = await start(store, true);
		await k1.submit('w', null, { id: 'slots-1' });
		await waitUntil(() => started.size === 2); // two run; eight wait for a slot
		state.dead = true; // stops: its leases are not renewed
		const running = new Set(started);

		const k2 = await start(new SQLiteStore(path), false);
		const calls = async () => query(path, "SELECT status FROM kairo_run WHERE parent = 'slots-1'");
		await waitUntil(async () => (await calls()).filter((r) => r.status === 'completed').length === 8);
		const statuses = (await calls()).map((r) => r.status).sort();
		assert.deepEqual(statuses, [...Array(2).fill('blocked'), ...Array(8).fill('completed')].sort());
		assert.equal(started.size, 10, 'the eight that waited ran once, elsewhere');
		// Each that ran had its intent recorded before its outcome (invariant 4),
		// also those that waited for a slot.
		for (const r of await query(path, "SELECT id FROM kairo_run WHERE parent = 'slots-1' AND status = 'completed'")) {
			const kinds = (await query(path, 'SELECT body FROM kairo_event WHERE run = ? ORDER BY seq', r.id)).map((e) => JSON.parse(e.body).kind);
			assert.ok(kinds.lastIndexOf('intent') >= 0 && kinds.lastIndexOf('intent') < kinds.lastIndexOf('step_ok'), `${r.id}: ${kinds}`);
		}
		// The two that were running are for review; told that they acted, the workflow ends.
		const review = await query(path, "SELECT id, input FROM kairo_run WHERE parent = 'slots-1' AND status = 'blocked'");
		for (const r of review) await k2.resolve(r.id, JSON.parse(r.input).in);
		assert.deepEqual(await k2.result('slots-1', { signal: AbortSignal.timeout(10_000) }), [0, 1, 2, 3, 4, 5, 6, 7, 8, 9]);
		assert.deepEqual([...running].sort(), review.map((r) => JSON.parse(r.input).in).sort());
		await k2.close();
		await k1.close();
	});

	// A process that closes while an unprotected call of a child workflow
	// runs leaves that attempt's outcome unknown. The next process under its
	// name finds it twice (driving the root, which drives the child, and the
	// child itself), and retries it once, after its backoff (issue #192). An
	// unprotected step records no intent, so it is not one that never acted
	// (ADR 0085 covers real steps only). Nor is it when the next process
	// declares the action real: the attempt started unprotected and may have
	// acted, and a real step's unknown outcome is not retried but left for
	// review (invariant 5).
	for (const after of ['unprotected', 'real'] as const)
	test(`a lost unprotected step is retried once, after its backoff (${after} in the next process)`, async () => {
		const path = join(dir, `lost-unprotected-${after}.db`);
		const backoff = 500;
		let entered!: () => void;
		const enteredP = new Promise<void>((resolve) => (entered = resolve));
		const starts: number[] = []; // held's starts in the second process
		const start = async (first: boolean) => {
			const k = new Kairo({ backend: await EmbeddedBackend.open({ store: new SQLiteStore(path), wasm, owner: 'same-process' }) });
			k.defineAction('held', { effect: first ? 'unprotected' : after, maxAttempts: 5, backoff: `${backoff}ms`, handler: async (_: string, ctx) => {
				if (first) {
					entered();
					// Runs until the process closes.
					await new Promise((resolve) => ctx.signal.addEventListener('abort', resolve, { once: true }));
					throw new Error('closed');
				}
				starts.push(Date.now());
				return 'ok';
			} });
			k.workflow('root', async (ctx, input: string) => ctx.workflow<string>('turn', input));
			k.workflow('turn', async (ctx, input: string) => ctx.call<string>('held', input));
			await k.start();
			return k;
		};
		const k1 = await start(true);
		await k1.submit('root', 'x', { id: 'lost-unprotected' });
		await enteredP;
		await k1.close();
		const opened = Date.now();
		const k2 = await start(false);
		if (after === 'real') {
			const calls = () => query(path, "SELECT status FROM kairo_run WHERE parent IN (SELECT id FROM kairo_run WHERE parent = 'lost-unprotected')");
			await waitUntil(async () => (await calls()).some((r) => r.status === 'blocked'));
			assert.equal(starts.length, 0, 'the lost attempt of a step now real was not retried');
			await k2.close();
			return;
		}
		assert.equal(await k2.result('lost-unprotected', { signal: AbortSignal.timeout(10_000) }), 'ok');
		assert.equal(starts.length, 1, 'the lost attempt was retried once');
		// The core waits the backoff from when the recovery is applied, which
		// is after the second process opened. The clock is in whole
		// milliseconds and a timer may fire a little early: 10ms is left for
		// them (unfixed, the retry came at once, a whole backoff early).
		assert.ok(starts[0] >= opened + backoff - 10, `retried ${opened + backoff - starts[0]}ms before its backoff ended`);
		await k2.close();
	});

	// A recovery of an attempt that comes late, after the next attempt
	// started, is stale: it leaves the next attempt's lease (issue #192
	// review). Without it, a process that stopped during the next attempt
	// would leave nothing for a recovery to take up.
	test('a stale recovery keeps the next attempt\'s lease', async () => {
		const path = join(dir, 'stale-recovery.db');
		const store = new SQLiteStore(path);
		const backend = await EmbeddedBackend.open({ store, wasm });
		const k = new Kairo({ backend });
		let attempts = 0;
		let second!: () => void;
		const secondP = new Promise<void>((resolve) => (second = resolve));
		let release!: () => void;
		const released = new Promise<void>((resolve) => (release = resolve));
		k.defineAction('flaky', { effect: 'unprotected', maxAttempts: 3, backoff: '1ms', handler: async () => {
			if (++attempts === 1) throw new RetryableError('the first attempt fails');
			second();
			await released;
			return 'ok';
		} });
		k.workflow('w', async (ctx) => ctx.call<string>('flaky', 'x'));
		await k.start();
		try {
			await k.submit('w', null, { id: 'stale-recovery' });
			await secondP;
			const steps = async () => (await store.expiredLeases(Number.MAX_SAFE_INTEGER, 100)).filter((l) => l.act !== 0);
			const held = await steps();
			assert.equal(held.length, 1);
			assert.equal(held[0].attempt, 2);
			// The first attempt's recovery, late.
			await (backend.runtime as any).unknownOutcome({ ...held[0], attempt: 1 });
			assert.deepEqual((await steps()).map((l) => l.attempt), [2], "the second attempt's lease after a stale recovery");
		} finally {
			release();
		}
		assert.equal(await k.result('stale-recovery', { signal: AbortSignal.timeout(10_000) }), 'ok');
		await k.close();
	});

	// In wait mode, a child workflow whose parent's replay does not reach it
	// is not driven on its own: a lost step under it wakes the root's drive,
	// not the child's (ADR 0062, decision 1; issue #193). Here the parent's
	// guard goes another way after the restart, and the child's lost call,
	// whose backoff is shorter than the guard, never runs again.
	test('a child its parent no longer reaches is not driven on its own', async () => {
		const path = join(dir, 'unreached-wait.db');
		let entered!: () => void;
		const enteredP = new Promise<void>((resolve) => (entered = resolve));
		let held = 0; // held's runs in the second process
		const start = async (first: boolean) => {
			const k = new Kairo({ backend: await EmbeddedBackend.open({ store: new SQLiteStore(path), wasm, owner: 'unreached-child-wait' }) });
			k.defineAction('held', { effect: 'unprotected', maxAttempts: 5, backoff: '1ms', handler: async (_: string, ctx) => {
				if (first) {
					entered();
					// Runs until the process closes.
					await new Promise((resolve) => ctx.signal.addEventListener('abort', resolve, { once: true }));
					throw new Error('closed');
				}
				held++;
				return 'ok';
			} });
			k.defineAction('guard', { effect: 'unprotected', handler: async (input: string) => {
				if (input !== 'as before') {
					await new Promise((resolve) => setTimeout(resolve, 200)); // longer than held's backoff
					return false;
				}
				return true;
			} });
			const guardIn = first ? 'as before' : 'changed';
			k.workflow('root', async (ctx, input: string) => ctx.workflow<string>('parent', input));
			k.workflow('parent', async (ctx, input: string) => {
				if (!(await ctx.call<boolean>('guard', guardIn))) throw new Error('went another way'); // never reaches c
				return ctx.workflow<string>('c', input);
			});
			k.workflow('c', async (ctx, input: string) => ctx.call<string>('held', input));
			await k.start();
			return k;
		};
		const k1 = await start(true);
		await k1.submit('root', 'x', { id: 'unreached-wait' });
		await enteredP;
		await k1.close();
		const k2 = await start(false);
		await assert.rejects(k2.result('unreached-wait', { signal: AbortSignal.timeout(10_000) }), WorkflowError);
		assert.equal(held, 0, "held, under the child its parent's replay never reached, ran");
		// The parent cancelled the child it did not reach before it failed (ADR 0062, decision 2).
		const unfinished = await query(path, "SELECT id, status FROM kairo_run WHERE status NOT IN ('completed', 'failed', 'cancelled')");
		assert.deepEqual(unfinished, []);
		await k2.close();
	});

	// In wait mode, the root a child's lost step wakes is driven as a
	// background drive is: a process closed while it read the root drives
	// nothing (issue #193 review).
	test('a woken root is not driven once the process closes', async () => {
		const path = join(dir, 'woken-root.db');
		// A root workflow suspended elsewhere: no process drives it.
		const k0 = await open(path, { mode: 'suspend' });
		k0.workflow('root', async (ctx) => ctx.waitFor<string>('go'));
		await k0.start();
		await assert.rejects(k0.run('root', null, { id: 'woken-root' }), Suspended);
		await k0.close();

		let armed = false;
		let entered!: () => void;
		const enteredP = new Promise<void>((resolve) => (entered = resolve));
		let release!: () => void;
		const released = new Promise<void>((resolve) => (release = resolve));
		const inner = new SQLiteStore(path);
		// Once armed, reads of the root wait until released: a store that answers late.
		const store = new Proxy(inner, {
			get(t, p) {
				if (p === 'get')
					return async (id: string) => {
						if (armed && id === 'woken-root') {
							entered();
							await released;
						}
						return t.get(id);
					};
				const v = Reflect.get(t, p, t);
				return typeof v === 'function' ? v.bind(t) : v;
			},
		});
		const backend = await EmbeddedBackend.open({ store, wasm });
		const k = new Kairo({ backend });
		let runs = 0;
		k.workflow('root', async () => {
			runs++;
			return 'driven';
		});
		await k.start();
		armed = true;
		(backend.runtime as any).wakeTree('woken-root', 'woken-root');
		await enteredP;
		const closed = k.close();
		release();
		await closed;
		assert.equal(runs, 0, "the root's function ran while the process closed");
	});

	// A process that took a workflow up closes while the workflow waits for
	// calls stopped for review: close returns, and the workflow is left to
	// go on where it is driven next (issue #116).
	test('close returns while a workflow taken up waits for review', async () => {
		const path = join(dir, 'close-review.db');
		const start = async (store: Store, hang: boolean) => {
			const k = await open(path, { store, leaseMs: 200, concurrency: 2 });
			k.defineAction('write', { effect: 'real', handler: async (n: number, ctx) => {
				if (hang) await new Promise((resolve) => ctx.signal.addEventListener('abort', resolve, { once: true }));
				return n;
			} });
			k.workflow('w', async (ctx) => Promise.all(Array.from({ length: 4 }, (_, i) => ctx.call<number>('write', i))));
			await k.start();
			return k;
		};
		const [store, state] = dying(new SQLiteStore(path));
		const k1 = await start(store, true);
		await k1.submit('w', null, { id: 'close-1' });
		await waitUntil(async () => (await query(path, "SELECT 1 FROM kairo_event e JOIN kairo_run r ON e.run = r.id WHERE r.parent = 'close-1' AND json_extract(e.body, '$.kind') = 'intent'")).length === 2);
		state.dead = true;
		const k2 = await start(new SQLiteStore(path), false);
		await waitUntil(async () => (await query(path, "SELECT 1 FROM kairo_run WHERE parent = 'close-1' AND status = 'blocked'")).length === 2);
		let timer: ReturnType<typeof setTimeout> | undefined;
		await Promise.race([
			k2.close(),
			new Promise((_, reject) => (timer = setTimeout(() => reject(new Error('close did not return')), 10_000))),
		]);
		clearTimeout(timer);
		assert.equal((await query(path, "SELECT status FROM kairo_run WHERE id = 'close-1'"))[0].status, 'running', 'left to go on');
		await k1.close();
	});

	// A process that is gone (its liveness mark taken away, as the OS does
	// when a process ends) has its workflow taken up long before its lease
	// expires, and the real call it made is not made again (ADR 0086).
	test('a gone process is taken up before its lease expires', async () => {
		const path = join(dir, 'gone.db');
		let writes = 0;
		const start = async (store: Store, hang: boolean) => {
			const k = await open(path, { store, leaseMs: 30_000 });
			k.defineAction('write', { effect: 'real', handler: async (p: string) => (writes++, `wrote ${p}`) });
			k.workflow('w', async (ctx, p: string) => {
				const w = await ctx.call<string>('write', p);
				if (hang) await new Promise(() => {}); // as a process that stops here
				return w + '!';
			});
			await k.start();
			return k;
		};
		const [store, state] = dying(new SQLiteStore(path));
		const k1 = await start(store, true);
		await k1.submit('w', 'f', { id: 'gone-1' });
		await waitUntil(async () => (await query(path, "SELECT 1 FROM kairo_run WHERE parent = 'gone-1' AND status = 'completed'")).length > 0);
		state.dead = true; // stops: its leases are not renewed
		(k1.backend as any).runtime.live.held.close(); // and its lock goes, as the OS takes it from a process that ends

		const k2 = new Kairo({ backend: await EmbeddedBackend.open({ store: new SQLiteStore(path), wasm, leaseMs: 30_000, ownerCheckMs: 100 }) });
		k2.defineAction('write', { effect: 'real', handler: async (p: string) => (writes++, `wrote ${p}`) });
		k2.workflow('w', async (ctx, p: string) => (await ctx.call<string>('write', p)) + '!');
		await k2.start();
		// Well within the 30 s lease.
		assert.equal(await k2.result('gone-1', { signal: AbortSignal.timeout(10_000) }), 'wrote f!');
		assert.equal(writes, 1, 'the real call was not made again');
		await k2.close();
		await k1.close();
	});

	// A live process (its mark held) is not taken for gone: its work stays
	// with it until its lease expires (ADR 0086).
	test('a live process is not taken for gone', async () => {
		const path = join(dir, 'live.db');
		const s1 = new SQLiteStore(path);
		const k1 = new Kairo({ backend: await EmbeddedBackend.open({ store: s1, wasm, leaseMs: 30_000 }) });
		let release!: () => void;
		const held = new Promise<void>((r) => (release = r));
		k1.defineAction('hold', { effect: 'unprotected', handler: async () => (await held, 'ok') });
		k1.workflow('w', async (ctx) => ctx.call<string>('hold'));
		await k1.start();
		await k1.submit('w', null, { id: 'live-1' });
		await waitUntil(async () => (await query(path, "SELECT 1 FROM kairo_lease WHERE run LIKE 'live-1/%'")).length > 0);
		const rt2 = (await EmbeddedBackend.open({ store: new SQLiteStore(path), wasm, leaseMs: 30_000, ownerCheckMs: 100 })).runtime as any;
		assert.equal(await rt2.checkOwners(), false, 'its owner lives');
		release();
		assert.equal(await k1.result('live-1'), 'ok');
		await rt2.close();
		await k1.close();
	});

	// A resident process that stops without closing: another one takes its
	// workflow up when its drive lease expires, and the real call it made
	// is not made again.
	test('a stopped driver is taken up', async () => {
		const path = join(dir, 'taken.db');
		let writes = 0;
		const start = async (store: Store, hang: boolean) => {
			const k = await open(path, { store, leaseMs: 200 });
			k.defineAction('write', { effect: 'real', handler: async (p: string) => (writes++, `wrote ${p}`) });
			k.workflow('w', async (ctx, p: string) => {
				const w = await ctx.call<string>('write', p);
				if (hang) await new Promise(() => {}); // as a process that stops here
				return w + '!';
			});
			await k.start();
			return k;
		};
		const [store, state] = dying(new SQLiteStore(path));
		const k1 = await start(store, true);
		await k1.submit('w', 'f', { id: 'taken-1' });
		await waitUntil(async () => (await query(path, "SELECT 1 FROM kairo_run WHERE parent = 'taken-1' AND status = 'completed'")).length > 0);
		state.dead = true; // stops: its lease is not renewed

		const k2 = await start(new SQLiteStore(path), false);
		assert.equal(await k2.result('taken-1', { signal: AbortSignal.timeout(10_000) }), 'wrote f!');
		assert.equal(writes, 1, 'the real call was not made again');
		await k2.close();
		await k1.close();
	});

	// A script that runs a workflow again right after its process died
	// waits for the dead process's lease to expire and resumes it: the
	// process is kept alive while run() waits, though nothing else holds
	// its event loop (issue #79).
	test('a run waiting for a stopped driver keeps its process alive', async () => {
		const path = join(dir, 'alive.db');
		const marks = mkdtempSync(join(dir, 'alive-'));
		const script = join(dir, 'alive.ts');
		writeFileSync(
			script,
			`import { open } from 'node:fs/promises';
import { join } from 'node:path';
import { EmbeddedBackend, Kairo, SQLiteStore } from ${JSON.stringify(pathToFileURL(join(repo, 'sdk/ts/src/index.ts')).href)};
const [hang, marks, db, wasm] = process.argv.slice(2);
const k = new Kairo({ backend: await EmbeddedBackend.open({ store: new SQLiteStore(db), wasm, leaseMs: 2000 }) });
k.defineAction('pay', { effect: 'real', handler: async () => {
	await (await open(join(marks, 'paid'), 'wx')).close(); // a second payment fails
	return 'paid';
} });
k.workflow('w', async (ctx) => {
	const paid = await ctx.call('pay');
	if (hang === 'hang') { console.log('paid'); await new Promise(() => {}); }
	return paid + '!';
});
await k.start();
console.log(JSON.stringify(await k.run('w', null, { id: 'alive-1' })));
`,
		);
		const node = (hang: string) =>
			spawn(process.execPath, ['--no-warnings', script, hang, marks, path, wasm], { stdio: ['ignore', 'pipe', 'inherit'] });
		const p1 = node('hang');
		await new Promise<void>((ok, fail) => {
			p1.stdout!.on('data', (b: Buffer) => b.toString().includes('paid') && ok());
			p1.on('exit', () => fail(new Error('the first process ended before paying')));
		});
		p1.kill('SIGKILL'); // its drive lease (2 s, longer than a start) stays until it expires
		const p2 = node('run');
		let out = '';
		p2.stdout!.on('data', (b: Buffer) => (out += b.toString()));
		const code = await new Promise<number | null>((ok) => p2.on('exit', ok));
		assert.equal(code, 0, 'run() settled before the process ended');
		assert.equal(out.trim(), '"paid!"');
		assert.deepEqual(readdirSync(marks), ['paid'], 'paid once');
	});

	// A real call whose process stopped while it ran is not run again: it
	// stops for review, and the workflow waits for it there instead of
	// failing; resolving it goes on with the answer (ADR 0058, 0066; issue #80).
	for (const how of ['resolve', 'resolveFailed'] as const) {
		test(`a blocked call waits for review in the workflow (${how})`, async () => {
			const path = join(dir, `review-${how}.db`);
			let pays = 0;
			let release!: () => void;
			const stuck = new Promise<void>((r) => (release = r));
			const start = async (store: Store, hang: boolean) => {
				const k = await open(path, { store, leaseMs: 200 });
				k.defineAction('pay', {
					effect: 'real',
					handler: async () => {
						pays++;
						if (hang) await stuck; // as a process that stops while paying
						return 'paid';
					},
				});
				k.workflow('w', async (ctx) => (await ctx.call<string>('pay')) + '!');
				await k.start();
				return k;
			};
			const [store, state] = dying(new SQLiteStore(path));
			const k1 = await start(store, true);
			await k1.submit('w', null, { id: `review-${how}` });
			await waitUntil(() => pays === 1);
			state.dead = true; // stops: its leases are not renewed

			const k2 = await start(new SQLiteStore(path), false);
			try {
				const result = k2.result(`review-${how}`, { signal: AbortSignal.timeout(10_000) });
				result.catch(() => {}); // awaited below; an early failure must not leave it unhandled
				let call = '';
				await waitUntil(async () => {
					const blocked = (await k2.children(`review-${how}`)).find((c) => c.status === 'blocked');
					call = blocked?.run_id ?? '';
					return call !== '';
				});
				// The workflow waits on: nothing is failed or cancelled meanwhile.
				assert.equal((await k2.backend.get(`review-${how}`)).status, 'running');
				if (how === 'resolve') {
					await k2.resolve(call, 'confirmed');
					assert.equal(await result, 'confirmed!');
				} else {
					await k2.resolveFailed(call, 'not paid');
					await assert.rejects(result, /not paid/);
				}
				assert.equal(pays, 1, 'the real call was not made again');
			} finally {
				await k2.close();
				release(); // its outcome is not recorded: k1's store is gone
				await k1.close();
			}
		});
	}

	// While a process drives a workflow, another one that runs it does not
	// drive it too: it waits for the result. The clock is the test's: the
	// driver's lease outlives its first period only by its renewals, and
	// the other process's sweeps see it alive whatever the machine's load
	// (issue #86).
	test('a live driver is not doubled', async () => {
		const path = join(dir, 'one.db');
		const lease = 200;
		let now = 1_000_000_000;
		let renewed = 0; // the latest lease end k1 renewed to
		let swept = 0; // the latest clock k2's sweep looked for expired leases at
		const runs: Record<string, number> = { k1: 0, k2: 0 };
		const watched = (store: Store, name: string): Store =>
			new Proxy(store, {
				get(target, prop) {
					const v = (target as any)[prop];
					if (typeof v !== 'function') return v;
					if (name === 'k1' && prop === 'renewLeases')
						return (owner: string, until: number, drives: string[]) => ((renewed = Math.max(renewed, until)), v.call(target, owner, until, drives));
					if (name === 'k2' && prop === 'expiredLeases')
						return (at: number, limit: number) => ((swept = Math.max(swept, at)), v.call(target, at, limit));
					return v.bind(target);
				},
			});
		const start = async (name: string) => {
			const backend = await EmbeddedBackend.open({ store: watched(new SQLiteStore(path), name), wasm, leaseMs: lease, now: () => now });
			const k = new Kairo({ backend });
			k.workflow('w', async (ctx) => {
				runs[name]!++;
				return ctx.waitFor<string>('go');
			});
			await k.start();
			return k;
		};
		const k1 = await start('k1');
		const k2 = await start('k2');
		await k1.submit('w', null, { id: 'one-1' });
		await waitUntil(() => runs.k1 === 1);
		const res = k2.run('w', null, { id: 'one-1' });
		// Steps shorter than the lease, three of them: past its first period.
		for (let step = 0; step < 3; step++) {
			now += 150;
			await waitUntil(() => renewed >= now + lease); // k1 is alive: it renews
			await waitUntil(() => swept >= now); // k2's sweep looks, and finds it alive
			assert.equal(runs.k2, 0, 'k2 drove it');
		}
		await k2.signal('one-1', 'go', 'went');
		assert.equal(await res, 'went');
		assert.equal(runs.k2, 0, 'k2 drove it');
		await k1.close();
		await k2.close();
	});

	// drain lets a real step that runs finish and records its outcome, and
	// starts no new step: the next process goes on from there, with
	// nothing to review and nothing run twice (issue #1).
	test('drain keeps the outcome', async () => {
		const path = join(dir, 'drain.db');
		const runs = { pay: 0, mail: 0 };
		let release!: () => void;
		const gate = new Promise<void>((r) => (release = r));
		const start = async () => {
			const k = await open(path, { leaseMs: 200 });
			k.defineAction('pay', { effect: 'real', handler: async () => (runs.pay++, await gate, 'paid') });
			k.defineAction('mail', { effect: 'real', handler: async () => (runs.mail++, 'mailed') });
			k.workflow('w', async (ctx) => {
				const p = await ctx.call<string>('pay', null);
				const m = await ctx.call<string>('mail', null);
				return `${p}, ${m}`;
			});
			await k.start();
			return k;
		};
		let k = await start();
		await k.submit('w', null, { id: 'drain-1' });
		await waitUntil(() => runs.pay === 1);
		let drained = false;
		const draining = k.drain({ signal: AbortSignal.timeout(10_000) }).then(() => {
			drained = true;
		});
		await sleep(50); // pay is held at its gate: drain cannot return before it opens
		assert.equal(drained, false, 'drained while pay runs');
		release();
		await draining;
		assert.equal(runs.mail, 0, 'a step started while draining');
		await k.close();

		k = await start();
		assert.equal(await k.run('w', null, { id: 'drain-1', signal: AbortSignal.timeout(10_000) }), 'paid, mailed');
		assert.deepEqual(runs, { pay: 1, mail: 1 });
		await k.close();
	});

	test('signals sent before their waits are received there, in order', async () => {
		const k = await open(join(dir, 'ahead.db'));
		let open_!: () => void;
		const gate = new Promise<void>((r) => (open_ = r));
		k.defineAction('gate', { effect: 'unprotected', handler: async () => (await gate, null) });
		k.workflow('w', async (ctx) => {
			await ctx.call('gate', null);
			const a = await ctx.waitFor<string>('s');
			const b = await ctx.waitFor<string>('s', { timeout: 60_000 });
			return [a, b];
		});
		await k.start();
		await assert.rejects(k.signal('nope', 's', 'x'), /no workflow/);
		await k.submit('w', null, { id: 'ahead-1' });
		for (const p of ['first', 'second']) await k.signal('ahead-1', 's', p);
		open_();
		assert.deepEqual(await k.result('ahead-1'), ['first', 'second']);
		await k.close();
	});

	// A signal sent again with its logical ID returns the first receipt, both
	// when a wait took it and when it was sent ahead of its wait: the wait's
	// outcome keeps the ID (ADR 0071; issue #102).
	test('a wait keeps the logical signal id', async () => {
		const k = await open(join(dir, 'signal-id.db'));
		let open_!: () => void;
		const gate = new Promise<void>((r) => (open_ = r));
		k.defineAction('gate', { effect: 'unprotected', handler: async () => (await gate, null) });
		k.workflow('w', async (ctx, gated: boolean) => {
			if (gated) await ctx.call('gate', null);
			const got: string[] = [];
			for (let i = 0; i < 2; i++) got.push(await ctx.waitFor<string>('s'));
			return got;
		});
		await k.start();
		const again = async (id: string, first: SignalReceipt) => {
			assert.deepEqual(await k.sendSignal(id, 's', 'a', { signalId: 'x' }), first);
			await assert.rejects(k.sendSignal(id, 's', 'other', { signalId: 'x' }), /conflicts/);
		};

		await k.submit('w', false, { id: 'sid-waiting' });
		await waitUntil(async () => (await k.children('sid-waiting')).some((c) => !finished(c)));
		const first = await k.sendSignal('sid-waiting', 's', 'a', { signalId: 'x' });
		assert.deepEqual([first.index, first.early], [0, false]);
		await again('sid-waiting', first);
		assert.equal((await k.sendSignal('sid-waiting', 's', 'b', { signalId: 'y' })).index, 1);
		assert.deepEqual(await k.result('sid-waiting'), ['a', 'b']);

		await k.submit('w', true, { id: 'sid-ahead' });
		const ahead = await k.sendSignal('sid-ahead', 's', 'a', { signalId: 'x' });
		assert.deepEqual([ahead.index, ahead.early], [0, true]);
		await again('sid-ahead', ahead);
		assert.equal((await k.sendSignal('sid-ahead', 's', 'b', { signalId: 'y' })).index, 1);
		open_();
		assert.deepEqual(await k.result('sid-ahead'), ['a', 'b']);
		await k.close();
	});

	test('signal receipts and only-if-waiting are atomic across processes', async () => {
		const path = join(dir, 'signal-receipts.db');
		const gates = new Map<string, () => void>();
		const gateStarted = new Set<string>();
		const register = (k: Kairo) => {
			k.defineAction('signal-gate', {
				effect: 'unprotected',
				handler: async (key: string) => {
					gateStarted.add(key);
					await new Promise<void>((resolve) => gates.set(key, resolve));
				},
			});
			k.workflow('signals', async (ctx, key: string) => {
				const first = await ctx.waitFor<string>('message');
				await ctx.call('signal-gate', key);
				return [first, await ctx.waitFor<string>('message')];
			});
			k.workflow('signal-race', async (ctx) => {
				await ctx.call('signal-gate', 'create');
				const first = await ctx.waitFor<string>('message');
				await ctx.call('signal-gate', 'create-after');
				return [first, await ctx.waitFor<string>('message')];
			});
		};
		const a = await open(path, { leaseMs: 50 });
		const b = await open(path, { leaseMs: 50 });
		register(a);
		register(b);
		await a.start();
		await b.start();
		const waits = async (id: string) => query(path, "SELECT id, status FROM kairo_run WHERE parent = ? AND plan = 'kairo.wait/message' ORDER BY created_at, id", id);
		const waiting = (id: string, n: number) => waitUntil(async () => {
			const rows = await waits(id);
			return rows.length === n && !['completed', 'failed', 'cancelled'].includes(rows[n - 1]?.status);
		});

		await a.submit('signals', 'only', { id: 'signal-only-1' });
		await waiting('signal-only-1', 1);
		const only = await Promise.allSettled([
			a.sendSignal('signal-only-1', 'message', 'answer-a', { onlyIfWaiting: true }),
			b.sendSignal('signal-only-1', 'message', 'answer-b', { onlyIfWaiting: true }),
		]);
		const won = only.find((r): r is PromiseFulfilledResult<SignalReceipt> => r.status === 'fulfilled');
		const lost = only.find((r): r is PromiseRejectedResult => r.status === 'rejected');
		assert.ok(won);
		assert.ok(lost?.reason instanceof NotWaitingError, `${lost?.reason}`);
		assert.deepEqual({ index: won.value.index, early: won.value.early }, { index: 0, early: false });
		await waitUntil(() => gateStarted.has('only'));
		assert.equal((await waits('signal-only-1')).length, 1, 'no answer was left for the next wait');
		gates.get('only')!();
		await waiting('signal-only-1', 2);
		assert.deepEqual(
			await a.sendSignal('signal-only-1', 'message', 'second', { onlyIfWaiting: true }).then((r) => ({ index: r.index, early: r.early })),
			{ index: 1, early: false },
		);
		const firstPayload = only[0]!.status === 'fulfilled' ? 'answer-a' : 'answer-b';
		assert.deepEqual(await a.result('signal-only-1'), [firstPayload, 'second']);
		await assert.rejects(a.sendSignal('signal-only-1', 'message', 'late', { onlyIfWaiting: true }), NotWaitingError);
		await assert.rejects(a.sendSignal('no-such-workflow', 'message', 'x', { onlyIfWaiting: true }), (e: Error) => !(e instanceof NotWaitingError) && /no workflow/.test(e.message));

		await a.submit('signals', 'early', { id: 'signal-early-1' });
		await waiting('signal-early-1', 1);
		const sent = await Promise.all([
			a.sendSignal('signal-early-1', 'message', 'early-a'),
			b.sendSignal('signal-early-1', 'message', 'early-b'),
		]);
		const ordered = sent.map((receipt, i) => ({ receipt, payload: i === 0 ? 'early-a' : 'early-b' })).sort((x, y) => x.receipt.index - y.receipt.index);
		assert.deepEqual(ordered.map((x) => ({ index: x.receipt.index, early: x.receipt.early })), [
			{ index: 0, early: false },
			{ index: 1, early: true },
		]);
		assert.notEqual(ordered[0]!.receipt.runId, ordered[1]!.receipt.runId);
		await waitUntil(() => gateStarted.has('early'));
		gates.get('early')!();
		assert.deepEqual(await a.result('signal-early-1'), ordered.map((x) => x.payload));

		await a.submit('signal-race', null, { id: 'signal-create-1' });
		await waitUntil(() => gateStarted.has('create'));
		const racing = b.sendSignal('signal-create-1', 'message', 'raced', { onlyIfWaiting: true });
		gates.get('create')!();
		let first = 'raced';
		try {
			const receipt = await racing;
			assert.deepEqual({ index: receipt.index, early: receipt.early }, { index: 0, early: false });
		} catch (e) {
			assert.ok(e instanceof NotWaitingError, `${e}`);
			await waiting('signal-create-1', 1);
			await a.sendSignal('signal-create-1', 'message', 'manual', { onlyIfWaiting: true });
			first = 'manual';
		}
		await waitUntil(() => gateStarted.has('create-after'));
		assert.equal((await waits('signal-create-1')).length, 1, 'the creation race did not leave an early signal');
		gates.get('create-after')!();
		await waiting('signal-create-1', 2);
		await a.sendSignal('signal-create-1', 'message', 'second', { onlyIfWaiting: true });
		assert.deepEqual(await a.result('signal-create-1'), [first, 'second']);

		await a.submit('signals', 'legacy', { id: 'signal-legacy-1' });
		await waiting('signal-legacy-1', 1);
		await Promise.all([
			a.signal('signal-legacy-1', 'message', 'legacy-a'),
			b.signal('signal-legacy-1', 'message', 'legacy-b'),
		]);
		await waitUntil(() => gateStarted.has('legacy'));
		assert.equal((await waits('signal-legacy-1')).length, 2);
		gates.get('legacy')!();
		assert.deepEqual((await a.result('signal-legacy-1') as string[]).sort(), ['legacy-a', 'legacy-b']);
		await a.close();
		await b.close();
	});

	test('a wait times out', async () => {
		const k = await open(join(dir, 'late.db'));
		k.workflow('w', async (ctx) => {
			try {
				return await ctx.waitFor<string>('approve', { timeout: 100 });
			} catch (e) {
				if (e instanceof TimedOutError) return 'timed out';
				throw e;
			}
		});
		await k.start();
		assert.equal(await k.run('w', null, { id: 'late-1' }), 'timed out');
		await k.close();
	});

	test("steps over an action's limit wait for a slot; starts keep to its rate", async () => {
		const k = await open(join(dir, 'limits.db'), { concurrency: 3 });
		let running = 0;
		let most = 0;
		const starts: number[] = [];
		k.defineAction('slow', {
			effect: 'unprotected',
			limit: 2,
			handler: async (n: number) => {
				most = Math.max(most, ++running);
				await sleep(20);
				running--;
				return n;
			},
		});
		k.defineAction('paced', {
			effect: 'unprotected',
			rate: 600, // one each 100ms
			handler: async (n: number) => (starts.push(performance.now()), n),
		});
		k.workflow('w', async (ctx) => {
			const slow = [0, 1, 2, 3, 4, 5].map((i) => () => ctx.call<number>('slow', i));
			const paced = [0, 1, 2].map((i) => () => ctx.call<number>('paced', i));
			const out = await ctx.parallel([...slow, ...paced]);
			return out.slice(0, 6).reduce((a, b) => a + b, 0);
		});
		await k.start();
		const began = performance.now();
		assert.equal(await k.run('w', null, { id: 'limits-1' }), 15);
		assert.ok(most <= 2, `${most} steps of slow at once`);
		starts.sort((a, b) => a - b);
		// The i-th start is not before its turn: i spacings after the workflow
		// began (a start that comes late does not fail this); 1ms for timers
		// that fire early by their rounding.
		starts.forEach((s, i) => assert.ok(s - began >= i * 100 - 1, `paced start ${i} came ${s - began}ms after the workflow began`));
		await k.close();
	});

	test('runtime destinations share actual weight and retry-after', async () => {
		const resolved: string[] = [];
		const k = await open(join(dir, 'runtime-destinations.db'), {
			destinationLimits: (destination) => (resolved.push(destination), { weightPerMinute: 60_000 }),
		});
		let runs = 0;
		let firstFinished = 0;
		let secondStarted = 0;
		k.defineAction('metered', {
			effect: 'unprotected',
			handler: async (input: string, ctx) => {
				runs++;
				if (input === 'first') {
					ctx.setWeight(10_100);
					firstFinished = performance.now();
				} else if (input === 'second') secondStarted = performance.now();
				return runs;
			},
		});
		let retryAttempts = 0;
		let retryBegan = 0;
		k.defineAction('retry-after', {
			effect: 'unprotected', maxAttempts: 2, backoff: '1ms',
			handler: async () => {
				retryAttempts++;
				if (retryAttempts === 1) {
					retryBegan = performance.now();
					throw new RetryAfterError('busy', 80);
				}
				return performance.now() - retryBegan;
			},
		});
		k.workflow('w', async (ctx) => {
			const a = await ctx.call<number>('metered', 'same', { destination: 'provider-a' });
			const b = await ctx.call<number>('metered', 'same', { destination: 'provider-b' });
			await ctx.call('metered', 'first', { destination: 'provider-a' });
			await ctx.call('metered', 'second', { destination: 'provider-a' });
			const retryDelay = await ctx.call<number>('retry-after', null, { destination: 'provider-a' });
			return { a, b, retryDelay };
		});
		await k.start();
		const out = await k.run<{ a: number; b: number; retryDelay: number }>('w', null, { id: 'runtime-destinations-1' });
		assert.notEqual(out.a, out.b, 'different destinations must have different call identities');
		assert.ok(resolved.includes('provider-a') && resolved.includes('provider-b'));
		assert.ok(secondStarted - firstFinished >= 75, `weight debt waited ${secondStarted - firstFinished}ms`);
		assert.ok(out.retryDelay >= 60, `retry-after waited ${out.retryDelay}ms`);
		await k.close();
	});

	test('shared limits pace actions across embedded runtimes', async () => {
		const path = join(dir, 'shared-limits.db');
		const starts: number[] = [];
		const make = async () => {
			const k = await open(path);
			k.defineAction('shared-scope', { effect: 'unprotected', destination: 'provider', sharedLimits: true, handler: async () => null });
			k.defineAction('limited', { effect: 'unprotected', destination: 'provider', rate: 600, handler: async () => (starts.push(performance.now()), null) });
			k.workflow('shared', async (ctx) => ctx.call('limited'));
			await k.start();
			return k;
		};
		const [a, b] = await Promise.all([make(), make()]);
		await Promise.all([a.run('shared', null, { id: 'shared-a' }), b.run('shared', null, { id: 'shared-b' })]);
		starts.sort((x, y) => x - y);
		assert.ok(starts[1]! - starts[0]! >= 90, `shared starts were only ${starts[1]! - starts[0]!}ms apart`);
		await Promise.all([a.close(), b.close()]);
	});

	test('submit, result and list', async () => {
		const k = await open(join(dir, 'list.db'));
		k.workflow('double', async (_ctx, n: number) => 2 * n);
		k.workflow('other', async () => null);
		k.workflow('parent', async (ctx, n: number) => ctx.workflow<number>('double', n));
		await k.start();
		const ids = ['list-1', 'list-2', 'list-3'];
		for (const [i, id] of ids.entries()) assert.equal(await k.submit('double', i, { id, meta: { user: id } }), id);
		await k.run('other', null, { id: 'other-1' });
		assert.equal(await k.run('parent', 5, { id: 'parent-1' }), 10);
		for (const [i, id] of ids.entries()) assert.equal(await k.result(id), 2 * i);
		const all = await k.list({ workflow: 'double' });
		assert.equal(all.length, 3, 'the child workflow of parent-1 is not a root');
		for (const [i, r] of all.entries()) {
			assert.equal(r.run_id, ids[i]);
			assert.equal(r.workflow, 'double');
			assert.deepEqual(r.meta, { user: ids[i] });
			assert.equal(r.status, 'completed');
			assert.ok(r.createdAt! > 0 && r.updatedAt! >= r.createdAt!);
		}
		const page = await k.list({ workflow: 'double', after: all[0]!.run_id, limit: 1 });
		assert.deepEqual(page.map((r) => r.run_id), ['list-2']);
		assert.equal((await k.list()).length, 5);
		assert.equal((await k.list({ status: 'completed', since: new Date(all[0]!.createdAt!) })).length, 5);
		assert.equal((await k.list({ until: all[0]!.createdAt! })).length, 0);
		await k.close();
	});

	// An action's retryable failures are retried up to its maxAttempts, its
	// backoff apart; a call that fails is a CallError, a workflow that fails
	// a WorkflowError.
	test('retries and typed errors', async () => {
		const k = await open(join(dir, 'retry.db'));
		const runs = { flaky: 0, broken: 0 };
		k.defineAction('flaky', {
			effect: 'unprotected',
			maxAttempts: 5,
			backoff: '1ms',
			handler: async () => {
				if (++runs.flaky < 5) throw new RetryableError('busy');
				return runs.flaky;
			},
		});
		k.defineAction('broken', {
			effect: 'unprotected',
			maxAttempts: 5,
			handler: async () => {
				runs.broken++;
				throw new Error('no such file');
			},
		});
		k.workflow('w', async (ctx) => {
			const n = await ctx.call<number>('flaky');
			const e = await ctx.call('broken').then(() => undefined, (e: unknown) => e);
			if (!(e instanceof CallError) || e.action !== 'broken' || e.status !== 'failed' || !e.message.includes('no such file')) {
				throw new Error(`not the CallError: ${e}`);
			}
			await ctx.call('broken', 1);
			return n;
		});
		await k.start();
		const e = await k.run('w', null, { id: 'retry-1' }).then(() => undefined, (e: unknown) => e);
		assert.ok(e instanceof WorkflowError, `${e}`);
		assert.equal(e.id, 'retry-1');
		assert.match(e.message, /no such file/);
		assert.equal(runs.flaky, 5);
		assert.equal(runs.broken, 2, 'a failure not retryable: once each');
		await k.close();
	});

	test('a transient store error retries the workflow without recording failure', async () => {
		const path = join(dir, 'store-retry.db');
		const [store, state] = failingOnce(new SQLiteStore(path), 'store-retry-1');
		// The clock is the test's: a lease expires when the test moves it,
		// not because a loaded machine renewed it late (issue #84).
		let now = Date.now();
		const expire = () => (now += 100); // past every lease (50 ms) taken so far
		const k = new Kairo({ backend: await EmbeddedBackend.open({ store, wasm, leaseMs: 50, now: () => now }) });
		const runs = { first: 0, second: 0, workflow: 0, explicit: 0 };
		let armed = false;
		k.defineAction('first', { effect: 'real', handler: async () => (runs.first++, 'one') });
		k.defineAction('second', { effect: 'unprotected', handler: async () => (runs.second++, 'two') });
		k.workflow('store-retry', async (ctx) => {
			runs.workflow++;
			const a = await ctx.call<string>('first');
			if (!armed) {
				armed = true;
				state.fail = true;
			}
			return a + await ctx.call<string>('second');
		});
		k.workflow('explicit-retry', async () => {
			if (++runs.explicit === 1) throw new WorkflowRetryError('try later');
			return 'ok';
		});
		await k.start();
		const retried = k.run('store-retry', null, { id: 'store-retry-1' });
		// The failure was injected and the drive gave it up: its lease expires.
		// The clock moves only after the hand-over, whose expiry is read from
		// the clock (issue #99).
		await waitUntil(() => state.handed.has('store-retry-1'));
		expire();
		assert.equal(await retried, 'onetwo');
		assert.deepEqual({ first: runs.first, second: runs.second }, { first: 1, second: 1 });
		assert.ok(runs.workflow >= 2);
		assert.equal((await k.backend.get('store-retry-1')).status, 'completed');
		const explicit = k.run('explicit-retry', null, { id: 'explicit-retry-1' });
		await waitUntil(() => state.handed.has('explicit-retry-1'));
		expire();
		assert.equal(await explicit, 'ok');
		assert.equal(runs.explicit, 2);
		await k.close();
	});

	// A drive whose workflow gives up with WorkflowRetryError is replayed
	// once the test moves its clock past the lease (ADR 0063).
	const replayed = async (name: string, observe?: (o: Observation) => void, slow = false) => {
		const sqlite = new SQLiteStore(join(dir, name));
		// slow: each read and write takes a turn of the event loop, as over
		// a network (SQLite here answers at once).
		const base: Store = slow
			? new Proxy(sqlite, {
					get(target, prop) {
						const v = (target as any)[prop];
						if (typeof v !== 'function') return v;
						if (prop !== 'get' && prop !== 'withRun') return v.bind(target);
						return async (...args: unknown[]) => {
							await new Promise((r) => setTimeout(r, 2));
							return v.apply(target, args);
						};
					},
				})
			: sqlite;
		const [store, state] = failingOnce(base, 'none');
		let now = Date.now();
		const k = new Kairo({ backend: await EmbeddedBackend.open({ store, wasm, leaseMs: 50, now: () => now }), ...(observe ? { observe } : {}) });
		// Waits until id's drive was handed over, calls then, and moves the clock.
		const expire = async (id: string, then?: () => void) => {
			await waitUntil(() => state.handed.has(id));
			state.handed.delete(id);
			then?.();
			now += 100;
		};
		return { k, expire };
	};

	// A replay that makes a real call it did not make before, while the
	// call it made then is not reached, stops before the new call runs:
	// nothing is made, no outcome is recorded even if the workflow catches
	// the error, and it goes on once code that replays as it first ran
	// drives it (ADR 0084).
	test('a replay that leaves its record stops before a real call', async () => {
		const stuck: string[] = [];
		const { k, expire } = await replayed('diverged.db', (o) => {
			if (o.kind === 'run.stuck') stuck.push(o.error ?? '');
		});
		const paid: number[] = [];
		let amount = 1;
		let drives = 0;
		k.defineAction('pay', { effect: 'real', handler: async (n: number) => (paid.push(n), 'paid') });
		k.workflow('w', async (ctx) => {
			try {
				await ctx.call('pay', amount); // from outside the record
			} catch {} // even caught, it stops
			if (++drives === 1) throw new WorkflowRetryError('replay me');
			return 'done';
		});
		await k.start();
		const result = k.run('w', null, { id: 'diverged-1' });
		await expire('diverged-1', () => (amount = 2));
		await waitUntil(() => stuck.some((e) => e.includes('left its record')));
		assert.deepEqual(paid, [1]);
		assert.ok(!finished(await k.backend.get('diverged-1')));
		await expire('diverged-1', () => (amount = 1));
		assert.equal(await result, 'done');
		assert.deepEqual(paid, [1]);
		await k.close();
	});

	// Calls made at once are not judged before the function can go no
	// further: a new real call waits while another recorded one is still
	// to be reached (ADR 0084, decision 2).
	test('calls made at once are not taken for a divergence', async () => {
		const { k, expire } = await replayed('at-once.db', undefined, true);
		const calls: string[] = [];
		let drives = 0;
		k.defineAction('act', { effect: 'real', handler: async (what: string) => (calls.push(what), what) });
		k.defineAction('look', { effect: 'unprotected', handler: async (what: string) => what });
		k.workflow('w', async (ctx) => {
			const first = ++drives === 1;
			let bDone!: () => void;
			const b = new Promise<void>((r) => (bDone = r));
			await Promise.all([
				(async () => {
					await ctx.call('act', 'a1');
					if (first) {
						await b; // the record has b1 when the drive is given up
						throw new WorkflowRetryError('replay me');
					}
					await ctx.call('act', 'a2'); // new, while b1 may not be reached yet
				})(),
				(async () => {
					for (const step of ['b0', 'b0.1', 'b0.2']) await ctx.call('look', step);
					await ctx.call('act', 'b1');
					bDone();
				})(),
			]);
			return 'done';
		});
		await k.start();
		const result = k.run('w', null, { id: 'at-once-1' });
		await expire('at-once-1');
		assert.equal(await result, 'done');
		assert.deepEqual(calls.sort(), ['a1', 'a2', 'b1']);
		await k.close();
	});

	// observe is told of runs that start and settle and of steps' attempts;
	// an observer that throws does not stop the runtime.
	test('observe', async () => {
		const seen: Observation[] = [];
		const logged: string[] = [];
		const k = await open(join(dir, 'observe.db'), {
			logger: { warn: (msg) => logged.push(msg), error: (msg) => logged.push(msg) },
			observe: (o) => {
				seen.push(o);
				if (o.kind === ObservationKind.stepStarted && o.action === 'boom') throw new Error('an observer that throws does not stop the runtime');
			},
		});
		let flaky = 0;
		k.defineAction('flaky', {
			effect: 'unprotected',
			backoff: '1ms',
			handler: async () => {
				if (++flaky === 1) throw new RetryableError('busy');
				return 'ok';
			},
		});
		k.defineAction('boom', { effect: 'unprotected', handler: async () => 'b' });
		k.workflow('w', async (ctx) => (await ctx.call<string>('flaky')) + (await ctx.call<string>('boom')));
		await k.start();
		assert.equal(await k.run('w', null, { id: 'obs-1' }), 'okb');
		await k.close();
		const got = seen.map((o) => {
			assert.ok(o.at > 0, `no time: ${JSON.stringify(o)}`);
			switch (o.kind) {
				case ObservationKind.runStarted:
					return `start ${o.plan} ${o.workflow ?? ''}`;
				case ObservationKind.runSettled:
					return `settled ${o.plan} ${o.status}`;
				case ObservationKind.stepStarted:
					return `step ${o.action} ${o.attempt}`;
				case ObservationKind.stepFinished:
					return `step ${o.action} ${o.attempt} ${o.status} ${o.error ?? ''}`;
			}
		});
		assert.deepEqual(got, [
			'start kairo.workflow w',
			'start kairo.call/flaky ',
			'step flaky 1',
			'step flaky 1 retryable busy',
			'step flaky 2',
			'step flaky 2 ok ',
			'settled kairo.call/flaky completed',
			'start kairo.call/boom ',
			'step boom 1',
			'step boom 1 ok ',
			'settled kairo.call/boom completed',
			'settled kairo.workflow completed',
		]);
		assert.deepEqual(logged, ['kairo: the observer threw']);
	});

	// A run goes on with the version it started with; new runs start with
	// the current one; a process without a run's version leaves it (ADR 0060).
	test('versions are pinned', async () => {
		const path = join(dir, 'versions.db');
		const runs: Record<string, number> = {};
		const start = async (...versions: string[]) => {
			const k = await open(path, { leaseMs: 100 });
			versions.forEach((v, i) =>
				k.workflow(
					'w',
					async (ctx) => {
						runs[v] = (runs[v] ?? 0) + 1;
						return `${v}:${await ctx.waitFor<string>('go')}`;
					},
					{ version: v, draining: i < versions.length - 1 },
				),
			);
			await k.start();
			return k;
		};
		const k1 = await start('1');
		await k1.submit('w', null, { id: 'ver-1' });
		await waitUntil(() => runs['1'] === 1);
		await k1.close(); // its drive lease is left expired

		// Only version 2 here: it does not drive ver-1.
		const k2 = await start('2');
		await k2.tick(); // takes up ver-1's lease, as a sweep does
		assert.equal(runs['2'] ?? 0, 0, 'version 2 drove a version 1 run');
		await k2.close();

		const k3 = await start('1', '2');
		await k3.signal('ver-1', 'go', 'x');
		assert.equal(await k3.result('ver-1', { signal: AbortSignal.timeout(10_000) }), '1:x');
		await k3.submit('w', null, { id: 'ver-2' });
		await k3.signal('ver-2', 'go', 'y');
		assert.equal(await k3.result('ver-2', { signal: AbortSignal.timeout(10_000) }), '2:y');
		assert.equal((await k3.backend.get('ver-1')).version, '1');
		assert.equal((await k3.backend.get('ver-2')).version, '2');
		await k3.close();

		const bad = await open(join(dir, 'versions-bad.db'));
		bad.workflow('w', async () => null, { version: '1' });
		bad.workflow('w', async () => null, { version: '2' });
		await assert.rejects(bad.start(), /2 current versions/);
		await bad.close();
	});

	// An action's settings change while a call of it waits to retry: the
	// call goes on under the new ones (it used to stop for good).
	test('settings change under a call', async () => {
		const path = join(dir, 'settings.db');
		let attempts = 0;
		const start = async (timeout?: string) => {
			const k = await open(path, { mode: 'suspend' });
			k.workflow('w', async (ctx) => ctx.call<string>('a'));
			k.defineAction('a', {
				effect: 'unprotected',
				backoff: '50ms',
				...(timeout ? { timeout } : {}),
				handler: async () => {
					if (++attempts === 1) throw new RetryableError('busy');
					return 'ok';
				},
			});
			await k.start();
			return k;
		};
		let k = await start();
		await assert.rejects(k.run('w', null, { id: 'set-1' }), Suspended);
		await k.close();
		k = await start('1m'); // a deploy changed its settings
		await waitUntil(async () => {
			await k.tick();
			return finished(await k.backend.get('set-1'));
		});
		assert.equal(await k.run('w', null, { id: 'set-1' }), 'ok');
		await k.close();
	});

	// A real attempt is out when its action is changed to unprotected: the
	// call does not go on under the new settings (it would be retried on its
	// unknown outcome); tick goes on with the others; resolveFailed settles it.
	test('an effect is not weakened', async () => {
		const path = join(dir, 'weakened.db');
		const stuck: string[] = [];
		const start = async (mode: 'wait' | 'suspend', effect: 'real' | 'unprotected') => {
			const k = await open(path, {
				mode,
				leaseMs: 100,
				logger: { warn: () => {}, error: () => {} },
				observe: (o) => {
					if (o.kind === ObservationKind.runStuck) stuck.push(o.error ?? '');
				},
			});
			k.defineAction('pay', {
				effect,
				handler: async (_i, ctx) => {
					// The process stops while it runs.
					await new Promise((res) => ctx.signal.addEventListener('abort', res, { once: true }));
					throw new Error('stopped');
				},
			});
			k.workflow('w', async (ctx) => {
				try {
					await ctx.call<string>('pay');
					return 'paid';
				} catch (e) {
					if (e instanceof CallError) return `resolved: ${e.error}`;
					throw e;
				}
			});
			k.workflow('nap', async (ctx) => {
				await ctx.sleep(200);
				return 'rested';
			});
			await k.start();
			return k;
		};
		// A resident process: pay's real attempt is out (its intent recorded)
		// when it stops; nap's timer is in the store.
		let k = await start('wait', 'real');
		for (const w of ['w', 'nap']) await k.submit(w, null, { id: `${w}-1` });
		let call = '';
		await waitUntil(async () => {
			call = (await children(path, 'w-1'))[0] ?? '';
			const nap = (await children(path, 'nap-1'))[0];
			return call !== '' && !!nap && (await query(path, 'SELECT 1 FROM kairo_timer WHERE run = ?', nap)).length > 0;
		});
		await k.close();

		k = await start('suspend', 'unprotected'); // a deploy made pay unprotected
		// Ticks, as a scheduler's, until nap's timer has fired and nap has
		// finished, and pay's call (its lease expired) was found stuck.
		await waitUntil(async () => {
			await k.tick();
			return finished(await k.backend.get('nap-1')) && stuck.some((e) => e.includes(EFFECT_WEAKENED));
		});
		assert.equal(await k.run('nap', null, { id: 'nap-1' }), 'rested', 'the other run did not go on');
		assert.ok(stuck.some((e) => e.includes(EFFECT_WEAKENED)), `stuck: ${stuck}`);
		assert.ok(!finished(await k.backend.get(call)), 'the call went on');
		await k.resolveFailed(call, 'not paid');
		assert.match(await k.run('w', null, { id: 'w-1' }), /not paid/);
		await k.close();
	});

	// A child workflow goes on with the version it started with: a process
	// that has its parent's version but not the child's leaves both, without
	// failing the parent; one with both finishes them (ADR 0060).
	test("a child's version not here", async () => {
		const path = join(dir, 'child-version.db');
		const runs: Record<string, number> = {};
		const add = (k: string) => (runs[k] = (runs[k] ?? 0) + 1);
		const start = async (...childVersions: string[]) => {
			const k = await open(path, { leaseMs: 100 });
			k.workflow('parent', async (ctx) => {
				add('parent');
				return ctx.workflow<string>('child', null);
			});
			childVersions.forEach((v, i) =>
				k.workflow(
					'child',
					async (ctx) => {
						add(`child ${v}`);
						return `${v}:${await ctx.waitFor<string>('go')}`;
					},
					{ version: v, draining: i < childVersions.length - 1 },
				),
			);
			await k.start();
			return k;
		};
		let k = await start('1');
		await k.submit('parent', null, { id: 'fam-1' });
		let child = '';
		await waitUntil(async () => {
			child = (await children(path, 'fam-1'))[0] ?? '';
			return child !== '' && runs['child 1'] === 1;
		});
		await k.close();

		k = await start('2'); // the parent's version, not the child's
		await waitUntil(() => (runs.parent ?? 0) >= 2); // it took the parent up
		assert.ok(!finished(await k.backend.get('fam-1')), 'the parent ended without its child\'s version');
		assert.equal(runs['child 2'] ?? 0, 0, 'version 2 drove a version 1 child');
		await k.close();

		k = await start('1', '2');
		await k.signal(child, 'go', 'x');
		assert.equal(await k.result('fam-1', { signal: AbortSignal.timeout(10_000) }), '1:x');
		await k.close();
	});
});

// The same on PostgreSQL (KAIRO_SDK_PG_DSN, and KAIRO_SDK_PG_MODULE where
// "pg" is installed): the drive lease's claim and hand-off, signals sent
// ahead, and listing, in its SQL.
const dsn = process.env.KAIRO_SDK_PG_DSN;
const pgDir = process.env.KAIRO_SDK_PG_MODULE;
describe('driving workflows on PostgreSQL (ADR 0059)', { skip: !hasGo || !dsn || !pgDir }, () => {
	let pool: any;
	const prefix = `kd${process.pid}_`;
	before(() => {
		const pg = createRequire(join(pgDir!, 'x.js'))('pg');
		pool = new pg.Pool({ connectionString: dsn, max: 8 });
	});
	after(async () => {
		for (const t of ['run', 'event', 'timer', 'lease', 'rate']) await pool.query(`DROP TABLE IF EXISTS ${prefix}${t}`);
		await pool.end();
	});
	const pgStore = () => new PostgresStore(pool, { prefix });

	// A process whose session ended (its advisory lock gone with it) has its
	// workflow taken up long before its lease expires; the real call it
	// made is not made again (ADR 0086).
	test('a gone process is taken up before its lease expires', async () => {
		let writes = 0;
		const start = async (store: Store, hang: boolean, ownerCheckMs?: number) => {
			const k = new Kairo({ backend: await EmbeddedBackend.open({ store, wasm, leaseMs: 30_000, ...(ownerCheckMs ? { ownerCheckMs } : {}) }) });
			k.defineAction('write', { effect: 'real', handler: async (p: string) => (writes++, `wrote ${p}`) });
			k.workflow('w', async (ctx, p: string) => {
				const w = await ctx.call<string>('write', p);
				if (hang) await new Promise(() => {});
				return w + '!';
			});
			await k.start();
			return k;
		};
		const [store, state] = dying(pgStore());
		const k1 = await start(store, true);
		await k1.submit('w', 'f', { id: 'gone-pg' });
		await waitUntil(async () => (await k1.children('gone-pg')).some((c) => c.status === 'completed'));
		state.dead = true;
		// Its session ends, as with its process.
		const live = (k1.backend as any).runtime.live;
		const pid = (await live.client.query('SELECT pg_backend_pid() AS pid')).rows[0].pid;
		await pool.query('SELECT pg_terminate_backend($1)', [pid]);
		const k2 = await start(pgStore(), false, 100);
		assert.equal(await k2.result('gone-pg', { signal: AbortSignal.timeout(10_000) }), 'wrote f!');
		assert.equal(writes, 1);
		await k2.close();
		await k1.close();
	});

	test('a stopped driver is taken up', async () => {
		let writes = 0;
		const start = async (store: Store, hang: boolean) => {
			const k = await open('', { store, leaseMs: 200 });
			k.defineAction('write', { effect: 'real', handler: async (p: string) => (writes++, `wrote ${p}`) });
			k.workflow('w', async (ctx, p: string) => {
				const w = await ctx.call<string>('write', p);
				if (hang) await new Promise(() => {});
				return w + '!';
			});
			await k.start();
			return k;
		};
		const [store, state] = dying(pgStore());
		const k1 = await start(store, true);
		await k1.submit('w', 'f', { id: 'taken-pg' });
		await waitUntil(() => writes === 1);
		// The write's outcome recorded: otherwise the real call would stop
		// for review when its lease expires (issue #89).
		await waitUntil(async () => (await k1.children('taken-pg')).some((c) => c.status === 'completed'));
		state.dead = true;
		const k2 = await start(pgStore(), false);
		assert.equal(await k2.result('taken-pg', { signal: AbortSignal.timeout(10_000) }), 'wrote f!');
		assert.equal(writes, 1);
		await k2.close();
		await k1.close();
	});

	test('signals ahead, submit, result and list', async () => {
		const k = await open('', { store: pgStore() });
		let open_ = false;
		k.defineAction('gate', { effect: 'unprotected', handler: async () => (await waitUntil(() => open_), null) });
		k.workflow('ahead', async (ctx) => {
			await ctx.call('gate', null);
			return [await ctx.waitFor<string>('s'), await ctx.waitFor<string>('s', { timeout: 60_000 })];
		});
		await k.start();
		try {
			for (const id of ['pg-1', 'pg-2']) await k.submit('ahead', null, { id, meta: { user: id } });
			for (const id of ['pg-1', 'pg-2']) for (const p of ['first', 'second']) await k.signal(id, 's', `${id} ${p}`);
			open_ = true;
			for (const id of ['pg-1', 'pg-2']) assert.deepEqual(await k.result(id), [`${id} first`, `${id} second`]);
			const all = await k.list({ workflow: 'ahead' });
			assert.deepEqual(all.map((r) => [r.run_id, r.meta]), [['pg-1', { user: 'pg-1' }], ['pg-2', { user: 'pg-2' }]]);
			assert.deepEqual((await k.list({ workflow: 'ahead', after: 'pg-1' })).map((r) => r.run_id), ['pg-2']);
		} finally {
			open_ = true;
			await k.close();
		}
	});
});
