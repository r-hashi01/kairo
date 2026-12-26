// The renewals of the leases this process holds (issue #280): one at a time,
// none queued behind a slow one, none left once close has returned, and
// never an earlier end than a lease has. The interval's ticks are the test's
// (mock timers) and the store's answers are held, so nothing here depends on
// how fast the machine is. SQLite, and for what the store writes PostgreSQL
// (KAIRO_SDK_PG_DSN, and KAIRO_SDK_PG_MODULE where "pg" is installed); needs
// go (to build kairo.wasm from this repository).

import assert from 'node:assert/strict';
import { spawnSync } from 'node:child_process';
import { mkdtempSync, rmSync } from 'node:fs';
import { createRequire } from 'node:module';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import { after, before, describe, test, type TestContext } from 'node:test';

import { Embedded } from './embedded.ts';
import { PostgresStore, SQLiteStore, type Store } from './store.ts';

const repo = resolve(import.meta.dirname, '../../..');
const dir = mkdtempSync(join(tmpdir(), 'kairo-renewal-'));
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

// What the runtime leaves (a step cut off by close) does not keep the
// process: a test that waits does.
const alive = setInterval(() => {}, 1000);

after(() => {
	clearInterval(alive);
	rmSync(dir, { recursive: true, force: true });
});

const LEASE = 30_000;
const EVERY = LEASE / 3;

/** Many turns of the event loop: whatever is not held goes as far as it can. */
async function turns(): Promise<void> {
	for (let i = 0; i < 100; i++) await new Promise((r) => setImmediate(r));
}

/** A renewal the store was asked for, answered when the test says. */
interface Asked {
	until: number;
	/** Writes it, as asked. */
	write(): Promise<void>;
	fail(e: Error): Promise<void>;
}

/** A runtime whose renewals the test ticks and answers. */
class Held {
	/** The renewals the store has not answered yet. */
	readonly open: Asked[] = [];
	/** How many it was asked for. */
	asked = 0;
	/** Throws instead of answering, once. */
	broken?: Error;
	now = 1_000_000_000;
	rt!: Embedded;
	readonly warned: string[] = [];
	private readonly ends: (() => void)[] = [];

	private readonly t: TestContext;
	readonly inner: Store;

	constructor(t: TestContext, inner: Store) {
		this.t = t;
		this.inner = inner;
	}

	async start(): Promise<this> {
		this.t.mock.timers.enable({ apis: ['setInterval'] });
		const store = new Proxy(this.inner, {
			get: (target, prop) => {
				const v = Reflect.get(target, prop, target) as unknown;
				if (typeof v !== 'function') return v;
				if (prop !== 'renewLeases') return v.bind(target);
				return (owner: string, until: number, drives: string[]) => {
					this.asked++;
					if (this.broken) {
						const e = this.broken;
						this.broken = undefined;
						throw e;
					}
					return new Promise<void>((resolve, reject) => {
						const answer = async (f: () => unknown) => {
							this.open.splice(this.open.indexOf(a), 1);
							await f();
							await turns();
						};
						const a: Asked = {
							until,
							write: () => answer(() => target.renewLeases(owner, until, drives).then(resolve, reject)),
							fail: (e) => answer(() => reject(e)),
						};
						this.open.push(a);
					});
				};
			},
		});
		const logger = { warn: (msg: string) => void this.warned.push(msg), error() {} };
		this.rt = await Embedded.open({ store, wasm, leaseMs: LEASE, now: () => this.now, logger });
		this.rt.registerActions([{ action: 'long', effect: 'unprotected' }], (_, { signal }) => new Promise((r) => {
			const end = () => r({ output: null });
			signal.addEventListener('abort', end);
			this.ends.push(end);
		}));
		this.rt.registerPlan({ name: 'p', root: { kind: 'step', id: 'long', action: 'long' } });
		return this;
	}

	/** Starts run id's step, which runs until endStep. */
	async step(id: string): Promise<void> {
		const running = this.ends.length;
		await this.rt.run('p', null, { runId: id });
		while (this.ends.length === running) await turns();
	}

	/** Ends the step that has run longest, and waits for its run to settle. */
	async endStep(id: string): Promise<void> {
		this.ends.shift()!();
		await this.rt.wait(id);
		await turns();
	}

	/** n of the interval's ticks pass. */
	async ticks(n: number): Promise<void> {
		for (let i = 0; i < n; i++) {
			this.now += EVERY;
			this.t.mock.timers.tick(EVERY);
			await turns();
		}
	}
}

const sqlite = (name: string) => new SQLiteStore(join(dir, `${name}.db`));

describe('lease renewals', { skip: !hasGo }, () => {
	test('one at a time: what came due behind a slow one is one more, for now', async (t) => {
		const h = await new Held(t, sqlite('slow')).start();
		await h.step('a');
		await h.ticks(1);
		assert.equal(h.asked, 1);
		await h.ticks(20);
		assert.equal(h.asked, 1, 'renewals were sent while one was under way');
		await h.open[0]!.write();
		assert.equal(h.asked, 2, 'the ticks that passed ask for one more');
		assert.equal(h.open[0]!.until, h.now + LEASE, 'it renews from now, not from when it came due');
		await h.open[0]!.write();
		assert.equal(h.asked, 2, 'nothing more was queued');
		await h.ticks(1);
		assert.equal(h.asked, 3, 'the next tick renews as ever');
		await h.open[0]!.write();
		await h.rt.close();
	});

	test('one at a time, though the steps they are for end and others start meanwhile', async (t) => {
		const h = await new Held(t, sqlite('restart')).start();
		await h.step('a');
		await h.ticks(1);
		for (const [ended, next] of [['a', 'b'], ['b', 'c'], ['c', 'd']] as const) {
			await h.endStep(ended); // nothing runs: the interval stops
			await h.step(next); // and starts anew
			await h.ticks(2);
		}
		assert.equal(h.asked, 1, 'a renewal was sent while one was under way');
		await h.open[0]!.write();
		assert.equal(h.asked, 2);
		await h.open[0]!.write();
		await h.rt.close();
	});

	test('a renewal that came due is dropped once nothing runs here', async (t) => {
		const h = await new Held(t, sqlite('idle')).start();
		await h.step('a');
		await h.ticks(3);
		await h.endStep('a');
		await h.open[0]!.write();
		assert.equal(h.asked, 1, 'renewed for no work');
		await h.rt.close();
	});

	test('a renewal that failed is followed by the next', async (t) => {
		const h = await new Held(t, sqlite('failed')).start();
		await h.step('a');
		await h.ticks(1);
		await h.open[0]!.fail(new Error('connection reset'));
		assert.deepEqual(h.warned, ['kairo: renewing leases']);
		assert.equal(h.asked, 1, 'the next is at the next tick');
		await h.ticks(1);
		assert.equal(h.asked, 2);
		await h.ticks(1); // one comes due behind it
		await h.open[0]!.fail(new Error('connection reset'));
		assert.equal(h.asked, 3, 'the one that came due is sent though this one failed');
		await h.open[0]!.write();
		// A store that throws, not rejects.
		h.broken = new Error('not open');
		await h.ticks(1);
		assert.equal(h.warned.length, 3);
		await h.ticks(1);
		assert.equal(h.asked, 5);
		await h.open[0]!.write();
		await h.rt.close();
	});

	test('close waits for the one under way, and none follows it', async (t) => {
		const h = await new Held(t, sqlite('close')).start();
		await h.step('a');
		await h.ticks(5); // one under way, and one due behind it
		let closed = false;
		const closing = h.rt.close().then(() => (closed = true));
		await turns();
		assert.equal(closed, false, 'close returned with a renewal under way');
		await h.open[0]!.write();
		await closing;
		await h.ticks(5);
		assert.equal(h.asked, 1, 'renewed after close');
	});
});

/** A lease taken while a renewal is under way ends later than the renewal says: it keeps its end. */
function keepsLaterEnds(label: string, open: () => Store, skip: boolean): void {
	test(`a slow renewal does not shorten a lease taken after it was sent (${label})`, { skip }, async (t) => {
		const h = await new Held(t, open()).start();
		const ends = async () => Object.fromEntries((await h.inner.expiredLeases(Number.MAX_SAFE_INTEGER, 10)).map((l) => [l.run, l.until]));
		const began = h.now;
		await h.step('a');
		await h.ticks(1);
		const late = h.open[0]!;
		// Taken within a lease period of the start: no sweep takes part.
		await h.ticks(1);
		await h.step('b');
		assert.deepEqual(await ends(), { a: began + LEASE, b: h.now + LEASE });
		assert.ok(late.until < h.now + LEASE);
		await late.write();
		assert.deepEqual(await ends(), { a: late.until, b: h.now + LEASE }, 'a is extended, and b keeps its end');
		await h.open[0]!.write(); // the one that came due meanwhile
		assert.deepEqual(await ends(), { a: h.now + LEASE, b: h.now + LEASE });
		await h.rt.close();
	});
}

keepsLaterEnds('SQLite', () => sqlite('later'), !hasGo);

const dsn = process.env.KAIRO_SDK_PG_DSN;
const pgDir = process.env.KAIRO_SDK_PG_MODULE;
const withPg = hasGo && !!dsn && !!pgDir;
const prefix = `kn${process.pid}_`;
let pool: any;
if (withPg) {
	pool = new (createRequire(join(pgDir!, 'x.js'))('pg').Pool)({ connectionString: dsn, max: 8 });
	after(async () => {
		for (const t of ['run', 'counter', 'event', 'timer', 'lease', 'rate']) await pool.query(`DROP TABLE IF EXISTS ${prefix}${t}`);
		await pool.end();
	});
}
keepsLaterEnds('PostgreSQL', () => new PostgresStore(pool, { prefix }), !withPg);
