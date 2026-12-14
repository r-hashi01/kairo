// The SDK generation model (scripts/qualification/tla/SdkGeneration.tla) on
// the TypeScript runtime, in suspend mode, with an unprotected action: the
// same replay as sdk/go/generation_model_test.go
// (TestSDKGenerationQualificationModel), on the TLC traces it reads
// (sdk/testdata/models/generation/). Its environment operations are applied:
//
//	cancel           the application cancels w (run 1)
//	remove           kept long enough, run 1's finished tree is removed
//	submit B         B runs w again (run 2) under a version A has not; its
//	                 handler runs the call's attempt
//	stop B           B closes, its handler with it
//	late-outcome A   A's handler of run 1 returns, late
//	sweep A          the leases B left expire; A's sweep runs
//	resume-drive A   A's drive of run 1 goes on: a drive of w of run 1's
//	                 generation, holding its drive lease's token
//	complete B       B's handler returns
//
// After each of A's operations (what A holds of run 1), the model's
// invariants hold, as observed in the store:
//
//	LateWorkChangesNoOtherRun   no row of another run of the id (its status,
//	AdvanceOnlyReached          its events, its leases and timers) changes
//	NoRunMadeByAnEarlierDrive   no run is made
//
// Only with KAIRO_QUALIFICATION=1 (Go: the qualification tag). SQLite, and
// PostgreSQL with KAIRO_SDK_PG_DSN and KAIRO_SDK_PG_MODULE. Needs go.

import assert from 'node:assert/strict';
import { spawnSync } from 'node:child_process';
import { mkdtempSync, readFileSync, rmSync } from 'node:fs';
import { createRequire } from 'node:module';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import { after, before, describe, test } from 'node:test';

import { EmbeddedBackend } from './backend.ts';
import { generationsOf } from './embedded.ts';
import { PostgresStore, SQLiteStore, type Store } from './store.ts';
import { Kairo } from './workflow.ts';

const repo = resolve(import.meta.dirname, '../../..');
const traces = resolve(import.meta.dirname, '../../testdata/models/generation');
const dir = mkdtempSync(join(tmpdir(), 'kairo-generation-model-'));
const hasGo = spawnSync('go', ['version']).status === 0;
const qualification = process.env.KAIRO_QUALIFICATION === '1';
// Built by scripts/check.sh (KAIRO_WASM), or here.
const wasm = process.env.KAIRO_WASM || join(dir, 'kairo.wasm');
const LEASE = 60_000;
const quiet = { warn: () => {}, error: () => {} };

before(() => {
	if (!qualification || !hasGo || process.env.KAIRO_WASM) return;
	const r = spawnSync('go', ['build', '-buildmode=c-shared', '-o', wasm, './cmd/kairo-wasm'], {
		cwd: repo,
		stdio: 'inherit',
		env: { ...process.env, GOOS: 'wasip1', GOARCH: 'wasm' },
	});
	assert.equal(r.status, 0, 'building kairo.wasm');
});

after(() => rmSync(dir, { recursive: true, force: true }));

async function waitUntil(cond: () => boolean | Promise<boolean>, what: string): Promise<void> {
	for (let i = 0; i < 2000; i++) {
		if (await cond()) return;
		await new Promise((r) => setTimeout(r, 5));
	}
	throw new Error(`not reached: ${what}`);
}

function gate(): { p: Promise<void>; open: () => void; opened: boolean } {
	let open!: () => void;
	const g = { p: new Promise<void>((r) => (open = r)), open: () => {}, opened: false };
	g.open = () => {
		g.opened = true;
		open();
	};
	return g;
}

/**
 * The store's leases go by time only, as Go's MemStore's: liveness (ADR
 * 0086) would take a stopped process's work up at once, which the model's
 * sweep does once its leases expired.
 */
function byTimeOnly(store: Store): Store {
	return new Proxy(store, {
		get(target, prop) {
			if (prop === 'liveness') return undefined;
			const v = Reflect.get(target, prop, target);
			return typeof v === 'function' ? v.bind(target) : v;
		},
	});
}

/** Where a world's processes keep their runs: a database of its own. */
interface Backing {
	/** A process's store on it. */
	store(): Store;
	/** Rows of table t (without the prefix), as another process would read them. */
	rows(t: string, cols: string): Promise<any[]>;
	/** The store's removal of finished trees (ADR 0054), as a third process's sweep would do it. */
	remove(): Promise<void>;
	close(): Promise<void>;
}

let worlds = 0;

function sqliteBacking(): Backing {
	const path = join(dir, `world-${++worlds}.db`);
	return {
		store: () => byTimeOnly(new SQLiteStore(path)),
		async rows(t, cols) {
			const name = 'node:sqlite';
			const { DatabaseSync } = (await import(name)) as any;
			const db = new DatabaseSync(path, { readOnly: true });
			try {
				return db.prepare(`SELECT ${cols} FROM kairo_${t}`).all();
			} finally {
				db.close();
			}
		},
		async remove() {
			const s = new SQLiteStore(path);
			await s.init();
			try {
				await s.removeFinished(Number.MAX_SAFE_INTEGER, 100);
			} finally {
				await s.close();
			}
		},
		async close() {
			rmSync(path, { force: true });
			rmSync(path + '-wal', { force: true });
			rmSync(path + '-shm', { force: true });
		},
	};
}

function pgBacking(pool: any): Backing {
	const prefix = `kgm${process.pid}_${++worlds}_`;
	return {
		store: () => byTimeOnly(new PostgresStore(pool, { prefix })),
		async rows(t, cols) {
			return (await pool.query(`SELECT ${cols} FROM ${prefix}${t}`)).rows;
		},
		async remove() {
			const s = new PostgresStore(pool, { prefix });
			await s.init();
			await s.removeFinished(Number.MAX_SAFE_INTEGER, 100);
		},
		async close() {
			for (const t of ['run', 'counter', 'event', 'timer', 'lease', 'rate']) await pool.query(`DROP TABLE IF EXISTS ${prefix}${t}`);
		},
	};
}

/** What is kept of a run: its generation, status, events, and its leases and timers. */
interface RowState {
	gen: string;
	status: string;
	events: number;
	leases: Record<string, string>;
	timers: Record<string, string>;
}

class GenWorld {
	private readonly back: Backing;
	a!: Kairo;
	b!: Kairo;
	/** The application (Go: B's Kairo, which goes on working on its store after B closes). */
	app!: Kairo;
	private readonly gateA = gate(); // A's handler of run 1 returns when opened
	private readonly gateB = gate(); // B's handler returns when opened
	private readonly clockA = { skew: 0 };
	private runA: Promise<unknown> = Promise.resolve();
	private runB: Promise<unknown> = Promise.resolve();
	private startedA = 0;
	private startedB = 0;
	gen1 = '';
	/** The generations of run 1's tree (its workflow's and its call's). */
	private readonly run1 = new Set<string>();
	// The model's state, for what is enabled.
	wGen = ''; // "", "1", "2"
	wStatus = '';
	private handlerA = false;
	private upB = true;
	private handlerB = false;
	private cOut = false;
	private driveA = false; // A's drive of run 1 waits
	private leaseB = false; // the call's step lease is B's
	private submittedB = false; // B has run the id again (once: two runs of the id)

	constructor(back: Backing) {
		this.back = back;
	}

	private async open(owner: string, version: string | undefined, clock: { skew: number }, handler: (x: string, ctx: { signal: AbortSignal }) => Promise<string>): Promise<Kairo> {
		const backend = await EmbeddedBackend.open({ store: this.back.store(), wasm, owner, leaseMs: LEASE, keepFinished: Infinity, now: () => Date.now() + clock.skew, logger: quiet });
		const k = new Kairo({ backend, mode: 'suspend', logger: quiet });
		k.defineAction('act', { effect: 'unprotected', handler });
		if (version !== undefined) k.workflow('w', async (ctx, x: string) => ctx.call<string>('act', x), { version });
		await k.start();
		return k;
	}

	/** A runs w (run 1): its handler runs the call's attempt, and its drive waits at the call. */
	async begin(): Promise<void> {
		this.a = await this.open('a', 'v1', this.clockA, async () => {
			this.startedA++;
			await this.gateA.p; // A's, of run 1: goes on past its run
			return 'from a';
		});
		this.b = await this.open('b', 'v2', { skew: 0 }, (_x, ctx) => {
			this.startedB++;
			// B's: until the test lets it, or B stops.
			return new Promise((res, rej) => {
				void this.gateB.p.then(() => res('from b'));
				ctx.signal.addEventListener('abort', () => rej(new Error('stopped')));
			});
		});
		// No workflow of its own: it drives nothing.
		this.app = await this.open('app', undefined, { skew: 0 }, async () => 'from app');
		this.runA = this.a.run('w', 'x', { id: 'w' }).catch(() => {});
		await waitUntil(() => this.startedA === 1, "A's handler of run 1");
		const w = await this.a.backend.get('w');
		this.gen1 = generationsOf(w).generation;
		assert.ok(this.gen1, `run 1: ${JSON.stringify(w)}`);
		for (const r of (await this.snapshot()).values()) this.run1.add(r.gen);
		[this.wGen, this.wStatus, this.handlerA, this.upB, this.cOut, this.driveA] = ['1', 'running', true, true, true, true];
	}

	/** What is done here and can end is done (Go: synctest.Wait): a handler held at its gate cannot. */
	private async settle(): Promise<void> {
		if (this.gateA.opened) {
			await this.runA;
			await this.a.backend.idle!();
		}
		if (this.upB && this.gateB.opened) {
			await this.runB;
			await this.b.backend.idle!();
		}
		await this.app.backend.idle!();
	}

	async end(): Promise<void> {
		this.gateA.open();
		this.gateB.open();
		await this.settle().catch(() => {});
		await this.a.close();
		if (this.upB) await this.b.close();
		await this.app.close();
		await this.back.close();
	}

	async snapshot(): Promise<Map<string, RowState>> {
		const out = new Map<string, RowState>();
		for (const r of await this.back.rows('run', `id, COALESCE(generation, '') AS gen, status`))
			out.set(r.id, { gen: r.gen, status: r.status, events: 0, leases: {}, timers: {} });
		for (const e of await this.back.rows('event', 'run')) {
			const r = out.get(e.run);
			if (r) r.events++;
		}
		for (const l of await this.back.rows('lease', `run, act, attempt, owner, until, COALESCE(generation, '') AS gen`)) {
			const r = out.get(l.run);
			if (r) r.leases[String(l.act)] = JSON.stringify([Number(l.attempt), l.owner, Number(l.until), l.gen]);
		}
		for (const t of await this.back.rows('timer', `run, timer, act, at, COALESCE(generation, '') AS gen`)) {
			const r = out.get(t.run);
			if (r) r.timers[String(t.timer)] = JSON.stringify([Number(t.act), Number(t.at), t.gen]);
		}
		return out;
	}

	/** An operation of A (what it holds of run 1) changed no run but run 1's, removed none, and made none. */
	private generationsApart(op: string, before: Map<string, RowState>, after: Map<string, RowState>): void {
		for (const [id, b] of before) {
			if (!after.has(id) && !this.run1.has(b.gen))
				throw new Error(`LateWorkChangesNoOtherRun/AdvanceOnlyReached: ${op} removed run ${id} (generation ${b.gen})`);
		}
		for (const [id, a] of after) {
			const b = before.get(id);
			if (!b) throw new Error(`NoRunMadeByAnEarlierDrive: ${op} made run ${id} (generation ${a.gen})`);
			if (this.run1.has(b.gen)) continue; // of run 1's tree
			try {
				assert.deepEqual(a, b);
			} catch {
				throw new Error(`LateWorkChangesNoOtherRun/AdvanceOnlyReached: ${op} changed run ${id}: ${JSON.stringify(a)}, was ${JSON.stringify(b)}`);
			}
		}
	}

	/** Applies op if the model enables it: whether it did. */
	async step(op: string[]): Promise<boolean> {
		const name = op.join('');
		const before = await this.snapshot();
		let byA = false;
		switch (name) {
			case 'cancel':
				if (this.wGen !== '1' || this.wStatus !== 'running') return false;
				await this.app.cancel('w');
				[this.wStatus, this.cOut] = ['cancelled', false];
				break;
			case 'remove':
				if (this.wGen === '' || this.wStatus === 'running') return false;
				await this.back.remove();
				await assert.rejects(this.app.backend.get('w'), /no run/, 'run 1 was not removed');
				[this.wGen, this.wStatus, this.cOut, this.leaseB] = ['', '', false, false];
				break;
			case 'submitB':
				if (this.wGen !== '' || !this.upB || this.handlerB || this.submittedB) return false;
				this.runB = this.b.run('w', 'x', { id: 'w' }).catch(() => {});
				await waitUntil(() => this.startedB === 1, "B's handler of run 2");
				[this.wGen, this.wStatus, this.handlerB, this.cOut, this.leaseB, this.submittedB] = ['2', 'running', true, true, true, true];
				break;
			case 'stopB':
				if (!this.upB) return false;
				await this.b.close(); // its handler returns as B closes: its outcome is not applied
				await this.runB;
				[this.upB, this.handlerB] = [false, false];
				break;
			case 'late-outcomeA':
				if (!this.handlerA) return false;
				byA = true;
				this.gateA.open();
				this.handlerA = false;
				// Of run 1's call: A's drive of run 1 goes on, and run 1 completes.
				if (this.cOut && this.wGen === '1') [this.cOut, this.wStatus, this.driveA] = [false, 'done', false];
				break;
			case 'sweepA':
				if (!this.leaseB || this.upB || !this.cOut) return false;
				byA = true;
				this.clockA.skew += 2 * LEASE; // the leases B left expire
				await (this.a.backend as EmbeddedBackend).runtime.tick();
				break;
			case 'resume-driveA':
				if (!this.driveA || this.handlerA) return false;
				byA = true;
				// A drive of run 1 is of run 1 only: what it changes, the
				// invariants check; what it returns is run 1's.
				await (this.a as any).drive('w', this.gen1, 'w', 'x', undefined, 1).catch(() => {});
				this.driveA = false;
				break;
			case 'completeB':
				if (!this.handlerB || !this.upB || this.wGen !== '2' || !this.cOut) return false;
				this.gateB.open();
				[this.handlerB, this.cOut, this.leaseB, this.wStatus] = [false, false, false, 'done'];
				break;
			default:
				throw new Error(`unknown operation ${JSON.stringify(op)}`);
		}
		await this.settle();
		if (byA) this.generationsApart(name, before, await this.snapshot());
		return true;
	}

	/** In the model run 2 completed: so it did here. */
	async checkCompleted(): Promise<void> {
		if (this.wGen !== '2' || this.wStatus !== 'done') return;
		const w = await this.app.backend.get('w');
		assert.equal(w.status, 'completed', `run 2 did not complete: ${JSON.stringify(w)}`);
		assert.notEqual(generationsOf(w).generation, this.gen1);
	}
}

/** A seeded random sequence (mulberry32): the same operations for a seed each time. */
function rng(seed: number): () => number {
	let s = (seed ^ 0x204) >>> 0;
	return () => {
		s = (s + 0x6d2b79f5) >>> 0;
		let t = s;
		t = Math.imul(t ^ (t >>> 15), t | 1);
		t ^= t + Math.imul(t ^ (t >>> 7), t | 61);
		return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
	};
}

const TRACES = ['sdk-generation-old204.json', 'sdk-generation-oldreach.json', 'sdk-generation-oldmake.json', 'sdk-generation-completes.json'];
const ENV = [['cancel'], ['remove'], ['submit', 'B'], ['stop', 'B'], ['late-outcome', 'A'], ['sweep', 'A'], ['resume-drive', 'A'], ['complete', 'B']];

function suite(name: string, backing: () => Backing, skip: boolean) {
	describe(`the SDK generation model (${name})`, { skip }, () => {
		// The four traces of scripts/qualification/tlc-sdk-generation.sh, each
		// required: #204, the two defects found in its review, and run 2
		// completing.
		for (const trace of TRACES) {
			test(trace, async () => {
				let ops: string[][];
				try {
					ops = JSON.parse(readFileSync(join(traces, trace), 'utf8'));
				} catch (e) {
					throw new Error(`the TLC trace ${trace} is required: ${e}`);
				}
				assert.ok(Array.isArray(ops) && ops.length > 0, `the TLC trace ${trace}: no operations`);
				const w = new GenWorld(backing());
				try {
					await w.begin();
					for (const op of ops) {
						let ok: boolean;
						try {
							ok = await w.step(op);
						} catch (e) {
							throw new Error(`${JSON.stringify(op)}: ${(e as Error).message}`, { cause: e });
						}
						assert.ok(ok, `${JSON.stringify(op)}: not enabled`);
					}
					await w.checkCompleted();
				} finally {
					await w.end();
				}
			});
		}

		test('seeds', async (t) => {
			const n = Number.parseInt(process.env.KAIRO_MODEL_SEEDS ?? '', 10);
			const seeds = Number.isFinite(n) ? n : 30;
			let steps = 0;
			for (let seed = 0; seed < seeds; seed++) {
				const random = rng(seed);
				const w = new GenWorld(backing());
				const done: string[] = [];
				try {
					await w.begin();
					for (let tries = 0; tries < 40 && done.length < 8; tries++) {
						const op = ENV[Math.floor(random() * ENV.length)]!;
						// Operations the model does not enable are skipped, as a
						// generator over enabled steps would.
						let ok: boolean;
						try {
							ok = await w.step(op);
						} catch (e) {
							throw new Error(`seed ${seed} after ${done.join(', ')}: ${JSON.stringify(op)}: ${(e as Error).message}`, { cause: e });
						}
						if (ok) {
							done.push(op.join(''));
							steps++;
						}
					}
					await w.checkCompleted();
				} finally {
					await w.end();
				}
			}
			t.diagnostic(`${seeds} seeds, ${steps} steps`);
		});
	});
}

suite('SQLite', sqliteBacking, !qualification || !hasGo);

const dsn = process.env.KAIRO_SDK_PG_DSN;
const pgDir = process.env.KAIRO_SDK_PG_MODULE;
let pool: any;
if (qualification && hasGo && dsn && pgDir) {
	pool = new (createRequire(join(pgDir, 'x.js'))('pg').Pool)({ connectionString: dsn, max: 16 });
	after(async () => pool.end());
}
suite('PostgreSQL', () => pgBacking(pool), !qualification || !hasGo || !dsn || !pgDir);
