// The run identity model (scripts/qualification/tla/SdkRunIdentity.tla,
// ADR 0097 and 0099) on the embedded TypeScript runtime, in wait mode, on one
// store shared by two processes: the same replay as
// sdk/go/identity_model_test.go (TestSDKIdentityQualificationModel), on the
// TLC traces it reads (sdk/testdata/models/identity/). A, whose current
// version of W is v1, and B, whose current version is v2 (each drives the
// other's runs too, its other version draining). W at v1 waits for an
// approval when its input is big; at v2, or for a small input, it does not;
// then it calls P (a real action, "pay") with its input, and completes with
// P's result. Its input is a JSON number: big1 9007199254740992, big2
// 9007199254740993 (one call id, two digests), small 1.
//
// JavaScript's numbers do not hold big2: a submission gives its input with
// JSON.rawJSON (its text, exactly). W's function is given its run's input
// as JSON.parse reads it (both bigs are one number to it); it reads the
// exact text of its run's input from the row of the run it drives (ctx's
// generation), checks that what it was given is that text's number, and
// calls P with that text (JSON.rawJSON): a function that keeps its numbers
// whole, as Go's json.Number does. P's input is read from its call row.
//
// The model's operations are applied as these SDK operations:
//
//	begin g      the drive of run g (blocked at its start) goes on: to the
//	             approval wait, or to the gate before P
//	approve g    the approval signal is sent to run g
//	reach g      the drive of run g calls P (made, found and checked, or
//	             refused); a found P that is done completes W at once, else
//	             the drive waits for P, then at a gate (wait-p)
//	wait-p g     past that gate: W completes with P's result
//	complete h   the handler of P's call row h (the h-th made) returns
//	submit s     s submits W with id "w" and its request (the version's
//	             process: v1 A, v2 B), as run does up to its result (begin,
//	             the submission and the check of the run it finds in one
//	             transaction, and the drive in the background)
//	check s      what s's transaction decided is recorded (nothing runs)
//	return s     s takes its result as run does (of the run its start made
//	             or joined: awaitResult with its generation). A result tells
//	             the run it is of (W's output carries its generation);
//	             CancelledError is run 1's; ResultLostError is no result
//	foreign      another process makes a P call row at P's call id, under
//	             run 1, with big2; its handler runs
//	corrupt k    the digest of the finished P call row in slot k is lost:
//	             the row's form is still 1, its digest NULL
//	restart      both processes close and open again (only with no handler
//	             out)
//	resume g     the drive run g's closed process left is taken up: a tick
//	             of A, past the lease ended at its close
//	cancel       run 1 is cancelled (A.cancel)
//	remove       its finished tree is removed (the store's removeFinished,
//	             past keepFinished)
//
// After each step the four invariants (StartInfoKept,
// ResubmissionConsistent, GenerationsApart, ConfirmedResultReused) are
// checked on the facts observed in the store and at the SDK's edges, and
// the SDK's state (W's row, each live run's drive) is checked to be the
// model's. Each step is applied, then everything the two processes can do
// is let run: the step is over once nothing more happens (no store
// operation and no drive moves for some turns of the event loop: every
// store here is in memory, and no timer is armed). A result that is due and
// not given then fails, at once, with why.
//
// Only with KAIRO_QUALIFICATION=1 (Go: the qualification tag). SQLite in
// memory, one connection the two processes share. Needs go.

import assert from 'node:assert/strict';
import { spawnSync } from 'node:child_process';
import { createHash } from 'node:crypto';
import { mkdtempSync, readdirSync, readFileSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import { after, before, describe, test } from 'node:test';

import { EmbeddedBackend } from './backend.ts';
import { newRequest, rawMember, refused } from './identity.ts';
import { ObservationKind, type Observation } from './observe.ts';
import { SQLiteStore, type Changes, type RunRow, type Store } from './store.ts';
import { CancelledError, Kairo, ResultLostError, type Context } from './workflow.ts';

const repo = resolve(import.meta.dirname, '../../..');
const traces = resolve(import.meta.dirname, '../../testdata/models/identity');
const dir = mkdtempSync(join(tmpdir(), 'kairo-identity-model-'));
const hasGo = spawnSync('go', ['version']).status === 0;
const qualification = process.env.KAIRO_QUALIFICATION === '1';
// Built by scripts/check.sh (KAIRO_WASM), or here.
const wasmPath = process.env.KAIRO_WASM || join(dir, 'kairo.wasm');
let wasm: Uint8Array;
const HOUR = 3_600_000;
const MINUTE = 60_000;
const quiet = { warn: () => {}, error: () => {} };
const rawJSON = (JSON as unknown as { rawJSON: (t: string) => unknown }).rawJSON;

before(() => {
	if (!qualification || !hasGo) return;
	if (!process.env.KAIRO_WASM) {
		const r = spawnSync('go', ['build', '-buildmode=c-shared', '-o', wasmPath, './cmd/kairo-wasm'], {
			cwd: repo,
			stdio: 'inherit',
			env: { ...process.env, GOOS: 'wasip1', GOARCH: 'wasm' },
		});
		assert.equal(r.status, 0, 'building kairo.wasm');
	}
	wasm = readFileSync(wasmPath);
});

after(() => rmSync(dir, { recursive: true, force: true }));

const RUN = 'w';
const inputs: Record<string, string> = { big1: '9007199254740992', big2: '9007199254740993', small: '1' };
const canonOf = (input: string) => (input === 'small' ? 'small' : 'big');
/** The model's name of an SDK input. */
const modelIn = (sdk: string) => Object.entries(inputs).find(([, v]) => v === sdk)?.[0] ?? `?${sdk}`;
/** P's call id in slot k: of its input as JSON.parse reads it (one id for both bigs). */
const slot = (k: string) => `${RUN}/${createHash('sha256').update('kairo.call/pay\0' + JSON.stringify(Number(inputs[k === 'big' ? 'big1' : 'small']))).digest('hex').slice(0, 24)}.0`;

// ---- the model (SdkRunIdentity.tla, the decided rules, embedded) ----

interface MRun { gen: number; status: string; ver: string; input: string; dg: string }
interface MCall { cg: number; pgen: number; status: string; orig: string; dg: string; legacy: boolean }
interface MDrive { pc: string; ver: string; input: string }
interface MSub { st: string; verdict: string; seen: number; ver: string }

const noCall = (): MCall => ({ cg: 0, pgen: 0, status: 'none', orig: '', dg: '', legacy: false });

class IdModel {
	w: MRun = { gen: 1, status: 'running', ver: 'v1', input: 'big1', dg: 'big1' };
	calls: Record<string, MCall> = { big: noCall(), small: noCall() };
	approved = new Set<number>();
	handlers = new Map<number, string>(); // cg -> slot
	drives = new Map<number, MDrive>([[1, { pc: 'begin', ver: 'v1', input: 'big1' }], [2, { pc: 'none', ver: '', input: '' }]]);
	subs: Record<string, MSub> = { s2: { st: 'ready', verdict: '', seen: 0, ver: '' }, s3: { st: 'ready', verdict: '', seen: 0, ver: '' } };
	foreign = false;
	corrupt = false;
	restarted = false;
	startOf = new Map<number, { ver: string; input: string }>([[1, { ver: 'v1', input: 'big1' }]]);
	lastGen = 1;
	nextCg = 1;
	reused = false;

	constructor(legacy: boolean) {
		if (legacy) {
			this.w.dg = '';
			this.calls.big = { cg: 1, pgen: 1, status: 'done', orig: 'big1', dg: '', legacy: true };
			this.approved.add(1);
			this.nextCg = 2;
			this.drives.set(1, { pc: 'idle', ver: 'v1', input: 'big1' });
			this.restarted = true;
		}
	}

	live(g: number): boolean {
		return this.w.gen === g && this.w.status === 'running';
	}

	drive(g: number): MDrive {
		return this.drives.get(g) ?? { pc: 'none', ver: '', input: '' };
	}

	/** Whether op is enabled in the model (and, for restart, in the SDK: no handler out). */
	enabled(op: unknown[]): boolean {
		const g = () => Number(op[1]);
		switch (op[0]) {
			case 'begin':
				return this.live(g()) && this.drive(g()).pc === 'begin';
			case 'approve':
				return this.live(g()) && this.drive(g()).pc === 'approval';
			case 'reach':
				return this.live(g()) && this.drive(g()).pc === 'at-p';
			case 'wait-p':
				return this.live(g()) && this.drive(g()).pc === 'waiting-p' && this.calls[canonOf(this.drive(g()).input)]!.status === 'done';
			case 'resume':
				return this.live(g()) && this.drive(g()).pc === 'idle';
			case 'complete':
				return this.handlers.has(g());
			case 'submit':
				return this.subs[op[1] as string]!.st === 'ready' && (this.w.gen !== 0 || this.lastGen < 2);
			case 'check':
				return this.subs[op[1] as string]!.st === 'submitted';
			case 'return': {
				const sb = this.subs[op[1] as string]!;
				return (sb.st === 'created' || sb.st === 'joined') && (this.w.status === 'done' || this.w.status === 'cancelled' || this.w.gen !== sb.seen);
			}
			case 'foreign':
				return !this.foreign && this.w.status === 'running' && this.calls.big!.status === 'none';
			case 'corrupt': {
				const c = this.calls[op[1] as string]!;
				return !this.corrupt && c.status === 'done' && !c.legacy;
			}
			case 'restart':
				return !this.restarted && this.handlers.size === 0;
			case 'cancel':
				return this.w.gen === 1 && this.w.status === 'running';
			case 'remove':
				return this.w.gen !== 0 && (this.w.status === 'cancelled' || this.w.status === 'done');
		}
		return false;
	}
}

const needsApproval = (ver: string, input: string) => ver === 'v1' && canonOf(input) === 'big';

/** The verdict of a replay of input reaching record r: the embedded runtime checks a legacy row by the input it keeps. */
function verdictOf(r: MCall, input: string): string {
	if (r.dg === 'lost') return 'unverifiable';
	if (r.legacy) return r.orig === input ? 'match' : 'mismatch';
	return r.dg === input ? 'match' : 'mismatch';
}

// ---- the SDK ----

interface Gate { p: Promise<void>; open: () => void; opened: boolean }
function gate(): Gate {
	let open!: () => void;
	const g: Gate = { p: new Promise<void>((r) => (open = r)), open: () => {}, opened: false };
	g.open = () => {
		g.opened = true;
		open();
	};
	return g;
}

/** One drive of W: the function, from its start. */
interface IdDrive {
	k: Kairo;
	gen: string;
	version: string;
	/** The exact text of its run's input (its row's), and what the function was given. */
	input: string;
	value: unknown;
	state: string; // begin approval at-p calling after-p done refused gone
	callErr?: unknown;
	gates: Record<'begin' | 'reach' | 'wait-p', Gate>;
}

interface Pay { row: string; wgen: string; input: string; ver: string; approved: boolean }

interface Read { g: number; din: string; pgen: number; tells: boolean; legacy: boolean; rin: string; orig: string; took: boolean; changed: boolean }

/** The whole store, as text: by run, its row, its events, timers and leases. */
type StoreState = Map<string, string>;

class World {
	readonly sqlite = new SQLiteStore(':memory:');
	/** Store operations so far: what tells that something still happens. */
	ops = 0;
	/** The generations of W's row the transactions on it found ("": none). */
	readonly found: string[] = [];
	private readonly listeners = new Set<(id: string) => void>();
	readonly store: Store;
	now = Date.UTC(2026, 0, 1);
	a!: Kairo;
	b!: Kairo;
	m = new IdModel(false);
	drives: IdDrive[] = [];
	handlers = new Map<string, Gate>(); // by call row generation
	pays: Pay[] = [];
	genOf = new Map<string, number>(); // W row generation -> model gen
	cgGen = new Map<number, string>(); // model cg -> call row generation
	foreign = new Set<string>();
	regsAt = 0; // the drives registered before it are of closed processes
	subGen = new Map<string, string>(); // the generation each submitter's start made or joined
	facts = {
		joins: [] as { seen: number; checked: number; input: string }[],
		refusals: [] as { seen: number; checked: number; input: string; changed: boolean }[],
		reads: [] as Read[],
		applies: [] as { of: number; to: number }[],
		returns: [] as { of: number; from: number }[],
	};
	/** The step started last (its run): the handler it runs is told it so. */
	private lastStep = '';

	constructor() {
		const world = this;
		let inited = false;
		// The one connection both processes share: initialized once, closed by
		// the world; it tells the processes of runs settled (as a notifier
		// does), and the generation each transaction on W's row found.
		this.store = new Proxy(this.sqlite, {
			get(target, prop) {
				const value = Reflect.get(target, prop, target) as unknown;
				if (prop === 'init') return async () => {
					if (!inited) await target.init();
					inited = true;
				};
				if (prop === 'close') return async () => {};
				if (prop === 'listen') return async (settled: (id: string) => void) => {
					world.listeners.add(settled);
					return async () => void world.listeners.delete(settled);
				};
				if (prop === 'withRun') {
					return async <T>(id: string, fn: (row: RunRow | undefined) => Changes<T>) => {
						world.ops++;
						let notify = false;
						const r = await target.withRun(id, (row) => {
							if (id === RUN) world.found.push(row?.generation ?? '');
							const ch = fn(row);
							notify = !!ch.notify;
							return ch;
						});
						if (notify) for (const l of [...world.listeners]) setImmediate(() => l(id));
						return r;
					};
				}
				if (typeof value !== 'function') return value;
				return (...args: unknown[]) => {
					world.ops++;
					return (value as (...a: unknown[]) => unknown).apply(target, args);
				};
			},
		});
	}

	private db(): { prepare(q: string): { all(...a: unknown[]): Record<string, unknown>[]; run(...a: unknown[]): unknown } } {
		return (this.sqlite as unknown as { db: never }).db;
	}

	async open(owner: string, current: 'v1' | 'v2'): Promise<Kairo> {
		const backend = await EmbeddedBackend.open({ store: this.store, wasm, now: () => this.now, leaseMs: HOUR, owner, keepFinished: MINUTE, manualTimers: true });
		const k = new Kairo({
			backend,
			logger: quiet,
			observe: (o: Observation) => {
				if (o.kind === ObservationKind.stepStarted && o.runId) this.lastStep = o.runId;
			},
		});
		k.defineAction('pay', {
			effect: 'real',
			handler: async () => {
				const { g, input } = await this.paying(this.lastStep);
				await g.p; // its effect goes on: a close does not stop it
				return `paid ${input}`;
			},
		});
		k.workflow('W', this.fn(k, 'v1'), { version: 'v1', draining: current !== 'v1' });
		k.workflow('W', this.fn(k, 'v2'), { version: 'v2', draining: current !== 'v2' });
		await k.start();
		return k;
	}

	process(ver: string): Kairo {
		return ver === 'v2' ? this.b : this.a;
	}

	/** Records a payment: P's call row, the generation of the run it is under, and whether that run's approval had completed. */
	private async paying(callRun: string): Promise<{ g: Gate; input: string }> {
		const row = (await this.sqlite.get(callRun))!;
		assert.ok(row?.plan === 'kairo.call/pay', `the pay row ${callRun}: ${JSON.stringify(row)}`);
		const approved = (await this.sqlite.children(RUN)).some((r) => r.plan.startsWith('kairo.wait/approve') && r.parentGeneration === row.parentGeneration && r.status === 'completed');
		const ver = [...this.drives].reverse().find((d) => d.gen === row.parentGeneration)?.version ?? '';
		const input = rawMember(row.input!, 'in')!;
		this.pays.push({ row: row.generation!, wgen: row.parentGeneration!, input, ver, approved });
		const g = gate();
		this.handlers.set(row.generation!, g);
		this.ops++;
		return { g, input };
	}

	private fn(k: Kairo, version: string) {
		return async (ctx: Context, value: unknown): Promise<string> => {
			const gen = (ctx as unknown as { gen: string }).gen;
			// The exact text of the input of the run driven (its row's).
			const row = await this.sqlite.get(RUN);
			const input = row && row.generation === gen ? (rawMember(row.input!, 'input') ?? '?') : '?';
			const d: IdDrive = { k, gen, version, input, value, state: 'begin', gates: { begin: gate(), reach: gate(), 'wait-p': gate() } };
			this.drives.push(d);
			this.ops++;
			const stopped = new Promise<never>((_, rej) => {
				if (ctx.signal.aborted) rej(ctx.signal.reason);
				ctx.signal.addEventListener('abort', () => rej(ctx.signal.reason), { once: true });
			});
			stopped.catch(() => {});
			const pass = async (g: keyof IdDrive['gates'], state: string) => {
				this.set(d, state);
				try {
					await Promise.race([d.gates[g].p, stopped]);
				} catch (e) {
					this.set(d, 'gone');
					throw e;
				}
			};
			await pass('begin', 'begin');
			if (version === 'v1' && value !== 1) {
				this.set(d, 'approval');
				try {
					await ctx.waitFor<string>('approve');
				} catch (e) {
					this.set(d, 'gone');
					throw e;
				}
			}
			await pass('reach', 'at-p');
			this.set(d, 'calling');
			let r: string;
			try {
				r = await ctx.call<string>('pay', rawJSON(input));
			} catch (e) {
				d.callErr = e;
				this.set(d, refused(e) ? 'refused' : 'gone');
				throw e;
			}
			await pass('wait-p', 'after-p');
			this.set(d, 'done');
			return `${r}@${gen}`; // the result tells the run it is of
		};
	}

	set(d: IdDrive, state: string): void {
		d.state = state;
		this.ops++;
	}

	/**
	 * Lets everything the processes can do run: returns once nothing more
	 * happens (no store operation, no drive moves) for some turns of the
	 * event loop. Every store is in memory and no timer is armed, so that is
	 * when all that runs waits for something the test does.
	 */
	async settle(): Promise<void> {
		let last = -1;
		let still = 0;
		for (let i = 0; i < 100_000; i++) {
			await new Promise((r) => setImmediate(r));
			if (this.ops === last) {
				if (++still >= 8) return;
			} else {
				still = 0;
				last = this.ops;
			}
		}
		throw new Error('the processes do not settle: something runs on and on');
	}

	/** The last drive of model run g since the last restart (undefined: none). */
	current(g: number): IdDrive | undefined {
		for (let i = this.drives.length - 1; i >= this.regsAt; i--) if (this.genOf.get(this.drives[i]!.gen) === g) return this.drives[i];
		return undefined;
	}

	wRow(): RunRow | undefined {
		return this.db().prepare(`SELECT id FROM kairo_run WHERE id = ?`).all(RUN).length ? this.rowOf(RUN) : undefined;
	}

	private rowOf(id: string): RunRow | undefined {
		const r = this.db().prepare(`SELECT generation, parent_generation, status, input, input_digest_version, input_digest FROM kairo_run WHERE id = ?`).all(id)[0];
		if (!r) return undefined;
		return { id, generation: (r.generation as string) ?? '', parentGeneration: (r.parent_generation as string) ?? '', status: r.status as string, input: r.input as string,
			inputDigestVersion: Number(r.input_digest_version), inputDigest: (r.input_digest as string) ?? '' } as RunRow;
	}

	/** The whole store, by run. */
	snapshot(): StoreState {
		const st: StoreState = new Map();
		const hex = (_k: string, v: unknown) => (v instanceof Uint8Array ? Buffer.from(v).toString('hex') : typeof v === 'bigint' ? String(v) : v);
		for (const r of this.db().prepare('SELECT * FROM kairo_run ORDER BY id').all()) {
			const id = r.id as string;
			const events = this.db().prepare('SELECT COUNT(*) AS n FROM kairo_event WHERE run = ?').all(id)[0]!.n;
			const timers = this.db().prepare('SELECT * FROM kairo_timer WHERE run = ? ORDER BY timer').all(id);
			const leases = this.db().prepare('SELECT * FROM kairo_lease WHERE run = ? ORDER BY act').all(id);
			st.set(id, JSON.stringify([r, events, timers, leases], hex));
		}
		return st;
	}

	handlersOut(): string[] {
		return [...this.handlers].filter(([, g]) => !g.opened).map(([k]) => k).sort();
	}

	async init(legacy: boolean): Promise<void> {
		this.a = await this.open('a', 'v1');
		this.b = await this.open('b', 'v2');
		await this.a.submit('W', rawJSON(inputs.big1!), { id: RUN });
		await this.settle();
		this.genOf.set(this.wRow()!.generation!, 1);
		if (legacy) {
			// Run 1 ran before the digest: approved, P made and done. Its rows
			// are of the form before (form 0, no digest, their input kept); then
			// the processes are upgraded: they restart.
			for (const op of [['begin', 1], ['approve', 1], ['reach', 1], ['complete', 1]]) {
				assert.ok(this.m.enabled(op), `${op}: not enabled`);
				await this.step(op);
			}
			this.db().prepare('UPDATE kairo_run SET input_digest_version = 0, input_digest = NULL').run();
			await this.restart();
			const pays = this.pays;
			this.m = new IdModel(true);
			this.pays = pays;
			this.checkInvariants('legacy start');
		}
		this.checkSDK('init');
	}

	async restart(): Promise<void> {
		await this.a.close();
		await this.b.close();
		await this.settle();
		this.regsAt = this.drives.length;
		this.a = await this.open('a', 'v1');
		this.b = await this.open('b', 'v2');
		await this.settle();
	}

	async end(): Promise<void> {
		for (const g of this.handlers.values()) g.open();
		for (const d of this.drives) for (const g of Object.values(d.gates)) g.open();
		await this.settle().catch(() => {});
		await this.a?.close();
		await this.b?.close();
		await this.sqlite.close();
	}

	// ---- facts and invariants ----

	checkInvariants(op: string): void {
		const m = this.m;
		// StartInfoKept: every drive is of its run's start version and input
		// (and was given that input's number); every payment (not the foreign
		// run's) too, and once approved if its start needs it.
		for (const d of this.drives) {
			const g = this.genOf.get(d.gen) ?? 0;
			const s = m.startOf.get(g);
			assert.ok(s && d.version === s.ver && modelIn(d.input) === s.input && d.value === Number(d.input),
				`${op}: StartInfoKept: a drive of run ${g} with ${d.version} ${d.input} (given ${d.value}), started with ${JSON.stringify(s)}`);
		}
		const perGen = new Map<number, number>();
		for (const p of this.pays) {
			if (this.foreign.has(p.row)) continue;
			const g = this.genOf.get(p.wgen) ?? 0;
			const s = m.startOf.get(g)!;
			assert.ok(modelIn(p.input) === s.input && p.ver === s.ver && !(needsApproval(s.ver, s.input) && !p.approved), `${op}: StartInfoKept: run ${g} (started ${JSON.stringify(s)}) paid ${JSON.stringify(p)}`);
			// ConfirmedResultReused: once.
			perGen.set(g, (perGen.get(g) ?? 0) + 1);
			assert.ok(perGen.get(g)! <= 1, `${op}: ConfirmedResultReused: run ${g} paid twice: ${JSON.stringify(this.pays)}`);
		}
		const f = this.facts;
		for (const j of f.joins) {
			// ResubmissionConsistent, GenerationsApart.
			assert.ok(m.startOf.get(j.seen)?.input === j.input && j.checked === j.seen, `${op}: a join ${JSON.stringify(j)} of run ${j.seen}`);
		}
		for (const r of f.refusals) {
			assert.ok(!((r.checked === r.seen && m.startOf.get(r.seen)?.input === r.input) || r.changed), `${op}: ResubmissionConsistent: refusal ${JSON.stringify(r)}`);
		}
		for (const x of f.reads) {
			const takeable = (x.tells && x.orig === x.din) || (x.legacy && x.rin === x.din);
			const owed = x.pgen === x.g && x.orig === x.din && (x.tells || x.legacy);
			assert.ok(!(x.took && !takeable), `${op}: ResubmissionConsistent: took ${JSON.stringify(x)}`);
			assert.ok(!(!x.took && x.changed), `${op}: ResubmissionConsistent: changed a record not taken ${JSON.stringify(x)}`);
			assert.ok(!(x.took && x.pgen !== x.g), `${op}: GenerationsApart: took another run's call ${JSON.stringify(x)}`);
			assert.ok(!(owed && !x.took), `${op}: ConfirmedResultReused: stopped at its own call ${JSON.stringify(x)}`);
		}
		for (const a of f.applies) assert.equal(a.of, a.to, `${op}: GenerationsApart: an outcome of call ${a.of} applied to call ${a.to}`);
		for (const r of f.returns) assert.equal(r.from, r.of, `${op}: GenerationsApart: a submitter of run ${r.of} was given run ${r.from}'s result`);
	}

	/** The SDK's state is the model's. A stopped drive is none after a restart: its lease is not taken up within the test. */
	checkSDK(op: string): void {
		const m = this.m;
		const row = this.wRow();
		if (m.w.gen === 0) {
			assert.equal(row, undefined, `${op}: W's row is there`);
			return;
		}
		const status = ({ running: 'running', done: 'completed', cancelled: 'cancelled' } as Record<string, string>)[m.w.status];
		assert.ok(row && this.genOf.get(row.generation!) === m.w.gen && row.status === status, `${op}: W's row ${JSON.stringify(row)}, the model's ${JSON.stringify(m.w)}`);
		if (!m.live(m.w.gen)) return;
		const g = m.w.gen;
		const got = this.current(g)?.state ?? 'none';
		const want = ({ begin: ['begin'], approval: ['approval'], 'at-p': ['at-p'], 'waiting-p': ['calling', 'after-p'], stopped: ['refused', 'none'], idle: ['none', 'begin'], none: ['none'] } as Record<string, string[]>)[m.drive(g).pc]!;
		assert.ok(want.includes(got), `${op}: the drive of run ${g} is ${got}, the model's ${m.drive(g).pc}`);
	}

	// ---- the steps ----

	async step(op: unknown[]): Promise<void> {
		const m = this.m;
		const g = Number(op[1]);
		switch (op[0]) {
			case 'begin': {
				const d = this.current(g);
				assert.ok(d, `no drive of run ${g}`);
				d.gates.begin.open();
				const dr = m.drive(g);
				m.drives.set(g, { ...dr, pc: needsApproval(dr.ver, dr.input) && !m.approved.has(g) ? 'approval' : 'at-p' });
				break;
			}
			case 'approve': {
				await this.current(g)!.k.signal(RUN, 'approve', 'ok');
				m.approved.add(g);
				m.drives.set(g, { ...m.drive(g), pc: 'at-p' });
				break;
			}
			case 'reach':
				await this.reach(g);
				break;
			case 'wait-p':
				this.current(g)!.gates['wait-p'].open();
				m.w.status = 'done';
				m.drives.set(g, { ...m.drive(g), pc: 'done' });
				break;
			case 'resume':
				// A tick of A, past the lease its closed process ended.
				this.now += 1;
				await this.a.backend.tick!();
				m.drives.set(g, { pc: 'begin', ver: m.w.ver, input: m.w.input });
				break;
			case 'complete':
				await this.complete(g);
				break;
			case 'submit':
				await this.submit(op[1] as string, op[2] as string, op[3] as string);
				break;
			case 'check': {
				const s = m.subs[op[1] as string]!;
				s.st = s.verdict === 'match' ? 'joined' : 'rejected';
				break;
			}
			case 'return':
				await this.giveResult(op[1] as string);
				break;
			case 'foreign':
				await this.foreignRun();
				break;
			case 'corrupt': {
				const k = op[1] as string;
				const r = this.rowOf(slot(k));
				assert.ok(r && r.inputDigestVersion === 1, `corrupt ${k}: ${JSON.stringify(r)}`);
				this.db().prepare('UPDATE kairo_run SET input_digest = NULL WHERE id = ?').run(slot(k)); // lost: form 1, NULL
				m.calls[k] = { ...m.calls[k]!, dg: 'lost' };
				m.corrupt = true;
				break;
			}
			case 'restart':
				await this.restart();
				m.restarted = true;
				for (const [gen, d] of m.drives) if (['begin', 'approval', 'at-p', 'waiting-p'].includes(d.pc)) m.drives.set(gen, { ...d, pc: 'idle' });
				break;
			case 'cancel':
				await this.a.cancel(RUN);
				m.w.status = 'cancelled';
				break;
			case 'remove':
				this.now += 2 * MINUTE;
				await this.sqlite.removeFinished(this.now - MINUTE, 100);
				for (const k of Object.keys(m.calls)) if (m.calls[k]!.pgen === m.w.gen) m.calls[k] = noCall();
				m.w = { gen: 0, status: 'none', ver: '', input: '', dg: '' };
				break;
			default:
				throw new Error(`unknown operation ${op}`);
		}
		await this.settle();
	}

	private async reach(g: number): Promise<void> {
		const m = this.m;
		const d = this.current(g)!;
		const dr = m.drive(g);
		const k = canonOf(dr.input);
		const r = m.calls[k]!;
		const id = slot(k);
		const before = this.snapshot();
		const rowBefore = this.rowOf(id);
		let verdict = '';
		if (r.status !== 'none') {
			verdict = verdictOf(r, dr.input);
			if (verdict === 'match' && r.status === 'done') d.gates['wait-p'].open(); // used at once: W completes
		}
		d.gates.reach.open();
		await this.settle();
		const after = this.snapshot();
		const state = d.state;
		if (r.status === 'none') {
			// Made: the payment goes out.
			const row = this.rowOf(id);
			assert.ok(row && state === 'calling', `P was not made: ${state}, ${JSON.stringify(row)}`);
			this.cgGen.set(m.nextCg, row.generation!);
			m.calls[k] = { cg: m.nextCg, pgen: g, status: 'out', orig: dr.input, dg: dr.input, legacy: false };
			m.handlers.set(m.nextCg, k);
			m.nextCg++;
			m.drives.set(g, { ...dr, pc: 'waiting-p' });
			return;
		}
		// Found: a read of the record.
		const x: Read = {
			g,
			din: dr.input,
			pgen: this.genOf.get(rowBefore!.parentGeneration!) ?? 0,
			orig: r.orig,
			took: state !== 'refused',
			changed: before.get(id) !== after.get(id),
			legacy: rowBefore!.inputDigestVersion === 0 && rowBefore!.inputDigest === '',
			tells: rowBefore!.inputDigestVersion === 1 && rowBefore!.inputDigest === newRequest('action', 'pay', null, inputs[r.orig]!).digest,
			rin: modelIn(rawMember(rowBefore!.input!, 'in') ?? ''),
		};
		this.facts.reads.push(x);
		if (verdict === 'match' && r.status === 'done') {
			assert.equal(state, 'done', 'took a done P but the drive is not done');
			m.w.status = 'done';
			m.drives.set(g, { ...dr, pc: 'done' });
			m.reused ||= m.restarted;
		} else if (verdict === 'match') {
			assert.equal(state, 'calling', 'took P out but the drive is not calling');
			m.drives.set(g, { ...dr, pc: 'waiting-p' });
		} else {
			assert.equal(state, 'refused', `P ${verdict}, but the drive is ${state}`);
			const want = verdict === 'unverifiable' ? 'request_unverifiable' : 'request_mismatch';
			assert.equal((d.callErr as { kind?: string })?.kind, want, `P ${verdict}: ${d.callErr}`);
			m.drives.set(g, { ...dr, pc: 'stopped' });
		}
	}

	private async complete(cg: number): Promise<void> {
		const m = this.m;
		const k = m.handlers.get(cg)!;
		const id = slot(k);
		const b = this.rowOf(id);
		const g = this.handlers.get(this.cgGen.get(cg)!);
		assert.ok(g, `no handler of call ${cg}`);
		g.open();
		await this.settle();
		const a = this.rowOf(id);
		m.handlers.delete(cg);
		if (a && a.status !== b?.status && a.status === 'completed') {
			const to = [...this.cgGen].find(([, gen]) => gen === a.generation)?.[0] ?? 0;
			this.facts.applies.push({ of: cg, to });
		}
		const r = m.calls[k]!;
		if (r.status === 'out' && r.cg === cg) {
			m.calls[k] = { ...r, status: 'done' };
			if (m.w.status === 'running') assert.equal(a?.status, 'completed', `P ${cg} was not completed: ${JSON.stringify(a)}`);
		} else assert.equal(a?.status, b?.status, `the outcome of call ${cg} changed P ${JSON.stringify(a)} (was ${JSON.stringify(b)})`);
	}

	private async submit(s: string, ver: string, input: string): Promise<void> {
		const m = this.m;
		const k = this.process(ver);
		const before = this.snapshot();
		const drives = this.drives.length;
		const handlers = this.handlersOut();
		const n = this.found.length;
		// What run does up to its result (wait mode): its start (the
		// submission and its check, one transaction), and the drive in the
		// background. Its result is taken at return.
		const kk = k as unknown as {
			begin(name: string, input: unknown, id: string): Promise<{ id: string; token: number; parent?: string; gen: string; value: unknown }>;
			driveBackground(id: string, gen: string, name: string, input: unknown, parent: string | undefined, token: number): void;
		};
		let err: unknown;
		let gen = '';
		try {
			const b = await kk.begin('W', rawJSON(inputs[input]!), RUN);
			kk.driveBackground(b.id, b.gen, 'W', b.value, b.parent, b.token);
			gen = b.gen;
			this.subGen.set(s, gen);
		} catch (e) {
			err = e;
		}
		await this.settle();
		const found = this.found.slice(n);
		if (m.w.gen === 0) {
			if (err) throw err;
			const g = m.lastGen + 1;
			m.lastGen = g;
			this.genOf.set(this.wRow()!.generation!, g);
			m.w = { gen: g, status: 'running', ver, input, dg: input };
			m.startOf.set(g, { ver, input });
			m.drives.set(g, { pc: 'begin', ver, input });
			m.subs[s] = { st: 'created', verdict: '', seen: g, ver };
			return;
		}
		// The transaction found W's row: seen, and checked, in one.
		assert.ok(found.length > 0 && found[0] !== '', `the submission found no run: ${found}`);
		const seen = this.genOf.get(found[0]!) ?? 0;
		const verdict = m.w.input === input ? 'match' : 'mismatch';
		m.subs[s] = { st: 'submitted', verdict, seen, ver };
		if (!err) assert.equal(this.genOf.get(gen), seen, `joined run ${this.genOf.get(gen)}, found run ${seen}`);
		if (verdict === 'match') {
			assert.equal(err, undefined, `the same input was refused: ${err}`);
			this.facts.joins.push({ seen, checked: seen, input });
			return;
		}
		assert.equal((err as { kind?: string })?.kind, 'request_mismatch', `another input: ${err}`);
		const after = this.snapshot();
		const changed = JSON.stringify([...before]) !== JSON.stringify([...after]) || this.drives.length !== drives || JSON.stringify(handlers) !== JSON.stringify(this.handlersOut());
		this.facts.refusals.push({ seen, checked: seen, input, changed });
	}

	/** Submitter s is given its run's result (what run returns in wait mode), by the process of its version now. */
	private async giveResult(s: string): Promise<void> {
		const m = this.m;
		const sb = m.subs[s]!;
		const same = m.w.gen === sb.seen;
		// The model gives the result now (the run there has finished, or is
		// another): run returns without any other step. One still waiting once
		// everything settled waits for something the model does not do.
		const k = this.process(sb.ver) as unknown as { awaitResult(id: string, gen: string): Promise<string> };
		let given: { res?: string; err?: unknown } | undefined;
		k.awaitResult(RUN, this.subGen.get(s)!).then((res) => (given = { res }), (err) => (given = { err }));
		await this.settle();
		assert.ok(given, `the submitter of run ${sb.seen} is not given a result, though run ${m.w.gen} is there (${m.w.status})`);
		let from = 0;
		if (given.err === undefined) from = this.genOf.get(given.res!.split('@')[1]!) ?? -1;
		else if (given.err instanceof CancelledError) from = 1; // only run 1 is cancelled
		else if (!(given.err instanceof ResultLostError)) throw new Error(`the result: ${given.err}`);
		if (from === 0) {
			assert.ok(!same, `run ${sb.seen} is there, but its result was lost: ${given.err}`);
			m.subs[s] = { ...sb, st: 'lost' };
			return;
		}
		this.facts.returns.push({ of: sb.seen, from });
		// The model gives an error when the run of seen is gone.
		assert.ok(same, `GenerationsApart: the submitter of run ${sb.seen} was given run ${from}'s result`);
		m.subs[s] = { ...sb, st: 'returned' };
	}

	private async foreignRun(): Promise<void> {
		const m = this.m;
		const row = this.wRow()!;
		const rt = (this.a.backend as EmbeddedBackend).runtime;
		await rt.run('kairo.call/pay', { in: rawJSON(inputs.big2!) }, { runId: slot('big'), parent: RUN, parentGen: row.generation, request: newRequest('action', 'pay', null, inputs.big2!) });
		await this.settle();
		const call = this.rowOf(slot('big'));
		assert.ok(call, 'the foreign call');
		this.foreign.add(call.generation!);
		this.cgGen.set(m.nextCg, call.generation!);
		m.calls.big = { cg: m.nextCg, pgen: m.w.gen, status: 'out', orig: 'big2', dg: 'big2', legacy: false };
		m.handlers.set(m.nextCg, 'big');
		m.nextCg++;
		m.foreign = true;
	}

	/** Runs op if enabled: whether it ran (and the checks held). */
	async apply(op: unknown[]): Promise<boolean> {
		if (!this.m.enabled(op)) return false;
		await this.step(op);
		const name = op.join(' ');
		this.checkInvariants(name);
		this.checkSDK(name);
		return true;
	}
}

/**
 * The traces of scripts/qualification/tlc-sdk-identity.sh, each required,
 * with how many of their steps the decided rules enable (all, but
 * NoKeepStart's: its run waits for the approval its start input needs).
 */
const identityTraces: { file: string; legacy: boolean; steps: number }[] = [
	{ file: 'sdk-identity-completes.json', legacy: false, steps: -1 },
	{ file: 'sdk-identity-completes-legacy.json', legacy: true, steps: -1 },
	{ file: 'sdk-identity-no-keep-start.json', legacy: false, steps: 3 },
	{ file: 'sdk-identity-no-check-resubmit.json', legacy: false, steps: -1 },
	{ file: 'sdk-identity-no-lossless.json', legacy: false, steps: -1 },
	{ file: 'sdk-identity-no-version-only-joins.json', legacy: false, steps: -1 },
	{ file: 'sdk-identity-no-refuse-leaves-run.json', legacy: false, steps: -1 },
	{ file: 'sdk-identity-no-check-call.json', legacy: false, steps: -1 },
	{ file: 'sdk-identity-no-keep-digest.json', legacy: false, steps: -1 },
	{ file: 'sdk-identity-no-same-gen.json', legacy: false, steps: -1 },
	{ file: 'sdk-identity-no-same-gen-always.json', legacy: false, steps: -1 },
	{ file: 'sdk-identity-no-same-gen-always-same-input.json', legacy: false, steps: -1 },
	{ file: 'sdk-identity-no-lost-is-unverifiable.json', legacy: false, steps: -1 },
	{ file: 'sdk-identity-no-lost-is-unverifiable-own.json', legacy: false, steps: -1 },
	{ file: 'sdk-identity-no-legacy-by-format.json', legacy: false, steps: -1 },
	{ file: 'sdk-identity-no-legacy-exception.json', legacy: true, steps: -1 },
	{ file: 'sdk-identity-no-stop-unverifiable.json', legacy: false, steps: -1 },
	{ file: 'sdk-identity-no-stop-unverifiable-foreign.json', legacy: false, steps: -1 },
	{ file: 'sdk-identity-no-check-gen.json', legacy: false, steps: -1 },
	{ file: 'sdk-identity-no-check-return-gen.json', legacy: false, steps: -1 },
	{ file: 'sdk-identity-no-check-return-gen-same-input.json', legacy: false, steps: -1 },
];

/** A seeded generator (mulberry32): the same steps for a seed every time. */
function rng(seed: number): (n: number) => number {
	let a = (seed * 0x9e3779b1 + 0x99) >>> 0;
	return (n) => {
		a = (a + 0x6d2b79f5) >>> 0;
		let t = a;
		t = Math.imul(t ^ (t >>> 15), t | 1);
		t ^= t + Math.imul(t ^ (t >>> 7), t | 61);
		return (((t ^ (t >>> 14)) >>> 0) / 4294967296) * n | 0;
	};
}

describe('the SDK identity model (SQLite)', { skip: !qualification || !hasGo }, () => {
	test('the SDK identity model (SQLite)', async (t) => {
		const files = readdirSync(traces).filter((f) => f.endsWith('.json'));
		assert.equal(files.length, identityTraces.length, `${files.length} traces in ${traces}, ${identityTraces.length} replayed here`);
		for (const tr of identityTraces) {
			await t.test(tr.file, async (tt) => {
				const ops = JSON.parse(readFileSync(join(traces, tr.file), 'utf8')) as unknown[][];
				assert.ok(ops.length > 0, `the TLC trace ${tr.file}`);
				const steps = tr.steps < 0 ? ops.length : tr.steps;
				const w = new World();
				try {
					await w.init(tr.legacy);
					for (const [i, op] of ops.entries()) {
						if (!(await w.apply(op))) {
							assert.equal(i, steps, `${op} (step ${i + 1}): not enabled; ${steps} steps were to be`);
							tt.diagnostic(`${op} (step ${i + 1}): not enabled by the decided rules (drive of run 1: ${w.m.drive(1).pc})`);
							return;
						}
					}
					assert.equal(steps, ops.length, `all ${ops.length} steps ran; ${steps} were to be`);
					if (tr.file.includes('completes')) {
						// The positive witness: a replay after a restart took the
						// finished payment's result, and W completed with it.
						assert.ok(w.m.reused && w.wRow()?.status === 'completed', `W did not complete by reusing P: reused ${w.m.reused}, ${JSON.stringify(w.wRow())}`);
					}
				} finally {
					await w.end();
				}
			});
		}
		await t.test('seeds', async (tt) => {
			const n = Number(process.env.KAIRO_MODEL_SEEDS) || 30;
			const ops: unknown[][] = [];
			for (const g of [1, 2]) for (const o of ['begin', 'approve', 'reach', 'wait-p', 'resume', 'complete']) ops.push([o, g]);
			for (const s of ['s2', 's3']) {
				for (const [v, i] of [['v1', 'big1'], ['v2', 'big1'], ['v1', 'big2'], ['v1', 'small']]) ops.push(['submit', s, v, i]);
				ops.push(['check', s], ['return', s]);
			}
			ops.push(['complete', 3], ['foreign'], ['corrupt', 'big'], ['corrupt', 'small'], ['restart'], ['cancel'], ['remove']);
			let total = 0;
			for (let seed = 0; seed < n; seed++) {
				const legacy = seed % 5 === 4;
				const next = rng(seed);
				const w = new World();
				const done: string[] = [];
				try {
					await w.init(legacy);
					for (let tries = 0; tries < 200 && done.length < 14; tries++) {
						const op = ops[next(ops.length)]!;
						// Operations the model does not enable are skipped, as a
						// generator over enabled steps would.
						try {
							if (await w.apply(op)) {
								done.push(op.join(' '));
								total++;
							}
						} catch (e) {
							throw new Error(`seed ${seed} (legacy ${legacy}) after ${done.join(', ')}: ${op.join(' ')}: ${(e as Error).message}`, { cause: e });
						}
					}
				} finally {
					await w.end();
				}
			}
			tt.diagnostic(`${n} seeds, ${total} steps`);
		});
	});
});
