// ADR 0099: a run keeps the request it started with. It is driven with its
// own input; a request that reaches it (a submission with its id, a replay
// reaching a call or a child) is checked with its start information, in the
// transaction that finds it; and one refused changes nothing of the store.
// The same cases as sdk/go/identity_internal_test.go,
// identity_review_internal_test.go, identity_review2_internal_test.go and
// kairotest/identity.go, on SQLite (and PostgreSQL, when given). Needs go.
//
// JavaScript's numbers do not tell 9007199254740992 from 9007199254740993:
// an input is given exactly with JSON.rawJSON (what JSON.stringify writes
// as it is), the SDK's way to a number a JavaScript number cannot hold. The
// call id is of the input as JSON.parse reads it (one id for both); the
// digest is of the text (two requests).

import assert from 'node:assert/strict';
import { spawnSync } from 'node:child_process';
import { createHash } from 'node:crypto';
import { mkdtempSync, rmSync } from 'node:fs';
import { createRequire } from 'node:module';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import { after, before, describe, test } from 'node:test';

import { EmbeddedBackend } from './backend.ts';
import { InputError } from './digest.ts';
import { Divergence } from './divergence.ts';
import type { Embedded } from './embedded.ts';
import {
	exactValue,
	jsonText,
	newRequest,
	rawMember,
	refusalOf,
	RequestMismatchError,
	RequestUnverifiableError,
	verifyRequest,
	type RunRequest,
} from './identity.ts';
import { ObservationKind, type Observation } from './observe.ts';
import { waitRoot } from './plans.ts';
import { ParentUnavailableError, PostgresStore, SQLiteStore, WorkflowRetryError, type Changes, type LeaseRow, type RunRow, type Store, type TimerRow } from './store.ts';
import { CancelledError, Context, Kairo, ReplayBoundaryError, ResultLostError, Suspended, WorkflowError, type KairoOptions } from './workflow.ts';
import { AsyncLocalStorage } from 'node:async_hooks';

const repo = resolve(import.meta.dirname, '../../..');
const dir = mkdtempSync(join(tmpdir(), 'kairo-identity-'));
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

const rawJSON = (JSON as unknown as { rawJSON: (t: string) => unknown }).rawJSON;
const BIG1 = '9007199254740992';
const BIG2 = '9007199254740993';
const quiet = { warn: () => {}, error: () => {} };
const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));

/** Waits until cond holds; the bound is only against a hang, reported with what. */
async function waitUntil(cond: () => boolean | Promise<boolean>, what: string): Promise<void> {
	for (let i = 0; i < 1000; i++) {
		if (await cond()) return;
		await sleep(10);
	}
	throw new Error(`not reached: ${what}`);
}

/** A promise let go from outside, once; open() again does nothing. */
function gate(): { p: Promise<void>; open: () => void; opened: boolean } {
	let open!: () => void;
	const g = { p: new Promise<void>((r) => (open = r)), open: () => {}, opened: false };
	g.open = () => {
		g.opened = true;
		open();
	};
	return g;
}

/** A call's run id, as the SDK makes it (ADR 0049): for inputs whose canonical form is their JSON. */
function callId(workflow: string, kind: string, canon: string, n = 0): string {
	return `${workflow}/${createHash('sha256').update(kind + '\0' + canon).digest('hex').slice(0, 24)}.${n}`;
}

function mismatchOn(e: unknown, run: string, ...differs: string[]): boolean {
	assert.ok(e instanceof RequestMismatchError, `want a mismatch of ${run} in ${differs}: ${e}`);
	assert.equal(e.runId, run);
	assert.deepEqual(e.differs, differs);
	assert.equal(e.kind, 'request_mismatch');
	return true;
}

// ---- the store, checked ----

/** What the store keeps of a run's tree: every row (all its columns), its events, timers and leases (the drive's too). */
interface TreeState {
	runs: unknown[];
	events: Record<string, string[]>;
	timers: TimerRow[];
	leases: LeaseRow[];
}

/** A row as compared: its state as hex. */
function rowState(r: RunRow): unknown {
	return { ...r, state: Buffer.from(r.state).toString('hex') };
}

async function rootOf(s: Store, id: string): Promise<string> {
	for (;;) {
		const row = await s.get(id);
		if (!row?.parent) return id;
		id = row.parent;
	}
}

async function snapshotTree(s: Store, root: string): Promise<TreeState> {
	const st: TreeState = { runs: [], events: {}, timers: [], leases: [] };
	const runs = new Set([root]);
	for (const t of (await s.tree!(root)) ?? []) {
		st.runs.push(rowState(t.run));
		runs.add(t.run.id);
		st.events[t.run.id] = t.events.map((e) => JSON.stringify(e));
	}
	st.runs.sort((a, b) => ((a as RunRow).id < (b as RunRow).id ? -1 : 1));
	st.timers = (await s.dueTimers(Number.MAX_SAFE_INTEGER, 1 << 30)).filter((t) => runs.has(t.run)).sort((a, b) => (a.run < b.run ? -1 : a.run > b.run ? 1 : a.timer - b.timer));
	st.leases = (await s.expiredLeases(Number.MAX_SAFE_INTEGER, 1 << 30)).filter((l) => runs.has(l.run)).sort((a, b) => (a.run < b.run ? -1 : a.run > b.run ? 1 : a.act - b.act));
	return st;
}

const withoutDrive = (st: TreeState): TreeState => ({ ...st, leases: st.leases.filter((l) => l.act !== 0) });

/**
 * Serializes the store's writes of every process of one database (each
 * wrapped by checked), so that what a transaction did is what changed
 * between the snapshots taken around it.
 */
class Checks {
	private tail = Promise.resolve();
	/** Gives a new row the digest and its form an older or a broken writer would. */
	rewrite?: (row: RunRow) => void;
	readonly refusals: string[] = [];
	readonly failures: string[] = [];
	/** The last refusal's snapshot, by root. */
	readonly after = new Map<string, TreeState>();
	/** Transactions on a run, by id, that found it. */
	readonly reached = new Map<string, number>();
	/** Drive leases handed over (to nobody: a drive given up), by run. */
	readonly handed = new Set<string>();

	async locked<T>(f: () => Promise<T>): Promise<T> {
		const prev = this.tail;
		let release!: () => void;
		this.tail = new Promise<void>((r) => (release = r));
		await prev;
		try {
			return await f();
		} finally {
			release();
		}
	}

	verify(): void {
		assert.deepEqual(this.failures, [], 'refused transactions changed the store');
	}

	/** id's tree read through s, its writes held still. */
	treeOf(s: Store, root: string): Promise<TreeState> {
		return this.locked(() => snapshotTree(inner(s), root));
	}
}

const INNER = Symbol('inner');
const inner = (s: Store): Store => ((s as unknown as Record<symbol, Store>)[INNER] ?? s);
const WRITES = new Set(['renewLeases', 'expireLeases', 'removeFinished', 'claimDrive', 'endDrive', 'admitDestination', 'pruneDestinationRates']);

/**
 * A process's store, its writes serialized by c: a transaction whose
 * function refused a request (ADR 0099) is compared, the state of the run's
 * whole tree before it and after it, to be the same.
 */
function checked(store: Store, c: Checks): Store {
	return new Proxy(store, {
		get(target, prop) {
			if (prop === INNER) return target;
			const value = Reflect.get(target, prop, target) as unknown;
			if (typeof value !== 'function') return value;
			if (prop === 'withRun') {
				return <T>(id: string, fn: (row: RunRow | undefined) => Changes<T>) =>
					c.locked(async () => {
						const root = await rootOf(target, id);
						const before = await snapshotTree(target, root);
						let refusal: unknown;
						try {
							return await target.withRun(id, (row) => {
								if (row) c.reached.set(id, (c.reached.get(id) ?? 0) + 1);
								let ch: Changes<T>;
								try {
									ch = fn(row);
								} catch (e) {
									if (refusalOf(e) === e) refusal = e;
									throw e;
								}
								if (!row && ch.row && c.rewrite) c.rewrite(ch.row);
								return ch;
							});
						} finally {
							if (refusal) {
								const after = await snapshotTree(target, root);
								c.refusals.push(id);
								c.after.set(root, after);
								try {
									assert.deepStrictEqual(after, before);
								} catch {
									c.failures.push(`${id} (${refusal}):\nbefore ${JSON.stringify(before)}\nafter  ${JSON.stringify(after)}`);
								}
							}
						}
					});
			}
			if (prop === 'handOver') {
				return (l: LeaseRow) =>
					c.locked(async () => {
						await target.handOver(l);
						if (l.act === 0 && l.owner === '') c.handed.add(l.run);
					});
			}
			if (WRITES.has(prop as string)) return (...args: unknown[]) => c.locked(() => (value as (...a: unknown[]) => Promise<unknown>).apply(target, args));
			return (value as (...a: unknown[]) => unknown).bind(target);
		},
	});
}

/** Every row of root's tree keeps a digest of form 1. */
async function digested(s: Store, root: string): Promise<void> {
	for (const t of (await inner(s).tree!(root)) ?? []) {
		assert.equal(t.run.inputDigestVersion, 1, `run ${t.run.id} (${t.run.plan}): form ${t.run.inputDigestVersion}`);
		assert.match(t.run.inputDigest ?? '', /^[0-9a-f]{64}$/, `run ${t.run.id} (${t.run.plan}) keeps no digest`);
	}
}

/** The rows of root's tree keep the form and digest they were made with, however often they were written since. */
async function formsKept(s: Store, root: string, made: (r: RunRow) => void): Promise<void> {
	for (const t of (await inner(s).tree!(root)) ?? []) {
		const want = { ...t.run };
		made(want);
		assert.equal(t.run.inputDigestVersion, want.inputDigestVersion, `run ${t.run.id} (${t.run.plan}, ${t.run.seq} events): form`);
		assert.equal(t.run.inputDigest, want.inputDigest, `run ${t.run.id} (${t.run.plan}, ${t.run.seq} events): digest`);
	}
}

/** Writes a row as an SDK before ADR 0099 does: form 0, no digest. */
const legacy = (r: RunRow) => ((r.inputDigestVersion = 0), (r.inputDigest = ''));
const form = (version: number, digest: string) => (r: RunRow) => ((r.inputDigestVersion = version), (r.inputDigest = digest));
/** Breaks the digest of the rows a workflow's drive makes (its calls and children), not of the workflow submitted. */
const malformedCalls = (r: RunRow) => {
	if (r.parent) r.inputDigest = 'not-a-digest';
};

type Opener = () => Store;

async function open(store: Store, opts: KairoOptions & { leaseMs?: number; now?: () => number; owner?: string; keepFinished?: number } = {}): Promise<Kairo> {
	const { leaseMs, now, owner, keepFinished, ...kopts } = opts;
	const backend = await EmbeddedBackend.open({ store, wasm, leaseMs, now, owner, keepFinished });
	return new Kairo({ backend, logger: quiet, ...kopts });
}

const rt = (k: Kairo): Embedded => (k.backend as EmbeddedBackend).runtime;

// ---- the rules, alone ----

describe('the request a run is checked with (ADR 0099)', () => {
	test('a row is checked by its digest; one written before it by the input it keeps', () => {
		const q = (kind: string, name: string, dest: string | null, text: string): RunRequest => newRequest(kind, name, dest, text);
		const call = (input: string, version: number, digest: string): RunRow =>
			({ id: 'c', plan: 'kairo.call/pay', input, inputDigestVersion: version, inputDigest: digest, workflow: null }) as unknown as RunRow;
		const wf = (input: string, version: number, digest: string): RunRow =>
			({ id: 'w', plan: 'kairo.workflow', input, inputDigestVersion: version, inputDigest: digest, workflow: 'w' }) as unknown as RunRow;
		const pay = q('action', 'pay', null, BIG1);
		// Of the digest.
		verifyRequest('c', call(`{"in":${BIG1}}`, 1, pay.digest), pay);
		assert.throws(() => verifyRequest('c', call(`{"in":${BIG1}}`, 1, pay.digest), q('action', 'pay', null, BIG2)), (e) => mismatchOn(e, 'c', 'input'));
		assert.throws(() => verifyRequest('c', call(`{"in":${BIG1}}`, 1, pay.digest), q('action', 'charge', null, BIG1)), (e) => mismatchOn(e, 'c', 'name'));
		assert.throws(() => verifyRequest('c', call(`{"in":${BIG1}}`, 1, pay.digest), q('action', 'pay', 'eu', BIG1)), (e) => mismatchOn(e, 'c', 'destination'));
		assert.throws(() => verifyRequest('c', call(`{"in":${BIG1}}`, 1, pay.digest), q('wait', 'pay', null, BIG1)), (e) => mismatchOn(e, 'c', 'kind'));
		// A digest not of the request its row reads as: not joined.
		const other = q('action', 'pay', null, '1');
		assert.throws(() => verifyRequest('c', call(`{"in":1}`, 1, pay.digest), other), (e) => mismatchOn(e, 'c', 'input'));
		// Written before the digest: by the input it keeps, exactly (not rounded).
		verifyRequest('c', call(`{"in":9007199254740992.0}`, 0, ''), pay);
		assert.throws(() => verifyRequest('c', call(`{"in":${BIG2}}`, 0, ''), pay), (e) => mismatchOn(e, 'c', 'input'));
		const w = q('workflow', 'w', null, '{"a":[1.5,"x"],"b":1}');
		verifyRequest('w', wf('{"workflow":"w","input":{"b":1.0,"a":[15e-1,"\\u0078"]},"version":"v1"}', 0, ''), w);
		assert.throws(() => verifyRequest('w', wf('{"workflow":"v","input":{"b":1,"a":[1.5,"x"]}}', 0, ''), w), (e) => mismatchOn(e, 'w', 'name'));
		// Unverifiable: the four forms, and a row of the form before whose input cannot be read.
		for (const row of [call(`{"in":1}`, 1, ''), call(`{"in":1}`, 1, 'Z'.repeat(64)), call(`{"in":1}`, 0, 'a'.repeat(64)), call(`{"in":1}`, 2, 'a'.repeat(64)),
			call('not json', 0, ''), wf('{"workflow":"w"}', 0, ''), call('{"in":{"a":1,"a":2}}', 0, '')]) {
			assert.throws(() => verifyRequest('c', row, pay), (e) => e instanceof RequestUnverifiableError && e.runId === 'c' && e.kind === 'request_unverifiable', JSON.stringify(row));
		}
	});

	test('one call id, two digests: the numbers JSON.parse rounds are told apart (decision 3)', () => {
		assert.equal(Number(BIG1), Number(BIG2), 'one number to JavaScript, so one call id');
		assert.equal(jsonText(rawJSON(BIG2)), BIG2, 'given exactly with JSON.rawJSON');
		assert.notEqual(newRequest('action', 'pay', null, BIG1).digest, newRequest('action', 'pay', null, BIG2).digest);
		assert.equal(newRequest('action', 'pay', null, BIG1).digest, newRequest('action', 'pay', null, '9.007199254740992e15').digest);
	});

	test('an input is made JSON once, and kept exactly', () => {
		for (const bad of [NaN, Infinity, -Infinity, { a: [1, NaN] }, 1n, { n: 2n }]) {
			assert.throws(() => jsonText(bad), (e) => e instanceof InputError && e.kind === 'invalid_json', String(bad));
		}
		const cyclic: Record<string, unknown> = {};
		cyclic.self = cyclic;
		assert.throws(() => jsonText(cyclic), InputError);
		assert.equal(jsonText(undefined), 'null');
		let n = 0;
		const drifting = { toJSON: () => ++n };
		assert.equal(jsonText({ a: drifting }), '{"a":1}');
		assert.equal(n, 1);
		for (const text of [`{"in":${BIG2},"x":[1e+21,0.1,"\\u0000"]}`, `[${BIG2}]`, BIG2, '"s"', '{"1":2,"2":1,"__proto__":3}']) {
			assert.equal(JSON.stringify(exactValue(text)), text);
		}
		assert.equal(rawMember(`{"workflow":"w","input":{"n":${BIG2},"s":"}"},"version":"v"}`, 'input'), `{"n":${BIG2},"s":"}"}`);
		assert.equal(rawMember(`{ "in" : [1, {"a":"]"}] , "in":${BIG2} }`, 'in'), BIG2, 'the last of a key twice, as JSON.parse');
		assert.equal(rawMember('{"in":1}', 'input'), undefined);
		assert.equal(rawMember('[1]', 'in'), undefined);
	});
});

// ---- the suite: every store ----

/**
 * Submissions of one id at once, each with another input, through two
 * processes: one makes the run; each of the others is checked with it, in
 * the transaction that found it, and refused (decision 2). The run keeps the
 * input it was made with.
 */
async function concurrentSubmissions(opened: Opener): Promise<void> {
	const c = new Checks();
	const ks: Kairo[] = [];
	try {
		for (let i = 0; i < 2; i++) {
			const k = await open(checked(opened(), c));
			k.workflow('hold', async (ctx, input: string) => input + (await ctx.waitFor<string>('go')));
			await k.start();
			ks.push(k);
		}
		const n = 6;
		const results = await Promise.allSettled(Array.from({ length: n }, (_, i) => ks[i % 2]!.submit('hold', `in-${i}`, { id: 'same' })));
		const winners = results.flatMap((r, i) => (r.status === 'fulfilled' ? [i] : []));
		assert.equal(winners.length, 1, `submitted: ${JSON.stringify(results)}`);
		for (const r of results) if (r.status === 'rejected') mismatchOn(r.reason, 'same', 'input');
		assert.ok(c.refusals.length >= n - 1, `${c.refusals.length} refused transactions`);
		c.verify();
		const winner = winners[0]!;
		const want = `in-${winner}`;
		await ks[1 - (winner % 2)]!.submit('hold', want, { id: 'same' });
		await ks[winner % 2]!.signal('same', 'go', '!');
		assert.equal(await ks[winner % 2]!.result('same'), `${want}!`);
		await digested(rt(ks[0]!).givenStore(), 'same');
	} finally {
		for (const k of ks) await k.close();
	}
}

/**
 * A run waiting for an approval its input needs: a submission of its id
 * with another input is refused and changes nothing; one of the same input
 * through a process whose current version needs no approval joins it, and
 * the run goes on with its own version and input, still waiting (#211;
 * decision 1).
 */
async function approvalIsNotSkipped(opened: Opener): Promise<void> {
	const c = new Checks();
	let paid = 0;
	const approval = async (ctx: Context, input: string) => {
		if (input === 'approval-required') await ctx.waitFor<string>('approve');
		paid++;
		return `v1:${input}`;
	};
	const s1 = checked(opened(), c);
	const k1 = await open(s1, { mode: 'suspend' });
	const k2 = await open(checked(opened(), c), { mode: 'suspend' });
	try {
		k1.workflow('pay', approval, { version: 'v1' });
		await k1.start();
		// A process of v2 (no approval), that still drives v1's runs.
		k2.workflow('pay', approval, { version: 'v1', draining: true });
		k2.workflow('pay', async (_ctx, input: string) => (paid++, `v2:${input}`), { version: 'v2' });
		await k2.start();
		await assert.rejects(k1.run('pay', 'approval-required', { id: 'r' }), Suspended);
		for (const k of [k1, k2]) {
			const before = await c.treeOf(s1, 'r');
			await assert.rejects(k.run('pay', 'other', { id: 'r' }), (e) => mismatchOn(e, 'r', 'input'));
			assert.deepStrictEqual(await c.treeOf(s1, 'r'), before, 'a refused submission changed the run');
		}
		// The same input, through v2: joins, driven by v1 with its input.
		await assert.rejects(k2.run('pay', 'approval-required', { id: 'r' }), Suspended);
		const ri = await k2.backend.get('r');
		assert.equal(ri.status, 'running');
		assert.equal(ri.version, 'v1');
		assert.equal(paid, 0, 'the approval was skipped');
		await k1.signal('r', 'approve', 'yes');
		assert.equal(await k2.run('pay', 'approval-required', { id: 'r' }), 'v1:approval-required');
		assert.equal(paid, 1);
		assert.equal(c.refusals.length, 2, `refused: ${c.refusals}`);
		c.verify();
		await digested(s1, 'r');
	} finally {
		await k1.close();
		await k2.close();
	}
}

/**
 * 9007199254740992 and 9007199254740993 are one call id (its canonical form
 * is float64's), but two requests (decision 3): a submission with the other
 * is refused, one with the same value written otherwise joins.
 */
async function callIdCollision(opened: Opener): Promise<void> {
	const c = new Checks();
	const k = await open(checked(opened(), c));
	const paid = new Map<string, number>();
	try {
		k.defineAction('pay', { effect: 'real', handler: async (amount: number) => (paid.set(String(amount), (paid.get(String(amount)) ?? 0) + 1), `paid ${amount}`) });
		k.workflow('order', async (ctx, amount: number) => ctx.call<string>('pay', amount));
		await k.start();
		assert.equal(await k.run('order', Number(BIG1), { id: 'o' }), `paid ${BIG1}`);
		await assert.rejects(k.run('order', rawJSON(BIG2), { id: 'o' }), (e) => mismatchOn(e, 'o', 'input'));
		for (const same of [Number(BIG1), rawJSON('9.007199254740992e15'), rawJSON('9007199254740992.000')])
			assert.equal(await k.run('order', same, { id: 'o' }), `paid ${BIG1}`, JSON.stringify(same));
		assert.deepEqual([...paid], [[BIG1, 1]]);
		c.verify();
		await digested(rt(k).givenStore(), 'o');
	} finally {
		await k.close();
	}
}

/**
 * A replay reaching a call or a child workflow made for another request
 * (here a workflow that reads its amount from outside its record, the
 * replay with the other integer of one call id) neither goes on with it nor
 * uses its result: the drive stops, as one that left its record, with
 * nothing made; the workflow is not failed, and goes on once its replay asks
 * for what was made (ADR 0084, 0099). Rows written before the digest
 * (legacy) are checked by the input they keep; a digest that is malformed
 * cannot be checked, and stops the drive too.
 */
async function reachedRequestIsChecked(opened: Opener, tc: { name: string; child?: boolean; rewrite?: (r: RunRow) => void; replay: string; stuck: string }): Promise<void> {
	const id = `reach-${tc.name}`;
	const c = new Checks();
	c.rewrite = tc.rewrite;
	const LEASE = 50;
	let now = Date.now();
	let stuck = '';
	const store = checked(opened(), c);
	const k = await open(store, { leaseMs: LEASE, now: () => now, observe: (o: Observation) => o.kind === ObservationKind.runStuck && (stuck = o.error ?? '') });
	/** Waits until the drive of id was given up, calls then, and moves the clock past the lease. */
	const expire = async (then?: () => Promise<void> | void) => {
		await waitUntil(() => c.handed.has(id), `the drive of ${id} given up`);
		c.handed.delete(id);
		await then?.();
		now += 2 * LEASE;
	};
	const paid = new Map<string, number>();
	let amount = BIG1;
	let drives = 0;
	try {
		k.defineAction('pay', { effect: 'real', handler: async (n: number) => (paid.set(String(n), (paid.get(String(n)) ?? 0) + 1), `paid ${n}`) });
		k.workflow('kid', async (ctx, n: number) => ctx.call<string>('pay', n));
		k.workflow('w', async (ctx) => {
			let out: string | undefined;
			let err: unknown;
			try {
				out = tc.child ? await ctx.workflow<string>('kid', rawJSON(amount)) : await ctx.call<string>('pay', rawJSON(amount));
			} catch (e) {
				err = e; // even caught, it stops
			}
			if (++drives === 1) throw new WorkflowRetryError('replay me');
			if (err) throw err;
			return out;
		});
		await k.start();
		const res = k.run<string>('w', null, { id });
		res.catch(() => {});
		await expire(() => void (amount = tc.replay));
		await waitUntil(() => stuck !== '', 'the drive stuck');
		await waitUntil(() => c.refusals.length > 0, 'a refusal');
		// The drive stops: once it is given up, nothing of the tree changed
		// since the refusal but its drive lease.
		await expire(async () => {
			const refusal = c.after.get(id);
			assert.ok(refusal, 'no refusal of the tree');
			assert.deepStrictEqual(withoutDrive(await c.treeOf(store, id)), withoutDrive(refusal), 'the stopped drive changed the tree');
			assert.match(stuck, new RegExp(tc.stuck));
			const info = await k.backend.get(id);
			assert.equal(info.status, 'running', 'the stopped workflow');
			assert.deepEqual([...paid], [[BIG1, 1]]);
			c.rewrite = undefined;
			amount = BIG1; // the replay asks for what was made
		});
		if (tc.rewrite && tc.replay === BIG1) {
			// What cannot be checked stays so: the workflow is left to be cancelled.
			await k.cancel(id);
			await assert.rejects(res, CancelledError);
		} else assert.equal(await res, `paid ${BIG1}`);
		// Written again and again since, its rows keep the form and digest
		// they were made with.
		if (tc.rewrite) await formsKept(store, id, tc.rewrite);
		else await digested(store, id);
		assert.deepEqual([...paid], [[BIG1, 1]]);
		c.verify();
	} finally {
		await k.close();
	}
}

/** A run of an id whose earlier run's tree was removed is another: a submission is checked with the run there now (ADR 0097, 0099). */
async function generationsSwap(opened: Opener): Promise<void> {
	const c = new Checks();
	let skew = 0;
	const k = await open(checked(opened(), c), { keepFinished: 60_000, now: () => Date.now() + skew });
	try {
		k.workflow('echo', async (_ctx, input: string) => `echo ${input}`);
		await k.start();
		assert.equal(await k.run('echo', 'first', { id: 'g' }), 'echo first');
		const first = (await rt(k).row('g'))!;
		skew = 120_000;
		await k.backend.tick!();
		await assert.rejects(k.backend.get('g'), /no run/, 'run 1 was not removed');
		assert.equal(await k.run('echo', 'second', { id: 'g' }), 'echo second');
		const second = (await rt(k).row('g'))!;
		assert.notEqual(second.generation, first.generation);
		assert.notEqual(second.inputDigest, first.inputDigest);
		await assert.rejects(k.run('echo', 'first', { id: 'g' }), (e) => mismatchOn(e, 'g', 'input'));
		assert.equal(await k.run('echo', 'second', { id: 'g' }), 'echo second');
		c.verify();
	} finally {
		await k.close();
	}
}

/**
 * A real call that finished is not made again by a replay in another
 * process after this one stopped: its record is checked (by its digest, or a
 * row written before the digest by the input it keeps), and its result used
 * (ADR 0050, 0099).
 */
async function confirmedResultReused(opened: Opener, old: boolean): Promise<void> {
	const id = `reuse-${old}`;
	const c = new Checks();
	if (old) c.rewrite = legacy;
	const paid: string[] = [];
	const define = (k: Kairo) => {
		k.defineAction('pay', { effect: 'real', handler: async (n: number) => (paid.push(String(n)), `paid ${n}`) });
		k.workflow('order', async (ctx, n: number) => {
			const r = await ctx.call<string>('pay', n);
			return `${r} ${await ctx.waitFor<string>('go')}`;
		});
	};
	const k1 = await open(checked(opened(), c), { owner: 'p1' });
	define(k1);
	await k1.start();
	await k1.submit('order', rawJSON(BIG2), { id });
	await waitUntil(async () => (await k1.children(id)).some((r) => r.plan === 'kairo.wait/go'), 'the wait');
	const pay = (await k1.children(id)).find((r) => r.plan === 'kairo.call/pay')!.run_id;
	await k1.close();
	c.rewrite = undefined; // the process after: of this SDK
	const found = c.reached.get(pay) ?? 0;
	let stuck = '';
	const s2 = checked(opened(), c);
	const k2 = await open(s2, { owner: 'p1', observe: (o: Observation) => o.kind === ObservationKind.runStuck && (stuck = o.error ?? '') });
	try {
		define(k2);
		await k2.start();
		await k2.signal(id, 'go', 'ok');
		// It finishes, or its replay stops (refused): not waited for.
		await waitUntil(async () => ['completed', 'failed'].includes((await k2.backend.get(id)).status) || stuck !== '', 'the workflow');
		assert.equal(stuck, '', 'the replay stopped');
		assert.equal(await k2.result(id), `paid ${BIG1} ok`);
		assert.ok((c.reached.get(pay) ?? 0) > found, `the replay did not reach the call ${pay}`);
		assert.deepEqual(paid, [BIG1], 'paid once');
		assert.deepEqual(c.refusals, []);
		if (old) await formsKept(s2, id, legacy); // finished by this SDK: still rows of the form before
		else await digested(s2, id);
	} finally {
		await k2.close();
	}
}

/**
 * A run made before the digest (by an older SDK) is checked by the input it
 * keeps: a submission of the same request joins it, one of another is
 * refused; a digest of another form, or malformed, cannot be checked.
 */
async function rowsWithoutDigest(opened: Opener, name: string, rewrite: (r: RunRow) => void): Promise<void> {
	const id = `old-${name.replaceAll(' ', '-')}`;
	const c = new Checks();
	c.rewrite = rewrite;
	const s = checked(opened(), c);
	const k = await open(s, { mode: 'suspend' });
	try {
		k.workflow('hold', async (ctx) => ctx.waitFor<string>('go'));
		await k.start();
		await k.submit('hold', { b: 1, a: [rawJSON('1.50'), 'x'] }, { id });
		c.rewrite = undefined;
		await formsKept(s, id, rewrite);
		// The same request, written otherwise.
		const same = { a: [rawJSON('15e-1'), 'x'], b: rawJSON('1.0') };
		let before: TreeState;
		if (name === 'legacy') {
			await assert.rejects(k.run('hold', same, { id }), Suspended);
			before = await c.treeOf(s, id);
			await assert.rejects(k.run('hold', { a: 1, b: 1 }, { id }), (e) => mismatchOn(e, id, 'input'));
			// Joined, driven, and written since: still of the form before, its
			// digest not written back.
			await formsKept(s, id, rewrite);
		} else {
			before = await c.treeOf(s, id);
			await assert.rejects(k.run('hold', same, { id }), (e) => e instanceof RequestUnverifiableError && e.runId === id);
		}
		assert.deepStrictEqual(await c.treeOf(s, id), before, 'the run changed');
		await k.backend.get(id); // it is still read
		c.verify();
	} finally {
		await k.close();
	}
}

/**
 * A submission that joins a run with the same input written otherwise does
 * not drive it with its own: the run goes on with the input of its start,
 * whoever drives it (decision 1). Here the keys' order tells them apart.
 */
async function drivenWithItsOwnInput(opened: Opener): Promise<void> {
	let now = Date.now();
	const k = await open(opened(), { mode: 'suspend', leaseMs: 60_000, now: () => now });
	const inputs: string[] = []; // what each drive was given
	try {
		k.workflow('raw', async (_ctx, input: unknown) => {
			inputs.push(JSON.stringify(input));
			if (inputs.length === 1) throw new WorkflowRetryError('drive me again');
			return JSON.stringify(input);
		});
		await k.start();
		await assert.rejects(k.run('raw', { n: rawJSON('1.0'), s: 'A' }, { id: 'own' }), Suspended);
		now += 120_000; // its lease, given up, expires
		const started = '{"n":1,"s":"A"}';
		assert.equal(await k.run('raw', { s: 'A', n: 1 }, { id: 'own' }), started);
		assert.ok(inputs.length >= 2, `${inputs.length} drives`);
		for (const [i, input] of inputs.entries()) assert.equal(input, started, `drive ${i + 1}`);
	} finally {
		await k.close();
	}
}

/**
 * The submission a hook is for: its async context (submission.run with
 * its token). Node has no task of a submission's own: what it starts runs
 * in its context too, but none of that reads or locks id before its own
 * transaction that finds the run and the read that follows it (begin
 * returns before the drive it starts is begun). Reads elsewhere, as the
 * process's own wakes on a notification or another process's, are not its.
 */
const submission = new AsyncLocalStorage<symbol>();

interface Hook {
	store: Store;
	/** Runs then once, by the submission of token (or anyone: by any reader). */
	arm: (then: () => Promise<void>, token?: symbol) => void;
	armed: () => boolean;
	/** Whether a transaction on id found the run since it was armed (by whom it counts). */
	found: () => boolean;
	/** Which read or transaction ran then, and in whose context. */
	by: () => string;
}

/**
 * Store s runs then once, once armed: right after the first transaction on
 * id that found a run of it, or (afterRead) right after the read of id that
 * follows that transaction; both by the submission armed with (its async
 * context), unless anyone.
 */
function hooked(s: Store, id: string, afterRead: boolean, anyone = false): Hook {
	let then: (() => Promise<void>) | undefined;
	let token: symbol | undefined;
	let found = false;
	let by = '';
	const ours = () => anyone || (token !== undefined && submission.getStore() === token);
	const mark = (what: string) => (by = `${what} in ${token !== undefined && submission.getStore() === token ? 'the submission' : 'another context'}`);
	const store = new Proxy(s, {
		get(target, prop) {
			const value = Reflect.get(target, prop, target) as unknown;
			if (prop === 'withRun') {
				return async <T>(rid: string, fn: (row: RunRow | undefined) => Changes<T>) => {
					let saw = false;
					const r = await target.withRun(rid, (row) => ((saw = !!row), fn(row)));
					if (saw && rid === id && then && ours()) {
						if (!afterRead) {
							const f = then;
							then = undefined;
							mark('the transaction');
							await f();
						}
						found = true;
					}
					return r;
				};
			}
			if (prop === 'get') {
				return async (rid: string) => {
					const row = await target.get(rid);
					if (rid === id && afterRead && found && then && ours()) {
						const f = then;
						then = undefined;
						mark('a read');
						await f();
					}
					return row;
				};
			}
			return typeof value === 'function' ? (value as (...a: unknown[]) => unknown).bind(target) : value;
		},
	});
	return {
		store,
		arm: (f, t) => ((then = f), (token = t), (found = false)),
		armed: () => then !== undefined,
		found: () => found,
		by: () => by,
	};
}

/**
 * A submission checked with a finished run is given that run's result, or
 * none: if, right after its check (or its read after it), the run's tree is
 * removed and another run of the id finishes with another input, run does
 * not return that run's result (ADR 0097, 0099): the run it was checked with
 * finished, and its result is no longer kept. Replaced at the submission's
 * own transaction or read, before it reads its result, only
 * ResultLostError of the workflow will do: no result, undefined or null
 * included. #216's review, 1.
 */
async function resultIsOfTheRunChecked(opened: Opener, mode: 'wait' | 'suspend', afterRead: boolean): Promise<void> {
	const id = `checked-${mode}${afterRead ? '-after-read' : ''}`;
	const base = opened();
	const h = hooked(base, id, afterRead);
	const k = await open(h.store, { mode });
	const other = await open(opened(), { mode });
	try {
		for (const x of [k, other]) {
			x.workflow('echo', async (_ctx, input: string) => `echo ${input}`);
			await x.start();
		}
		assert.equal(await k.run('echo', 'first', { id }), 'echo first');
		const errors: string[] = [];
		const token = Symbol('submission');
		h.arm(async () => {
			// Run 1's tree removed; run 2 of the id, of another input, made and
			// finished by another process.
			await base.removeFinished(Date.now() + 3_600_000, 100);
			await other.run('echo', 'second', { id }).then(
				(got) => got !== 'echo second' && errors.push(`run 2: ${got}`),
				(e) => errors.push(`run 2: ${e}`),
			);
		}, token);
		const got = await submission.run(token, () => k.run('echo', 'first', { id })).then(
			(v) => ({ v }),
			(e: unknown) => ({ e }),
		);
		assert.ok(!h.armed(), 'the run was not replaced');
		assert.ok(h.by().endsWith('in the submission'), `replaced at ${h.by()}`);
		assert.ok(
			'e' in got && got.e instanceof ResultLostError,
			`replaced at ${h.by()}, the submission was given ${'v' in got ? JSON.stringify(got.v) : got.e}, not ResultLostError`,
		);
		assert.equal(got.e.lost, 'workflow');
		assert.equal(got.e.runId, id);
		assert.ok(got.e.message.includes(id), got.e.message);
		assert.deepEqual(errors, []);
	} finally {
		await k.close();
		await other.close();
	}
}

/**
 * Replaced at a read of the run by another context (a wake on a
 * notification, PostgreSQL's in #219's CI), right after the submission's
 * check: the submission may have read its own run's result first. It is
 * given that (run 1's), or ResultLostError of the workflow; never run 2's
 * result, nor none (ADR 0097, 0099).
 */
async function resultIsNeverOfAnotherRun(opened: Opener, mode: 'wait' | 'suspend'): Promise<void> {
	const id = `never-another-${mode}`;
	const base = opened();
	const h = hooked(base, id, true, true);
	let background: Promise<unknown> | undefined;
	// After the submission's transaction that finds the run, another context
	// reads it first, and replaces it there.
	const store = new Proxy(h.store, {
		get(target, prop) {
			const value = Reflect.get(target, prop, target) as unknown;
			if (prop === 'withRun')
				return async <T>(rid: string, fn: (row: RunRow | undefined) => Changes<T>) => {
					const r = await target.withRun(rid, fn);
					if (rid === id && h.found() && h.armed() && !background) {
						background = submission.exit(() => target.get(rid));
						await new Promise((resolve) => setImmediate(resolve));
					}
					return r;
				};
			return typeof value === 'function' ? (value as (...a: unknown[]) => unknown).bind(target) : value;
		},
	});
	const k = await open(store, { mode });
	const other = await open(opened(), { mode });
	try {
		for (const x of [k, other]) {
			x.workflow('echo', async (_ctx, input: string) => `echo ${input}`);
			await x.start();
		}
		assert.equal(await k.run('echo', 'first', { id }), 'echo first');
		h.arm(async () => {
			await base.removeFinished(Date.now() + 3_600_000, 100);
			assert.equal(await other.run('echo', 'second', { id }), 'echo second');
		});
		const got = await k.run('echo', 'first', { id }).then(
			(v) => ({ v }),
			(e: unknown) => ({ e }),
		);
		await background;
		assert.ok(!h.armed(), 'the run was not replaced');
		if ('v' in got) assert.equal(got.v, 'echo first', `replaced at ${h.by()}: given another run's result`);
		else assert.ok(got.e instanceof ResultLostError && got.e.lost === 'workflow' && got.e.runId === id, `replaced at ${h.by()}: ${got.e}`);
	} finally {
		await k.close();
		await other.close();
	}
}

/**
 * Every run is made with the digest of its request (decision 6): a
 * workflow's (submitted, a child, attached from outside), an action call's
 * (with its destination), a builtin's, a wait's (reached, or made by a
 * signal sent ahead of it).
 */
async function everyRunKeepsItsDigest(opened: Opener): Promise<void> {
	const s = opened();
	const k = await open(s, { mode: 'suspend' });
	try {
		k.defineAction('pay', { effect: 'real', handler: async (n: number) => n });
		k.workflow('kid', async (_ctx, n: number) => n);
		k.workflow('w', async (ctx) => {
			await ctx.call('pay', 1);
			await ctx.call('pay', 2, { destination: 'eu' });
			await ctx.workflow('kid', 3);
			await ctx.now();
			await ctx.random();
			return ctx.waitFor('go');
		});
		k.workflow('ahead', async (ctx) => `${await ctx.waitFor('first')} ${await ctx.waitFor('second')}`);
		await k.start();
		await assert.rejects(k.run('w', null, { id: 'w1' }), Suspended);
		await k.submit('kid', 4, { id: 'attached', parent: 'w1' });
		await k.sendSignal('w1', 'go', 'x');
		await assert.rejects(k.run('ahead', null, { id: 'a1' }), Suspended);
		assert.equal((await k.sendSignal('a1', 'second', 'y')).early, true, 'the wait was not made ahead');
		await k.sendSignal('a1', 'first', 'x');
		assert.equal(await k.result('a1'), 'x y');
		await digested(s, 'w1');
		await digested(s, 'a1');
		const plans = (await s.tree!('w1'))!.map((t) => t.run.plan);
		for (const plan of ['kairo.workflow', 'kairo.call/pay', 'kairo.call/kairo.now', 'kairo.call/kairo.random', 'kairo.wait/go'])
			assert.ok(plans.includes(plan), `${plan} in ${plans}`);
		assert.equal(plans.filter((p) => p === 'kairo.workflow').length, 3, `the root, a child and one attached: ${plans}`);
		const call = (await s.tree!('w1'))!.find((t) => t.run.plan === 'kairo.call/pay' && JSON.parse(t.run.input!).destination === 'eu')!.run;
		assert.equal(call.inputDigest, newRequest('action', 'pay', 'eu', '2').digest);
	} finally {
		await k.close();
	}
}

/**
 * An input with no canonical form (a lone surrogate, a number JSON cannot
 * keep) and a request whose name is not Unicode text are not submitted or
 * called: nothing is made (decision 3).
 */
async function inputWithoutCanonicalFormIsRejected(opened: Opener): Promise<void> {
	const s = opened();
	const k = await open(s, { mode: 'suspend' });
	try {
		k.workflow('w', async (_ctx, x: unknown) => x);
		k.workflow('bad\ud800', async (_ctx, x: unknown) => x);
		k.workflow('calls', async (ctx) => ctx.call('pay', NaN));
		k.defineAction('pay', { effect: 'real', handler: async (n: number) => n });
		await k.start();
		await assert.rejects(k.run('w', 'lone \ud800', { id: 'r1' }), (e) => e instanceof InputError && e.kind === 'lone_surrogate');
		await assert.rejects(k.run('w', NaN, { id: 'r2' }), (e) => e instanceof InputError && e.kind === 'invalid_json');
		await assert.rejects(k.run('w', 1n, { id: 'r3' }), (e) => e instanceof InputError && e.kind === 'invalid_json');
		await assert.rejects(k.run('bad\ud800', 1, { id: 'r4' }), (e) => e instanceof InputError && e.kind === 'request_not_unicode');
		for (const id of ['r1', 'r2', 'r3', 'r4']) assert.equal(await s.get(id), undefined, id);
		await assert.rejects(k.run('calls', null, { id: 'r5' }), (e) => e instanceof WorkflowError && /invalid_json/.test(e.message));
		assert.equal((await s.children('r5')).length, 0, 'the call was made');
	} finally {
		await k.close();
	}
}

/** Stores of a database, for the suite (one database per test). */
function suite(label: string, make: (name: string) => Opener, skip: boolean): void {
	describe(`a run keeps the request it started with (${label})`, { skip }, () => {
		test('concurrent submissions of one id: one makes it, the others are refused', () => concurrentSubmissions(make('concurrent')));
		test('the approval is not skipped by a submission of another input or version', () => approvalIsNotSkipped(make('approval')));
		test('two integers of one call id are two requests', () => callIdCollision(make('collision')));
		for (const tc of [
			{ name: 'call', replay: BIG2, stuck: 'started for another request: its input differs' },
			{ name: 'child', child: true, replay: BIG2, stuck: 'started for another request: its input differs' },
			{ name: 'legacy-call', rewrite: legacy, replay: BIG2, stuck: 'started for another request: its input differs' },
			{ name: 'legacy-child', child: true, rewrite: legacy, replay: BIG2, stuck: 'started for another request: its input differs' },
			{ name: 'malformed-call', rewrite: malformedCalls, replay: BIG1, stuck: 'its input digest is malformed' },
			{ name: 'malformed-child', child: true, rewrite: malformedCalls, replay: BIG1, stuck: 'its input digest is malformed' },
		])
			test(`a replay reaching a ${tc.name} of another request stops, changing nothing`, () => reachedRequestIsChecked(make(`reach-${tc.name}`), tc));
		test('a submission is checked with the run of its id now (generations)', () => generationsSwap(make('swap')));
		for (const old of [false, true]) test(`a finished real call is reused by a replay elsewhere (legacy ${old})`, () => confirmedResultReused(make(`reuse-${old}`), old));
		for (const [name, rewrite] of [
			['legacy', legacy],
			['form 1 without a digest', form(1, '')],
			['form 1 malformed', form(1, 'Z'.repeat(64))],
			['form 0 with a digest', form(0, 'a'.repeat(64))],
			['unknown form', form(2, 'a'.repeat(64))],
		] as const)
			test(`a row of ${name} is checked by its input, or cannot be`, () => rowsWithoutDigest(make(`old-${name.replaceAll(' ', '-')}`), name, rewrite));
		test('every drive is given the input of its start', () => drivenWithItsOwnInput(make('own')));
		for (const mode of ['wait', 'suspend'] as const)
			for (const afterRead of [false, true])
				test(`the result is of the run checked (${mode}${afterRead ? ', after the read' : ''})`, () => resultIsOfTheRunChecked(make(`checked-${mode}-${afterRead}`), mode, afterRead));
		for (const mode of ['wait', 'suspend'] as const)
			test(`the result is never of another run (${mode}, replaced at another's read)`, () => resultIsNeverOfAnotherRun(make(`never-${mode}`), mode));
		test('every run keeps the digest of its request', () => everyRunKeepsItsDigest(make('digests')));
		test('an input with no canonical form is not submitted', () => inputWithoutCanonicalFormIsRejected(make('canonical')));
	});
}

suite('SQLite', (name) => () => new SQLiteStore(join(dir, `${name}.db`)), !hasGo);

// PostgreSQL (KAIRO_SDK_PG_DSN, and KAIRO_SDK_PG_MODULE where "pg" is installed).
const dsn = process.env.KAIRO_SDK_PG_DSN;
const pgDir = process.env.KAIRO_SDK_PG_MODULE;
let pool: any;
const prefixes: string[] = [];
if (hasGo && dsn && pgDir) {
	before(() => {
		const pg = createRequire(join(pgDir, 'x.js'))('pg');
		pool = new pg.Pool({ connectionString: dsn, max: 16 });
	});
	after(async () => {
		for (const p of prefixes) for (const t of ['run', 'counter', 'event', 'timer', 'lease', 'rate']) await pool.query(`DROP TABLE IF EXISTS ${p}${t}`);
		await pool?.end();
	});
}
suite(
	'PostgreSQL',
	(name) => {
		const prefix = `ki${process.pid}_${prefixes.length}_`;
		prefixes.push(prefix);
		void name;
		return () => new PostgresStore(pool, { prefix });
	},
	!hasGo || !dsn || !pgDir,
);

// ---- #216's review: the failures found, each kept from coming back ----

describe("#216's review (ADR 0099)", { skip: !hasGo }, () => {
	/** Runs sql on the SQLite file path. */
	async function sql(path: string, ...qs: [string, ...unknown[]][]): Promise<void> {
		const { DatabaseSync } = (await import('node:' + 'sqlite')) as any;
		const db = new DatabaseSync(path);
		try {
			for (const [q, ...args] of qs) db.prepare(q).run(...args);
		} finally {
			db.close();
		}
	}

	/** Every row of the SQLite file's tables, as text. */
	async function dump(path: string): Promise<string> {
		const { DatabaseSync } = (await import('node:' + 'sqlite')) as any;
		const db = new DatabaseSync(path, { readOnly: true });
		try {
			return ['kairo_run', 'kairo_event', 'kairo_timer', 'kairo_lease']
				.map((t) => db.prepare(`SELECT * FROM ${t} ORDER BY 1, 2`).all().map((r: Record<string, unknown>) => `${t} ${JSON.stringify(r, (_k, v) => (v instanceof Uint8Array ? Buffer.from(v).toString('hex') : v))}`).join('\n'))
				.join('\n');
		} finally {
			db.close();
		}
	}

	// 2 and 7: every refusal of a submission of a child made before
	// generations leaves the store as it was: of another input, under another
	// parent (Parent), under a parent that can no longer have it. Not a
	// generation is given, to the child or its parent (ADR 0065, 0097).
	for (const tc of [
		{ name: 'another input', input: 'b', opts: { id: 'c', parent: 'p' }, prepare: '', want: RequestMismatchError },
		{ name: 'another parent', input: 'a', opts: { id: 'c', parent: 'q' }, prepare: '', want: ParentUnavailableError },
		{ name: 'its parent finished', input: 'a', opts: { id: 'c' }, prepare: `UPDATE kairo_run SET status = 'completed' WHERE id = 'p'`, want: ParentUnavailableError },
		{ name: 'another parent, finished', input: 'a', opts: { id: 'c', parent: 'q' }, prepare: `UPDATE kairo_run SET status = 'completed' WHERE id = 'p'`, want: ParentUnavailableError },
	] as const) {
		test(`a refusal of an old child changes nothing (${tc.name})`, async () => {
			const path = join(dir, `old-child-${tc.name.replaceAll(' ', '-').replaceAll(',', '')}.db`);
			const k = await open(new SQLiteStore(path), { mode: 'suspend' });
			try {
				k.workflow('hold', async (ctx) => ctx.waitFor<string>('go'));
				await k.start();
				for (const id of ['p', 'q']) await k.submit('hold', 'x', { id });
				await k.submit('hold', 'a', { id: 'c', parent: 'p' });
				await sql(path,
					[`UPDATE kairo_run SET generation = NULL, parent_generation = NULL WHERE id IN ('p', 'q', 'c')`],
					[`UPDATE kairo_timer SET generation = NULL WHERE run IN ('p', 'q', 'c')`],
					[`UPDATE kairo_lease SET generation = NULL WHERE run IN ('p', 'q', 'c')`],
					...(tc.prepare ? [[tc.prepare] as [string]] : []));
				const before = await dump(path);
				await assert.rejects(k.submit('hold', tc.input, tc.opts), tc.want);
				assert.equal(await dump(path), before, 'the refusal changed the store');
				// A new child under the parent: the parent is given its generation
				// then, and the child made under it.
				if (!tc.prepare) {
					await k.submit('hold', 'c', { id: 'child-2', parent: 'p' });
					const p = (await rt(k).row('p'))!;
					const c2 = (await rt(k).row('child-2'))!;
					assert.ok(p.generation && c2.parentGeneration === p.generation, `the parent ${p.generation}, the new child's ${c2.parentGeneration}`);
				}
			} finally {
				await k.close();
			}
		});
	}

	// 3: a replay's reach of a call is published once the call is checked
	// with its request, or made: not before. Stopped just before its check,
	// the call may not be recovered (mayAdvance false); refused, it never may,
	// not even in the transaction that refused it, before it rolls back; a
	// call made may, while its step runs (ADR 0062).
	for (const tc of [{ name: 'mismatch', replay: BIG2, match: false }, { name: 'match', replay: BIG1, match: true }]) {
		test(`a reach is published once checked (${tc.name})`, async () => {
			let now = Date.now();
			const pay = callId('w', 'kairo.call/pay', BIG1);
			const entered = gate();
			const release = gate();
			let armed = false;
			let inTx: ((err: unknown) => void) | undefined;
			const base = new SQLiteStore(join(dir, `reach-${tc.name}.db`));
			const store = new Proxy(base, {
				get(target, prop) {
					const value = Reflect.get(target, prop, target) as unknown;
					if (prop === 'withRun') {
						return async <T>(id: string, fn: (row: RunRow | undefined) => Changes<T>) => {
							// Every transaction on pay, until released: the drive of the
							// run, and the retry the first drive asked for, if it drives
							// w too (one process holds its drive lease), wait alike.
							if (id === pay && armed && !release.opened) {
								entered.open();
								await release.p;
							}
							if (id !== pay || !inTx) return target.withRun(id, fn);
							const check = inTx;
							return target.withRun(id, (row) => {
								try {
									const ch = fn(row);
									check(undefined);
									return ch;
								} catch (e) {
									check(e);
									throw e;
								}
							});
						};
					}
					return typeof value === 'function' ? (value as (...a: unknown[]) => unknown).bind(target) : value;
				},
			});
			const k = await open(store, { mode: 'suspend', leaseMs: 60_000, now: () => now });
			const out1 = gate(); // the step of the call w2 makes runs
			const stepGate = gate();
			try {
				k.defineAction('pay', {
					effect: 'real',
					handler: async (amount: number) => {
						if (amount === 1) {
							out1.open();
							await stepGate.p; // a call that is out
						}
						return `paid ${amount}`;
					},
				});
				let amount = BIG1;
				let drives = 0;
				k.workflow('w', async (ctx) => {
					const out = await ctx.call<string>('pay', rawJSON(amount));
					if (++drives === 1) throw new WorkflowRetryError('replay me');
					return out;
				});
				k.workflow('w2', async (ctx) => ctx.call<string>('pay', 1));
				await k.start();
				await assert.rejects(k.run('w', null, { id: 'w' }), Suspended);
				const wGen = (await base.get('w'))!.generation!;
				let publishedRefused = false;
				let refusedOnce = false;
				inTx = (err) => {
					if (refusalOf(err) === err && err) refusedOnce = true;
					if (err && rt(k).reachedBy(pay, wGen)) publishedRefused = true;
				};
				amount = tc.replay;
				armed = true;
				now += 120_000; // its lease, given up, expires
				const res = k.run<string>('w', null, { id: 'w' });
				res.catch(() => {});
				// Its drive, or (claiming its drive lease first) the retry the
				// first drive asked for, reaches the call.
				await waitUntil(() => entered.opened, 'the replay reaching the call');
				assert.equal(await rt(k).mayAdvance(pay), false, 'before its check: may advance');
				release.open();
				const err = await res.then(() => undefined, (e) => e);
				// The retry the first drive asked for may drive w too: run then
				// says Suspended, and that drive is the one that reaches the call.
				if (tc.match) {
					if (err instanceof Suspended) await waitUntil(async () => (await base.get('w'))?.status === 'completed', 'w completed');
					else assert.equal(err, undefined);
					assert.equal(JSON.parse((await base.get('w'))!.output!).payload.value, `paid ${BIG1}`);
					return;
				}
				assert.ok(err instanceof RequestMismatchError || (err instanceof Suspended && err.cause instanceof RequestMismatchError) || err instanceof Suspended, `the replay: ${err}`);
				await waitUntil(() => refusedOnce, 'the refusal');
				assert.equal(publishedRefused, false, 'refused: the reach was published in the transaction that refused the call');
				assert.equal(await rt(k).mayAdvance(pay), false, 'refused: may advance');
				// A call made (by another run): reached, while it is out.
				const res2 = k.run('w2', null, { id: 'w2' });
				res2.catch(() => {});
				await waitUntil(() => out1.opened, "w2's call's step running");
				const made = callId('w2', 'kairo.call/pay', '1');
				assert.equal(await rt(k).mayAdvance(made), true, 'a call made, its step running: its reach is not published');
				stepGate.open();
				await res2.catch(() => {});
			} finally {
				release.open();
				stepGate.open();
				await k.close();
			}
		});
	}

	// 4: Replay checks the records it reaches as a drive does: one made for
	// another request is not used; the evaluation stops at it, and nothing is
	// written.
	test('Replay checks the records it reaches', async () => {
		const path = join(dir, 'replay-checks.db');
		const k = await open(new SQLiteStore(path), { mode: 'suspend' });
		try {
			k.defineAction('pay', { effect: 'real', handler: async (n: number) => `paid ${n}` });
			let amount = BIG1;
			k.workflow('w', async (ctx) => ctx.call<string>('pay', rawJSON(amount)));
			await k.start();
			assert.equal(await k.run('w', null, { id: 'w' }), `paid ${BIG1}`);
			const before = await dump(path);
			amount = BIG2;
			const res = await k.replay('w');
			assert.equal(res.outcome, 'boundary');
			assert.equal(res.boundary?.status, 'mismatch');
			assert.equal(res.output, undefined);
			assert.ok((res.error as Error).cause instanceof RequestMismatchError, `${res.error}`);
			assert.equal(await dump(path), before, 'the replay wrote');
			amount = BIG1;
			const again = await k.replay('w');
			assert.equal(again.outcome, 'completed');
			assert.equal(again.output, `paid ${BIG1}`);
		} finally {
			await k.close();
		}
	});

	// 5: a call's, a child's and a workflow's input is made JSON once: its
	// id, its row's input, its digest and what its handler (or function) gets
	// are all of that text, though its toJSON gives another each time.
	test('an input is made JSON once', async () => {
		const s = new SQLiteStore(join(dir, 'json-once.db'));
		const k = await open(s, { mode: 'suspend' });
		try {
			const drifting = (n: { n: number }) => ({ toJSON: () => ++n.n });
			const n1 = { n: 0 };
			const n2 = { n: 0 };
			const n3 = { n: 0 };
			let got: unknown;
			let kid: unknown;
			let given: unknown;
			k.defineAction('pay', { effect: 'real', handler: async (amount: unknown) => ((got = amount), 'paid') });
			k.workflow('kid', async (_ctx, amount: unknown) => ((kid = amount), ''));
			k.workflow('w', async (ctx, input: unknown) => {
				given = input;
				await ctx.call('pay', drifting(n1));
				return ctx.workflow('kid', drifting(n2));
			});
			await k.start();
			await k.run('w', drifting(n3), { id: 'w' });
			for (const c of [
				{ id: callId('w', 'kairo.call/pay', '1'), kind: 'action', name: 'pay', member: 'in', n: n1 },
				{ id: callId('w', 'kairo.workflow/kid', '1'), kind: 'workflow', name: 'kid', member: 'input', n: n2 },
				{ id: 'w', kind: 'workflow', name: 'w', member: 'input', n: n3 },
			]) {
				const row = await s.get(c.id);
				assert.ok(row, `no run ${c.id} (made JSON ${c.n.n} times)`);
				assert.equal(rawMember(row.input!, c.member), '1', `${c.id} keeps ${row.input}`);
				assert.equal(row.inputDigest, newRequest(c.kind, c.name, null, '1').digest, `${c.id}: its digest is not its input's`);
				assert.equal(c.n.n, 1, `${c.id}: made JSON ${c.n.n} times`);
			}
			assert.deepEqual([got, kid, given], [1, 1, 1], 'the handler, the child, the workflow');
		} finally {
			await k.close();
		}
	});

	// 6: a reach is published once the transaction that checked or made the
	// call has committed: not while it may still roll back, when another
	// process's call of the id, of another request, could be recovered for it;
	// and before the call it made can settle.
	test('a reach is published after the commit', async () => {
		const path = join(dir, 'after-commit.db');
		await new SQLiteStore(path).init();
		let then: (() => Promise<void>) | undefined;
		const base = new SQLiteStore(path);
		const store = new Proxy(base, {
			get(target, prop) {
				const value = Reflect.get(target, prop, target) as unknown;
				if (prop === 'withRun') {
					// Once armed, the transaction on p/call loses a race: its function
					// reads no run, then another process's run of the id is committed
					// (then runs), and the transaction fails, rolled back.
					return async <T>(id: string, fn: (row: RunRow | undefined) => Changes<T>) => {
						if (id === 'p/call' && then) {
							const f = then;
							then = undefined;
							fn(undefined);
							await f();
							throw new Error('duplicate key value violates unique constraint');
						}
						return target.withRun(id, fn);
					};
				}
				return typeof value === 'function' ? (value as (...a: unknown[]) => unknown).bind(target) : value;
			},
		});
		const k = await open(store, { mode: 'suspend' });
		try {
			const seen: boolean[] = []; // whether the reach was published, as each handler ran
			k.defineAction('pay', { effect: 'unprotected', handler: async () => (seen.push(rt(k).reachedBy('p/pay', 'g')), 'paid') });
			await k.start();
			await sql(path, [`INSERT INTO kairo_run (id, plan, hash, state, input, status, seq, created_at, updated_at, workflow, generation) VALUES ('p', 'kairo.workflow', '', x'', '{"workflow":"w","input":null}', 'running', 0, 0, 0, 'w', 'g')`]);
			const ctx = (): Context => new Context(k, 'p', new AbortController().signal, () => false, new Divergence('p', async () => [], () => false), 'g');
			// Losing to another process's call of another input: not reached while
			// its transaction is not committed, and refused.
			let advance: boolean | undefined;
			then = async () => {
				await sql(path, [`INSERT INTO kairo_run (id, plan, hash, state, input, status, seq, created_at, updated_at, parent, generation, parent_generation, input_digest_version, input_digest)
					VALUES ('p/call', 'kairo.wait/go', '', x'', '{"in":1}', 'running', 0, 0, 0, 'p', 'winner', 'g', 1, ?)`, newRequest('wait', 'go', null, '1').digest]);
				advance = await rt(k).mayAdvance('p/call');
			};
			await assert.rejects(k.callRun('kairo.wait/go', waitRoot('go', 0), 'null', 'p/call', ctx()), RequestMismatchError);
			assert.equal(advance, false, "the winner's call before the loser rolled back: may advance");
			assert.equal(rt(k).reachedBy('p/call', 'g'), false, 'reached after the refusal');
			// Made: published once committed, before its step settles it.
			assert.equal(await k.callRun('kairo.call/pay', null, '1', 'p/pay', ctx()), 'paid');
			assert.deepEqual(seen, [true], 'the reach, as its step ran');
			assert.equal(rt(k).reachedBy('p/pay', 'g'), false, 'still reached once the call returned');
		} finally {
			await k.close();
		}
	});

	// 8: Replay uses the records of the run of the id it read first, and
	// only those: if, meanwhile, the run's tree is removed and another run of
	// the id made (of the same input: its calls have the same digests), its
	// records are not mixed in; the evaluation stops.
	test('Replay is of the run it read', async () => {
		const path = join(dir, 'replay-run.db');
		let armed: (() => Promise<void>) | undefined;
		const base = new SQLiteStore(path);
		const store = new Proxy(base, {
			get(target, prop) {
				const value = Reflect.get(target, prop, target) as unknown;
				if (prop === 'get') {
					// Once armed, right after the next read of w (the Replay's).
					return async (id: string) => {
						const row = await target.get(id);
						if (id === 'w' && armed) {
							const f = armed;
							armed = undefined;
							await f();
						}
						return row;
					};
				}
				return typeof value === 'function' ? (value as (...a: unknown[]) => unknown).bind(target) : value;
			},
		});
		const define = async (s: Store, receipt: string) => {
			const k = await open(s);
			k.defineAction('pay', { effect: 'real', handler: async () => receipt });
			k.workflow('order', async (ctx, input: string) => ctx.call<string>('pay', input));
			await k.start();
			return k;
		};
		const a = await define(store, 'receipt1');
		const b = await define(new SQLiteStore(path), 'receipt2');
		try {
			assert.equal(await a.run('order', 'same', { id: 'w' }), 'receipt1');
			armed = async () => {
				assert.equal(await base.removeFinished(Number.MAX_SAFE_INTEGER, 10), 1, 'removing run 1');
				assert.equal(await b.run('order', 'same', { id: 'w' }), 'receipt2');
			};
			const res = await a.replay('w');
			assert.equal(armed, undefined, 'the run was not made again');
			assert.equal(res.outcome, 'boundary', JSON.stringify(res));
			assert.equal(res.boundary?.status, 'missing');
			assert.equal(res.output, undefined);
		} finally {
			await a.close();
			await b.close();
		}
	});

	// The submission that lost the race to make a run is checked with the run
	// it then finds, in a transaction of its own: refused if that run is of
	// another input, not taken as its own (decision 2).
	test('a losing start is checked', async () => {
		const path = join(dir, 'losing.db');
		await new SQLiteStore(path).init();
		let then: (() => Promise<void>) | undefined;
		const base = new SQLiteStore(path);
		const store = new Proxy(base, {
			get(target, prop) {
				const value = Reflect.get(target, prop, target) as unknown;
				if (prop === 'withRun') {
					return async <T>(id: string, fn: (row: RunRow | undefined) => Changes<T>) => {
						if (id === 'race' && then) {
							const f = then;
							then = undefined;
							fn(undefined);
							await f();
							throw new Error('duplicate key value violates unique constraint');
						}
						return target.withRun(id, fn);
					};
				}
				return typeof value === 'function' ? (value as (...a: unknown[]) => unknown).bind(target) : value;
			},
		});
		const k = await open(store, { mode: 'suspend' });
		const other = await open(new SQLiteStore(path), { mode: 'suspend' });
		try {
			for (const x of [k, other]) {
				x.workflow('hold', async (ctx) => ctx.waitFor<string>('go'));
				await x.start();
			}
			then = async () => void (await other.submit('hold', 'theirs', { id: 'race' }));
			await assert.rejects(k.submit('hold', 'mine', { id: 'race' }), (e) => mismatchOn(e, 'race', 'input'));
			assert.equal(rawMember((await base.get('race'))!.input!, 'input'), '"theirs"');
			then = async () => void (await other.submit('hold', 'same', { id: 'race-2' }));
			await k.submit('hold', 'same', { id: 'race-2' }); // the same request joins
		} finally {
			await k.close();
			await other.close();
		}
	});

	// The result of a call a replay reached and checked is of that call, not
	// of another run of its id made after the check, nor made while it waited
	// (ADR 0097, 0099).
	test("a call's result is of the call checked", async () => {
		let now = Date.now();
		let armed = false;
		let again = false;
		let checkedBy = 0;
		const pay = callId('w', 'kairo.call/pay', '1');
		const gave = new Map<number, string>();
		const errs = new Map<number, unknown>();
		// The drive a store's transaction is for: the async context it runs in.
		const drive = new AsyncLocalStorage<number>();
		const base = new SQLiteStore(join(dir, 'call-checked.db'));
		let k!: Kairo;
		const store = new Proxy(base, {
			get(target, prop) {
				const value = Reflect.get(target, prop, target) as unknown;
				if (prop === 'withRun') {
					// Once armed, right after the first transaction that found pay: the
					// call's run is made again, of the same request, another run of its id.
					return async <T>(id: string, fn: (row: RunRow | undefined) => Changes<T>) => {
						let found = false;
						const r = await target.withRun(id, (row) => ((found = !!row), fn(row)));
						if (found && id === pay && armed) {
							armed = false;
							checkedBy = drive.getStore() ?? -1;
							const w = (await target.get('w'))!;
							const { DatabaseSync } = (await import('node:' + 'sqlite')) as any;
							const db = new DatabaseSync(join(dir, 'call-checked.db'));
							db.prepare('DELETE FROM kairo_event WHERE run = ?').run(pay);
							db.prepare('DELETE FROM kairo_lease WHERE run = ?').run(pay);
							db.prepare('DELETE FROM kairo_run WHERE id = ?').run(pay);
							db.close();
							await rt(k).run('kairo.call/pay', { in: 1 }, { runId: pay, parent: 'w', parentGen: w.generation, request: newRequest('action', 'pay', null, '1') });
							await rt(k).idle();
							again = true;
						} else if (found && id === pay && again && drive.getStore() !== checkedBy) {
							// The drive that run's settling asked for (ADR 0107): the
							// call is another run again, but nothing settles.
							again = false;
							const { DatabaseSync } = (await import('node:' + 'sqlite')) as any;
							const db = new DatabaseSync(join(dir, 'call-checked.db'));
							db.prepare("UPDATE kairo_run SET generation = 'another' WHERE id = ?").run(pay);
							db.close();
						}
						return r;
					};
				}
				return typeof value === 'function' ? (value as (...a: unknown[]) => unknown).bind(target) : value;
			},
		});
		const stuck: Observation[] = [];
		k = await open(store, { mode: 'suspend', leaseMs: 60_000, now: () => now, observe: (o) => o.kind === ObservationKind.runStuck && stuck.push(o) });
		let paid = 0;
		try {
			k.defineAction('pay', { effect: 'unprotected', handler: async () => `paid #${++paid}` });
			let drives = 0;
			k.workflow('w', async (ctx) => {
				const d = ++drives;
				return drive.run(d, async () => {
					let out = '';
					try {
						out = await ctx.call<string>('pay', 1);
						gave.set(d, `"${out}", undefined`);
					} catch (e) {
						gave.set(d, `"", ${e}`);
						errs.set(d, e);
						if (d !== 1) throw e;
					}
					if (d === 1) throw new WorkflowRetryError('replay me');
					return out;
				});
			});
			await k.start();
			await assert.rejects(k.run('w', null, { id: 'w' }), Suspended);
			armed = true;
			now += 120_000;
			const res = await k.run<string>('w', null, { id: 'w' }).then((v) => `${v}`, (e) => `${e}`);
			assert.equal(armed, false, `the call was not checked: ${res}`);
			await waitUntil(() => gave.has(checkedBy), 'the drive that checked the call returned from it');
			const got = gave.get(checkedBy)!;
			assert.ok(!got.startsWith('"paid #2"') && !got.endsWith('undefined'), `drive ${checkedBy}, which checked the call, was given ${got} (run: ${res})`);
			// The call's result is lost (ResultLostError of a call): told from
			// the workflow's, with the call's and the workflow's ids and why.
			const e = errs.get(checkedBy);
			assert.ok(e instanceof ResultLostError, `drive ${checkedBy} was given ${got}`);
			assert.equal(e.lost, 'call');
			assert.equal(e.runId, pay);
			assert.equal(e.workflowId, 'w');
			assert.ok(e.reason !== '' && e.message.includes(e.reason), e.message);
			assert.ok(e.message.includes(pay) && e.message.includes('workflow w') && e.message.includes('not made again'), e.message);
			// The workflow is not failed for it, and the call is not made again.
			await waitUntil(() => stuck.filter((o) => o.runId === 'w').length === 2, 'the drive the other run asked for stopped too');
			await rt(k).idle();
			assert.equal((await base.get('w'))!.status, 'running', `the workflow was failed (run: ${res})`);
			assert.equal(paid, 2, `the call was made ${paid} times: once by the first drive, once by the other run of its id`);
			// Each drive that reached it stopped as one that left its record
			// does (ADR 0084), reported once with the call's and the
			// workflow's ids (drives 2 and 3 here: the call's other run
			// settling drove the workflow on too); then it is not driven
			// again within a lease period, however often a tick comes, and a
			// lease period on, once more. Counted, not timed.
			assert.ok(res.includes(pay), `run: ${res}`);
			const reported = () => stuck.filter((o) => o.runId === 'w');
			for (const o of reported()) assert.ok(String(o.error).includes(pay) && String(o.error).includes('not made again'), String(o.error));
			const stopped = [...errs.keys()].filter((d) => d !== 1).length;
			assert.equal(reported().length, stopped, `reported ${reported().length} times for ${stopped} drives stopped`);
			const driven = drives;
			for (let i = 0; i < 3; i++) await k.tick();
			assert.equal(drives, driven, `driven ${drives - driven} times again within a lease period`);
			assert.equal(reported().length, stopped, `reported ${reported().length - stopped} times again within a lease period`);
			now += 60_001;
			await k.tick();
			assert.equal(drives, driven + 1, `driven ${drives - driven} times again a lease period on`);
			assert.equal(paid, 2, `the call was made ${paid} times`);
		} finally {
			await k.close();
		}
	});

	// A replay's evaluation can stop (at a call with no record) while a read
	// of a call made in parallel has not its answer: the calls reached are
	// given once all reads are answered, not in the order of the answers. A
	// branch that goes on after the replay returned (here to pay 3) is still
	// the replay's: it makes nothing.
	test('Replay gives the calls reached in parallel', async () => {
		const evaluated = gate();
		let armed = false;
		let held = false;
		const base = new SQLiteStore(join(dir, 'replay-parallel.db'));
		// The first read of a record of w, by the replay, waits until the
		// evaluation has stopped.
		const store = new Proxy(base, {
			get(target, prop) {
				const value = Reflect.get(target, prop, target) as unknown;
				if (prop !== 'get') return typeof value === 'function' ? value.bind(target) : value;
				return async (id: string) => {
					if (armed && !held && id.startsWith('w/')) {
						held = true;
						await evaluated.p;
					}
					return target.get(id);
				};
			},
		});
		const k = await open(store, { mode: 'suspend' });
		try {
			let parallel = false;
			const made: number[] = [];
			let branch: Promise<unknown> | undefined;
			k.defineAction('pay', {
				effect: 'real',
				handler: async (n: number) => {
					made.push(n);
					return `paid ${n}`;
				},
			});
			k.workflow('w', async (ctx) => {
				if (!parallel) {
					await ctx.call<string>('pay', 1);
					throw new WorkflowRetryError('the process stops');
				}
				try {
					branch = ctx.call<string>('pay', 1).then(() => ctx.call<string>('pay', 3));
					return await Promise.all([branch, ctx.call<string>('pay', 2)]);
				} finally {
					evaluated.open(); // the evaluation has stopped
				}
			});
			await k.start();
			await assert.rejects(k.run('w', null, { id: 'w' }), Suspended);
			parallel = true;
			armed = true;
			made.length = 0;
			const res = await k.replay('w');
			// The branch goes on to pay 3 after the replay returned: it stops
			// at the replay's boundary, and nothing is made or written.
			await assert.rejects(branch!, ReplayBoundaryError);
			assert.deepEqual(made, [], 'a replay made a call');
			assert.equal((await base.children('w')).length, 1, 'a replay wrote a call');
			assert.equal(held, true, 'a read was held');
			assert.equal(res.outcome, 'boundary', JSON.stringify(res));
			assert.deepEqual([res.boundary?.input, res.boundary?.status], [2, 'missing']);
			// By input: the order the reads were answered in is not the calls'.
			const byInput = new Map(res.calls.map((c) => [c.input, [c.status, c.output]]));
			assert.deepEqual(byInput.get(1), ['completed', 'paid 1']);
			assert.deepEqual(byInput.get(2), ['missing', undefined]);
			assert.equal(res.calls.length, 2, JSON.stringify(res.calls));
		} finally {
			evaluated.open();
			await k.close();
		}
	});
});
