// ADR 0101: a workflow run's call ids are made with one rule from its start
// to its end, decided only by the rule version its start record keeps as
// "call_id_rule". A new run keeps version 1 (the JSON rule: the id is of the
// input's JSON text, made once). A run of no version goes on with this SDK's
// rule before ADR 0101 (an object walked by its own keys, toJSON not
// called): the model's "own" rule with the driver of the starter's family
// (scripts/qualification/tla/SdkCallRule.tla, SdkCallRuleOwnSameFamily). A
// version unknown here is neither driven nor replayed, nothing of the run
// changes, and its result can still be read. Needs go (kairo.wasm).
//
// W calls d with a Date and s with the same date's ISO string at once: one
// input text, two calls. Their results are told apart by the calls' ids and
// the results kept with them, never by the order the handlers ran in, which
// parallel calls do not keep (#218's CI on PostgreSQL).

import assert from 'node:assert/strict';
import { spawnSync } from 'node:child_process';
import { createHash } from 'node:crypto';
import { mkdtempSync, rmSync } from 'node:fs';
import { createRequire } from 'node:module';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import { after, before, describe, test } from 'node:test';

import { EmbeddedBackend, HttpBackend } from './backend.ts';
import type { Embedded } from './embedded.ts';
import { CALL_ID_RULE, callIdRuleOf, CallIdRuleError, newRequest, rawMember } from './identity.ts';
import type { Observation } from './observe.ts';
import { WORKFLOW_PLAN } from './plans.ts';
import { PostgresStore, SQLiteStore, type LeaseRow, type RunRow, type Store, type TimerRow } from './store.ts';
import { Kairo, Suspended, type KairoOptions } from './workflow.ts';

const repo = resolve(import.meta.dirname, '../../..');
const dir = mkdtempSync(join(tmpdir(), 'kairo-call-id-rule-'));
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

const quiet = { warn: () => {}, error: () => {} };
const ISO = '1970-01-01T00:00:00.000Z';
const CALL = 'kairo.call/act';

/** The old rule as the releases before ADR 0101 made it (v0.6.1's canonical): an object by its own keys. */
function oldCanonical(v: unknown): string {
	if (Array.isArray(v)) return '[' + v.map(oldCanonical).join(',') + ']';
	if (v && typeof v === 'object') {
		const o = v as Record<string, unknown>;
		return '{' + Object.keys(o).filter((k) => o[k] !== undefined).sort().map((k) => JSON.stringify(k) + ':' + oldCanonical(o[k])).join(',') + '}';
	}
	return JSON.stringify(v ?? null);
}

/** A call's run id from its canonical form (ADR 0049). */
function idOf(workflow: string, kind: string, canon: string, n: number): string {
	return `${workflow}/${createHash('sha256').update(kind + '\0' + canon).digest('hex').slice(0, 24)}.${n}`;
}

/** The ids of W's calls d (a Date) and s (its ISO string), d reached first, by rule. */
function idsOf(workflow: string, rule: 'oldTS' | 'json'): { d: string; s: string } {
	if (rule === 'oldTS') return { d: idOf(workflow, CALL, oldCanonical(new Date(0)), 0), s: idOf(workflow, CALL, JSON.stringify(ISO), 0) };
	return { d: idOf(workflow, CALL, JSON.stringify(ISO), 0), s: idOf(workflow, CALL, JSON.stringify(ISO), 1) };
}

/** The start record of workflow name with rule version v (undefined: none, as before ADR 0101). */
function startOf(name: string, v?: unknown): Record<string, unknown> {
	return { workflow: name, input: null, ...(v !== undefined ? { call_id_rule: v } : {}) };
}

describe('the call-id rule of a start record (ADR 0101)', () => {
	test('none is the old rule, the number 1 the JSON rule, anything else unknown', () => {
		assert.equal(CALL_ID_RULE, 1);
		// Decided by the record as read, not by how it was written.
		for (const text of ['{"workflow":"w","input":null}', '{"input": null, "workflow": "w", "external_parent": true}', '{"version":"v1","workflow":"w","input":{"call_id_rule":1}}'])
			assert.equal(callIdRuleOf('w', JSON.parse(text)), 'oldTS', text);
		for (const text of ['{"workflow":"w","input":null,"call_id_rule":1}', '{"call_id_rule": 1, "input": null, "workflow": "w"}'])
			assert.equal(callIdRuleOf('w', JSON.parse(text)), 'json', text);
		for (const v of ['2', '0', '-1', '1.5', '"1"', 'true', 'null', '[1]', '{}'])
			assert.throws(
				() => callIdRuleOf('w', JSON.parse(`{"workflow":"w","input":null,"call_id_rule":${v}}`)),
				(e) => e instanceof CallIdRuleError && e.kind === 'call_id_rule_unknown' && e.runId === 'w' && e.version === v && e.message.includes('call_id_rule_unknown'),
				v,
			);
	});

	test('a start on kairod keeps rule version 1 too', async () => {
		const backend = new HttpBackend();
		const sent: unknown[] = [];
		(backend as unknown as { registerPlan: () => Promise<void> }).registerPlan = async () => {};
		(backend.client as unknown as { features: () => Promise<unknown> }).features = async () => ({ resubmission_check: 1 });
		(backend.client as unknown as { run: (plan: string, input: unknown) => Promise<unknown> }).run = async (plan, input) => {
			if (plan === WORKFLOW_PLAN.name) sent.push(input);
			throw new Error('sent');
		};
		const k = new Kairo({ backend, logger: quiet });
		k.workflow('w', async () => null);
		await assert.rejects(k.submit('w', null, { id: 'remote' }), /sent/);
		assert.equal(sent.length, 1);
		assert.equal((sent[0] as { call_id_rule?: unknown }).call_id_rule, 1, JSON.stringify(sent[0]));
	});
});

// ---- the runs, on a store ----

/** A new database (fresh), and another process's store of the last one made (again). */
interface Opener {
	fresh(): Store;
	again(): Store;
}

/** What the store keeps of a run's tree: every row (all its columns), its events, timers and leases (the drive's too). */
interface TreeState {
	runs: unknown[];
	events: Record<string, string[]>;
	timers: TimerRow[];
	leases: LeaseRow[];
}

async function snapshotTree(s: Store, root: string): Promise<TreeState> {
	const st: TreeState = { runs: [], events: {}, timers: [], leases: [] };
	const runs = new Set([root]);
	for (const t of (await s.tree!(root)) ?? []) {
		st.runs.push({ ...t.run, state: Buffer.from(t.run.state).toString('hex') });
		runs.add(t.run.id);
		st.events[t.run.id] = t.events.map((e) => JSON.stringify(e));
	}
	st.runs.sort((a, b) => ((a as RunRow).id < (b as RunRow).id ? -1 : 1));
	st.timers = (await s.dueTimers(Number.MAX_SAFE_INTEGER, 1 << 30)).filter((t) => runs.has(t.run));
	st.leases = (await s.expiredLeases(Number.MAX_SAFE_INTEGER, 1 << 30)).filter((l) => runs.has(l.run));
	return st;
}

interface World {
	k: Kairo;
	store: Store;
	/** The JSON text each effect of act here was given, in order. */
	effects: string[];
	stuck: Observation[];
	/** The process's store operations: begun (ops) and not yet over (busy). */
	io: { ops: number; busy: number };
}

/** Effects of act made in this file, in any process: the n-th gives "#n". */
let effectsMade = 0;

/**
 * A process on s with W ("w": d and s at once; none without workflows) and
 * act, a real action, each of whose effects gives a result of its own.
 */
async function world(s: Store, opts: KairoOptions = {}, define?: (k: Kairo) => void, workflows = true, leaseMs = 60_000): Promise<World> {
	const effects: string[] = [];
	const stuck: Observation[] = [];
	const io = { ops: 0, busy: 0 };
	const counted = new Proxy(s, {
		get(target, prop) {
			const value = Reflect.get(target, prop, target) as unknown;
			if (typeof value !== 'function') return value;
			return (...args: unknown[]) => {
				io.ops++;
				io.busy++;
				try {
					const r = (value as (...a: unknown[]) => unknown).apply(target, args);
					if (r instanceof Promise) return r.finally(() => io.busy--);
					io.busy--;
					return r;
				} catch (e) {
					io.busy--;
					throw e;
				}
			};
		},
	});
	const backend = await EmbeddedBackend.open({ store: counted, wasm, leaseMs });
	const k = new Kairo({ backend, logger: quiet, mode: 'suspend', observe: (o) => o.kind === 'run.stuck' && stuck.push(o), ...opts });
	k.defineAction('act', { effect: 'real', handler: async (x: unknown) => (effects.push(JSON.stringify(x)), `#${++effectsMade}`) });
	if (workflows) k.workflow('w', async (ctx) => ctx.parallel([() => ctx.call<string>('act', new Date(0)), () => ctx.call<string>('act', ISO)]));
	define?.(k);
	await k.start();
	await backend.registerPlan({ name: WORKFLOW_PLAN.name, root: WORKFLOW_PLAN.root, vars: WORKFLOW_PLAN.vars });
	return { k, store: s, effects, stuck, io };
}

/**
 * Once all x's process does waits for something the test does: no store
 * operation begun or under way for some turns of the event loop (as the
 * identity model's replay settles). Not timed: a store operation always
 * ends, and nothing here waits for a timer.
 */
async function quiescent(x: World): Promise<void> {
	let last = -1;
	let still = 0;
	for (let i = 0; i < 100_000; i++) {
		await new Promise((r) => setImmediate(r));
		if (x.io.ops === last && x.io.busy === 0) {
			if (++still >= 8) return;
		} else {
			still = 0;
			last = x.io.ops;
		}
	}
	throw new Error('the process does not settle: something runs on and on');
}

/**
 * call, joining unfinished run w of a rule version unknown here, is
 * refused with CallIdRuleError by the time x's process can go no further:
 * one still waiting then fails at once, with why, not by a timeout.
 */
async function refusedAtOnce(x: World, call: () => Promise<unknown>, what: string): Promise<void> {
	let given: { ok: unknown } | { err: unknown } | undefined;
	call().then(
		(ok) => (given = { ok }),
		(err: unknown) => (given = { err }),
	);
	await quiescent(x);
	assert.ok(given, `${what}: run joined a run of an unknown version and waits, though it should be refused at once`);
	if (!('err' in given)) assert.fail(`${what}: it returned ${JSON.stringify(given.ok)}, though it should be refused at once`);
	const e = given.err;
	assert.ok(e instanceof CallIdRuleError && e.kind === 'call_id_rule_unknown' && e.runId === 'w', `${what}: ${e}`);
}

const rt = (k: Kairo): Embedded => (k.backend as EmbeddedBackend).runtime;

/**
 * Workflow id made with start record start (under parent when given), with
 * the calls of record already made and finished (each an effect): as a
 * process stopped between them left it. Made by a process of its own
 * that has no workflow function to drive it on with, and stops: what it
 * holds (the drive lease a call settling gives the workflow) has expired.
 */
async function madeBefore(opened: Opener, id: string, start: Record<string, unknown>, input: string, record: Record<string, string>, parent?: string): Promise<void> {
	const maker = await world(opened.again(), {}, undefined, false, 1);
	try {
		const name = start.workflow as string;
		const pgen = parent ? (await maker.store.get(parent))!.generation : undefined;
		await rt(maker.k).run(WORKFLOW_PLAN.name, start, {
			runId: id,
			workflow: name,
			vars: { started_at: Date.now() },
			request: newRequest('workflow', name, null, input),
			...(parent ? { parent, parentGen: pgen } : {}),
		});
		const row = (await maker.store.get(id))!;
		assert.deepEqual(JSON.parse(row.input!), start, 'the start record is not kept');
		for (const [, callId] of Object.entries(record))
			await rt(maker.k).run(CALL, { in: ISO }, { runId: callId, parent: id, parentGen: row.generation, request: newRequest('action', 'act', null, JSON.stringify(ISO)) });
		await rt(maker.k).idle();
		assert.equal(maker.effects.length, Object.keys(record).length, 'the calls recorded before');
	} finally {
		await maker.k.close();
	}
}

/** The ids of id's calls, sorted. */
async function callsOf(s: Store, id: string): Promise<string[]> {
	return (await s.children(id)).map((r) => r.id).sort();
}

/** The result kept with call id (undefined: no call of the id). */
async function resultOf(w: World, id: string): Promise<unknown> {
	if (!(await w.store.get(id))) return undefined;
	return (await w.k.backend.get(id)).output;
}

/** The results kept with the calls of record (by name), read now. */
async function resultsOf(w: World, record: Record<string, string>): Promise<Record<string, unknown>> {
	return Object.fromEntries(await Promise.all(Object.entries(record).map(async ([c, id]) => [c, await resultOf(w, id)])));
}

/**
 * got, W's result, is each call's own: d's value is the result kept with
 * the call of d's id (by the run's rule), s's with s's id; the two are two
 * effects' (they differ), and those recorded before keep theirs (pre). Not
 * told by the order the handlers ran in, nor by sorting, which would let d
 * and s take each other's.
 */
async function ownResults(w: World, got: unknown, ids: { d: string; s: string }, pre: Record<string, unknown>, what: string): Promise<void> {
	const kept: Record<string, unknown> = { d: await resultOf(w, ids.d), s: await resultOf(w, ids.s) };
	assert.ok(kept.d !== undefined && kept.s !== undefined && kept.d !== kept.s, `${what}: the calls of d's and s's ids keep ${JSON.stringify(kept)}`);
	for (const [c, v] of Object.entries(pre)) assert.equal(kept[c], v, `${what}: the result of ${c} recorded before changed`);
	assert.deepEqual(got, [kept.d, kept.s], `${what}: d and s took another's result (kept: ${JSON.stringify(kept)})`);
}

/**
 * A run of rule version v goes on with rule: whichever of d and s were
 * recorded (a stop between parallel calls), each takes its own result, none
 * is made twice, and the calls keep the ids of the rule. Of no version
 * (rule oldTS), this is SdkCallRuleOwnSameFamily: under the JSON rule, d
 * would take s's result (s recorded), or be made again (d recorded).
 */
async function goesOnWithItsRule(opened: Opener, v: number | undefined, rule: 'oldTS' | 'json'): Promise<void> {
	const ids = idsOf('w', rule);
	for (const recorded of [['s'], ['d'], [], ['d', 's']] as const) {
		const s = opened.fresh();
		const record = Object.fromEntries(recorded.map((c) => [c, ids[c]]));
		await madeBefore(opened, 'w', startOf('w', v), 'null', record);
		const w = await world(s);
		try {
			const pre = await resultsOf(w, record);
			await ownResults(w, await w.k.run('w', null, { id: 'w' }), ids, pre, `recorded ${recorded}`);
			assert.equal(recorded.length + w.effects.length, 2, `recorded ${recorded}: ${w.effects.length} more effects for 2 calls`);
			assert.deepEqual(await callsOf(w.store, 'w'), [ids.d, ids.s].sort(), `recorded ${recorded}: the calls' ids are not the ${rule} rule's`);
			assert.deepEqual(JSON.parse((await w.store.get('w'))!.input!), startOf('w', v), 'the start record was written again');
		} finally {
			await w.k.close();
		}
	}
}

/**
 * A run of a rule version unknown here (a later release's; its row has a
 * generation, as every row such a release writes) is not driven nor
 * replayed, and nothing of the store's tree changes, its leases included;
 * no effect, the workflow not failed. run and submit, which join it to
 * drive it, are refused at once in either mode (CallIdRuleError,
 * call_id_rule_unknown); a drive from the store stops so (Suspended,
 * reported stuck); a read-only wait for its result (result) still waits,
 * and is given it once the run finishes.
 */
async function unknownVersionChangesNothing(opened: Opener, v: unknown): Promise<void> {
	const ids = idsOf('w', 'json');
	const s = opened.fresh();
	await madeBefore(opened, 'w', startOf('w', v), 'null', { s: ids.s });
	const w = await world(s);
	const waiting = await world(opened.again(), { mode: 'wait' });
	try {
		const before = await snapshotTree(s, 'w');
		const unchanged = async (what: string) => assert.deepEqual(await snapshotTree(s, 'w'), before, `${what} changed the store`);
		const isRule = (e: unknown): boolean => e instanceof CallIdRuleError && e.kind === 'call_id_rule_unknown' && e.runId === 'w';
		// Joined to be driven: refused at once, in either mode.
		for (const [mode, x] of [
			['suspend', w],
			['wait', waiting],
		] as const) {
			for (let i = 0; i < 2; i++) {
				await refusedAtOnce(x, () => x.k.run('w', null, { id: 'w' }), `run ${i + 1} in ${mode} mode`);
				await unchanged(`run ${i + 1} in ${mode} mode`);
			}
			await refusedAtOnce(x, () => x.k.submit('w', null, { id: 'w' }), `a submission in ${mode} mode`);
			await rt(x.k).idle();
			await unchanged(`a submission in ${mode} mode`);
		}
		// Driven from the store: taken up again, or of the run of the id now.
		const k = w.k as unknown as { redrive(id: string): void; redrives: Set<Promise<void>>; drive(...a: unknown[]): Promise<unknown> };
		k.redrive('w');
		await Promise.all([...k.redrives]);
		await unchanged('a drive taken up again');
		assert.ok(w.stuck.some((o) => o.runId === 'w' && String(o.error).includes('call_id_rule_unknown')), 'not reported stuck');
		await assert.rejects(k.drive('w', '', 'w', null, undefined, 0), (e) => e instanceof Suspended && isRule(e.cause), 'a drive of the run of the id now');
		await unchanged('a drive of the run of the id now');
		const r = await w.k.replay('w');
		assert.equal(r.outcome, 'boundary');
		assert.ok(isRule(r.error), `replay: ${r.error}`);
		assert.deepEqual(r.calls, []);
		await unchanged('the replay');
		assert.equal(w.effects.length + waiting.effects.length, 0, 'a call was made');
		assert.equal((await s.get('w'))!.status, 'running', 'the workflow was not left running');
		// A read-only wait for its result waits, and is given it once it is
		// finished (as a process of its version would, here on the store of
		// the waiting process: its wait is woken by its own commits).
		let settled = false;
		const result = waiting.k.result('w').finally(() => (settled = true));
		await rt(waiting.k).idle();
		assert.equal(settled, false, 'the wait for the result did not wait');
		await waiting.k.backend.signal('w', 'done', { ok: true, value: 'finished' }, (await s.get('w'))!.generation);
		assert.equal(await result, 'finished');
	} finally {
		await w.k.close();
		await waiting.k.close();
	}
}

/**
 * The result of a finished run of a rule version unknown here is read as
 * any other's: result, and run that finds it (ADR 0101, decision 2). Made
 * as a later release would: started with version 2, and finished.
 */
async function unknownVersionResultIsRead(opened: Opener): Promise<void> {
	const s = opened.fresh();
	await madeBefore(opened, 'w', startOf('w', 2), 'null', {});
	const w = await world(s);
	try {
		await w.k.backend.signal('w', 'done', { ok: true, value: 'finished' }, (await s.get('w'))!.generation);
		assert.equal((await s.get('w'))!.status, 'completed');
		assert.equal(await w.k.result('w'), 'finished');
		assert.equal(await w.k.run('w', null, { id: 'w' }), 'finished');
		assert.equal(w.effects.length, 0);
	} finally {
		await w.k.close();
	}
}

/**
 * A child of a rule version unknown here stops the drive of the parent
 * reaching it (its cause CallIdRuleError of the child), though the parent's
 * function catches it: neither is failed nor finished, the child is not
 * driven, and nothing of it changes. The child is judged by its own start
 * record (the parent's is version 1).
 */
async function unknownChildStopsTheParent(opened: Opener): Promise<void> {
	const s = opened.fresh();
	const kid = idOf('p', 'kairo.workflow/kid', '1', 0);
	let kidRan = 0;
	await madeBefore(opened, 'p', startOf('p', 1), 'null', {});
	await madeBefore(opened, kid, { workflow: 'kid', input: 1, call_id_rule: 7 }, '1', {}, 'p');
	const w = await world(s, {}, (k) => {
		k.workflow('kid', async () => ++kidRan);
		k.workflow('p', async (ctx) => {
			try {
				return await ctx.workflow('kid', 1);
			} catch {
				return 'caught';
			}
		});
	});
	try {
		const before = (await snapshotTree(s, 'p')).runs.find((r) => (r as RunRow).id === kid);
		await assert.rejects(
			w.k.run('p', null, { id: 'p' }),
			(e) => e instanceof Suspended && e.cause instanceof CallIdRuleError && e.cause.runId === kid && e.cause.kind === 'call_id_rule_unknown',
		);
		const after = await snapshotTree(s, 'p');
		assert.deepEqual(after.runs.find((r) => (r as RunRow).id === kid), before, 'the child changed');
		assert.equal((await s.get('p'))!.status, 'running', 'the parent was failed');
		assert.equal(kidRan, 0, 'the child was driven');
	} finally {
		await w.k.close();
	}
}

/**
 * A new run keeps rule version 1 in its start record, whichever way it is
 * made: top-level, a child, one attached from outside (ADR 0065); and its
 * calls' ids are the JSON rule's.
 */
async function newRunKeepsVersion1(opened: Opener): Promise<void> {
	const s = opened.fresh();
	const w = await world(s, {}, (k) => {
		k.workflow('kid', async () => 1);
		k.workflow('p', async (ctx) => {
			await ctx.workflow('kid', null);
			return ctx.waitFor('go');
		});
	});
	try {
		const got = await w.k.run('w', null, { id: 'new' });
		assert.equal(JSON.parse((await s.get('new'))!.input!).call_id_rule, 1, 'the start record keeps no version 1');
		const ids = idsOf('new', 'json');
		assert.deepEqual(await callsOf(s, 'new'), [ids.d, ids.s].sort());
		await ownResults(w, got, ids, {}, 'a new run');
		await assert.rejects(w.k.run('p', null, { id: 'p' }), Suspended);
		await w.k.submit('kid', 2, { id: 'attached', parent: 'p' });
		const kids = (await s.children('p')).filter((r) => r.plan === WORKFLOW_PLAN.name);
		assert.equal(kids.length, 2, `children: ${kids.map((r) => r.id)}`);
		for (const r of kids) assert.equal(JSON.parse(r.input!).call_id_rule, 1, `child ${r.id}: ${r.input}`);
	} finally {
		await w.k.close();
	}
}

/**
 * Replay follows the run's rule: a run of no version with the old ids, one
 * of version 1 with the JSON rule's. Each call it read is the call of its
 * id with the result kept with it.
 */
async function replayFollowsTheRule(opened: Opener): Promise<void> {
	for (const [v, rule] of [
		[undefined, 'oldTS'],
		[1, 'json'],
	] as const) {
		const s = opened.fresh();
		const ids = idsOf('w', rule);
		await madeBefore(opened, 'w', startOf('w', v), 'null', { d: ids.d, s: ids.s });
		const w = await world(s);
		try {
			const before = await snapshotTree(s, 'w');
			const r = await w.k.replay('w');
			assert.equal(r.outcome, 'completed', `${rule}: ${r.error}`);
			await ownResults(w, r.output, ids, {}, `${rule}: the replay`);
			assert.equal(r.calls.length, 2, `${rule}: ${JSON.stringify(r.calls)}`);
			assert.deepEqual(new Set(r.calls.map((c) => c.runId)), new Set([ids.d, ids.s]), rule);
			for (const c of r.calls) assert.equal(c.output, await resultOf(w, c.runId), `${rule}: the replay read ${c.runId} as ${JSON.stringify(c.output)}`);
			assert.deepEqual(await snapshotTree(s, 'w'), before, `${rule}: the replay changed the store`);
		} finally {
			await w.k.close();
		}
	}
}

/**
 * In a run of the old rule too, a call's input is made JSON once: its row,
 * its digest and its handler have that text, though its toJSON gives
 * another each time; only its id is of the value as given (decision 3).
 */
async function oldRunMakesJSONOnce(opened: Opener): Promise<void> {
	const s = opened.fresh();
	const n = { n: 0 };
	let got: unknown;
	await madeBefore(opened, 'once', startOf('once'), 'null', {});
	const w = await world(s, {}, (k) => {
		k.defineAction('pay', { effect: 'real', handler: async (x: unknown) => ((got = x), 'paid') });
		k.workflow('once', async (ctx) => ctx.call('pay', { toJSON: () => ++n.n }));
	});
	try {
		assert.equal(await w.k.run('once', null, { id: 'once' }), 'paid');
		const id = idOf('once', 'kairo.call/pay', '{"toJSON":undefined}', 0);
		const row = await s.get(id);
		assert.ok(row, `no call ${id}: ${await callsOf(s, 'once')}`);
		assert.equal(rawMember(row.input!, 'in'), '1', `the call keeps ${row.input}`);
		assert.equal(row.inputDigest, newRequest('action', 'pay', null, '1').digest, 'its digest is not its input');
		assert.equal(got, 1, 'its handler');
		assert.equal(n.n, 1, `made JSON ${n.n} times`);
	} finally {
		await w.k.close();
	}
}

function suite(label: string, make: (name: string) => Opener, skip: boolean): void {
	describe(`a run follows the call-id rule of its start (${label})`, { skip }, () => {
		test('a run of no version goes on with the old rule', () => goesOnWithItsRule(make('old'), undefined, 'oldTS'));
		test('a run of version 1 goes on with the JSON rule', () => goesOnWithItsRule(make('v1'), 1, 'json'));
		for (const v of [2, 0, '1', null])
			test(`a run of rule version ${JSON.stringify(v)} is not driven, and nothing changes`, () => unknownVersionChangesNothing(make(`unknown-${JSON.stringify(v)}`), v));
		test('the result of a run of an unknown version is read', () => unknownVersionResultIsRead(make('read')));
		test('a child of an unknown version stops the parent, failing neither', () => unknownChildStopsTheParent(make('child')));
		test('a new run keeps rule version 1', () => newRunKeepsVersion1(make('new')));
		test("Replay follows the run's rule", () => replayFollowsTheRule(make('replay')));
		test('a call of a run of the old rule is made JSON once', () => oldRunMakesJSONOnce(make('once')));
	});
}

let made = 0;
suite(
	'SQLite',
	(name) => {
		let path = '';
		return {
			fresh: () => new SQLiteStore((path = join(dir, `${name}-${made++}.db`))),
			again: () => new SQLiteStore(path),
		};
	},
	!hasGo,
);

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
		void name;
		let prefix = '';
		return {
			fresh: () => {
				prefix = `kc${process.pid}_${prefixes.length}_`;
				prefixes.push(prefix);
				return new PostgresStore(pool, { prefix });
			},
			again: () => new PostgresStore(pool, { prefix }),
		};
	},
	!hasGo || !dsn || !pgDir,
);
