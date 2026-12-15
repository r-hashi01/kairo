// ADR 0100: a workflow run's call ids are made with the rule of its start to
// its end. A new run keeps rule version 1 in its start record (the JSON
// rule); a run without one follows the rule of the SDK family that wrote its
// start record, told from the record's bytes as kept: this SDK's old rule
// (an object walked by its own keys, toJSON not called) for its own, the
// JSON rule for Go's and Python's; one not told, or of a version unknown
// here, is neither driven nor replayed, and nothing of it changes. The
// model: scripts/qualification/tla/SdkCallRule.tla. Needs go (kairo.wasm).
//
// The runs before the upgrade are made here as the store keeps them: a
// start record of the bytes an SDK release wrote, and the calls recorded
// under the ids of its rule (W calls d with a Date and s with the same
// date's ISO string at once: one input text, two calls).

import assert from 'node:assert/strict';
import { spawnSync } from 'node:child_process';
import { createHash } from 'node:crypto';
import { existsSync, mkdtempSync, readFileSync, rmSync } from 'node:fs';
import { createRequire } from 'node:module';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import { after, before, describe, test } from 'node:test';

import { EmbeddedBackend } from './backend.ts';
import type { Embedded } from './embedded.ts';
import { CALL_ID_RULE, callIdRuleOf, CallIdRuleError, newRequest, rawMember, startFamily } from './identity.ts';
import type { Observation } from './observe.ts';
import { WORKFLOW_PLAN } from './plans.ts';
import { PostgresStore, SQLiteStore, type Changes, type LeaseRow, type RunRow, type Store, type TimerRow } from './store.ts';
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
const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));
const ISO = '1970-01-01T00:00:00.000Z';
const CALL = 'kairo.call/act';

/** The old rule as the releases before ADR 0100 made it (v0.6.1's canonical): an object by its own keys. */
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

/** The ids of W's calls d (a Date) and s (its ISO string), made in that order, by rule. */
function idsOf(workflow: string, rule: 'oldTS' | 'json'): { d: string; s: string } {
	if (rule === 'oldTS') return { d: idOf(workflow, CALL, oldCanonical(new Date(0)), 0), s: idOf(workflow, CALL, JSON.stringify(ISO), 0) };
	return { d: idOf(workflow, CALL, JSON.stringify(ISO), 0), s: idOf(workflow, CALL, JSON.stringify(ISO), 1) };
}

/** Waits until cond holds; the bound is only against a hang, reported with what. */
async function waitUntil(cond: () => boolean | Promise<boolean>, what: string): Promise<void> {
	for (let i = 0; i < 1000; i++) {
		if (await cond()) return;
		await sleep(10);
	}
	throw new Error(`not reached: ${what}`);
}

// ---- the start records of the releases (sdk/testdata/start-records.jsonl) ----

interface StartRecord {
	sdk: 'ts' | 'go' | 'python';
	version: string;
	variant: string;
	raw: string;
	family: 'ts' | 'json';
}

/**
 * Every start record the releases before ADR 0100 wrote, as each wrote it
 * (made by running each release's code). Lines are split at "\n" only: a
 * record's strings may hold U+2028 and U+2029 as they are.
 */
function startRecords(): StartRecord[] {
	const file = resolve(repo, 'sdk/testdata/start-records.jsonl');
	assert.ok(existsSync(file), `${file} is missing`);
	return readFileSync(file, 'utf8')
		.split('\n')
		.filter((l) => l !== '')
		.map((l) => JSON.parse(l) as StartRecord);
}

/**
 * record read and written again as PostgreSQL's JSONB writes it: keys by
 * length, then by bytes; ": " and ", ". A store moved so keeps no family.
 */
function jsonbForm(raw: string): string {
	const write = (v: unknown): string => {
		if (Array.isArray(v)) return '[' + v.map(write).join(', ') + ']';
		if (v && typeof v === 'object') {
			const keys = Object.keys(v).sort((a, b) => Buffer.byteLength(a) - Buffer.byteLength(b) || Buffer.compare(Buffer.from(a), Buffer.from(b)));
			return '{' + keys.map((k) => JSON.stringify(k) + ': ' + write((v as Record<string, unknown>)[k])).join(', ') + '}';
		}
		return JSON.stringify(v);
	};
	return write(JSON.parse(raw));
}

describe('the call-id rule of a start record (ADR 0100)', () => {
	test("every release's start record is told its family", () => {
		const rows = startRecords();
		assert.ok(rows.length > 0, 'no start records');
		const seen = new Set<string>();
		for (const r of rows) {
			const at = `${r.sdk} ${r.version} ${r.variant}: ${r.raw}`;
			assert.equal(startFamily(r.raw), r.sdk, at);
			assert.equal(callIdRuleOf('w', r.raw), r.family === 'ts' ? 'oldTS' : 'json', at);
			seen.add(r.sdk);
		}
		assert.deepEqual([...seen].sort(), ['go', 'python', 'ts'], 'records of every SDK');
	});

	test('a record read and written again is not told (a store moved to JSONB)', () => {
		for (const r of startRecords()) {
			const moved = jsonbForm(r.raw);
			assert.throws(() => callIdRuleOf('w', moved), (e) => e instanceof CallIdRuleError && e.kind === 'call_id_rule_unknown', `${r.sdk} ${r.version} ${r.variant}: ${moved}`);
		}
	});

	test('a record of rule version 1 is the JSON rule; another version is unknown', () => {
		assert.equal(CALL_ID_RULE, 1);
		for (const raw of ['{"workflow":"w","input":null,"call_id_rule":1}', '{"workflow": "w", "input": null, "call_id_rule": 1}', '{"call_id_rule":1,"input":null,"workflow":"w"}'])
			assert.equal(callIdRuleOf('w', raw), 'json', raw);
		for (const v of ['2', '0', '-1', '1.0', '"1"', 'true', 'null', '[1]'])
			assert.throws(
				() => callIdRuleOf('w', `{"workflow":"w","input":null,"call_id_rule":${v}}`),
				(e) => e instanceof CallIdRuleError && e.kind === 'call_id_rule_unknown' && e.runId === 'w' && e.message.includes('w'),
				v,
			);
	});

	test('a record of no version written by no release is unknown', () => {
		for (const raw of [
			'{ "workflow":"w","input":null}',
			'{\n  "workflow": "w",\n  "input": null\n}',
			'{"input": null, "workflow": "w"}',
			'{"external_parent": true, "input": null, "workflow": "w"}',
			'{"version":"v1","workflow":"w","input":null}',
			'{"workflow" : "w","input":null}',
			'[]',
			'',
		])
			assert.throws(() => callIdRuleOf('w', raw), (e) => e instanceof CallIdRuleError && e.kind === 'call_id_rule_unknown', raw);
		assert.throws(() => callIdRuleOf('w', null), (e) => e instanceof CallIdRuleError && e.kind === 'call_id_rule_unknown');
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

/**
 * A store whose new rows of the ids in raws keep those start records, byte
 * for byte: as a release wrote them. Those of old are written as a release
 * before ADR 0097 and 0099 did too: no generation, no digest.
 */
function writtenAs(store: Store, raws: Map<string, string>, old: Set<string>): Store {
	return new Proxy(store, {
		get(target, prop) {
			const value = Reflect.get(target, prop, target) as unknown;
			if (prop === 'withRun')
				return <T>(id: string, fn: (row: RunRow | undefined) => Changes<T>) =>
					target.withRun(id, (row) => {
						const ch = fn(row);
						if (!row && ch.row && raws.has(id)) ch.row.input = raws.get(id)!;
						if (!row && ch.row && old.has(id)) {
							Object.assign(ch.row, { generation: '', parentGeneration: '', inputDigestVersion: 0, inputDigest: '' });
							ch.generation = '';
						}
						return ch;
					});
			return typeof value === 'function' ? (value as (...a: unknown[]) => unknown).bind(target) : value;
		},
	});
}

interface World {
	k: Kairo;
	store: Store;
	/** The JSON text each effect of act was given, in order: its result is "#n". */
	effects: string[];
	stuck: Observation[];
}

/** A process on s with W ("w": d and s at once) and act, a real action whose n-th effect gives "#n". */
async function world(s: Store, raws: Map<string, string>, opts: KairoOptions = {}, define?: (k: Kairo) => void, old = new Set<string>()): Promise<World> {
	const effects: string[] = [];
	const stuck: Observation[] = [];
	const store = writtenAs(s, raws, old);
	const backend = await EmbeddedBackend.open({ store, wasm, leaseMs: 60_000 });
	const k = new Kairo({ backend, logger: quiet, mode: 'suspend', observe: (o) => o.kind === 'run.stuck' && stuck.push(o), ...opts });
	k.defineAction('act', { effect: 'real', handler: async (x: unknown) => `#${effects.push(JSON.stringify(x))}` });
	k.workflow('w', async (ctx) => ctx.parallel([() => ctx.call<string>('act', new Date(0)), () => ctx.call<string>('act', ISO)]));
	define?.(k);
	await k.start();
	await backend.registerPlan({ name: WORKFLOW_PLAN.name, root: WORKFLOW_PLAN.root, vars: WORKFLOW_PLAN.vars });
	return { k, store: s, effects, stuck };
}

const rt = (k: Kairo): Embedded => (k.backend as EmbeddedBackend).runtime;

/**
 * Workflow id of name made as a release did (its start record raw, under
 * parent when given), with the calls of record already made and finished
 * (each an effect): before the upgrade, stopped between them.
 */
async function before0100(w: World, id: string, name: string, raw: string, input: string, record: Record<string, string>, parent?: string): Promise<void> {
	const pgen = parent ? (await w.store.get(parent))!.generation : undefined;
	await rt(w.k).run(WORKFLOW_PLAN.name, JSON.parse(raw), {
		runId: id,
		workflow: name,
		vars: { started_at: Date.now() },
		request: newRequest('workflow', name, null, input),
		...(parent ? { parent, parentGen: pgen } : {}),
	});
	const row = (await w.store.get(id))!;
	assert.equal(row.input, raw, 'the start record is not kept as written');
	for (const [, callId] of Object.entries(record))
		await rt(w.k).run(CALL, { in: ISO }, { runId: callId, parent: id, parentGen: row.generation, request: newRequest('action', 'act', null, JSON.stringify(ISO)) });
	await rt(w.k).idle();
	assert.equal(w.effects.length, Object.keys(record).length, 'the calls recorded before');
}

/** The ids of id's calls, sorted. */
async function callsOf(s: Store, id: string): Promise<string[]> {
	return (await s.children(id)).map((r) => r.id).sort();
}

const TS_RAW = '{"workflow":"w","input":null}';
const GO_RAW = '{"input":null,"workflow":"w"}';
const PYTHON_RAW = '{"workflow": "w", "input": null}';

/**
 * A run this SDK started before rule versions goes on with its old rule:
 * whichever of d and s were recorded, each takes its own result and none is
 * made twice. Under the JSON rule, d would take s's result (s recorded),
 * or be made again (d recorded): SdkCallRule's counterexample to "promote".
 */
async function oldRunGoesOnWithItsRule(opened: Opener): Promise<void> {
	const ids = idsOf('w', 'oldTS');
	for (const recorded of [['s'], ['d'], [], ['d', 's']] as const) {
		const w = await world(opened.fresh(), new Map([['w', TS_RAW]]));
		try {
			const record = Object.fromEntries(recorded.map((c) => [c, ids[c]]));
			await before0100(w, 'w', 'w', TS_RAW, 'null', record);
			const want = recorded.length === 2 ? ['#1', '#2'] : recorded[0] === 's' ? ['#2', '#1'] : ['#1', '#2'];
			assert.deepEqual(await w.k.run('w', null, { id: 'w' }), want, `recorded ${recorded}: d and s took another's result`);
			assert.equal(w.effects.length, 2, `recorded ${recorded}: ${w.effects.length} effects for 2 calls`);
			assert.deepEqual(await callsOf(w.store, 'w'), [ids.d, ids.s].sort(), `recorded ${recorded}: the calls' ids are not the old rule's`);
			assert.equal(rawMember((await w.store.get('w'))!.input!, 'call_id_rule'), undefined, 'the start record was written again');
		} finally {
			await w.k.close();
		}
	}
}

/** A run Go or Python started before rule versions goes on with the JSON rule (decision 3), told from the bytes kept. */
async function goPythonRunGoesOnWithJSON(opened: Opener): Promise<void> {
	const ids = idsOf('w', 'json');
	for (const raw of [GO_RAW, PYTHON_RAW])
		for (const recorded of [['d'], ['s']] as const) {
			const w = await world(opened.fresh(), new Map([['w', raw]]));
			try {
				await before0100(w, 'w', 'w', raw, 'null', Object.fromEntries(recorded.map((c) => [c, ids[c]])));
				const want = recorded[0] === 'd' ? ['#1', '#2'] : ['#2', '#1'];
				assert.deepEqual(await w.k.run('w', null, { id: 'w' }), want, `${raw}, recorded ${recorded}: d and s took another's result`);
				assert.equal(w.effects.length, 2, `${raw}, recorded ${recorded}: ${w.effects.length} effects for 2 calls`);
				assert.deepEqual(await callsOf(w.store, 'w'), [ids.d, ids.s].sort(), `${raw}: the calls' ids are not the JSON rule's`);
			} finally {
				await w.k.close();
			}
		}
}

/** Start records whose rule is not told (unknown here): a release wrote none of them. */
const UNKNOWN = [
	{ name: 'no family', raw: '{\n  "workflow": "w",\n  "input": null\n}' },
	{ name: 'moved to JSONB', raw: jsonbForm(TS_RAW) },
	{ name: 'version 2', raw: '{"workflow":"w","input":null,"call_id_rule":2}' },
	{ name: 'version "1"', raw: '{"workflow":"w","input":null,"call_id_rule":"1"}' },
];

/**
 * A run whose rule is not told is not driven (suspend and wait mode, a
 * submission that finds it or a drive from the store) nor replayed:
 * CallIdRuleError (call_id_rule_unknown), no effect, the workflow not failed,
 * and nothing of the store's tree changes, its leases included. old: the
 * run was made before generations (ADR 0097): it is not given one either.
 */
async function unknownRuleChangesNothing(opened: Opener, tc: { name: string; raw: string }, old: boolean): Promise<void> {
	const ids = idsOf('w', 'oldTS');
	const s = opened.fresh();
	const w = await world(s, new Map([['w', tc.raw]]), {}, undefined, new Set(old ? ['w'] : []));
	const waiting = await world(opened.again(), new Map(), { mode: 'wait' });
	try {
		// Calls under a run without a generation are not made here: as old.
		await before0100(w, 'w', 'w', tc.raw, 'null', old ? {} : { s: ids.s });
		const before = await snapshotTree(s, 'w');
		if (old) assert.equal((await s.get('w'))!.generation, '', 'the run was made with a generation');
		const unchanged = async (what: string) => assert.deepEqual(await snapshotTree(s, 'w'), before, `${what} changed the store`);
		const isRule = (e: unknown): boolean => e instanceof CallIdRuleError && e.kind === 'call_id_rule_unknown' && e.runId === 'w';
		for (let i = 0; i < 2; i++) {
			// Each drive stops so: the run is pinned to its error.
			await assert.rejects(w.k.run('w', null, { id: 'w' }), (e) => e instanceof Suspended && isRule(e.cause), `drive ${i + 1}`);
			await unchanged(`drive ${i + 1}`);
		}
		// Driven from the store: taken up again, or its lease expired.
		const k = w.k as unknown as { redrive(id: string): void; redrives: Set<Promise<void>>; drive(...a: unknown[]): Promise<unknown> };
		k.redrive('w');
		await Promise.all([...k.redrives]);
		await unchanged('a drive taken up again');
		await assert.rejects(k.drive('w', '', 'w', null, undefined, 0), (e) => e instanceof Suspended && isRule(e.cause), 'a drive of the run of the id now');
		await unchanged('a drive of the run of the id now');
		const r = await w.k.replay('w');
		assert.equal(r.outcome, 'boundary');
		assert.ok(isRule(r.error), `replay: ${r.error}`);
		assert.deepEqual(r.calls, []);
		await unchanged('the replay');
		// Wait mode: the submission is refused so too.
		await assert.rejects(waiting.k.submit('w', null, { id: 'w' }), isRule, 'a submission in wait mode');
		assert.ok(waiting.stuck.some((o) => o.runId === 'w' && String(o.error).includes('call_id_rule_unknown')), 'not reported stuck');
		await rt(waiting.k).idle();
		await unchanged('a submission in wait mode');
		assert.equal(w.effects.length + waiting.effects.length, old ? 0 : 1, 'a call was made');
		assert.equal((await s.get('w'))!.status, 'running', 'the workflow was not left running');
	} finally {
		await w.k.close();
		await waiting.k.close();
	}
}

/**
 * A child whose rule is not told stops the drive of the parent reaching it
 * (its cause CallIdRuleError of the child), though the parent's function
 * catches it: neither is failed nor finished, and nothing of the child
 * changes. old: the child was made before generations and digests: it is
 * not given a generation either.
 */
async function unknownChildStopsTheParent(opened: Opener, old: boolean): Promise<void> {
	const s = opened.fresh();
	const kid = idOf('p', 'kairo.workflow/kid', '1', 0);
	const parentRaw = '{"workflow":"p","input":null,"call_id_rule":1}';
	const kidRaw = '{"workflow":"kid","input":1,"call_id_rule":7}';
	let kidRan = 0;
	const w = await world(s, new Map([['p', parentRaw], [kid, kidRaw]]), {}, (k) => {
		k.workflow('kid', async () => ++kidRan);
		k.workflow('p', async (ctx) => {
			try {
				return await ctx.workflow('kid', 1);
			} catch {
				return 'caught';
			}
		});
	}, new Set(old ? [kid] : []));
	try {
		await before0100(w, 'p', 'p', parentRaw, 'null', {});
		await before0100(w, kid, 'kid', kidRaw, '1', {}, 'p');
		const before = (await snapshotTree(s, 'p')).runs.find((r) => (r as RunRow).id === kid);
		await assert.rejects(
			w.k.run('p', null, { id: 'p' }),
			(e) => e instanceof Suspended && e.cause instanceof CallIdRuleError && e.cause.runId === kid && e.cause.kind === 'call_id_rule_unknown',
		);
		const after = await snapshotTree(s, 'p');
		assert.deepEqual(after.runs.find((r) => (r as RunRow).id === kid), before, 'the child changed');
		if (old) assert.equal((await s.get(kid))!.generation, '', 'the child was given a generation');
		assert.equal((await s.get('p'))!.status, 'running', 'the parent was failed');
		assert.equal(kidRan, 0, 'the child was driven');
	} finally {
		await w.k.close();
	}
}

/** A new run keeps rule version 1 in its start record, and its calls' ids are the JSON rule's. */
async function newRunKeepsVersion1(opened: Opener): Promise<void> {
	const s = opened.fresh();
	const w = await world(s, new Map(), {}, (k) => {
		k.workflow('kid', async () => 1);
		k.workflow('p', async (ctx) => {
			await ctx.workflow('kid', null);
			return ctx.waitFor('go');
		});
	});
	try {
		assert.deepEqual(await w.k.run('w', null, { id: 'new' }), ['#1', '#2']);
		assert.equal(rawMember((await s.get('new'))!.input!, 'call_id_rule'), '1', 'the start record keeps no version 1');
		const ids = idsOf('new', 'json');
		assert.deepEqual(await callsOf(s, 'new'), [ids.d, ids.s].sort());
		// A child, and one attached from outside (ADR 0065), keep it too.
		await assert.rejects(w.k.run('p', null, { id: 'p' }), Suspended);
		await w.k.submit('kid', 2, { id: 'attached', parent: 'p' });
		const kids = (await s.children('p')).filter((r) => r.plan === WORKFLOW_PLAN.name);
		assert.equal(kids.length, 2, `children: ${kids.map((r) => r.id)}`);
		for (const r of kids) assert.equal(rawMember(r.input!, 'call_id_rule'), '1', `child ${r.id}: ${r.input}`);
	} finally {
		await w.k.close();
	}
}

/** Replay follows the run's rule: an old run of this SDK's with its old ids, a Go run's with the JSON rule's. */
async function replayFollowsTheRule(opened: Opener): Promise<void> {
	for (const [raw, rule] of [
		[TS_RAW, 'oldTS'],
		[GO_RAW, 'json'],
		[PYTHON_RAW, 'json'],
	] as const) {
		const s = opened.fresh();
		const w = await world(s, new Map([['w', raw]]));
		try {
			const ids = idsOf('w', rule);
			await before0100(w, 'w', 'w', raw, 'null', { d: ids.d, s: ids.s });
			const before = await snapshotTree(s, 'w');
			const r = await w.k.replay('w');
			assert.equal(r.outcome, 'completed', `${raw}: ${r.error}`);
			assert.deepEqual(r.output, ['#1', '#2'], `${raw}: d and s took another's result`);
			assert.deepEqual(r.calls.map((c) => c.runId), [ids.d, ids.s], raw);
			assert.deepEqual(await snapshotTree(s, 'w'), before, `${raw}: the replay changed the store`);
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
	const raw = '{"workflow":"once","input":null}';
	const n = { n: 0 };
	let got: unknown;
	const w = await world(s, new Map([['once', raw]]), {}, (k) => {
		k.defineAction('pay', { effect: 'real', handler: async (x: unknown) => ((got = x), 'paid') });
		k.workflow('once', async (ctx) => ctx.call('pay', { toJSON: () => ++n.n }));
	});
	try {
		await before0100(w, 'once', 'once', raw, 'null', {});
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
		test("this SDK's run before rule versions goes on with its old rule", () => oldRunGoesOnWithItsRule(make('old')));
		test("Go's and Python's runs before rule versions go on with the JSON rule", () => goPythonRunGoesOnWithJSON(make('json')));
		for (const old of [false, true]) {
			const made = old ? ', made before generations' : '';
			for (const tc of UNKNOWN)
				test(`a run of a rule not told is not driven, and nothing changes (${tc.name}${made})`, () => unknownRuleChangesNothing(make(`unknown-${UNKNOWN.indexOf(tc)}-${old}`), tc, old));
			test(`a child of a rule not told stops the parent, failing neither${made}`, () => unknownChildStopsTheParent(make(`child-${old}`), old));
		}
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
