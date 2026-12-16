// A drive that stopped as such (ADR 0084, 0099, 0101: a replay that left its
// record, a call's result lost, a call-id rule version unknown here) is
// given back to kairod with retry=false: it waits for an event. With
// retry=true kairod takes it as ready now, and the tick (or a drive) claims
// it again at once, for ever. Counted, never timed: the claims of each run
// are counted, and a run claimed more than CAP times fails the test on the
// spot (so a regression fails, it does not hang). Needs go (kairod).

import assert from 'node:assert/strict';
import { spawn, spawnSync, type ChildProcess } from 'node:child_process';
import { createHash } from 'node:crypto';
import { mkdtempSync, rmSync } from 'node:fs';
import { createServer } from 'node:net';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import { after, before, describe, test } from 'node:test';

import { HttpBackend, type DriveClaim } from './backend.ts';
import { Client } from './client.ts';
import { ObservationKind, type Observation } from './observe.ts';
import { WORKFLOW_PLAN } from './plans.ts';
import { WorkflowRetryError } from './store.ts';
import { Kairo, StoppedError, Suspended } from './workflow.ts';

const repo = resolve(import.meta.dirname, '../../..');
const dir = mkdtempSync(join(tmpdir(), 'kairo-spin-'));
const hasGo = spawnSync('go', ['version']).status === 0;
const bin = join(dir, 'kairod');
const quiet = { warn: () => {}, error: () => {} };
/** A run claimed more often than this is spinning. */
const CAP = 10;

before(() => {
	if (!hasGo) return;
	assert.equal(spawnSync('go', ['build', '-o', bin, './cmd/kairod'], { cwd: repo, stdio: 'inherit' }).status, 0, 'building kairod');
});

after(() => rmSync(dir, { recursive: true, force: true }));

async function freePort(): Promise<number> {
	return new Promise((res, rej) => {
		const s = createServer();
		s.once('error', rej);
		s.listen(0, '127.0.0.1', () => {
			const { port } = s.address() as { port: number };
			s.close(() => res(port));
		});
	});
}

interface Daemon {
	url: string;
	sock: string;
	client: Client;
	/** Stops kairod and starts it again on its data: a finished run with no output kept is trimmed then. */
	restart(): Promise<void>;
	stop(): Promise<void>;
}

/** A kairod of its own: a tick claims every ready workflow of it. */
async function startKairod(): Promise<Daemon> {
	const d = mkdtempSync(join(dir, 'k-'));
	const port = await freePort();
	const url = `http://127.0.0.1:${port}`;
	const sock = join(d, 'w.sock');
	let p!: ChildProcess;
	const up = async () => {
		p = spawn(bin, ['-data', join(d, 'data'), '-http', `127.0.0.1:${port}`, '-socket', sock, '-nosync'], { stdio: 'ignore' });
		for (let i = 0; ; i++) {
			try {
				if ((await fetch(url + '/v1/stats')).ok) break;
			} catch {}
			if (i === 400) throw new Error('kairod did not start');
			await new Promise((r) => setTimeout(r, 25));
		}
	};
	const stop = async () => {
		if (p.exitCode !== null || p.signalCode !== null) return;
		const exited = new Promise((r) => p.once('exit', r));
		p.kill('SIGTERM');
		await exited;
	};
	await up();
	return {
		url,
		sock,
		client: new Client(url),
		restart: async () => {
			await stop();
			await up();
		},
		stop,
	};
}

/** An HttpBackend that counts the claims of each run, and stops a run claimed more than CAP times. */
class CountingBackend extends HttpBackend {
	readonly claimed = new Map<string, number>();
	/** Claims by id, in order. */
	readonly order: string[] = [];
	override async claimWorkflow(workflows: Record<string, string[]>, runId?: string, timeoutMs = 0): Promise<DriveClaim | undefined> {
		const claim = await super.claimWorkflow(workflows, runId, timeoutMs);
		if (claim) {
			const id = claim.run.run_id;
			const n = (this.claimed.get(id) ?? 0) + 1;
			this.claimed.set(id, n);
			this.order.push(id);
			if (n > CAP) throw new Error(`run ${id} was claimed ${n} times: kairod hands it back at once (spinning)`);
		}
		return claim;
	}
	count(id: string): number {
		return this.claimed.get(id) ?? 0;
	}
}

function idOf(workflow: string, action: string, input: unknown, n = 0): string {
	return `${workflow}/${createHash('sha256').update(`kairo.call/${action}\0${JSON.stringify(input)}`).digest('hex').slice(0, 24)}.${n}`;
}

async function waitUntil(cond: () => boolean | Promise<boolean>, what: string): Promise<void> {
	for (let i = 0; i < 800; i++) {
		if (await cond()) return;
		await new Promise((r) => setTimeout(r, 25));
	}
	throw new Error(`timed out: ${what}`);
}

type Kind = 'result lost' | 'unknown rule' | 'left its record';
const KINDS: Kind[] = ['result lost', 'unknown rule', 'left its record'];

interface World {
	d: Daemon;
	k: Kairo;
	backend: CountingBackend;
	stuck: Observation[];
	/** Times action act (a real effect) ran. */
	acted: { n: number; other: number };
	/** What the process warned of. */
	warned: string[];
	/** Makes a run of kind that stops its drives. */
	makeStuck(kind: Kind, id: string): Promise<void>;
	/** Submits workflow ok as another process would (no drive). */
	submitOk(id: string): Promise<void>;
	close(): Promise<void>;
}

async function world(mode: 'suspend' | 'wait', d: Daemon): Promise<World> {
	const backend = new CountingBackend({ url: d.url, worker: d.sock, concurrency: 8, leaseMs: 30_000 });
	const stuck: Observation[] = [];
	const acted = { n: 0, other: 0 };
	const warned: string[] = [];
	let diverge = false;
	const k = new Kairo({
		backend,
		mode,
		logger: { warn: (msg: string) => void warned.push(msg), error: () => {} },
		observe: (o) => {
			if (o.kind === ObservationKind.runStuck) stuck.push(o);
		},
	});
	k.defineAction('act', { effect: 'real', handler: async (v: string) => (acted.n++, `acted ${v}`) });
	k.defineAction('other', { effect: 'real', handler: async (v: string) => (acted.other++, `other ${v}`) });
	// A call whose result is lost (made trimmed below).
	k.workflow('lost', async (ctx) => ctx.call<string, string>('act', 'x'));
	k.workflow('rule', async (ctx) => ctx.call<string, string>('act', 'x'));
	// First drive: act, then a wait. Then the code calls another real action
	// first (diverge): it left its record.
	k.workflow('div', async (ctx) => {
		if (!diverge) {
			await ctx.call<string, string>('act', 'x');
			return ctx.waitFor<string>('go');
		}
		return ctx.call<string, string>('other', 'y');
	});
	k.workflow('ok', async (_ctx, v: string) => `ok ${v}`);
	await k.start();
	const submit = (id: string, name: string, extra: Record<string, unknown> = {}) =>
		d.client.run(WORKFLOW_PLAN.name, { workflow: name, input: null, call_id_rule: 1, ...extra }, { runId: id, tier: 'file', keepOutput: true, workflow: name });
	return {
		d,
		k,
		backend,
		stuck,
		acted,
		warned,
		makeStuck: async (kind, id) => {
			if (kind === 'unknown rule') {
				await submit(id, 'rule', { call_id_rule: 2 });
				return;
			}
			if (kind === 'result lost') {
				// The call's run, made as the workflow would (its id) but with no
				// output kept: once kairod restarts, only its finished marker is
				// left, and it is trimmed.
				const call = idOf(id, 'act', 'x');
				await submit(id, 'lost');
				await d.client.run('kairo.call/act', { in: 'x' }, { runId: call, tier: 'file', parent: id });
				await waitUntil(async () => (await d.client.get(call)).status === 'completed', `call ${call} finished`);
				await d.restart();
				await waitUntil(async () => (await d.client.get(call)).trimmed === true, `call ${call} trimmed`);
				return;
			}
			// left its record: driven once to its wait, then the code changed
			// and a signal makes it ready.
			diverge = false;
			await assert.rejects(k.run('div', null, { id }), Suspended);
			diverge = true;
			await k.signal(id, 'go', 'now');
		},
		submitOk: async (id) => {
			await submit(id, 'ok');
		},
		close: async () => {
			await k.close();
		},
	};
}

/** What the run says about itself, kairod's. */
async function statusOf(d: Daemon, id: string): Promise<string> {
	return (await d.client.get(id)).status;
}

describe('kairod: a drive that stopped as such is not claimed again at once', { skip: !hasGo }, () => {
	for (const kind of KINDS) {
		test(`suspend: a tick returns, the run is claimed once and the others go on (${kind})`, { timeout: 60_000 }, async () => {
			const d = await startKairod();
			const w = await world('suspend', d);
			try {
				await w.makeStuck(kind, 's');
				// Another run, made after: a tick that spun on the stuck one would not reach it.
				await w.submitOk('fine');
				const before = { ...w.acted };
				await w.k.tick();
				const ticked = w.backend.count('s');
				assert.equal(w.backend.count('fine'), 1, 'the other run is claimed once');
				assert.equal(w.stuck.filter((o) => o.runId === 's').length, 1, `run.stuck: ${JSON.stringify(w.stuck.map((o) => [o.runId, o.error]))}`);
				assert.equal(await statusOf(d, 'fine'), 'completed');
				assert.equal(await w.k.result('fine'), 'ok null');
				// Not failed, and no effect made again.
				assert.equal(await statusOf(d, 's'), 'running');
				assert.deepEqual(w.acted, before, 'a handler ran again');
				// claims of the stuck run in this tick (a drive of it made by makeStuck, for "left its record", counts one)
				assert.equal(ticked, kind === 'left its record' ? 2 : 1, `claims of the stuck run: ${w.backend.order.join(',')}`);
				// Another tick, nothing new: not driven again.
				await w.k.tick();
				assert.equal(w.backend.count('s'), ticked, 'the stuck run was claimed again with no event');
				assert.equal(w.stuck.filter((o) => o.runId === 's').length, 1);
			} finally {
				await w.close();
				await d.stop();
			}
		});

		test(`suspend: an event drives it once more, and a cancel ends it (${kind})`, { timeout: 60_000 }, async () => {
			const d = await startKairod();
			const w = await world('suspend', d);
			try {
				await w.makeStuck(kind, 's');
				await w.k.tick();
				const first = w.backend.count('s');
				// The same id submitted with a drive (what Run and Submit do): an event.
				const input = { workflow: kind === 'unknown rule' ? 'rule' : kind === 'result lost' ? 'lost' : 'div', input: null, call_id_rule: kind === 'unknown rule' ? 2 : 1 };
				await d.client.run(WORKFLOW_PLAN.name, input, { runId: 's', tier: 'file', keepOutput: true, workflow: input.workflow, drive: true });
				await w.k.tick();
				assert.equal(w.backend.count('s'), first + 1, `claims: ${w.backend.order.join(',')}`);
				assert.equal(w.stuck.filter((o) => o.runId === 's').length, 2, 'one run.stuck per drive');
				// A stopped drive is not retried, and is not logged as a retry.
				assert.deepEqual(w.warned.filter((m) => m.includes('retrying')), []);
				await w.k.tick();
				assert.equal(w.backend.count('s'), first + 1);
				// The operator cancels it.
				await d.client.cancel('s');
				await waitUntil(async () => (await statusOf(d, 's')) === 'cancelled', 'cancelled');
				await w.k.tick();
				assert.equal(await statusOf(d, 's'), 'cancelled');
			} finally {
				await w.close();
				await d.stop();
			}
		});

		// A workflow that waits for a signal is driven in the background in wait
		// mode: no replay of it to leave its record.
		test(`wait: the run is claimed once per drive and the others complete (${kind})`, { timeout: 60_000, skip: kind === 'left its record' }, async () => {
			const d = await startKairod();
			const w = await world('wait', d);
			try {
				await w.makeStuck(kind, 's');
				const before = { ...w.acted };
				// The stuck run first, then a normal one: its completion is the order.
				await assert.rejects(w.k.run(kind === 'unknown rule' ? 'rule' : 'lost', null, { id: 's' }), (e) => e instanceof StoppedError && !e.message.includes('transient'));
				// A stopped drive is not retried, and is not logged as a retry.
				assert.deepEqual(w.warned.filter((m) => m.includes('retrying')), []);
				assert.equal(await w.k.run('ok', 'x', { id: 'fine' }), 'ok x');
				assert.equal(w.backend.count('fine'), 1);
				assert.equal(w.backend.count('s'), 1, `claims: ${w.backend.order.join(',')}`);
				assert.equal(w.stuck.filter((o) => o.runId === 's').length, 1);
				assert.equal(await statusOf(d, 's'), 'running');
				assert.deepEqual(w.acted, before);
			} finally {
				await w.close();
				await d.stop();
			}
		});
	}

	test('suspend: a retry the workflow asks for is claimed again and completes', { timeout: 60_000 }, async () => {
		const d = await startKairod();
		const backend = new CountingBackend({ url: d.url, worker: d.sock, concurrency: 8 });
		let tries = 0;
		const k = new Kairo({ backend, mode: 'suspend', logger: quiet });
		k.workflow('flaky', async () => {
			if (tries++ === 0) throw new WorkflowRetryError('try me again');
			return 'done';
		});
		try {
			await k.start();
			await d.client.run(WORKFLOW_PLAN.name, { workflow: 'flaky', input: null, call_id_rule: 1 }, { runId: 'f', tier: 'file', keepOutput: true, workflow: 'flaky' });
			await k.tick();
			assert.equal(tries, 2);
			assert.equal(backend.count('f'), 2, `claims: ${backend.order.join(',')}`);
			assert.equal(await statusOf(d, 'f'), 'completed');
		} finally {
			await k.close();
			await d.stop();
		}
	});
});
