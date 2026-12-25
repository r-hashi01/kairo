// ADR 0105: on kairod, a workflow that started more than kairod's retention
// ago is not resumed, and a call of it whose record is gone is not made
// again, whether its drive was taken within the retention or not. The
// workflow stops, running, and run.stuck tells why; nothing acts twice.
// kairod's clock is the test's (internal/testkairod): nothing waits for real
// time to pass. Needs go.

import assert from 'node:assert/strict';
import { spawn, spawnSync } from 'node:child_process';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import { createInterface } from 'node:readline';
import { after, before, describe, test } from 'node:test';

import { Client, KairoError } from './client.ts';
import { ResumeExpiredError } from './identity.ts';
import { ObservationKind } from './observe.ts';
import { Kairo, ResultLostError, StoppedError, Suspended } from './workflow.ts';

const repo = resolve(import.meta.dirname, '../../..');
const dir = mkdtempSync(join(tmpdir(), 'kairo-exp-'));
const hasGo = spawnSync('go', ['version']).status === 0;
const bin = join(dir, 'testkairod');
const TTL = 3600_000; // testkairod's default

before(() => {
	if (!hasGo) return;
	assert.equal(spawnSync('go', ['build', '-o', bin, './internal/testkairod'], { cwd: repo, stdio: 'inherit' }).status, 0, 'building testkairod');
});

after(() => rmSync(dir, { recursive: true, force: true }));

async function startKairod() {
	const p = spawn(bin, ['-dir', mkdtempSync(join(dir, 'k'))], { stdio: ['pipe', 'pipe', 'ignore'] });
	const { url, sock } = await new Promise<{ url: string; sock: string }>((res, rej) => {
		p.once('exit', () => rej(new Error('testkairod did not start')));
		createInterface({ input: p.stdout }).once('line', (l) => res(JSON.parse(l)));
	});
	const ask = async (method: string, path: string) => {
		const r = await fetch(url + path, { method });
		assert.ok(r.ok, `${path}: ${r.status}`);
		return r;
	};
	return {
		url,
		sock,
		client: new Client(url),
		expire: () => ask('POST', `/test/advance?ms=${TTL + 1000}`),
		hold: (run: string) => ask('POST', `/test/hold?run=${encodeURIComponent(run)}`),
		held: () => ask('GET', '/test/held'),
		release: () => ask('POST', '/test/release'),
		posted: async () => (await (await ask('GET', '/test/posted')).json()) as Array<{ run_id: string; parent?: string }>,
		stop: async () => {
			const exited = new Promise((r) => p.once('exit', r));
			p.stdin.end();
			await exited;
		},
	};
}
type Daemon = Awaited<ReturnType<typeof startKairod>>;

/** What p calls before it waits: what its replay reaches first. */
const CALLS = ['child', 'action', 'unfinished child'] as const;
type Calls = (typeof CALLS)[number];

async function process(d: Daemon, mode: 'suspend' | 'wait', ran: { write: number; child: number }, stuck: Array<[string, string]>, warned: string[]): Promise<Kairo> {
	const k = new Kairo({
		url: d.url,
		worker: d.sock,
		mode,
		logger: { warn: (m: string) => void warned.push(m), error: () => {} },
		observe: (o) => {
			if (o.kind === ObservationKind.runStuck) stuck.push([o.runId, o.error ?? '']);
		},
	});
	k.defineAction('write', { effect: 'real', handler: async (v: string) => (ran.write++, v) });
	k.workflow('child', async (ctx, v: string) => {
		ran.child++;
		return ctx.call<string, string>('write', v);
	});
	k.workflow('unfinished', async (ctx) => ctx.waitFor<string>('child-go'));
	k.workflow('parent', async (ctx, v: { calls: Calls; catches: boolean }) => {
		try {
			if (v.calls === 'child') await ctx.workflow('child', 'x');
			else if (v.calls === 'action') await ctx.call('write', 'x');
			else await ctx.workflow('unfinished', null);
			await ctx.waitFor('go');
		} catch (e) {
			if (!v.catches || e instanceof Suspended) throw e; // a wait is not caught
		}
		return 'done';
	});
	k.workflow('echo', async (_ctx, v: string) => v);
	await k.start();
	return k;
}

describe('kairod: a workflow past its retention is not resumed (ADR 0105)', { skip: !hasGo }, () => {
	for (const mode of ['suspend', 'wait'] as const)
		for (const when of ['resumed after', 'crosses after the claim'] as const)
			for (const calls of CALLS)
				for (const catches of [false, true])
					test(`${mode}: ${when}, ${calls}${catches ? ', the workflow catches' : ''}`, { timeout: 60_000 }, async () => {
						const d = await startKairod();
						const ran = { write: 0, child: 0 };
						const stuck: Array<[string, string]> = [];
						const warned: string[] = [];
						let k = await process(d, 'suspend', ran, stuck, warned);
						try {
							// The first drive goes to a wait, within the retention.
							const input = { calls, catches };
							await assert.rejects(k.run('parent', input, { id: 'p' }), Suspended);
							const call = (await d.posted()).find((b) => b.parent === 'p')!.run_id;
							const want = { ...ran };
							assert.equal(want.write, calls === 'unfinished child' ? 0 : 1);
							await k.run('echo', 'x', { id: 'fill' }); // moves the finished runs out of the recent ones
							await k.close();
							k = await process(d, mode, ran, stuck, warned);
							stuck.length = 0;
							const gone = calls !== 'unfinished child';

							let again: unknown;
							const resume = () => k.run('parent', input, { id: 'p' }).then((v) => assert.fail(`p finished: ${v}`), (e) => e);
							if (when === 'resumed after') {
								await d.expire();
								again = await resume();
							} else {
								await d.hold(call);
								const done = resume();
								await Promise.race([d.held(), done.then((e) => assert.fail(`not held: ${e}`))]);
								await d.expire();
								await d.release();
								again = await done;
							}

							assert.deepEqual(ran, want, 'made again');
							assert.equal((await d.client.get('p')).status, 'running', 'p was not left running');
							if (gone) await assert.rejects(d.client.get(call), (e) => e instanceof KairoError && e.status === 404, 'the call was made again');
							assert.ok(again instanceof (mode === 'suspend' ? Suspended : StoppedError), `${again}`);
							const why = causeOf(again);
							assert.ok(why, `no ResumeExpiredError in ${again}`);
							// The workflow refused: p, or its child, whose own drive is.
							assert.equal(why.workflowId, when === 'crosses after the claim' && !gone ? call : 'p');
							// With kairod's reason: which of its cases it is (ADR 0106).
							assert.match(why.message, /it started more than IdempotencyTTL ago/);
							for (let e: unknown = again; e instanceof Error; e = e.cause) assert.ok(!(e instanceof ResultLostError), `a result lost: ${e}`);
							assert.ok(stuck.some(([run, error]) => run === 'p' && error === why.message), `run.stuck of p: ${JSON.stringify(stuck)}`);
							assert.deepEqual(warned.filter((m) => m.includes('retrying')), [], 'a stopped drive is not retried');
							// Neither failed nor blocked for good: an operator can cancel it.
							await k.cancel('p');
							assert.equal((await d.client.get('p')).status, 'cancelled');
						} finally {
							await d.release();
							await k.close();
							await d.stop();
						}
					});

	test('the retention is kairod\'s: the SDK\'s idempotencyTTL refuses nothing', { timeout: 60_000 }, async () => {
		const d = await startKairod();
		const k = new Kairo({ url: d.url, worker: d.sock, mode: 'suspend', idempotencyTTL: 1, logger: { warn: () => {}, error: () => {} } });
		k.workflow('waits', async (ctx) => ctx.waitFor<string>('go'));
		try {
			await k.start();
			await assert.rejects(k.run('waits', null, { id: 'p' }), Suspended);
			await k.signal('p', 'go', 'now');
			assert.equal(await k.run('waits', null, { id: 'p' }), 'now');
		} finally {
			await k.close();
			await d.stop();
		}
	});
});

function causeOf(e: unknown): ResumeExpiredError | undefined {
	for (; e instanceof Error; e = e.cause) if (e instanceof ResumeExpiredError) return e;
	return undefined;
}
