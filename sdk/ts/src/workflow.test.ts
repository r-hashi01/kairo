// Workflows written as code (ADR 0049), one suite against each backend:
// kairod (built from this repository) and the runtime embedded here with
// SQLite (ADR 0051, its WASM core built from this repository). Needs go.

import assert from 'node:assert/strict';
import { spawn, spawnSync, type ChildProcess } from 'node:child_process';
import { mkdtempSync, rmSync } from 'node:fs';
import { createServer, type Server } from 'node:http';
import type { AddressInfo } from 'node:net';
import { createRequire } from 'node:module';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import { after, before, describe, test } from 'node:test';

import { EmbeddedBackend, HttpBackend, KairodOutdatedError, type Backend } from './backend.ts';
import { KairoError } from './client.ts';
import { ObservationKind, StepStatus } from './observe.ts';
import { MetricName, type Metric } from './metrics.ts';
import { PostgresStore, SQLiteStore } from './store.ts';
import { ParentUnavailableError, StaleRunError } from './store.ts';
import { CallError, CancelledError, Kairo, ResultLostError, RetryableError, RunSettledError, Suspended, UnknownOutcomeError } from './workflow.ts';
import { RequestMismatchError, RequestUnverifiableError } from './identity.ts';

const repo = resolve(import.meta.dirname, '../../..');
const dir = mkdtempSync(join(tmpdir(), 'kairo-sdk-'));
const hasGo = spawnSync('go', ['version']).status === 0;
// Built by scripts/check.sh (KAIRO_WASM), or here.
const wasm = process.env.KAIRO_WASM || join(dir, 'kairo.wasm');
const port = 18420 + (process.pid % 1000);
const url = `http://127.0.0.1:${port}`;
const sock = join(dir, 'worker.sock');
let kairod: ChildProcess | undefined;

before(async () => {
	if (!hasGo) return;
	if (!process.env.KAIRO_WASM) {
		const w = spawnSync('go', ['build', '-buildmode=c-shared', '-o', wasm, './cmd/kairo-wasm'], {
			cwd: repo,
			stdio: 'inherit',
			env: { ...process.env, GOOS: 'wasip1', GOARCH: 'wasm' },
		});
		assert.equal(w.status, 0, 'building kairo.wasm');
	}
	const bin = join(dir, 'kairod');
	assert.equal(spawnSync('go', ['build', '-o', bin, './cmd/kairod'], { cwd: repo, stdio: 'inherit' }).status, 0, 'building kairod');
	kairod = spawn(bin, ['-data', join(dir, 'data'), '-http', `127.0.0.1:${port}`, '-socket', sock, '-nosync'], { stdio: 'ignore' });
	for (let i = 0; i < 200; i++) {
		try {
			if ((await fetch(url + '/v1/stats')).ok) return;
		} catch {}
		await new Promise((r) => setTimeout(r, 50));
	}
	throw new Error('kairod did not start');
});

after(() => {
	kairod?.kill('SIGTERM');
	rmSync(dir, { recursive: true, force: true });
});

/** backend, connecting to a kairod that checks a resubmission's request (ADR 0103) without asking one. */
function checking(backend: HttpBackend): HttpBackend {
	(backend.client as unknown as { features: () => Promise<unknown> }).features = async () => ({ resubmission_check: 1 });
	return backend;
}

async function waitUntil(cond: () => boolean | Promise<boolean>): Promise<void> {
	for (let i = 0; i < 400; i++) {
		if (await cond()) return;
		await new Promise((r) => setTimeout(r, 25));
	}
	throw new Error('timed out');
}

test('remote drain uses the backend', async () => {
	let drained = false;
	const measured: Metric[] = [];
	const backend = { async drain() { drained = true; } } as unknown as Backend;
	await new Kairo({ backend, metrics: (metric) => measured.push(metric) }).drain();
	await Promise.resolve();
	assert.equal(drained, true);
	assert.deepEqual(
		new Set(measured.map((metric) => metric.name)),
		new Set([MetricName.drain, MetricName.drainDuration, MetricName.drainStartingTasks, MetricName.drainStartingDrives]),
	);
});

test('concurrent ticks take turns', async () => {
	let active = 0;
	let maximum = 0;
	let entered!: () => void;
	let release!: () => void;
	const enteredPromise = new Promise<void>((resolve) => (entered = resolve));
	const releasePromise = new Promise<void>((resolve) => (release = resolve));
	const backend = {
		async tick() {
			active++;
			maximum = Math.max(maximum, active);
			entered();
			await releasePromise;
			active--;
		},
		async idle() {},
		async nextWake() { return null; },
	} as unknown as Backend;
	const k = new Kairo({ backend, mode: 'suspend' });
	const first = k.tick();
	await enteredPromise;
	const second = k.tick();
	await new Promise((resolve) => setTimeout(resolve, 0));
	assert.equal(maximum, 1);
	release();
	await Promise.all([first, second]);
	assert.equal(maximum, 1);
});

test('an unconfirmed start is retried with the same id', async () => {
	const measured: Metric[] = [];
	const backend = checking(new HttpBackend({ metrics: (metric) => measured.push(metric) }));
	const calls: string[] = [];
	(backend.client as unknown as { run: (plan: string, input: unknown, opts: { runId?: string }) => Promise<unknown> }).run = async (_plan, _input, opts) => {
		calls.push(opts.runId ?? '');
		if (calls.length === 1) throw new KairoError(504, 'start not confirmed');
		return { run_id: opts.runId, existing: true };
	};
	const out = await backend.run('plan', null, { runId: 'same' });
	assert.equal(out.existing, true);
	assert.deepEqual(calls, ['same', 'same']);
	await Promise.resolve();
	assert.deepEqual(
		new Set(measured.map((metric) => metric.name)),
		new Set([MetricName.runStartUnconfirmed, MetricName.runStartRetries, MetricName.runStartConfirmation]),
	);
	assert.equal(measured.some((metric) => 'runId' in (metric.labels ?? {})), false);
});

test('an overloaded start honors retry metadata and retries with the same id', async () => {
	const backend = checking(new HttpBackend());
	const calls: string[] = [];
	(backend.client as unknown as { run: (plan: string, input: unknown, opts: { runId?: string }) => Promise<any> }).run = async (_plan, _input, opts) => {
		calls.push(opts.runId ?? '');
		if (calls.length === 1) throw new KairoError(429, 'busy', 0);
		return { run_id: opts.runId, existing: false };
	};
	const out = await backend.run('plan', null, { runId: 'same' });
	assert.equal(out.existing, false);
	assert.deepEqual(calls, ['same', 'same']);
});

test('cancelling an unconfirmed start stops retries', async () => {
	const backend = checking(new HttpBackend());
	const stop = new AbortController();
	let calls = 0;
	(backend.client as unknown as { run: () => Promise<unknown> }).run = async () => {
		calls++;
		if (calls === 2) stop.abort(new Error('deadline'));
		if (calls > 2) return { run_id: 'cancelled', existing: true };
		throw new KairoError(504, 'start not confirmed');
	};
	await assert.rejects(backend.run('plan', null, { runId: 'cancelled', signal: stop.signal }), /deadline/);
	assert.equal(calls, 2);
	await new Promise((resolve) => setTimeout(resolve, 80));
	assert.equal(calls, 2);
	assert.equal((await backend.run('plan', null, { runId: 'cancelled' })).existing, true);
	assert.equal(calls, 3);
});

test('drain stops and waits for an unconfirmed start', async () => {
	const backend = checking(new HttpBackend());
	let entered!: () => void;
	const started = new Promise<void>((resolve) => (entered = resolve));
	(backend.client as unknown as { run: (_plan: string, _input: unknown, opts: { signal?: AbortSignal }) => Promise<unknown> }).run =
		async (_plan, _input, opts) => {
			entered();
			await new Promise<never>((_, reject) => opts.signal?.addEventListener('abort', () => reject(opts.signal?.reason), { once: true }));
		};
	const running = backend.run('plan', null, { runId: 'drained' });
	await started;
	await backend.drain();
	await assert.rejects(running, /draining/);
});

/** Cancels the workflow durably immediately before its driver sends done. */
function cancelBeforeDone(inner: Backend): Backend {
	let once = false;
	return new Proxy(inner, {
		get(target, prop) {
			if (prop === 'finish') {
				return async (runId: string, payload: unknown, gen?: string) => {
					if (!once) {
						once = true;
						await target.cancel(runId);
						await target.wait(runId);
					}
					return target.finish ? target.finish(runId, payload, gen) : target.signal(runId, 'done', payload, gen);
				};
			}
			const value = Reflect.get(target, prop, target);
			return typeof value === 'function' ? value.bind(target) : value;
		},
	});
}

function cancelDuringLateReplay(inner: Backend) {
	let childId = '';
	let childEntered!: () => void;
	let releaseChild!: () => void;
	const childEnteredPromise = new Promise<void>((resolve) => (childEntered = resolve));
	const releaseChildPromise = new Promise<void>((resolve) => (releaseChild = resolve));
	const wrapped = new Proxy(inner, {
		get(target, prop) {
			if (prop === 'cancel') {
				return async (runId: string, of?: { gen?: string; parentGen?: string }) => {
					if (runId === childId) {
						childEntered();
						await releaseChildPromise;
					}
					return target.cancel(runId, of);
				};
			}
			const value = Reflect.get(target, prop, target);
			return typeof value === 'function' ? value.bind(target) : value;
		},
	});
	return {
		backend: wrapped,
		configure(child: string) {
			childId = child;
		},
		childEntered: childEnteredPromise,
		releaseChild,
	};
}

/** The suite, against backends made by backend() (a new one = a new process). */
function suite(name: string, backend: () => Promise<Backend>) {
	describe(name, { skip: !hasGo }, () => {
		const runs = { write: 0, llm: 0, slow: 0 };
		const unknownCalls: string[] = [];
		let hang = true;
		let slowAborted = false;
		let flaky = 0;
		let signalGateEntered: (() => void) | undefined;
		let signalGateRelease: Promise<void> | undefined;

		async function kairo(): Promise<Kairo> {
			const k = new Kairo({
				backend: await backend(),
				concurrency: 8,
				observe: (o) => {
					if (o.kind === ObservationKind.stepFinished && o.status === StepStatus.unknown) unknownCalls.push(o.runId);
				},
			});
			k.defineAction('write', {
				effect: 'real',
				handler: async (input: { path: string }) => {
					runs.write++;
					return { wrote: input.path };
				},
			});
			k.defineAction('llm', {
				effect: 'unprotected',
				handler: async (input: { q: string }) => {
					runs.llm++;
					return { answer: input.q.toUpperCase() };
				},
			});
			k.defineAction('slow', {
				handler: async (_input, ctx) => {
					runs.slow++;
					await new Promise<void>((r) => ctx.signal.addEventListener('abort', () => r()));
					slowAborted = true;
					return null;
				},
			});
			k.defineAction('lost', {
				handler: async () => {
					throw new UnknownOutcomeError('connection lost');
				},
			});
			k.defineAction('signal-gate', {
				effect: 'unprotected',
				handler: async () => {
					signalGateEntered?.();
					await signalGateRelease;
					return null;
				},
			});
			k.workflow('edit', async (ctx, input: { files: string[] }) => {
				const answers = await Promise.all(input.files.map((f) => ctx.call('llm', { q: f })));
				const w = await ctx.call('write', { path: input.files[0] });
				if (hang) await new Promise(() => {}); // as a process that stopped here
				const again = await ctx.call('llm', { q: 'done' });
				return { answers, w, again };
			});
			k.workflow('timed', async (ctx) => {
				const t0 = await ctx.now();
				await ctx.sleep(300);
				const t1 = await ctx.now();
				const approval = await ctx.waitFor<{ by: string }>('approve');
				return { slept: t1 - t0, by: approval.by };
			});
			k.workflow('early-signal', async (ctx) => {
				await ctx.call('signal-gate', null);
				return ctx.waitFor<string>('message');
			});
			k.workflow('long', async (ctx) => ctx.call('slow', null));
			k.workflow('parent', async (ctx, n: number) => ctx.workflow('child', n));
			k.workflow('child', async (ctx, n: number) => (await ctx.call('llm', { q: `c${n}` })).answer);
			k.workflow('uncertain', async (ctx) => {
				try {
					return await ctx.call<string>('lost', null);
				} catch (e) {
					if (e instanceof CallError) return `failed: ${e.error}`;
					throw e;
				}
			});
			k.workflow('tree-hold', async (_ctx) => new Promise(() => {}));
			k.workflow('listed', async (_ctx, input) => input);
			k.defineAction('flaky', {
				effect: 'unprotected',
				maxAttempts: 3,
				backoff: '1ms',
				handler: async () => {
					if (++flaky === 1) throw new RetryableError('not yet');
					return 'ok';
				},
			});
			await k.start();
			return k;
		}

		test('a workflow resumed elsewhere runs no finished call again', async () => {
			hang = true;
			const k1 = await kairo();
			void k1.run('edit', { files: ['a', 'b', 'c'] }, { id: 'wf-edit-1' }).catch(() => {});
			await waitUntil(() => runs.write === 1);
			assert.equal(runs.llm, 3);
			await k1.close(); // the first process "stops"

			hang = false;
			const k2 = await kairo();
			const out = await k2.run('edit', { files: ['a', 'b', 'c'] }, { id: 'wf-edit-1' });
			assert.deepEqual(out, {
				answers: [{ answer: 'A' }, { answer: 'B' }, { answer: 'C' }],
				w: { wrote: 'a' },
				again: { answer: 'DONE' },
			});
			assert.equal(runs.write, 1, 'the real action ran once');
			assert.equal(runs.llm, 4);
			assert.deepEqual(await k2.run('edit', { files: ['a', 'b', 'c'] }, { id: 'wf-edit-1' }), out);
			assert.equal(runs.llm, 4);
			assert.equal(await k2.run('parent', 7, { id: 'wf-parent-1' }), 'C7');
			await k2.close();
		});

		test('sleeps in kairo and waits for a signal', async () => {
			const k = await kairo();
			const done = k.run('timed', null, { id: 'wf-timed-1' });
			await waitUntil(async () => {
				try {
					await k.signal('wf-timed-1', 'approve', { by: 'alice' });
					return true;
				} catch {
					return false;
				}
			});
			const out = await done;
			assert.ok(out.slept >= 300, `slept ${out.slept}ms`);
			assert.equal(out.by, 'alice');
			await k.close();
		});

		test('signal-ahead receipt is idempotent', { skip: name !== 'kairod' }, async () => {
			let entered!: () => void;
			let release!: () => void;
			const enteredPromise = new Promise<void>((r) => (entered = r));
			signalGateRelease = new Promise<void>((r) => (release = r));
			signalGateEntered = entered;
			const k = await kairo();
			const done = k.run('early-signal', null, { id: 'ts-remote-signal-1' });
			await enteredPromise;
			const first = await k.sendSignal('ts-remote-signal-1', 'message', 'hello', { signalId: 'ts-logical-signal-1' });
			assert.deepEqual({ index: first.index, early: first.early }, { index: 0, early: true });
			assert.deepEqual(await k.sendSignal('ts-remote-signal-1', 'message', 'hello', { signalId: 'ts-logical-signal-1' }), first);
			await assert.rejects(k.sendSignal('ts-remote-signal-1', 'message', 'different', { signalId: 'ts-logical-signal-1' }), /conflicts/);
			release();
			assert.equal(await done, 'hello');
			await k.close();
			signalGateEntered = undefined;
			signalGateRelease = undefined;
		});

		test('resolves an unknown call', { skip: name !== 'kairod' }, async () => {
			const k = await kairo();
			const key = name.replace(/\W/g, '');
			const succeeded = k.run('uncertain', null, { id: `ts-resolve-ok-${key}` });
			await waitUntil(async () => unknownCalls.length > 0 && (await k.backend.get(unknownCalls[0]!)).status === 'blocked');
			const call = unknownCalls.shift()!;
			await k.resolve(call, 'confirmed');
			assert.equal(await succeeded, 'confirmed');
			await k.resolve(call, 'confirmed'); // an HTTP retry is idempotent

			const failed = k.run('uncertain', null, { id: `ts-resolve-failed-${key}` });
			await waitUntil(async () => unknownCalls.length > 0 && (await k.backend.get(unknownCalls[0]!)).status === 'blocked');
			await k.resolveFailed(unknownCalls.shift()!, 'not paid');
			assert.match(await failed, /not paid/);
			await k.close();
		});

		test('a cancelled workflow stops its calls', async () => {
			const k = await kairo();
			const done = k.run('long', null, { id: 'wf-long-1' });
			await waitUntil(() => runs.slow === 1);
			// Checked from now: it may reject before cancel answers.
			const rejected = assert.rejects(done, CancelledError);
			await k.cancel('wf-long-1');
			await rejected;
			await waitUntil(() => slowAborted);
			await k.close();
		});

		test('cancel stops a replay that starts after its initial driver scan', async () => {
			const gate = cancelDuringLateReplay(await backend());
			const k = new Kairo({ backend: gate.backend, mode: 'suspend' });
			let invocations = 0;
			let replayStarted!: () => void;
			let replayStopped = false;
			const replayStartedPromise = new Promise<void>((resolve) => (replayStarted = resolve));
			k.workflow('cancel-replay', async (ctx) => {
				const late = ++invocations === 2;
				if (late) replayStarted();
				try {
					return await ctx.waitFor('go');
				} finally {
					if (late) replayStopped = true;
				}
			});
			await k.start();
			const id = `ts-cancel-replay-${name.replace(/\W/g, '')}`;
			await assert.rejects(k.run('cancel-replay', null, { id }), Suspended);
			const children = await k.children(id);
			assert.equal(children.length, 1);
			gate.configure(children[0]!.run_id);
			(k as unknown as { suspend: boolean }).suspend = false;

			const cancelling = k.cancel(id);
			await gate.childEntered;
			const replay = k.run('cancel-replay', null, { id });
			const replayCancelled = assert.rejects(replay, CancelledError);
			try {
				await replayStartedPromise;
				await waitUntil(() => replayStopped);
			} finally {
				gate.releaseChild();
			}
			await cancelling;
			await replayCancelled;
			assert.equal((await k.backend.get(id)).status, 'cancelled');
			await k.close();
		});

		test('an externally attached workflow belongs to the remote parent tree', async () => {
			const key = name.replace(/\W/g, '');
			const parent = `ts-tree-parent-${key}`;
			const child = `ts-tree-child-${key}`;
			const k = await kairo();
			await k.submit('tree-hold', null, { id: parent });
			await k.submit('tree-hold', null, { id: child, parent });
			assert.deepEqual(
				(await k.children(parent)).map((r) => [r.run_id, r.parent]),
				[[child, parent]],
			);
			await assert.rejects(k.submit('tree-hold', null, { id: `${child}-orphan`, parent: `${parent}-missing` }), ParentUnavailableError);
			await k.cancel(parent);
			assert.equal((await k.backend.get(child)).status, 'cancelled');
			await k.close();
		});

		test('lists roots with metadata and pagination', async () => {
			const key = name.replace(/\W/g, '');
			const ids = [`ts-list-${key}-1`, `ts-list-${key}-2`];
			const k = await kairo();
			await k.run('listed', 1, { id: ids[0], meta: { owner: 'alice' } });
			await k.run('listed', 2, { id: ids[1], meta: { owner: 'bob' } });
			const rows = await k.list({ workflow: 'listed', status: 'completed' });
			assert.deepEqual(rows.map((r) => r.run_id), ids);
			assert.deepEqual(rows.map((r) => r.meta), [{ owner: 'alice' }, { owner: 'bob' }]);
			assert.ok(rows.every((r) => r.createdAt !== undefined && r.updatedAt !== undefined));
			assert.deepEqual((await k.list({ workflow: 'listed', after: ids[0], limit: 1 })).map((r) => r.run_id), [ids[1]]);
			await k.close();
		});

		for (const [outcome, fn] of [
			['success', async () => 'local value'],
			['failure', async () => { throw new Error('local failure'); }],
		] as const) {
			test(`a recorded cancellation wins over local ${outcome}`, async () => {
				const k = new Kairo({ backend: cancelBeforeDone(await backend()) });
				k.workflow('race', fn);
				await k.start();
				const id = `ts-cancel-before-done-${name.replace(/\W/g, '')}-${outcome}`;
				await assert.rejects(k.run('race', null, { id }), CancelledError);
				await assert.rejects(k.run('race', null, { id }), CancelledError);
				await k.cancel(id); // repeated cancellation is idempotent
				await k.close();
			});
		}

		test('cancel reports a workflow that already completed', async () => {
			const k = new Kairo({ backend: await backend() });
			k.workflow('quick', async () => 'done');
			await k.start();
			const id = `ts-already-complete-${name.replace(/\W/g, '')}`;
			assert.equal(await k.run('quick', null, { id }), 'done');
			await assert.rejects(k.cancel(id), RunSettledError);
			await k.close();
		});

		// A run goes on with the version it started with (ADR 0060); through
		// kairod too, which gives a run's input back when asked (GetInput).
		test('a run goes on with the version it started with', async () => {
			const seen: string[] = [];
			const versioned = async (...versions: string[]) => {
				const k = new Kairo({ backend: await backend(), concurrency: 8 });
				k.defineAction('mark', { effect: 'unprotected', handler: async (v: string) => (seen.push(v), v) });
				versions.forEach((v, i) =>
					k.workflow(
						'ver',
						async (ctx) => {
							await ctx.call('mark', v);
							return `${v}:${await ctx.waitFor<string>('go')}`;
						},
						{ version: v, draining: i < versions.length - 1 },
					),
				);
				await k.start();
				return k;
			};
			const id = `wf-ver-${name.replace(/\W/g, '')}`;
			const k1 = await versioned('1');
			k1.run('ver', null, { id }).catch(() => {});
			await waitUntil(() => seen.includes('1'));
			await k1.close();
			const k2 = await versioned('1', '2');
			try {
				const out = k2.run('ver', null, { id });
				await waitUntil(() => k2.signal(id, 'go', 'x').then(() => true, () => false));
				assert.equal(await out, '1:x');
				assert.deepEqual(seen, ['1'], 'version 2 did not run it, and its call ran once');
			} finally {
				await k2.close();
			}
		});

		// ADR 0099, decision 1; through kairod too: a submission that finds the
		// run does not drive it with its own workflow and input, so the approval
		// the run waits for is not skipped. (Embedded, the submission is
		// refused: decision 2, in identity.test.ts.)
		test('a resubmission drives the run with the input it started with', { skip: name !== 'kairod' }, async () => {
			const seen: string[] = [];
			const approving = async () => {
				const k = new Kairo({ backend: await backend(), concurrency: 8 });
				for (const wf of ['pay', 'refund']) {
					k.workflow(wf, async (ctx, input: { approved: boolean }) => {
						seen.push(`${wf}:${input.approved ? 'approved' : 'unapproved'}`);
						if (input.approved) return `${wf} without approval`;
						return `${wf} approved by ${await ctx.waitFor<string>('approve')}`;
					});
				}
				await k.start();
				return k;
			};
			const id = `wf-start-input-${name.replace(/\W/g, '')}`;
			const k1 = await approving();
			k1.run('pay', { approved: false }, { id }).catch(() => {});
			await waitUntil(() => seen.length > 0);
			await k1.close();
			// Submitted again by another process, approved, and under another
			// workflow's name: kairod refuses each, changing nothing, as the
			// request the run was started for differs (ADR 0103), and the run
			// still waits for its approval.
			const k2 = await approving();
			try {
				for (const [wf, differs] of [['pay', ['input']], ['refund', ['name', 'input']]] as const)
					await assert.rejects(
						k2.run(wf, { approved: true }, { id }),
						(e) => e instanceof RequestMismatchError && e.runId === id && e.differs.join(',') === differs.join(','),
						`approved resubmission as ${wf}: its ${differs.join(', ')} differs`,
					);
				const out = k2.run('pay', { approved: false }, { id });
				await waitUntil(() => k2.signal(id, 'approve', 'alice').then(() => true, () => false));
				assert.equal(await out, 'pay approved by alice');
				assert.ok(seen.every((s) => s === 'pay:unapproved'), seen.join(' '));
			} finally {
				await k2.close();
			}
		});

		// ADR 0099, decision 1: kairod does not give the run's saved input; the
		// run is not driven with the caller's input in its place.
		// ADR 0102, decision 4: a run whose saved workflow and input kairod does
		// not give is not driven, with the caller's input in their place or none.
		// A start record always holds its input, null when there is none: one
		// without is not read. One with a null input and no version is driven.
		for (const [i, [what, rewrite, driven]] of ([
			['no input given', (info: Record<string, unknown>) => void delete info.input, false],
			['a start record without its input', (info: Record<string, unknown>) => void ('input' in info && (info.input = { workflow: 'pay-unread' })), false],
			['a null input and no version', (info: Record<string, unknown>) => void ('input' in info && (info.input = { workflow: 'pay-unread', input: null })), true],
		] as const).entries()) {
			test(`a run with ${what} ${driven ? 'is driven' : 'is not driven'}`, { skip: name !== 'kairod' }, async () => {
				const b = await backend();
				const get = b.get.bind(b);
				b.get = async (id, opts) => {
					const info = (await get(id, opts)) as unknown as Record<string, unknown>;
					rewrite(info);
					return info as unknown as Awaited<ReturnType<typeof get>>;
				};
				const k = new Kairo({ backend: b, concurrency: 8 });
				const evaluated: unknown[] = [];
				k.workflow('pay-unread', async (_ctx, input: unknown) => {
					evaluated.push(input);
					return 'paid';
				});
				await k.start();
				try {
					const run = k.run('pay-unread', { approved: true }, { id: `wf-unread-${i}-${name.replace(/\W/g, '')}` });
					if (driven) {
						assert.equal(await run, 'paid');
						assert.ok(evaluated.length > 0 && evaluated.every((e) => e === null), JSON.stringify(evaluated));
					} else {
						await assert.rejects(run, /no saved workflow input/);
						assert.deepEqual(evaluated, []);
					}
				} finally {
					await k.close();
				}
			});
		}

		test('progress gives the tree and its recorded attempts, and changes nothing (ADR 0088)', { skip: name === 'kairod' }, async () => {
			const k = await kairo();
			const id = `ts-progress-${name.replace(/\W/g, '')}`;
			flaky = 0;
			try {
				k.workflow('progress', async (ctx) => {
					await ctx.call('llm', { q: 'a' });
					await ctx.call('flaky', null);
					await ctx.call('write', { path: 'p' });
					return ctx.waitFor<string>('approve');
				});
				const out = k.run('progress', null, { id });
				await waitUntil(async () => (await k.children(id)).some((c) => c.plan === 'kairo.wait/approve'));

				const before = await Promise.all([id, ...(await k.children(id)).map((c) => c.run_id)].map((r) => k.backend.get(r)));
				const p = await k.progress(id);
				assert.equal(p.root, id);
				assert.equal(p.runs[0]!.run_id, id);
				assert.equal(p.runs[0]!.kind, 'workflow');
				assert.equal(p.runs[0]!.name, 'progress');
				const kinds = (n: string) => p.runs.find((r) => r.name === n)!.events.map((e) => [e.kind, e.attempt ?? null]);
				assert.deepEqual(p.runs.slice(1).map((r) => [r.kind, r.name]), [
					['call', 'llm'],
					['call', 'flaky'],
					['call', 'write'],
					['wait', 'approve'],
				]);
				assert.deepEqual(kinds('llm'), [['started', null], ['succeeded', 1]]);
				assert.deepEqual(kinds('flaky'), [['started', null], ['failed', 1], ['timer', null], ['succeeded', 2]]);
				const failed = p.runs.find((r) => r.name === 'flaky')!.events[1]!;
				assert.equal(failed.retryable, true);
				assert.equal(failed.error, 'not yet');
				assert.deepEqual(kinds('write'), [['started', null], ['dispatched', 1], ['succeeded', 1]]);
				assert.deepEqual(kinds('approve'), [['started', null]]);
				for (const r of p.runs) for (const e of r.events) assert.ok(e.at > 0);

				// Reading changed nothing.
				const after = await Promise.all(before.map((r) => k.backend.get(r.run_id)));
				assert.deepEqual(after, before);
				assert.deepEqual(await k.progress(id), p);

				await k.signal(id, 'approve', 'yes');
				assert.equal(await out, 'yes');
				const done = await k.progress(id);
				assert.deepEqual(done.runs.find((r) => r.name === 'approve')!.events.map((e) => [e.kind, e.signal ?? null]), [
					['started', null],
					['signal', 'approve'],
				]);
				await assert.rejects(k.progress(`${id}-absent`), (e: unknown) => e instanceof KairoError && e.status === 404);
			} finally {
				await k.close();
			}
		});

		test('record-only replay reads saved calls and stops at a missing call', { skip: name !== 'embedded (SQLite)' }, async () => {
			const k = await kairo();
			try {
				k.workflow('replay-records', async (ctx, q: string) => `${(await ctx.call<{ answer: string }>('llm', { q })).answer}!`);
				const beforeCalls = runs.llm;
				assert.equal(await k.run('replay-records', 'hello', { id: 'ts-replay-records-1' }), 'HELLO!');
				const root = await k.backend.get('ts-replay-records-1');
				const replay = await k.replay('ts-replay-records-1');
				assert.equal(replay.outcome, 'completed');
				assert.equal(replay.output, 'HELLO!');
				assert.deepEqual(replay.calls.map(({ kind, name, status }) => ({ kind, name, status })), [
					{ kind: 'call', name: 'llm', status: 'completed' },
				]);
				assert.equal(runs.llm, beforeCalls + 1, 'the action did not run during replay');

				k.workflow(
					'replay-records',
					async (ctx, q: string) => {
						await ctx.call('llm', { q });
						try {
							await ctx.call('new-call', q);
						} catch {}
						return 'caught';
					},
					{ draining: true },
				);
				const boundary = await k.replay('ts-replay-records-1');
				assert.equal(boundary.outcome, 'boundary');
				assert.equal(boundary.boundary?.name, 'new-call');
				assert.equal(boundary.boundary?.status, 'missing');
				assert.equal(runs.llm, beforeCalls + 1, 'the action did not run during boundary replay');
				const after = await k.backend.get('ts-replay-records-1');
				assert.equal(after.status, root.status);
				assert.equal(after.updatedAt, root.updatedAt);
				assert.deepEqual(after.output, root.output);
			} finally {
				await k.close();
			}
		});
	});
}

suite('kairod', async () => new HttpBackend({ url, worker: sock, concurrency: 8 }));

/**
 * An HTTP server on a free local port answering with handle; its URL. Each
 * request's method, path and body (JSON, or undefined) is in seen.
 */
async function serveHTTP(
	handle: (req: { method: string; path: string; body: Buffer }) => Promise<{ status: number; headers?: Record<string, string>; body: Buffer | string }>,
	seen: { method: string; path: string; body: unknown }[],
): Promise<{ url: string; server: Server }> {
	const server = createServer(async (req, res) => {
		const chunks: Buffer[] = [];
		for await (const c of req) chunks.push(c as Buffer);
		const body = Buffer.concat(chunks);
		let parsed: unknown;
		try {
			parsed = body.length ? JSON.parse(body.toString()) : undefined;
		} catch {}
		seen.push({ method: req.method ?? '', path: req.url ?? '', body: parsed });
		try {
			const out = await handle({ method: req.method ?? '', path: req.url ?? '', body });
			res.writeHead(out.status, out.headers).end(out.body);
		} catch {
			res.destroy();
		}
	});
	await new Promise<void>((r) => server.listen(0, '127.0.0.1', r));
	return { url: `http://127.0.0.1:${(server.address() as AddressInfo).port}`, server };
}

// ADR 0103, decision 4: a kairod that does not check a resubmission's
// request is found when connecting, before anything is sent to it.
for (const [what, answer] of [
	['has no features', { status: 404, body: '404 page not found\n' }],
	['does not check', { status: 200, body: '{"resubmission_check":0}' }],
] as const) {
	test(`a kairod that ${what} is not connected to`, async () => {
		const seen: { method: string; path: string; body: unknown }[] = [];
		const old = await serveHTTP(async () => answer, seen);
		const k = new Kairo({ url: old.url, logger: { warn() {}, error() {} } });
		try {
			k.defineAction('act', { effect: 'unprotected', handler: async (x: string) => x });
			k.workflow('w', async (ctx) => ctx.call('act', 'x'));
			await assert.rejects(k.start(), KairodOutdatedError);
			await assert.rejects(k.run('w', null, { id: 'w' }), KairodOutdatedError);
			await assert.rejects(k.signal('w', 'go', null), KairodOutdatedError);
			assert.ok(seen.some((r) => r.method === 'GET' && r.path === '/v1/features'), 'asked what it does');
			assert.deepEqual(seen.filter((r) => r.method !== 'GET'), [], 'sent to it');
		} finally {
			await k.close();
			old.server.close();
		}
	});
}

// ADR 0103, decision 1: a submission kairod cannot check against the run of
// its id is refused with the same error as embedded (ADR 0099).
test('a submission kairod cannot check is refused as unverifiable', async () => {
	const seen: { method: string; path: string; body: unknown }[] = [];
	const kairod = await serveHTTP(async (req) => {
		if (req.path === '/v1/features') return { status: 200, body: '{"resubmission_check":1}' };
		const refusal = { error: 'run r cannot be checked', code: 'request_unverifiable', run_id: 'r', reason: 'its input digest is malformed' };
		return { status: 422, headers: { 'content-type': 'application/json' }, body: JSON.stringify(refusal) };
	}, seen);
	try {
		await assert.rejects(
			new HttpBackend({ url: kairod.url }).run('plan', null, { runId: 'r' }),
			(e) => e instanceof RequestUnverifiableError && e.runId === 'r' && e.reason === 'its input digest is malformed',
		);
		assert.equal(seen.filter((r) => r.method === 'POST').length, 1, 'submitted once, not retried');
	} finally {
		kairod.server.close();
	}
});

// ADR 0103, decision 3: a workflow's drive on kairod makes and reaches its
// calls, waits and children naming the parent run it drives, by its
// generation; so do a wait made by a signal sent ahead of it and a run
// attached under the workflow from outside. A run kairod gave a process to
// drive is not submitted again: no submission names a parent without its
// generation.
describe('kairod parent generations', { skip: !hasGo }, () => {
	// ADR 0103: a run kairod gave a process to drive is driven only as the
	// run of that generation; another run of its id is not driven for it.
	// A drive given with the run (claimWorkflow with its id), or by the
	// drives' loop (a tick, without one).
	for (const by of ['run', 'tick'] as const) {
		test(`a drive given for another run of the id by its ${by} is stopped`, async () => {
			const backend = new HttpBackend({ url, worker: sock, concurrency: 8 });
			const claim = backend.claimWorkflow.bind(backend);
			backend.claimWorkflow = async (...args) => {
				const c = await claim(...args);
				if (c && (by === 'run') === (args[1] !== undefined)) c.run = { ...c.run, generation: 'an-earlier-run' };
				return c;
			};
			let went = 0;
			const id = `ts-stale-${by}`;
			const k = new Kairo({ backend, mode: 'suspend', wake: async () => {} });
			try {
				k.workflow(id, async (ctx) => {
					await ctx.waitFor('go');
					return ++went;
				});
				await k.start();
				if (by === 'run') await assert.rejects(k.run(id, null, { id }), StaleRunError);
				else {
					await assert.rejects(k.run(id, null, { id }), Suspended);
					await assert.rejects(k.signal(id, 'go', null), StaleRunError);
				}
				assert.equal(went, 0, 'driven for another run of its id');
			} finally {
				await k.close();
			}
		});
	}

	test('the runs made under a workflow name its run by its generation', async () => {
		const seen: { method: string; path: string; body: unknown }[] = [];
		const proxy = await serveHTTP(async (req) => {
			const res = await fetch(url + req.path, {
				method: req.method,
				headers: req.body.length ? { 'content-type': 'application/json' } : undefined,
				body: req.body.length ? new Uint8Array(req.body) : undefined,
			});
			const headers: Record<string, string> = {};
			const retry = res.headers.get('retry-after');
			if (retry !== null) headers['retry-after'] = retry;
			return { status: res.status, headers, body: Buffer.from(await res.arrayBuffer()) };
		}, seen);
		const id = 'ts-parent-gen';
		const sub = 'ts-parent-gen-sub';
		let acting = false;
		let release!: () => void;
		const gate = new Promise<void>((r) => (release = r));
		const k = new Kairo({ backend: new HttpBackend({ url: proxy.url, worker: sock, concurrency: 8 }) });
		try {
			k.defineAction('ts-parent-gen-act', {
				effect: 'unprotected',
				handler: async (x: string) => {
					acting = true;
					await gate;
					return `did ${x}`;
				},
			});
			k.workflow('ts-parent-gen-child', async () => 'child');
			k.workflow('ts-parent-gen-sub', async () => 'sub');
			k.workflow('ts-parent-gen', async (ctx) => {
				const did = await ctx.call<string>('ts-parent-gen-act', 'x');
				const child = await ctx.workflow<string>('ts-parent-gen-child', null);
				return `${did} ${child} ${await ctx.waitFor<string>('go')}`;
			});
			await k.start();
			const out = k.run('ts-parent-gen', null, { id });
			await waitUntil(() => acting);
			// While its call runs: a signal ahead of its wait, and a run
			// attached under it from outside.
			await k.signal(id, 'go', 'early');
			assert.equal(await k.run('ts-parent-gen-sub', null, { id: sub, parent: id }), 'sub');
			release();
			assert.equal(await out, 'did x child early');
			const wf = (await (await fetch(`${url}/v1/runs/${id}`)).json()) as { generation?: string };
			assert.ok(wf.generation, 'the workflow has a generation');
			const submits = seen.filter((r) => r.method === 'POST' && r.path === '/v1/runs').map((r) => r.body as Record<string, unknown>);
			for (const b of submits)
				if (b.parent !== undefined) assert.ok(b.parent_gen, `submitted naming a parent without its generation: ${JSON.stringify(b)}`);
			const made = {
				call: submits.filter((b) => b.plan === 'kairo.call/ts-parent-gen-act'),
				wait: submits.filter((b) => b.plan === 'kairo.wait/go' && !b.initial_signal),
				'signal ahead': submits.filter((b) => b.plan === 'kairo.wait/go' && b.initial_signal),
				child: submits.filter((b) => b.drive && (b.input as { workflow?: string }).workflow === 'ts-parent-gen-child'),
				attached: submits.filter((b) => b.drive && b.run_id === sub),
			};
			for (const [what, bodies] of Object.entries(made)) {
				assert.ok(bodies.length > 0, `no ${what} submitted`);
				for (const b of bodies)
					assert.deepEqual([b.parent, b.parent_gen], [id, wf.generation], `${what} submitted as ${JSON.stringify(b)}`);
			}
		} finally {
			release();
			await k.close();
			proxy.server.close();
		}
	});
});

/**
 * A proxy to kairod that gives back what kairod answered, through rewrite
 * (its JSON, the request's method and path): what it returns is answered
 * instead, undefined keeps kairod's. Its URL.
 */
async function rewriting(rewrite: (method: string, path: string, json: any) => any): Promise<{ url: string; server: Server }> {
	return serveHTTP(async (req) => {
		const res = await fetch(url + req.path, {
			method: req.method,
			headers: req.body.length ? { 'content-type': 'application/json' } : undefined,
			body: req.body.length ? new Uint8Array(req.body) : undefined,
		});
		let body = Buffer.from(await res.arrayBuffer());
		try {
			const out = rewrite(req.method, req.path, JSON.parse(body.toString()));
			if (out !== undefined) body = Buffer.from(JSON.stringify(out));
		} catch {}
		return { status: res.status, headers: { 'content-type': res.headers.get('content-type') ?? 'application/json' }, body };
	}, []);
}

// ADR 0103, decision 2: on kairod, run returns the result of the run kairod
// made or checked its request with, not another's. Another run of the id
// read where the result is read (one made once that run finished and its id
// was free again; here, an answer naming another generation) is the
// result lost: ResultLostError. Neither is a later run driven for it.
describe('kairod results of the run checked', { skip: !hasGo }, () => {
	for (const [where, at] of [
		['answered', (m: string, p: string) => m === 'POST' && p === '/v1/runs'],
		['read for its drive', (m: string, p: string) => m === 'GET' && /\/v1\/runs\/[^/?]+\?input=true$/.test(p)],
	] as const) {
		test(`another run of the id ${where} is the result lost`, async () => {
			const id = `ts-gen-${where.replaceAll(' ', '-')}`;
			let armed = false;
			const proxy = await rewriting((m, p, j) => (armed && at(m, p) && j?.generation ? ((armed = false), { ...j, generation: 'another-run' }) : undefined));
			const k = new Kairo({ backend: new HttpBackend({ url: proxy.url, worker: sock, concurrency: 8 }), mode: 'suspend', wake: async () => {} });
			try {
				k.workflow(id, async (_ctx, x: string) => x);
				await k.start();
				assert.equal(await k.run(id, 'first', { id }), 'first');
				armed = true;
				await assert.rejects(k.run(id, 'first', { id }), (e) => e instanceof ResultLostError && e.lost === 'workflow' && e.runId === id);
				assert.equal(armed, false, 'not read');
			} finally {
				await k.close();
				proxy.server.close();
			}
		});
	}

	// submit, which gives no result, is refused so too: in suspend mode,
	// what its drive comes to is not thrown.
	test('another run of the id answered to submit is the result lost', async () => {
		const id = 'ts-gen-submitted';
		let armed = false;
		const proxy = await rewriting((m, p, j) => (armed && m === 'POST' && p === '/v1/runs' && j?.generation ? ((armed = false), { ...j, generation: 'another-run' }) : undefined));
		const k = new Kairo({ backend: new HttpBackend({ url: proxy.url, worker: sock, concurrency: 8 }), mode: 'suspend', wake: async () => {} });
		try {
			k.workflow(id, async (_ctx, x: string) => x);
			await k.start();
			assert.equal(await k.run(id, 'first', { id }), 'first');
			armed = true;
			await assert.rejects(k.submit(id, 'first', { id }), (e) => e instanceof ResultLostError && e.lost === 'workflow' && e.runId === id);
		} finally {
			await k.close();
			proxy.server.close();
		}
	});

	test('a later run of the id given to drive is not driven for it', async () => {
		const id = 'ts-gen-claimed';
		// Once the drive of the run checked claims it, kairod gives another run
		// of the id, and says it is the run of the id now.
		let armed = false;
		let later = false;
		const proxy = await rewriting((m, p, j) => {
			if (armed && m === 'POST' && p === '/v1/workflow-drives/claim' && j?.claim?.run?.run_id === id) {
				[armed, later] = [false, true];
				return { ...j, claim: { ...j.claim, run: { ...j.claim.run, generation: 'a-later-run' } } };
			}
			if (later && m === 'GET' && p.startsWith(`/v1/runs/${id}`) && j?.run_id === id) return { ...j, generation: 'a-later-run' };
			return undefined;
		});
		const went: string[] = [];
		let drivenAgain!: () => void;
		const again = new Promise<string>((r) => (drivenAgain = () => r('driven for another run of its id')));
		const k = new Kairo({ backend: new HttpBackend({ url: proxy.url, worker: sock, concurrency: 8 }), mode: 'suspend', wake: async () => {} });
		try {
			k.workflow(id, async (ctx, x: string) => {
				if (went.push(x) > 1) drivenAgain();
				return `${x} ${await ctx.waitFor<string>('go')}`;
			});
			await k.start();
			await assert.rejects(k.run(id, 'first', { id }), Suspended);
			armed = true;
			const outcome = await Promise.race([k.run(id, 'first', { id }).then((v) => `returned ${v}`, (e: unknown) => e), again]);
			assert.ok(outcome instanceof ResultLostError && outcome.lost === 'workflow' && outcome.runId === id, `${outcome}`);
			assert.equal(later, true, 'not claimed');
			assert.deepEqual(went, ['first'], 'driven for another run of its id');
		} finally {
			later = false;
			await k.close();
			proxy.server.close();
		}
	});

	test("another run of a child workflow's id is the child's result lost", async () => {
		const id = 'ts-gen-child';
		let armed = false;
		const proxy = await rewriting((m, p, j) =>
			armed && m === 'POST' && p === '/v1/runs' && typeof j?.run_id === 'string' && j.run_id.startsWith(`${id}/`) && j.generation
				? ((armed = false), { ...j, generation: 'another-run' })
				: undefined,
		);
		const lost: unknown[] = [];
		const ran: string[] = [];
		const k = new Kairo({ backend: new HttpBackend({ url: proxy.url, worker: sock, concurrency: 8 }), mode: 'suspend', wake: async () => {} });
		try {
			k.workflow(`${id}-echo`, async (_ctx, x: string) => (ran.push(x), x));
			k.workflow(id, async (ctx) => {
				armed = true;
				try {
					return await ctx.workflow<string>(`${id}-echo`, 'first');
				} catch (e) {
					lost.push(e);
					throw e;
				}
			});
			await k.start();
			await assert.rejects(k.run(id, null, { id }));
			assert.deepEqual(ran, [], 'driven for another run of its id');
			assert.equal(lost.length, 1);
			const e = lost[0];
			assert.ok(e instanceof ResultLostError && e.lost === 'call' && e.workflowId === id && e.runId.startsWith(`${id}/`), `the child gave ${e}`);
		} finally {
			await k.close();
			proxy.server.close();
		}
	});

	for (const mode of ['suspend', 'wait'] as const) {
		test(`another run of a call's id is the call's result lost (${mode})`, async () => {
			const id = `ts-gen-call-${mode}`;
			let armed = false;
			const proxy = await rewriting((m, p, j) =>
				armed && m === 'GET' && p.startsWith(`/v1/runs/${encodeURIComponent(id)}%2F`) && /\/(quiescent|wait)\?/.test(p) && j?.generation
					? ((armed = false), { ...j, generation: 'another-run' })
					: undefined,
			);
			const lost: unknown[] = [];
			const saw: string[] = [];
			const k = new Kairo({
				backend: new HttpBackend({ url: proxy.url, worker: sock, concurrency: 8 }),
				...(mode === 'suspend' ? { mode, wake: async () => {} } : {}),
			});
			try {
				k.defineAction(`${id}-act`, { effect: 'unprotected', handler: async (x: string) => `did ${x}` });
				k.workflow(id, async (ctx) => {
					armed = true;
					try {
						saw.push(await ctx.call<string>(`${id}-act`, 'x'));
					} catch (e) {
						lost.push(e);
						throw e;
					}
					return saw[0];
				});
				await k.start();
				await assert.rejects(k.run(id, null, { id }));
				assert.deepEqual(saw, [], 'went on with another run\'s result');
				assert.equal(lost.length, 1);
				const e = lost[0];
				assert.ok(e instanceof ResultLostError && e.lost === 'call' && e.workflowId === id && e.runId.startsWith(`${id}/`), `the call gave ${e}`);
			} finally {
				await k.close();
				proxy.server.close();
			}
		});
	}
});

describe('kairod suspend', { skip: !hasGo }, () => {
	test('waits for quiescence and resumes from tick', async () => {
		const wakes: number[] = [];
		let calls = 0;
		const k = new Kairo({
			backend: new HttpBackend({ url, worker: sock, concurrency: 8, leaseMs: 1000 }),
			mode: 'suspend',
			wake: async (at) => {
				wakes.push(at);
			},
		});
		k.defineAction('ts-suspend-upper', {
			effect: 'unprotected',
			handler: async (value: string) => {
				await new Promise((r) => setTimeout(r, 40));
				calls++;
				return value.toUpperCase();
			},
		});
		k.workflow('ts-suspend-job', async (ctx, value: string) => {
			const out = await ctx.call<string, string>('ts-suspend-upper', value);
			// kairod has no injectable clock: the timer is long enough that the
			// early-tick checks below come before it is due on a loaded machine (issue #89).
			await ctx.sleep(1500);
			return out;
		});
		await k.start();
		const began = performance.now();
		await assert.rejects(k.run('ts-suspend-job', 'hi', { id: 'ts-kairod-suspend' }), Suspended);
		assert.ok(performance.now() - began >= 35, 'returned before the in-flight action settled');
		assert.equal(calls, 1);
		assert.ok(wakes.at(-1)! > Date.now());
		assert.equal(await k.tick(), wakes.at(-1));
		await new Promise((r) => setTimeout(r, Math.max(0, wakes.at(-1)! - Date.now()) + 40));
		for (let i = 0; i < 50; i++) {
			await k.tick();
			try {
				assert.equal(await k.result('ts-kairod-suspend'), 'HI');
				break;
			} catch (e) {
				if (!(e instanceof Suspended) || i === 49) throw e;
				await new Promise((r) => setTimeout(r, 10));
			}
		}
		assert.equal(calls, 1);
		await k.close();
	});
});

// One database file for the suite: a new backend on it is a new process.
const db = join(dir, 'embedded.db');
suite('embedded (SQLite)', async () => EmbeddedBackend.open({ store: new SQLiteStore(db), wasm }));

// PostgreSQL, when given: KAIRO_SDK_PG_DSN, and KAIRO_SDK_PG_MODULE, a
// directory where node-postgres ("pg") is installed (the SDK does not
// depend on it).
const dsn = process.env.KAIRO_SDK_PG_DSN;
const pgDir = process.env.KAIRO_SDK_PG_MODULE;
if (dsn && pgDir) {
	const pg = createRequire(join(pgDir, 'x.js'))('pg');
	const pool = new pg.Pool({ connectionString: dsn, max: 16 });
	const prefix = `kt${process.pid}_`;
	after(async () => {
		for (const t of ['run', 'event', 'timer']) await pool.query(`DROP TABLE IF EXISTS ${prefix}${t}`);
		await pool.end();
	});
	suite('embedded (PostgreSQL)', async () => EmbeddedBackend.open({ store: new PostgresStore(pool, { prefix }), wasm }));
}

// Serverless (suspend mode, ADR 0051): each "invocation" is a new process
// that goes as far as it can and returns. A scheduler's tick and a signal
// drive the workflow on; no call runs twice.
describe('serverless (suspend)', { skip: !hasGo }, () => {
	test('a workflow goes on across invocations', async () => {
		const path = join(dir, 'serverless.db');
		const runs = { llm: 0, write: 0 };
		async function invocation(): Promise<Kairo> {
			const k = new Kairo({ backend: await EmbeddedBackend.open({ store: new SQLiteStore(path), wasm }), mode: 'suspend' });
			k.defineAction('llm', { effect: 'unprotected', handler: async (i: { q: string }) => (runs.llm++, i.q.toUpperCase()) });
			k.defineAction('write', { effect: 'real', handler: async (i: { v: string }) => (runs.write++, `wrote ${i.v}`) });
			k.workflow('job', async (ctx, input: { q: string }) => {
				const a = await ctx.call('llm', { q: input.q });
				await ctx.sleep(300);
				const w = await ctx.call('write', { v: a });
				const ok = await ctx.waitFor<{ by: string }>('approve');
				return { a, w, by: ok.by };
			});
			await k.start();
			return k;
		}

		// 1: starts, runs llm, and suspends at the sleep.
		let k = await invocation();
		await assert.rejects(k.run('job', { q: 'hi' }, { id: 'sl-1' }), Suspended);
		assert.deepEqual(runs, { llm: 1, write: 0 });
		await k.close();

		// 2: the scheduler's tick after the sleep: write runs, then it waits for the signal.
		await new Promise((r) => setTimeout(r, 350));
		k = await invocation();
		await k.tick();
		assert.deepEqual(runs, { llm: 1, write: 1 });
		await k.close();

		// 3: the signal: the workflow ends.
		k = await invocation();
		await k.signal('sl-1', 'approve', { by: 'alice' });
		assert.deepEqual(await k.run('job', { q: 'hi' }, { id: 'sl-1' }), { a: 'HI', w: 'wrote HI', by: 'alice' });
		assert.deepEqual(runs, { llm: 1, write: 1 }, 'no call ran twice');
		await k.close();
	});
});

// kairod restarts while a workflow waits (ADR 0050): its finished calls
// were submitted with keep_output, so resuming it after the restart finds
// their results, and the real call does not run again.
describe('kairod restarts', { skip: !hasGo }, () => {
	test('a workflow resumes after kairod restarts, its real call run once', { timeout: 60_000 }, async () => {
		const t0 = Date.now();
		const mark = (what: string) => console.log(`restart test: ${what} at ${Date.now() - t0}ms`);
		const data = join(dir, 'restart-data');
		const port2 = port + 1;
		const url2 = `http://127.0.0.1:${port2}`;
		const sock2 = join(dir, 'restart.sock');
		async function startKairod(): Promise<ChildProcess> {
			const p = spawn(join(dir, 'kairod'), ['-data', data, '-http', `127.0.0.1:${port2}`, '-socket', sock2, '-nosync'], { stdio: 'ignore' });
			for (let i = 0; i < 200; i++) {
				try {
					if ((await fetch(url2 + '/v1/stats')).ok) return p;
				} catch {}
				await new Promise((r) => setTimeout(r, 50));
			}
			throw new Error('kairod did not start');
		}
		async function stop(p: ChildProcess): Promise<void> {
			const exited = new Promise((r) => p.once('exit', r));
			p.kill('SIGTERM');
			await exited;
		}
		let writes = 0;
		async function kairo(): Promise<Kairo> {
			const k = new Kairo({ backend: new HttpBackend({ url: url2, worker: sock2, concurrency: 4 }) });
			k.defineAction('write', { effect: 'real', handler: async (v: string) => (writes++, `wrote ${v}`) });
			k.workflow('approve-then', async (ctx) => {
				const w = await ctx.call<string>('write', 'x');
				const ok = await ctx.waitFor<{ by: string }>('approve');
				return `${w} for ${ok.by}`;
			});
			await k.start();
			return k;
		}

		// Whatever happens, what this test started stops with it (a kairod
		// or a worker left running would keep the test process alive).
		const kairods: ChildProcess[] = [];
		const clients: Kairo[] = [];
		try {
			kairods.push(await startKairod());
			let k = await kairo();
			clients.push(k);
			mark('started');
			const first = k.run('approve-then', null, { id: 'restart-1' }).catch(() => {});
			await waitUntil(() => writes === 1);
			mark('wrote');
			await k.close();
			await first;
			mark('closed');
			await stop(kairods[0]!);
			mark('kairod stopped');

			kairods.push(await startKairod());
			k = await kairo();
			clients.push(k);
			mark('restarted');
			// Resumed: the finished call returns its kept result, then it waits.
			const resumed = k.run('approve-then', null, { id: 'restart-1' });
			for (let i = 0; ; i++) {
				try {
					await k.signal('restart-1', 'approve', { by: 'alice' });
					break;
				} catch (e) {
					if (i > 200) throw e;
					await new Promise((r) => setTimeout(r, 25));
				}
			}
			mark('signalled');
			assert.equal(await resumed, 'wrote x for alice');
			assert.equal(writes, 1, 'the real call did not run again');
		} finally {
			for (const c of clients) await c.close().catch(() => {});
			for (const p of kairods) if (p.exitCode === null && p.signalCode === null) await stop(p);
		}
	});
});
