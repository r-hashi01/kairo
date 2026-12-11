// The unreached-child contract of ADR 0062 (wait mode, issue #193), on the
// operations of scripts/qualification/tla/UnreachedChild.tla, as
// sdk/go/recovery_unreached_test.go applies them (see there for each
// operation). Not part of the SDK's tests: run by
// scripts/qualification/compare-sdk-recovery.sh (KAIRO_RECOVERY_SDKS=ts),
// or `node --test qualification/*.test.ts` in sdk/ts. Needs go.

import assert from 'node:assert/strict';
import { spawnSync } from 'node:child_process';
import { mkdtempSync, readdirSync, readFileSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import { after, before, test } from 'node:test';

import { EmbeddedBackend } from '../src/backend.ts';
import { finished } from '../src/client.ts';
import { SQLiteStore } from '../src/store.ts';
import { Kairo, WorkflowError } from '../src/workflow.ts';

const repo = resolve(import.meta.dirname, '../../..');
const dir = mkdtempSync(join(tmpdir(), 'kairo-unreached-'));
const wasm = process.env.KAIRO_WASM || join(dir, 'kairo.wasm');
const traces = join(repo, 'scripts/qualification/traces');

before(() => {
	if (process.env.KAIRO_WASM) return;
	const r = spawnSync('go', ['build', '-buildmode=c-shared', '-o', wasm, './cmd/kairo-wasm'], {
		cwd: repo,
		stdio: 'inherit',
		env: { ...process.env, GOOS: 'wasip1', GOARCH: 'wasm' },
	});
	assert.equal(r.status, 0, 'building kairo.wasm');
});

after(() => rmSync(dir, { recursive: true, force: true }));

/** How long elapse waits for held to be called (its backoff is a millisecond). */
const WINDOW = 300;
const GUARDS = ['root', 'parent'] as const;
type Guard = (typeof GUARDS)[number];
type Op = [string, ...unknown[]];

const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));

/** A deferred: settle once, read whether it has. */
function latch() {
	let open!: () => void;
	let done = false;
	const p = new Promise<void>((r) => (open = () => ((done = true), r())));
	return { p, open, get done() { return done; } };
}

class World {
	k?: Kairo;
	backend?: EmbeddedBackend;
	answer: Record<Guard, boolean> = { root: false, parent: false };
	answered: Record<Guard, boolean> = { root: false, parent: false };
	held = 0; // held's calls in the second process
	entered = { root: latch(), parent: latch() };
	gates = { root: latch(), parent: latch() };
	readonly path: string;
	constructor(path: string) {
		this.path = path;
	}

	async open(proc: number, heldRuns?: () => void): Promise<[Kairo, EmbeddedBackend]> {
		const backend = await EmbeddedBackend.open({ store: new SQLiteStore(this.path), wasm, owner: 'unreached-child' });
		const k = new Kairo({ backend });
		k.defineAction('held', { effect: 'unprotected', maxAttempts: 5, backoff: '1ms', handler: async (_: string, ctx) => {
			if (proc === 1) {
				heldRuns!();
				// Runs until the process closes.
				await new Promise((r) => ctx.signal.addEventListener('abort', r, { once: true }));
				throw new Error('closed');
			}
			this.held++;
			return 'ok';
		} });
		k.defineAction('guard', { effect: 'unprotected', handler: async (input: string, ctx) => {
			const who = input.split('/')[0] as Guard;
			if (proc === 1) return true;
			this.entered[who].open();
			await Promise.race([this.gates[who].p, new Promise((r) => ctx.signal.addEventListener('abort', r, { once: true }))]);
			return this.answer[who];
		} });
		const step = (who: Guard, next: string) => async (ctx: any, input: string) => {
			if (!(await ctx.call<boolean>('guard', `${who}/${proc}`))) throw new Error(`${who} went another way`); // never reaches next
			return ctx.workflow<string>(next, input);
		};
		k.workflow('root', step('root', 'parent'));
		k.workflow('parent', step('parent', 'child'));
		k.workflow('child', async (ctx: any, input: string) => ctx.call<string>('held', input));
		return [k, backend];
	}

	/** The first process: root -> parent -> child -> held, stopped while held runs. */
	async begin(): Promise<void> {
		const running = latch();
		const [k1] = await this.open(1, running.open);
		await k1.start();
		await k1.submit('root', 'x', { id: 'unreached' });
		await Promise.race([running.p, sleep(10_000).then(() => { throw new Error('held never started in the first process'); })]);
		await k1.close();
	}

	async end(): Promise<void> {
		for (const g of GUARDS) this.gates[g].open();
		await this.k?.close();
	}

	async wait(what: string, cond: () => boolean | Promise<boolean>): Promise<void> {
		const deadline = Date.now() + 10_000;
		while (!(await cond())) {
			if (Date.now() > deadline) throw new Error(`${what} never happened`);
			await sleep(2);
		}
	}

	rootDone = async () => finished(await this.backend!.get('unreached'));

	waiting(): Guard | undefined {
		return GUARDS.find((g) => this.entered[g].done && !this.answered[g]);
	}

	allowed(): boolean {
		return this.answered.root && this.answer.root && this.answered.parent && this.answer.parent;
	}

	guards(): string {
		return GUARDS.map((g) => `${g}'s guard says ${this.answer[g]}, ${this.answered[g] ? 'answered' : 'not answered'}`).join('; ');
	}

	async apply(op: Op): Promise<void> {
		switch (op[0]) {
			case 'init':
				[this.answer.root, this.answer.parent] = [op[1] as boolean, op[2] as boolean];
				return;
			case 'sweep':
				[this.k, this.backend] = await this.open(2);
				await this.k.start();
				return this.wait("root's guard asked", () => this.entered.root.done);
			case 'elapse': {
				const before = this.held;
				const deadline = Date.now() + WINDOW;
				while (this.held === before && Date.now() < deadline) await sleep(2);
				return;
			}
			case 'answer': {
				const g = op[1] as Guard;
				if (g !== this.waiting()) throw new Error(`${g}'s guard is not waiting`);
				this.answered[g] = true;
				this.gates[g].open();
				if (!this.answer[g]) return this.wait(`${g}'s end ending root`, this.rootDone);
				if (g === 'root') return this.wait("parent's guard asked", () => this.entered.parent.done);
				return;
			}
			case 'drive':
			case 'call':
				return; // the runtime's own: what the model says the implementation does
			default:
				throw new Error(`unknown operation ${JSON.stringify(op)}`);
		}
	}

	contract(): void {
		if (this.held > 0 && !this.allowed())
			throw new Error(`held was called ${this.held} times before a replay from the root reached child (${this.guards()})`);
		if (this.held > 1) throw new Error(`held was called ${this.held} times`);
	}

	async finish(): Promise<void> {
		while (!(await this.rootDone())) {
			const g = this.waiting();
			if (g) {
				await this.apply(['answer', g]);
				try {
					this.contract();
				} catch (e) {
					throw new Error(`answer ${g} (to end): ${(e as Error).message}`);
				}
				continue;
			}
			await this.wait("root's end", this.rootDone);
		}
		this.contract();
		// The workflow's outcome is its result (its run ends either way).
		const outcome = await this.k!.result('unreached', { signal: AbortSignal.timeout(10_000) }).then(
			(out) => ({ out, err: undefined as unknown }),
			(err) => ({ out: undefined, err }),
		);
		if (this.allowed()) {
			if (this.held !== 1 || outcome.err || outcome.out !== 'ok')
				throw new Error(`a replay from the root reached child: held ran ${this.held} times, root gave ${JSON.stringify(outcome.out)}, ${outcome.err}; want once, "ok"`);
			return;
		}
		if (!(outcome.err instanceof WorkflowError))
			throw new Error(`root gave ${JSON.stringify(outcome.out)}, ${outcome.err}, though its replay did not reach child; want its failure`);
		const walk = async (id: string): Promise<void> => {
			for (const c of await this.k!.children(id)) {
				if (!finished(c)) throw new Error(`${c.run_id} is ${c.status} after root ended`);
				await walk(c.run_id);
			}
		};
		await walk('unreached');
	}

	async step(ops: Op[], op: Op): Promise<void> {
		ops.push(op);
		try {
			await this.apply(op);
			this.contract();
		} catch (e) {
			throw new Error(`step ${ops.length} ${JSON.stringify(op)} first broke the contract: ${(e as Error).message}`);
		}
	}
}

async function world(name: string): Promise<World> {
	const w = new World(join(dir, `${name}.db`));
	await w.begin();
	return w;
}

/** A small PCG-like generator, fixed by seed (the same sequences each run). */
function rng(seed: number) {
	let s = BigInt(seed) * 6364136223846793005n + 1442695040888963407n;
	return (n: number) => {
		s = (s * 6364136223846793005n + 1442695040888963407n) & 0xffffffffffffffffn;
		return Number((s >> 33n) % BigInt(n));
	};
}

for (const file of readdirSync(traces).filter((f) => f.endsWith('-child-tlc.json')).sort()) {
	test(`trace ${file}`, async () => {
		const trace = JSON.parse(readFileSync(join(traces, file), 'utf8')) as Op[];
		const w = await world(file);
		const ops: Op[] = [];
		try {
			for (const op of trace) await w.step(ops, op);
			await w.finish();
		} catch (e) {
			throw new Error(`SDK ts, trace ${file} ${JSON.stringify(trace)}: ${(e as Error).message}`);
		} finally {
			await w.end();
		}
	});
}

test('seeds', async () => {
	const n = Number(process.env.KAIRO_UNREACHED_SEEDS ?? 8);
	for (let seed = 0; seed < n; seed++) {
		const pick = rng(seed);
		const w = await world(`seed-${seed}`);
		const ops: Op[] = [];
		try {
			await w.step(ops, ['init', pick(2) === 0, pick(2) === 0]);
			await w.step(ops, ['sweep']);
			// Then, until root ends: the backoff passes, or the guard waiting answers.
			while (ops.length < 8 && !(await w.rootDone())) {
				const g = w.waiting();
				await w.step(ops, g && pick(2) === 0 ? ['answer', g] : ['elapse']);
			}
			await w.finish();
		} catch (e) {
			throw new Error(`SDK ts, seed ${seed}, operations ${JSON.stringify(ops)}: ${(e as Error).message}`);
		} finally {
			await w.end();
		}
	}
});
