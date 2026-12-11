// kairo.wasm runs on the SDK's own few WASI functions, not node:wasi, which
// Node.js marks experimental and warns of (issue #108). Needs go (to build
// kairo.wasm from this repository).

import assert from 'node:assert/strict';
import { spawnSync } from 'node:child_process';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import { pathToFileURL } from 'node:url';
import { after, before, test } from 'node:test';

const repo = resolve(import.meta.dirname, '../../..');
const dir = mkdtempSync(join(tmpdir(), 'kairo-wasi-'));
const wasm = process.env.KAIRO_WASM || join(dir, 'kairo.wasm');
const hasGo = spawnSync('go', ['version']).status === 0;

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

test('loading the core warns of nothing', { skip: !hasGo }, () => {
	// A process of its own, with warnings on: one that loaded node:wasi
	// would print an ExperimentalWarning to stderr.
	const core = pathToFileURL(join(import.meta.dirname, 'core.ts')).href;
	const script = `const { Core } = await import(${JSON.stringify(core)});
const c = await Core.load(${JSON.stringify(wasm)});
const p = c.compile({ name: 'p', root: { kind: 'step', id: 's', action: 'a' } });
process.stdout.write(typeof p);`;
	const r = spawnSync(process.execPath, ['--input-type=module', '-e', script], { encoding: 'utf8' });
	assert.equal(r.status, 0, r.stderr);
	assert.equal(r.stderr, '');
	assert.equal(r.stdout, 'object');
});

// A kairo.wasm of ABI 1 from before an export this SDK calls (kairo_inspect_run,
// 0.6.1) is refused when it is loaded, with the reason, not when a recovery
// first calls it (issue #192 review). The module here exports only
// _initialize and kairo_abi_version (1).
test('a kairo.wasm without an export this SDK calls is refused at load', async () => {
	const { Core, CoreError } = await import('./core.ts');
	const name = (s: string) => [s.length, ...new TextEncoder().encode(s)];
	const section = (id: number, payload: number[]) => [id, payload.length, ...payload];
	const old = new Uint8Array([
		0x00, 0x61, 0x73, 0x6d, 0x01, 0x00, 0x00, 0x00,
		...section(1, [2, 0x60, 0, 1, 0x7f, 0x60, 0, 0]), // () -> i32, () -> ()
		...section(3, [2, 0, 1]),
		...section(7, [2, ...name('kairo_abi_version'), 0, 0, ...name('_initialize'), 0, 1]),
		...section(10, [2, 4, 0, 0x41, 1, 0x0b, 2, 0, 0x0b]), // i32.const 1; nothing
	]);
	await assert.rejects(Core.load(old), (e: Error) => e instanceof CoreError && /no kairo_inspect_run: it predates 0\.6\.1/.test(e.message));
});
