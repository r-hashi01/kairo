// Starts workflow runs with the TypeScript SDK of one released version
// (ADR 0100, decision 5): the SDK checked out at that tag, its embedded
// runtime on SQLite, its kairo.wasm built from the same tag. What the SDK
// wrote is read back from the database by start-records.sh, not here.
//
//   node driver.ts <sdk/ts/src of the tag> <kairo.wasm> <directory> <features>
//
// features: a comma-separated list of what the version has (version,
// parent), read from its source by start-records.sh. Each variant gets a
// database of its own; one line per variant goes to stdout:
// {"variant", "db", "id"}, id being the run whose start record is wanted.
//
// Only API every version from v0.1.0 has is used, and the rest only when
// features says the version has it: an option an older version does not
// know would be ignored, and the record would not be the variant's.

import { join } from 'node:path';
import { pathToFileURL } from 'node:url';

const [src, wasm, dir, features = ''] = process.argv.slice(2);
if (!src || !wasm || !dir) throw new Error('usage: driver.ts <sdk/ts/src> <kairo.wasm> <directory> <features>');
const has = new Set(features.split(',').filter((f) => f));
const sdk = await import(pathToFileURL(join(src, 'index.ts')).href);

const VERSION = '2026-01';

// Inputs: each SDK's JSON encoding writes them as it does any value.
const object = { b: 1, a: 'x', nested: { z: [1, 2.5, null, true], y: 'é' } };
const inputs: Record<string, () => unknown> = {
	object: () => object,
	null: () => null,
	empty: () => ({}),
	string: () => '1970-01-01T00:00:00.000Z',
	number: () => 42,
	array: () => [1, 'two', { three: 3 }],
	escape: () => ({ s: '<&>"\\   日本語 \u{1F600}' }),
	// What JSON.stringify changes: toJSON (a Date), NaN, a function, undefined.
	date: () => new Date(0),
	special: () => ({ d: new Date(0), n: NaN, f: () => 1, u: undefined, j: { toJSON: () => 'mine' } }),
};

type Variant = { name: string; needs?: string[]; run: (k: any, input: unknown) => Promise<string> };

async function settle(p: Promise<unknown>): Promise<void> {
	try {
		await p;
	} catch (e) {
		if (!(e instanceof sdk.Suspended)) throw e;
	}
}

const variants: Variant[] = [];
for (const input of Object.keys(inputs)) {
	variants.push({ name: `top/${input}`, run: async (k, v) => (await k.run('w', v, { id: 'top' }), 'top') });
}
variants.push(
	{ name: 'top/unicode-name', run: async (k, v) => (await k.run('注文.処理', v, { id: 'top' }), 'top') },
	{ name: 'versioned/object', needs: ['version'], run: async (k, v) => (await k.run('wv', v, { id: 'top' }), 'top') },
	{ name: 'child/object', run: async (k, v) => (await k.run('parent', v, { id: 'parent' }), '') },
	{ name: 'child/date', run: async (k) => (await k.run('parent', 'date', { id: 'parent' }), '') },
	{ name: 'child-versioned/object', needs: ['version'], run: async (k, v) => (await k.run('parent-v', v, { id: 'parent' }), '') },
	{ name: 'external_parent/object', needs: ['parent'], run: (k, v) => external(k, 'w', v) },
	{ name: 'external_parent-versioned/object', needs: ['parent', 'version'], run: (k, v) => external(k, 'wv', v) },
	{ name: 'external_parent/null', needs: ['parent'], run: (k) => external(k, 'w', null) },
);

// A run started from outside under a workflow that has not finished.
async function external(k: any, name: string, v: unknown): Promise<string> {
	await settle(k.run('holder', null, { id: 'holder' }));
	await k.run(name, v, { id: 'external', parent: 'holder' });
	return 'external';
}

for (const variant of variants) {
	if (variant.needs?.some((f) => !has.has(f))) continue;
	const db = join(dir, `ts-${variant.name.replaceAll('/', '_')}.db`);
	const k = new sdk.Kairo({ backend: await sdk.EmbeddedBackend.open({ store: new sdk.SQLiteStore(db), wasm }), mode: 'suspend' });
	const echo = async (_ctx: unknown, input: unknown) => input;
	for (const name of ['w', '注文.処理', 'child']) k.workflow(name, echo);
	k.workflow('parent', async (ctx: any, input: unknown) => ctx.workflow('child', input === 'date' ? new Date(0) : input));
	k.workflow('holder', async (ctx: any) => ctx.waitFor('go'));
	if (has.has('version')) {
		k.workflow('wv', echo, { version: VERSION });
		k.workflow('child-v', echo, { version: VERSION });
		k.workflow('parent-v', async (ctx: any, input: unknown) => ctx.workflow('child-v', input));
	}
	await k.start();
	const kind = variant.name.split('/')[1];
	const input = kind in inputs ? inputs[kind]() : object;
	const id = await variant.run(k, input);
	await k.close();
	// '' : the child, the one workflow run that is not the parent.
	console.log(JSON.stringify(id ? { variant: variant.name, db, id } : { variant: variant.name, db, child_of: 'parent' }));
}
