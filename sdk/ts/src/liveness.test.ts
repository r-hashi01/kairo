import assert from 'node:assert/strict';
import { test } from 'node:test';

import { PgLiveness } from './liveness.ts';
import type { PgPool } from './store.ts';

test('PgLiveness destroys a connection whose owner lock acquisition failed', async () => {
	const failure = new Error('owner lock acquisition failed');
	const releases: unknown[] = [];
	const live = new PgLiveness({
		connect: async () => ({
			query: async () => { throw failure; },
			release: (destroy?: boolean) => { releases.push(destroy); },
		}),
	} as unknown as PgPool);

	await assert.rejects(live.hold('owner'), (err) => err === failure);
	await live.close();
	assert.deepEqual(releases, [true]);
});

test('PgLiveness returns a successfully held connection once on close', async () => {
	const releases: unknown[] = [];
	const queries: string[] = [];
	const live = new PgLiveness({
		connect: async () => ({
			query: async (sql: string) => { queries.push(sql); return { rows: [] }; },
			release: (destroy?: boolean) => { releases.push(destroy); },
		}),
	} as unknown as PgPool);

	await live.hold('owner');
	assert.deepEqual(releases, []);
	await live.close();
	await live.close();
	assert.equal(queries.length, 2);
	assert.match(queries[1], /pg_advisory_unlock/);
	assert.deepEqual(releases, [undefined]);
});

test('PgLiveness propagates a pool acquisition failure', async () => {
	const failure = new Error('pool acquisition failed');
	const live = new PgLiveness({
		connect: async () => { throw failure; },
	} as unknown as PgPool);

	await assert.rejects(live.hold('owner'), (err) => err === failure);
	await live.close();
});
