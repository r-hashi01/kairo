// A run kairod reports abandoned (ADR 0094) is told apart from a run whose
// result is no longer kept and from an ordinary failure, though kairod
// reports it trimmed and failed too.
import assert from 'node:assert/strict';
import { createServer } from 'node:http';
import type { AddressInfo } from 'node:net';
import { test } from 'node:test';
import { Client } from './client.ts';
import { CallError, CODE_RUN_ABANDONED, callResult, isRunAbandoned, ResultLostError, WorkflowError, workflowResult } from './workflow.ts';

const runs: Record<string, unknown> = {
	abandoned: { run_id: 'abandoned', status: 'failed', trimmed: true, error_code: 'run_abandoned', error: 'its state could not be restored' },
	trimmed: { run_id: 'trimmed', status: 'failed', trimmed: true },
	failed: { run_id: 'failed', status: 'failed', error: 'boom' },
};

test('an abandoned run is told apart from a trimmed or failed one', async () => {
	const srv = createServer((req, res) => {
		const run = runs[(req.url ?? '').replace(/^\/v1\/runs\//, '').split('?')[0]];
		res.writeHead(run ? 200 : 404, { 'Content-Type': 'application/json' });
		res.end(JSON.stringify(run ?? { error: 'engine: unknown run' }));
	});
	await new Promise<void>((resolve) => srv.listen(0, '127.0.0.1', resolve));
	try {
		const c = new Client(`http://127.0.0.1:${(srv.address() as AddressInfo).port}`);
		const abandoned = await c.get('abandoned');
		assert.equal(abandoned.error_code, CODE_RUN_ABANDONED);
		assert.throws(() => callResult('abandoned', 'kairo.call/act', abandoned), (e: unknown) => e instanceof CallError && isRunAbandoned(e) && !(e instanceof ResultLostError));
		assert.throws(() => workflowResult('abandoned', abandoned), (e: unknown) => e instanceof WorkflowError && isRunAbandoned(e));

		const trimmed = await c.get('trimmed');
		assert.throws(() => callResult('trimmed', 'kairo.call/act', trimmed), (e: unknown) => e instanceof ResultLostError && !isRunAbandoned(e));
		const failed = await c.get('failed');
		assert.throws(() => callResult('failed', 'kairo.call/act', failed), (e: unknown) => e instanceof CallError && !isRunAbandoned(e) && e.code === '');
		assert.throws(() => workflowResult('failed', failed), (e: unknown) => e instanceof WorkflowError && !isRunAbandoned(e));
	} finally {
		srv.close();
	}
});
