// The kairo worker protocol (protocol/protocol.go is the reference).
//
// Every message is a 4-byte big-endian length, a 1-byte type and a JSON
// body; the length counts the type byte and the body.
//
//   worker  -> runtime  Hello  {"worker": "ts-1", "actions": [...], "credit": 8, "capabilities": ["graceful-drain-v1"], "token": "..."}
//   runtime -> worker   Hello  {"capabilities": ["graceful-drain-v1"]}
//   runtime -> worker   Task   {task}
//   worker  -> runtime  Chunk  {"seq": 17, "data": "<base64>"}
//   worker  -> runtime  Result {"seq": 17, "output": {...}}   (grants 1 credit)
//                              {"seq": 17, "wait": {"until": <ms>, "output": {...}}}   (ADR 0045)
//   worker  -> runtime  Credit {"n": 4}
//   runtime -> worker   Cancel {"seq": 17}                    (ADR 0026)
//   runtime -> worker   RunEnd {"run_id": "r1"}               (ADR 0044, if asked for)

export const MAX_FRAME = 64 << 20;
export const CAPABILITY_GRACEFUL_DRAIN = 'graceful-drain-v1';
export const CAPABILITY_ASYNC_ACTION_CALLBACK = 'async-action-callback-v1';

export const MsgType = {
	Hello: 1,
	Task: 2,
	Result: 3,
	Credit: 4,
	Chunk: 5,
	Cancel: 6,
	RunEnd: 7,
} as const;

/** A task as the runtime sends it (task/task.go). */
export interface Task {
	run_id: string;
	step_id: string;
	act: number;
	attempt: number;
	idempotency_key: string;
	action: string;
	destination?: string;
	tenant?: string;
	effect?: string;
	input: unknown;
	params?: unknown;
	seq: number;
	depth?: number;
	callback?: { url: string; until: number };
	/** The embedded runtime: the generation of the step's run (ADR 0097); its outcome applies to that run only. */
	generation?: string;
	[key: string]: unknown;
}

/**
 * A task's result. `unknown`: the outcome is not known (never treated as
 * success). `retryable`: a definite failure that may be retried. `meta` goes
 * to the step's trace (ADR 0034). `rateLimited`: the destination refused the
 * task for its limits (ADR 0039). `wait`: the step waits until `until` (unix
 * milliseconds) and then ends with `output` (ADR 0045); not with `error` or
 * the result's own `output`.
 */
export interface Result {
	output?: unknown;
	error?: string;
	retryable?: boolean;
	unknown?: boolean;
	tokens?: number;
	weight?: number;
	retryAfter?: number;
	errorType?: string;
	meta?: unknown;
	rateLimited?: boolean;
	/** `until`: unix milliseconds (rounded down to an integer). */
	wait?: { until: number; output?: unknown };
	/**
	 * The step runs elsewhere and its outcome comes later. Embedded uses
	 * the lease value; the worker protocol serializes this as pending=true.
	 */
	pending?: { owner: string; leaseMs: number };
	/** Embedded-runtime metadata; never serialized on the worker protocol. */
	sharedRate?: import('./store.ts').SharedRateSettlement;
	dispatchError?: unknown;
}

export class ProtocolError extends Error {}

export function resultBody(seq: number, r: Result): Record<string, unknown> {
	const b: Record<string, unknown> = { seq };
	if (r.pending) b.pending = true;
	else if (r.error !== undefined || r.unknown) b.error = r.error ?? '';
	else if (r.wait) b.wait = { until: Math.floor(r.wait.until), output: r.wait.output ?? null };
	else b.output = r.output ?? null;
	if (r.retryable) b.retryable = true;
	if (r.unknown) b.unknown = true;
	if (r.tokens) b.tokens = r.tokens;
	if (r.weight) b.weight = r.weight;
	if (r.retryAfter) b.retry_after_ms = Math.floor(r.retryAfter);
	if (r.errorType) b.error_type = r.errorType;
	if (r.meta !== undefined) b.meta = r.meta;
	if (r.rateLimited) b.rate_limited = true;
	return b;
}

export function encodeFrame(type: number, body: unknown): Buffer {
	const payload = Buffer.from(JSON.stringify(body), 'utf8');
	if (payload.length + 1 > MAX_FRAME) throw new ProtocolError('frame too large');
	const head = Buffer.alloc(5);
	head.writeUInt32BE(payload.length + 1, 0);
	head.writeUInt8(type, 4);
	return Buffer.concat([head, payload]);
}

/** Splits a byte stream into frames: (type, decoded body). */
export class FrameReader {
	private buf: Buffer = Buffer.alloc(0);

	push(data: Buffer): Array<[number, unknown]> {
		this.buf = this.buf.length === 0 ? data : Buffer.concat([this.buf, data]);
		const out: Array<[number, unknown]> = [];
		while (this.buf.length >= 4) {
			const n = this.buf.readUInt32BE(0);
			if (n === 0 || n > MAX_FRAME) throw new ProtocolError('frame too large');
			if (this.buf.length < 4 + n) break;
			const type = this.buf.readUInt8(4);
			const body = n > 1 ? JSON.parse(this.buf.subarray(5, 4 + n).toString('utf8')) : null;
			out.push([type, body]);
			this.buf = this.buf.subarray(4 + n);
		}
		return out;
	}
}
