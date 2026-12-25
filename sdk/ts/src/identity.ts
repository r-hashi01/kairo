// A run keeps the request it was started with (ADR 0099): a run of an id
// that exists already is driven with its own definition and input, and a
// request that reaches it (a submission with the same id, a replay reaching
// a call or a child workflow it made) is checked with the run's start
// information first: its kind and name, and the digest of its input
// (inputDigest), kept with the run's row from when it is made. The same
// rules, columns and error kinds as the Go SDK (sdk/go/identity.go).

import { canonicalInput, checkRequest, digestOf, InputError } from './digest.ts';
import type { RunRow } from './store.ts';

/**
 * A run of the id was started for another request: another workflow,
 * action, wait or destination, or another input (compared without losing
 * numbers). Nothing of the run changed (ADR 0099).
 */
export class RequestMismatchError extends Error {
	override name = 'RequestMismatchError';
	/** The same kind in every SDK. */
	readonly kind = 'request_mismatch' as const;
	/** The run started for another request. */
	readonly runId: string;
	/** What of it differs: "kind", "name", "destination", "input". */
	readonly differs: string[];
	constructor(runId: string, differs: string[]) {
		super(`kairo: run ${runId} was started for another request: its ${differs.join(', ')} differs (ADR 0099)`);
		this.runId = runId;
		this.differs = differs;
	}
}

/**
 * A run of the id exists, but the request it was started with cannot be
 * read to check another against it: its digest is malformed, or, a row
 * written before the digest, its input cannot be read. Nothing of the run
 * changed (ADR 0099). Reading it by its id (get, result) still works.
 */
export class RequestUnverifiableError extends Error {
	override name = 'RequestUnverifiableError';
	/** The same kind in every SDK. */
	readonly kind = 'request_unverifiable' as const;
	readonly runId: string;
	readonly reason: string;
	constructor(runId: string, reason: string) {
		super(`kairo: run ${runId} cannot be checked against the request: ${reason} (ADR 0099)`);
		this.runId = runId;
		this.reason = reason;
	}
}

/** A request a run of its id was not started for, or cannot be checked against (e itself, not its causes). */
export function refused(e: unknown): e is RequestMismatchError | RequestUnverifiableError {
	return e instanceof RequestMismatchError || e instanceof RequestUnverifiableError;
}

/**
 * On kairod: workflow workflowId is not known to have started within kairod's
 * retention (-idempotency-ttl), by kairod's own clock, and is not resumed:
 * neither driven, nor any new call made for it, as a call whose record is gone
 * would be made, and act, again. It started earlier (ADR 0105), or kairod's
 * records hold no start time for it (ADR 0106); the message says which. It is
 * not failed: it stays running, until it is cancelled. Which call's record is
 * gone, if any, is not known.
 * Not a ResultLostError: no result was lost for certain.
 */
export class ResumeExpiredError extends Error {
	override name = 'ResumeExpiredError';
	/** The same kind in every SDK. */
	readonly kind = 'resume_expired' as const;
	readonly workflowId: string;
	/** why: kairod's answer, which says which of the cases it is. */
	constructor(workflowId: string, why = '') {
		super(
			`kairo: workflow ${workflowId} is not known to have started within kairod's retention (IdempotencyTTL): it is not resumed, ` +
				'nor any new call made for it, so that no call whose record is gone runs again; it is not failed: cancel it to end it (ADR 0105)' +
				(why && ` (kairod: ${why})`),
		);
		this.workflowId = workflowId;
	}
}

/** The refusal e is, or one of its causes is (undefined: none). */
export function refusalOf(e: unknown): RequestMismatchError | RequestUnverifiableError | undefined {
	for (let i = 0; i < 64 && e instanceof Error; i++, e = e.cause) if (refused(e)) return e;
	return undefined;
}

/**
 * The call-id rule a workflow run's call ids are made with, from its start
 * to its end (ADR 0101), by what its start record keeps as "call_id_rule":
 *
 *	json   rule version 1: the id is of the input's JSON text (made once,
 *	       its toJSON used), as in every SDK
 *	oldTS  a run of no rule version (started before ADR 0101) goes on with
 *	       this SDK's rule before it: an object is walked by its own keys,
 *	       toJSON not called (a Date is {})
 */
export type CallIdRule = 'json' | 'oldTS';

/** The rule version a new workflow run keeps in its start record (ADR 0101, decision 1): the same in every SDK. */
export const CALL_ID_RULE = 1;

/**
 * Workflow run runId is not driven or replayed here: its start record keeps
 * a call-id rule version this SDK does not know (kind call_id_rule_unknown,
 * the same in every SDK). Nothing of the run is changed; its result can
 * still be read (ADR 0101, decision 2).
 */
export class CallIdRuleError extends Error {
	override name = 'CallIdRuleError';
	readonly kind = 'call_id_rule_unknown' as const;
	readonly runId: string;
	/** The version kept, as JSON text ("undefined": none can be written). */
	readonly version: string;
	constructor(runId: string, version: string) {
		super(`kairo: workflow ${runId} is not driven: its start record keeps call-id rule ${version}, unknown here (call_id_rule_unknown, ADR 0101)`);
		this.runId = runId;
		this.version = version;
	}
}

/**
 * The call-id rule of workflow run runId, by its start record as read (the
 * row's input; the object a run's workflow input is): only what it keeps
 * as "call_id_rule", not how it was written (ADR 0101, decision 3). None:
 * this SDK's old rule; the number 1: the JSON rule; anything else (another
 * number, a string, null) throws CallIdRuleError.
 */
export function callIdRuleOf(runId: string, start: unknown): CallIdRule {
	if (!start || typeof start !== 'object' || !('call_id_rule' in start)) return 'oldTS';
	const v = (start as { call_id_rule: unknown }).call_id_rule;
	if (v === CALL_ID_RULE) return 'json';
	throw new CallIdRuleError(runId, JSON.stringify(v) ?? String(v));
}

/**
 * What stops a drive, as one that left its record does (ADR 0084), and
 * fails nothing: a request refused (ADR 0099), or a child workflow of a
 * call-id rule unknown here (ADR 0101). e itself, not its causes.
 */
export function stopsDrive(e: unknown): e is RequestMismatchError | RequestUnverifiableError | CallIdRuleError {
	return refused(e) || e instanceof CallIdRuleError;
}

/** What of e, or of its causes, stopsDrive (undefined: none). */
export function stopOf(e: unknown): RequestMismatchError | RequestUnverifiableError | CallIdRuleError | undefined {
	for (let i = 0; i < 64 && e instanceof Error; i++, e = e.cause) if (stopsDrive(e)) return e;
	return undefined;
}

/** Kinds of request (ADR 0099): not the call ids' kinds. */
export const REQUEST_WORKFLOW = 'workflow';
export const REQUEST_ACTION = 'action';
export const REQUEST_WAIT = 'wait';

const PLAN_CALL = 'kairo.call/';
const PLAN_WAIT = 'kairo.wait/';
const PLAN_WORKFLOW = 'kairo.workflow';

/** What a run is made for: its kind and name, an action call's destination (null: none), and its input, canonical and digested. */
export interface RunRequest {
	kind: string;
	name: string;
	destination: string | null;
	canon: string;
	digest: string;
}

/**
 * The request of kind and name with the JSON text input. An input with no
 * canonical form, or a request that is not Unicode text, is an InputError:
 * it is not submitted or called (ADR 0099, decision 3). The request is
 * checked before the input.
 */
export function newRequest(kind: string, name: string, destination: string | null, text: string): RunRequest {
	checkRequest(kind, name, destination);
	const canon = canonicalInput(text);
	return { kind, name, destination, canon, digest: digestOf(kind, name, destination, canon) };
}

/**
 * The request of a call of plan (an action's or a wait's) with input text
 * (the JSON text its row keeps as {"in"}, and its handler gets).
 */
export function callRequest(plan: string, text: string, destination: string): RunRequest {
	const r = planRequest(plan);
	if (!r) throw new Error(`kairo: plan ${plan} makes no call`);
	return newRequest(r.kind, r.name, destination ? destination : null, text);
}

/** The kind and name of a call of plan: an action's, or a wait's (its signal's name; its timeout is the plan's, not the call's). */
export function planRequest(plan: string): { kind: string; name: string } | undefined {
	if (plan.startsWith(PLAN_CALL)) return { kind: REQUEST_ACTION, name: plan.slice(PLAN_CALL.length) };
	if (plan.startsWith(PLAN_WAIT)) return { kind: REQUEST_WAIT, name: plan.slice(PLAN_WAIT.length).split('@', 1)[0]! };
	return undefined;
}

/**
 * The request a run of plan is made for, read from the JSON text its row
 * keeps (input): what a row made without a request given is made with. An
 * SDK plan only (undefined: another plan, whose rows keep no digest).
 */
export function inputRequest(plan: string, input: string): RunRequest | undefined {
	if (plan !== PLAN_WORKFLOW && !planRequest(plan)) return undefined;
	const r = rowRequest({ plan, input, workflow: null } as RunRow);
	if (!r.readable || r.input === undefined) throw new Error(`kairo: the input of a run of ${plan} cannot be read`);
	return newRequest(r.kind, r.name, r.destination, r.input);
}

/**
 * The request row was made for, read from its plan and its input: kind,
 * name, destination and the input's JSON text, exactly as kept (readable
 * false: the input cannot be read). A call's input missing is null:
 * JSON.stringify drops an undefined one.
 */
export function rowRequest(row: RunRow): { kind: string; name: string; destination: string | null; input?: string; readable: boolean } {
	const parsed = parseObject(row.input);
	if (row.plan === PLAN_WORKFLOW) {
		const name = parsed?.workflow;
		if (typeof name !== 'string' || !name) return { kind: REQUEST_WORKFLOW, name: row.workflow ?? '', destination: null, readable: false };
		const input = rawMember(row.input!, 'input');
		return { kind: REQUEST_WORKFLOW, name, destination: null, ...(input !== undefined ? { input } : {}), readable: input !== undefined };
	}
	const r = planRequest(row.plan);
	if (!r) return { kind: '', name: row.plan, destination: null, readable: false };
	const destination = parsed?.destination;
	if (!parsed || (destination !== undefined && destination !== null && typeof destination !== 'string'))
		return { kind: r.kind, name: r.name, destination: null, readable: false };
	return { kind: r.kind, name: r.name, destination: typeof destination === 'string' ? destination : null, input: rawMember(row.input!, 'in') ?? 'null', readable: true };
}

/** text read as a JSON object (undefined: not one). */
function parseObject(text: string | null): Record<string, unknown> | undefined {
	if (text === null) return undefined;
	try {
		const v = JSON.parse(text) as unknown;
		return v && typeof v === 'object' && !Array.isArray(v) ? (v as Record<string, unknown>) : undefined;
	} catch {
		return undefined;
	}
}

/** The form of the digest a new row keeps (RunRow.inputDigestVersion): 0 is a row of the form before it. */
export const INPUT_DIGEST_VERSION = 1;

/** 64 lowercase hex digits, as inputDigest writes it. */
export function wellFormedDigest(d: string): boolean {
	return /^[0-9a-f]{64}$/.test(d);
}

/**
 * Checks request q against run row (runId), in the transaction that found
 * it: it returns if the run was made for q (its version is not compared: it
 * goes on with its own, ADR 0060). It writes nothing: a row is not given a
 * digest, its form or a generation for being checked. By the row's form
 * (inputDigestVersion) and digest:
 *
 *	0, none          a row of the form before the digest: checked by the
 *	                 input it keeps, digested now (an embedded run keeps it
 *	                 until its tree is removed, so no row is taken
 *	                 unchecked); unverifiable if it cannot be read or has no
 *	                 canonical form
 *	0, a digest      unverifiable: the form before has none
 *	1, well formed   checked by the digest
 *	1, none or not   unverifiable
 *	well formed
 *	another form     unverifiable
 *
 * Another request throws RequestMismatchError; unverifiable,
 * RequestUnverifiableError.
 */
export function verifyRequest(runId: string, row: RunRow, q: RunRequest): void {
	const r = rowRequest(row);
	const version = row.inputDigestVersion ?? 0;
	const digest = row.inputDigest ?? '';
	let canon = '';
	if (version === 0 && digest === '') {
		if (!r.readable || r.input === undefined) throw new RequestUnverifiableError(runId, 'it keeps no input digest, and its input cannot be read');
		try {
			canon = canonicalInput(r.input);
		} catch (e) {
			throw new RequestUnverifiableError(runId, `it keeps no input digest, and its input has no canonical form: ${(e as Error).message}`);
		}
	} else if (version === 0) throw new RequestUnverifiableError(runId, 'its row of the form before input digests has one');
	else if (version !== INPUT_DIGEST_VERSION) throw new RequestUnverifiableError(runId, `its input digest is of form ${version}, unknown here`);
	else if (digest === '') throw new RequestUnverifiableError(runId, 'its input digest is missing');
	else if (!wellFormedDigest(digest)) throw new RequestUnverifiableError(runId, 'its input digest is malformed');
	else if (digest === q.digest) return; // the digest is of the kind, name and destination too
	const differs: string[] = [];
	if (r.kind !== q.kind) differs.push('kind');
	if (r.name !== q.name) differs.push('name');
	if (r.destination !== q.destination) differs.push('destination');
	if (version === 0) {
		if (canon !== q.canon) differs.push('input');
	} else {
		// q's input under the row's own request: another digest, another input.
		let d = '';
		try {
			d = digestOf(r.kind, r.name, r.destination, q.canon);
		} catch {
			// The row's request is not Unicode text: not q's.
		}
		if (d !== digest) differs.push('input');
	}
	// The digests differ, though nothing read from the row does: its digest
	// is not of the request its row reads as. Not joined.
	if (differs.length === 0 && version !== 0) differs.push('input');
	if (differs.length === 0) return;
	throw new RequestMismatchError(runId, differs);
}

/**
 * The JSON text of value, made once (ADR 0099): a call's id, its digest,
 * its row's input and what its handler (or a child's function) gets are all
 * of it. A number JSON cannot keep (NaN, ±Infinity, which JSON.stringify
 * writes as null) and a value JSON.stringify refuses (a BigInt, a cycle)
 * throw InputError (invalid_json): the input is not submitted or called. An
 * undefined value (or one JSON.stringify leaves out) is null.
 */
export function jsonText(value: unknown): string {
	let text: string | undefined;
	try {
		text = JSON.stringify(value, (_key, v: unknown) => {
			if (typeof v === 'number' && !Number.isFinite(v)) throw new InputError('invalid_json', `${v} has no JSON form that keeps it`);
			return v;
		});
	} catch (e) {
		if (e instanceof InputError) throw e;
		throw new InputError('invalid_json', `the input cannot be made JSON: ${(e as Error)?.message ?? e}`);
	}
	return text ?? 'null';
}

type RawJSON = (text: string) => unknown;
const rawJSON = (JSON as unknown as { rawJSON?: RawJSON }).rawJSON;

/**
 * A value whose JSON.stringify is text, exactly (text being what
 * JSON.stringify wrote, as jsonText's): its numbers are written as they
 * were, digits JavaScript's numbers do not keep included (JSON.rawJSON).
 * What a run's row and the core are given of an input, so that they keep
 * its text (ADR 0099).
 */
export function exactValue(text: string): unknown {
	if (!rawJSON) return JSON.parse(text);
	return JSON.parse(text, function (this: unknown, _key: string, v: unknown, context?: { source?: string }) {
		if (typeof v === 'number' && context?.source !== undefined && JSON.stringify(v) !== context.source) return rawJSON(context.source);
		return v;
	} as (this: unknown, key: string, value: unknown) => unknown);
}

/** The index just past the JSON string at text[i] (a "), or -1. */
function endOfString(text: string, i: number): number {
	for (let j = i + 1; j < text.length; j++) {
		const c = text[j];
		if (c === '\\') j++;
		else if (c === '"') return j + 1;
	}
	return -1;
}

/** The index just past the JSON value at text[i] (text is JSON), or -1. */
function endOfValue(text: string, i: number): number {
	const c = text[i];
	if (c === '"') return endOfString(text, i);
	if (c === '{' || c === '[') {
		let depth = 0;
		for (let j = i; j < text.length; j++) {
			const d = text[j];
			if (d === '"') {
				j = endOfString(text, j) - 1;
				if (j < 0) return -1;
			} else if (d === '{' || d === '[') depth++;
			else if (d === '}' || d === ']') {
				if (--depth === 0) return j + 1;
			}
		}
		return -1;
	}
	let j = i;
	while (j < text.length && !',}] \t\n\r'.includes(text[j]!)) j++;
	return j > i ? j : -1;
}

function skipWs(text: string, i: number): number {
	while (i < text.length && ' \t\n\r'.includes(text[i]!)) i++;
	return i;
}

/**
 * The JSON text of member key of the JSON object text, exactly as written
 * (undefined: text is not a JSON object, or has no such member; of a key
 * written twice, the last, as JSON.parse takes it). A row's input as
 * another SDK wrote it is read so, its numbers not rounded (ADR 0099).
 */
export function rawMember(text: string, key: string): string | undefined {
	try {
		JSON.parse(text);
	} catch {
		return undefined;
	}
	let i = skipWs(text, 0);
	if (text[i] !== '{') return undefined;
	i = skipWs(text, i + 1);
	if (text[i] === '}') return undefined;
	let found: string | undefined;
	for (;;) {
		if (text[i] !== '"') return undefined;
		const end = endOfString(text, i);
		if (end < 0) return undefined;
		const k = JSON.parse(text.slice(i, end)) as string;
		i = skipWs(text, end);
		if (text[i] !== ':') return undefined;
		i = skipWs(text, i + 1);
		const ve = endOfValue(text, i);
		if (ve < 0) return undefined;
		if (k === key) found = text.slice(i, ve);
		i = skipWs(text, ve);
		if (text[i] === ',') {
			i = skipWs(text, i + 1);
			continue;
		}
		return text[i] === '}' ? found : undefined;
	}
}
