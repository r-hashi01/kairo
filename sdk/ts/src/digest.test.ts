// The digests every SDK makes of an input (ADR 0099, decision 6): the cases
// in sdk/testdata/digests.jsonl (shared with the Go, Python and Rust SDKs'
// tests), and properties on JSON values made from a fixed seed.

import assert from 'node:assert/strict';
import { readFileSync, writeFileSync } from 'node:fs';
import { resolve } from 'node:path';
import { test } from 'node:test';

import { canonicalInput, digestOf, InputError, inputDigest } from './digest.ts';

const cases = resolve(import.meta.dirname, '../../testdata/digests.jsonl');

function errorKind(f: () => unknown): string {
	try {
		f();
	} catch (e) {
		if (e instanceof InputError) return e.kind;
		throw e;
	}
	return '';
}

/**
 * A line of sdk/testdata/digests.jsonl, or a case of
 * scripts/qualification/sdk-digests.sh. utf16 gives a field of the request as
 * UTF-16 code units in place of its JSON string, as the Go and Rust SDKs need
 * it for a surrogate not in a pair.
 */
interface Case {
	kind?: string;
	name?: string;
	destination?: string | null;
	utf16?: { kind?: number[]; name?: number[]; destination?: number[] };
	input: string;
	canonical?: string;
	digest?: string;
	error?: string;
}

function request(c: Case): [string, string, string | null] {
	const units = (u: number[] | undefined, s: string | null | undefined) => (u ? String.fromCharCode(...u) : (s ?? null));
	return [units(c.utf16?.kind, c.kind)!, units(c.utf16?.name, c.name)!, units(c.utf16?.destination, c.destination)];
}

test('the inputs of sdk/testdata/digests.jsonl', () => {
	let valid = 0;
	let rejected = 0;
	let requests = 0;
	for (const line of readFileSync(cases, 'utf8').split('\n')) {
		if (!line.trim()) continue;
		const c = JSON.parse(line) as Case;
		if (c.error !== undefined) {
			rejected++;
			if (c.kind === undefined) {
				assert.equal(errorKind(() => canonicalInput(c.input)), c.error, JSON.stringify(c.input));
			} else {
				requests++;
				assert.equal(errorKind(() => inputDigest(...request(c), c.input)), c.error, line);
			}
			continue;
		}
		valid++;
		assert.equal(canonicalInput(c.input), c.canonical, JSON.stringify(c.input));
		assert.equal(inputDigest(...request(c), c.input), c.digest, line);
	}
	assert.ok(valid >= 100 && rejected >= 50 && requests >= 10, `${valid} valid and ${rejected} rejected cases (${requests} requests)`);
});

test('a request that is not Unicode text has no digest', () => {
	// A surrogate not in a pair would be hashed as U+FFFD: the digest of a
	// request that has U+FFFD itself.
	for (const bad of ['\ud800', '\udc00', 'a\ud800b', '\ude00\ud83d', '\ud83d\ud83d\ude00']) {
		for (const [kind, name, dest] of [[bad, 'order', null], ['workflow', bad, null], ['action', 'pay', bad]] as const) {
			assert.equal(errorKind(() => inputDigest(kind, name, dest, '1')), 'request_not_unicode', JSON.stringify([kind, name, dest]));
			assert.equal(errorKind(() => digestOf(kind, name, dest, '1')), 'request_not_unicode', JSON.stringify([kind, name, dest]));
			// Checked before the input.
			assert.equal(errorKind(() => inputDigest(kind, name, dest, '{')), 'request_not_unicode', JSON.stringify([kind, name, dest]));
		}
	}
	const seen = new Set<string>();
	for (const name of ['\ufffd', '\ufffd\ufffd', 'a\ufffdb', '\ud83d\ude00']) seen.add(inputDigest('action', name, 'bank', '1'));
	assert.equal(seen.size, 4);
});

test('a surrogate of the text not in a pair', () => {
	for (const t of ['"\ud800"', '"\udc00"', '"a\ud800b"', '"\ude00\ud83d"', '{"\ud800":1}']) assert.equal(errorKind(() => canonicalInput(t)), 'lone_surrogate', JSON.stringify(t));
	assert.equal(canonicalInput('"\ud83d\ude00"'), '"\u{1f600}"');
});

test('nesting does not run out of stack', () => {
	const n = 100_000;
	assert.equal(canonicalInput('{"a":['.repeat(n) + '1.0' + ']}'.repeat(n)), '{"a":['.repeat(n) + '1' + ']}'.repeat(n));
});

// A JSON value for the properties: numbers as c×10^e (digits without leading
// or trailing zeros, or "0"), strings as code points.
type Value =
	| { t: 'null' | 'true' | 'false' }
	| { t: 'num'; neg: boolean; digits: string; exp: number }
	| { t: 'str'; s: string }
	| { t: 'arr'; items: Value[] }
	| { t: 'obj'; keys: string[]; items: Value[] };

/** mulberry32: a fixed seed, the same values every run. */
function rng(seed: number): (n: number) => number {
	let a = seed >>> 0;
	return (n) => {
		a = (a + 0x6d2b79f5) >>> 0;
		let t = a;
		t = Math.imul(t ^ (t >>> 15), t | 1);
		t ^= t + Math.imul(t ^ (t >>> 7), t | 61);
		return Math.floor((((t ^ (t >>> 14)) >>> 0) / 4294967296) * n);
	};
}

const RUNES = ['a', 'B', 'z', '0', ' ', '"', '\\', '/', '\0', '\x01', '\x1f', '\b', '\n', '\t', '\x7f', 'é', '\u2028', '\ue000', '\uff61', '\uffff', '\u{1f600}', '\u{10000}', '\u{10ffff}'];
const KEY_RUNES = ['a', 'b', 'B', 'é', '\ue000', '\uff61', '\u{1f600}', '\u{10ffff}'];
const MAX = 1e15;

function genString(r: (n: number) => number, pool: string[], max: number): string {
	let s = '';
	for (let i = r(max + 1); i > 0; i--) s += pool[r(pool.length)];
	return s;
}

function genDigits(r: (n: number) => number, n: number): string {
	let s = String(1 + r(9));
	while (s.length < n) s += String(r(10));
	return s;
}

function genNumber(r: (n: number) => number): Value {
	if (r(12) === 0) return { t: 'num', neg: false, digits: '0', exp: 0 };
	let digits = r(4) === 0 ? String(1 + r(999)) : genDigits(r, 1 + r(25));
	digits = digits.replace(/0+$/, '');
	let exp = 0;
	switch (r(5)) {
		case 2:
			exp = r(41) - 20;
			break;
		case 3:
			exp = r(801) - 400;
			break;
		case 4:
			exp = (MAX - r(4)) * (r(2) === 0 ? -1 : 1);
			break;
	}
	return { t: 'num', neg: r(3) === 0, digits, exp };
}

function genValue(r: (n: number) => number, depth: number): Value {
	let k = r(10);
	if (depth >= 3 && k >= 8) k = r(8);
	if (k === 0) return { t: 'null' };
	if (k === 1) return { t: r(2) === 0 ? 'true' : 'false' };
	if (k <= 4) return genNumber(r);
	if (k <= 7) return { t: 'str', s: genString(r, RUNES, 6) };
	if (k === 8) return { t: 'arr', items: Array.from({ length: r(5) }, () => genValue(r, depth + 1)) };
	const keys: string[] = [];
	const items: Value[] = [];
	for (let i = r(5); i > 0; i--) {
		const key = genString(r, KEY_RUNES, 3);
		if (keys.includes(key)) continue;
		keys.push(key);
		items.push(genValue(r, depth + 1));
	}
	return { t: 'obj', keys, items };
}

/** The value's canonical form, from the value itself. */
function canonicalOf(v: Value): string {
	switch (v.t) {
		case 'null':
		case 'true':
		case 'false':
			return v.t;
		case 'num':
			return v.digits === '0' ? '0' : (v.neg ? '-' : '') + v.digits + (v.exp !== 0 ? 'e' + v.exp : '');
		case 'str':
			return JSON.stringify(v.s);
		case 'arr':
			return '[' + v.items.map(canonicalOf).join(',') + ']';
		case 'obj': {
			const idx = v.keys.map((_, i) => i).sort((a, b) => (v.keys[a] < v.keys[b] ? -1 : 1));
			return '{' + idx.map((i) => JSON.stringify(v.keys[i]) + ':' + canonicalOf(v.items[i])).join(',') + '}';
		}
	}
}

function ws(r: (n: number) => number): string {
	let s = '';
	while (r(4) === 0) s += ' \t\n\r'[r(4)];
	return s;
}

function writeNumber(r: (n: number) => number, v: { neg: boolean; digits: string; exp: number }): string {
	if (v.digits === '0') return ['0', '-0', '0.0', '0e5', '-0.000E-3', '0E+0'][r(6)];
	const zeros = r(4);
	const d = v.digits + '0'.repeat(zeros);
	const frac = r(d.length + 3);
	const e = v.exp - zeros + frac;
	let s = frac >= d.length ? '0.' + '0'.repeat(frac - d.length) + d : frac > 0 ? d.slice(0, d.length - frac) + '.' + d.slice(d.length - frac) : d;
	if (v.neg) s = '-' + s;
	if (e !== 0 || r(3) === 0) s += (r(2) === 0 ? 'e' : 'E') + (e < 0 ? '-' : r(2) === 0 ? '+' : '') + '0'.repeat(r(3)) + String(Math.abs(e));
	return s;
}

function writeString(r: (n: number) => number, s: string): string {
	const hex4 = (u: number) => {
		const h = u.toString(16).padStart(4, '0');
		return '\\u' + (r(2) === 0 ? h.toUpperCase() : h);
	};
	const short: Record<string, string> = { '"': '\\"', '\\': '\\\\', '\b': '\\b', '\f': '\\f', '\n': '\\n', '\r': '\\r', '\t': '\\t' };
	let out = '"';
	for (const ch of s) {
		const c = ch.codePointAt(0)!;
		if (short[ch] !== undefined && r(3) > 0) out += short[ch];
		else if (c < 0x20 || ch === '"' || ch === '\\' || r(5) === 0) out += c >= 0x10000 ? hex4(0xd800 + ((c - 0x10000) >> 10)) + hex4(0xdc00 + ((c - 0x10000) & 0x3ff)) : hex4(c);
		else if (ch === '/' && r(2) === 0) out += '\\/';
		else out += ch;
	}
	return out + '"';
}

/** One of the ways to write the value: whitespace, member order, escapes, where a number's point and exponent go. */
function writeValue(r: (n: number) => number, v: Value): string {
	let s = ws(r);
	switch (v.t) {
		case 'null':
		case 'true':
		case 'false':
			return s + v.t;
		case 'num':
			return s + writeNumber(r, v);
		case 'str':
			return s + writeString(r, v.s);
		case 'arr':
			return s + '[' + (v.items.length === 0 ? ws(r) : v.items.map((e) => writeValue(r, e) + ws(r)).join(',')) + ']';
		case 'obj': {
			const order = v.keys.map((_, i) => i);
			for (let i = order.length - 1; i > 0; i--) {
				const j = r(i + 1);
				[order[i], order[j]] = [order[j], order[i]];
			}
			const members = order.map((i) => ws(r) + writeString(r, v.keys[i]) + ws(r) + ':' + writeValue(r, v.items[i]) + ws(r));
			return s + '{' + (members.length === 0 ? ws(r) : members.join(',')) + '}';
		}
	}
}

/** The integer n (decimal, maybe negative) one further from 0. */
function incDecimal(n: string): string {
	const neg = n.startsWith('-');
	const abs = (BigInt(neg ? n.slice(1) : n) + 1n).toString();
	return neg ? '-' + abs : abs;
}

test('the canonical form is the value, again the same; every writing has its digest; 2^53+ integers one apart do not', () => {
	const r = rng(20261215);
	for (let i = 0; i < 2000; i++) {
		const v = genValue(r, 0);
		const want = canonicalOf(v);
		const a = writeValue(r, v) + ws(r);
		const b = writeValue(r, v) + ws(r);
		const ca = canonicalInput(a);
		assert.equal(ca, want, `case ${i}: ${JSON.stringify(a)}`);
		assert.equal(canonicalInput(ca), ca, `case ${i}: not idempotent`);
		JSON.parse(ca); // JSON, as the digest's array embeds it
		assert.equal(inputDigest('workflow', 'w', null, a), inputDigest('workflow', 'w', null, b), `case ${i}: ${JSON.stringify(a)} and ${JSON.stringify(b)}`);
	}
	for (let i = 0; i < 500; i++) {
		const n = (r(2) === 0 ? '-' : '') + genDigits(r, 17 + r(24));
		const m = incDecimal(n);
		const dn = inputDigest('workflow', 'w', null, n);
		assert.notEqual(inputDigest('workflow', 'w', null, m), dn, `case ${i}: ${n} and ${m}`);
		const [sign, abs] = n.startsWith('-') ? ['-', n.slice(1)] : ['', n];
		for (const same of [n + '.0', n + 'e0', n + '0e-1', sign + '0.' + abs + 'e' + abs.length]) assert.equal(inputDigest('workflow', 'w', null, same), dn, `case ${i}: ${n} and ${same}`);
	}
});

test('the request is part of the digest, its strings unambiguous', () => {
	// Requests made of the same characters, split otherwise or with a NUL
	// inside, a destination or none: other digests.
	const r = rng(7);
	const pool = ['a', 'b', '\0', '/', '"', '\\', '\u{1f600}'];
	const seen = new Map<string, string>();
	for (let i = 0; i < 3000; i++) {
		const q = [genString(r, pool, 3), genString(r, pool, 3), r(2) === 0 ? genString(r, pool, 2) : null] as const;
		const d = digestOf(q[0], q[1], q[2], '1');
		const key = JSON.stringify(q);
		const p = seen.get(d);
		assert.ok(p === undefined || p === key, `${p} and ${key}: the same digest`);
		seen.set(d, key);
	}
});

// The cases scripts/qualification/sdk-digests.sh writes (KAIRO_DIGEST_CASES),
// computed into KAIRO_DIGEST_OUT for the SDKs to compare.
test('the driver of scripts/qualification/sdk-digests.sh', { skip: !(process.env.KAIRO_DIGEST_CASES && process.env.KAIRO_DIGEST_OUT) }, () => {
	const out: string[] = [];
	for (const line of readFileSync(process.env.KAIRO_DIGEST_CASES!, 'utf8').split('\n')) {
		if (!line) continue;
		const c = JSON.parse(line) as Case;
		try {
			const d = inputDigest(...request(c), c.input);
			out.push(`ok ${d} ${canonicalInput(c.input)}\n`);
		} catch (e) {
			if (!(e instanceof InputError)) throw e;
			out.push(`error ${e.kind}\n`);
		}
	}
	writeFileSync(process.env.KAIRO_DIGEST_OUT!, out.join(''));
});
