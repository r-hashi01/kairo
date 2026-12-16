import { createHash } from 'node:crypto';

/** The kinds of {@link InputError}: the same names in every SDK (sdk/testdata/digests.jsonl). */
export type InputErrorKind =
	/** Not JSON text (trailing data, a malformed number, a bad escape, ...). */
	| 'invalid_json'
	/** An object has a key twice (after escapes are decoded). */
	| 'duplicate_key'
	/** A surrogate not in a pair: a \uXXXX escape, or a code unit of the text. */
	| 'lone_surrogate'
	/** A number c×10^e with |e| > 10^15. */
	| 'exponent_out_of_range'
	/** kind, name or destination is not Unicode text (a surrogate not in a pair). */
	| 'request_not_unicode';

/**
 * Why an input has no digest (ADR 0099, decisions 3 and 6): its JSON text has
 * no canonical form, or the request is not Unicode text.
 */
export class InputError extends Error {
	readonly kind: InputErrorKind;
	constructor(kind: InputErrorKind, detail: string) {
		super(kind === 'request_not_unicode' ? `kairo: request is not Unicode text (${kind}): ${detail}` : `kairo: input is not canonical JSON (${kind}): ${detail}`);
		this.name = 'InputError';
		this.kind = kind;
	}
}

/** Bounds e in a number's canonical form c×10^e. */
const MAX_EXPONENT = 1e15;

/**
 * The digest a run or a call keeps of its input (ADR 0099, decision 6): sha256
 * of the JSON array [kind,name,destination,canonical] ({@link digestOf}), in
 * lowercase hex. kind is "workflow" (a run of a workflow, at the top or a
 * child: name is the workflow's), "action" (a call: name is the action's,
 * destination its destination or null) or "wait" (name is the wait's);
 * destination is null but for an action with one. It is not a call's id,
 * which hashes the input as JSON.parse has it.
 *
 * The request is checked before the input: kind, name and destination that
 * are not Unicode text are request_not_unicode whatever the input.
 */
export function inputDigest(kind: string, name: string, destination: string | null, text: string): string {
	checkRequest(kind, name, destination);
	return digestOf(kind, name, destination, canonicalInput(text));
}

/** A surrogate not in a pair: with the u flag, a pair is one character. */
const LONE_SURROGATE = /\p{Surrogate}/u;

/**
 * Rejects kind, name and destination that are not Unicode text: a surrogate
 * not in a pair has no UTF-8 form, and the hash would write it as U+FFFD, the
 * same as a name that has U+FFFD itself. Every SDK rejects them with the same
 * kind (Go: bytes that are not UTF-8; a Rust &str cannot hold one).
 */
export function checkRequest(kind: string, name: string, destination: string | null): void {
	for (const [field, s] of [['kind', kind], ['name', name], ['destination', destination]] as const) {
		if (s !== null && LONE_SURROGATE.test(s)) throw new InputError('request_not_unicode', `${field} ${JSON.stringify(s)} has a surrogate not in a pair`);
	}
}

/**
 * The digest of an input already in canonical form: the array's strings as
 * JSON.stringify writes them (a NUL as \u0000), so that no two requests are
 * the same text. A request that is not Unicode text is an InputError.
 */
export function digestOf(kind: string, name: string, destination: string | null, canon: string): string {
	checkRequest(kind, name, destination);
	const request = '[' + JSON.stringify(kind) + ',' + JSON.stringify(name) + ',' + (destination === null ? 'null' : JSON.stringify(destination)) + ',' + canon + ']';
	return createHash('sha256').update(request, 'utf8').digest('hex');
}

/** A value read: a scalar's canonical text, or an array or object ({ or [; empty ones are scalars). */
interface Node {
	text: string;
	open: '' | '{' | '[';
	kids: Node[];
	keys: string[];
	seen: Set<string> | null;
}

/**
 * JSON text in the form inputs are compared in (ADR 0099, decision 3), read
 * from the text itself so that no number is rounded (JSON.parse would):
 *
 * - a number is its exact decimal value c×10^e (c an integer without trailing
 *   zeros): c alone when e is 0, else c, "e" and e (1e2, 25e-2, -15e-1); every
 *   zero is 0;
 * - a string as JSON.stringify writes it;
 * - object keys in UTF-16 code unit order, as call ids have them;
 * - no whitespace.
 *
 * Text that is not JSON, an object with a key twice, a surrogate not in a pair
 * and a number whose e is beyond ±10^15 throw {@link InputError}. The parser
 * keeps its own stack: no nesting is too deep.
 */
export function canonicalInput(text: string): string {
	const p = new Parser(text);
	const stack: Node[] = [];
	p.ws();
	for (;;) {
		let v = p.value();
		if (v.open !== '') {
			stack.push(v);
			if (v.open === '{') p.member(v);
			continue;
		}
		// v is a whole value: it goes in its container, which may end here.
		for (;;) {
			const f = stack.at(-1);
			if (f === undefined) {
				p.ws();
				if (p.pos !== text.length) throw new InputError('invalid_json', `data after the value at ${p.pos}`);
				return write(v);
			}
			f.kids.push(v);
			p.ws();
			const c = text[p.pos];
			if (c === ',') {
				p.pos++;
				p.ws();
				if (f.open === '{') p.member(f);
				break;
			}
			if (c === (f.open === '{' ? '}' : ']')) {
				p.pos++;
				close(f);
				v = f;
				stack.pop();
				continue;
			}
			throw p.unexpected();
		}
	}
}

function scalar(text: string): Node {
	return { text, open: '', kids: [], keys: [], seen: null };
}

/** Sorts an object's members by key, in UTF-16 code units (JavaScript's < on strings). */
function close(n: Node): void {
	n.seen = null;
	if (n.open !== '{') return;
	const idx = n.keys.map((_, i) => i).sort((a, b) => (n.keys[a] < n.keys[b] ? -1 : n.keys[a] > n.keys[b] ? 1 : 0));
	n.keys = idx.map((i) => n.keys[i]);
	n.kids = idx.map((i) => n.kids[i]);
}

/** The canonical form, written with its own stack. */
function write(root: Node): string {
	const out: string[] = [];
	const stack: { n: Node; i: number }[] = [{ n: root, i: 0 }];
	while (stack.length > 0) {
		const top = stack[stack.length - 1];
		const n = top.n;
		if (n.open === '') {
			out.push(n.text);
			stack.pop();
			continue;
		}
		if (top.i === 0) out.push(n.open);
		if (top.i === n.kids.length) {
			out.push(n.open === '{' ? '}' : ']');
			stack.pop();
			continue;
		}
		if (top.i > 0) out.push(',');
		if (n.open === '{') out.push(JSON.stringify(n.keys[top.i]), ':');
		stack.push({ n: n.kids[top.i++], i: 0 });
	}
	return out.join('');
}

class Parser {
	readonly s: string;
	pos = 0;
	constructor(s: string) {
		this.s = s;
	}

	ws(): void {
		for (;;) {
			const c = this.s.charCodeAt(this.pos);
			if (c !== 0x20 && c !== 0x09 && c !== 0x0a && c !== 0x0d) return;
			this.pos++;
		}
	}

	unexpected(): InputError {
		if (this.pos >= this.s.length) return new InputError('invalid_json', 'unexpected end of the text');
		return new InputError('invalid_json', `unexpected ${JSON.stringify(this.s[this.pos])} at ${this.pos}`);
	}

	/** A scalar, or a non-empty array or object it opens (its first member not read yet). */
	value(): Node {
		const c = this.s[this.pos];
		if (c === '{' || c === '[') {
			this.pos++;
			this.ws();
			const end = c === '{' ? '}' : ']';
			if (this.s[this.pos] === end) {
				this.pos++;
				return scalar(c + end);
			}
			return { text: '', open: c, kids: [], keys: [], seen: c === '{' ? new Set() : null };
		}
		if (c === '"') return scalar(JSON.stringify(this.str()));
		if (c === '-' || (c >= '0' && c <= '9')) return scalar(this.number());
		for (const lit of ['true', 'false', 'null']) {
			if (this.s.startsWith(lit, this.pos)) {
				this.pos += lit.length;
				return scalar(lit);
			}
		}
		throw this.unexpected();
	}

	/** An object's key and the colon after it. */
	member(f: Node): void {
		if (this.s[this.pos] !== '"') throw this.unexpected();
		const k = this.str();
		if (f.seen!.has(k)) throw new InputError('duplicate_key', `key ${JSON.stringify(k)} twice`);
		f.seen!.add(k);
		f.keys.push(k);
		this.ws();
		if (this.s[this.pos] !== ':') throw this.unexpected();
		this.pos++;
		this.ws();
	}

	/** A string, its escapes decoded. */
	str(): string {
		const s = this.s;
		this.pos++; // "
		const parts: string[] = [];
		for (;;) {
			const start = this.pos;
			let c = s.charCodeAt(this.pos);
			// Plain code units; a surrogate must be the high half of a pair.
			while (this.pos < s.length && c !== 0x22 && c !== 0x5c && c >= 0x20) {
				if (c >= 0xd800 && c <= 0xdfff) {
					const lo = s.charCodeAt(this.pos + 1);
					if (c > 0xdbff || !(lo >= 0xdc00 && lo <= 0xdfff)) throw new InputError('lone_surrogate', `a lone surrogate at ${this.pos}`);
					this.pos++;
				}
				c = s.charCodeAt(++this.pos);
			}
			parts.push(s.slice(start, this.pos));
			if (this.pos >= s.length) throw new InputError('invalid_json', 'unterminated string');
			if (c === 0x22) {
				this.pos++;
				return parts.join('');
			}
			if (c < 0x20) throw new InputError('invalid_json', `control character in a string at ${this.pos}`);
			// A backslash.
			const e = s[this.pos + 1];
			this.pos += 2;
			switch (e) {
				case '"':
				case '\\':
				case '/':
					parts.push(e);
					break;
				case 'b':
					parts.push('\b');
					break;
				case 'f':
					parts.push('\f');
					break;
				case 'n':
					parts.push('\n');
					break;
				case 'r':
					parts.push('\r');
					break;
				case 't':
					parts.push('\t');
					break;
				case 'u': {
					const u = this.hex4(this.pos);
					if (u < 0) throw new InputError('invalid_json', `bad \\u escape at ${this.pos - 2}`);
					this.pos += 4;
					if (u >= 0xd800 && u <= 0xdbff) {
						// A pair is \uD8xx\uDCxx: anything else after the high half leaves it alone.
						const lo = s[this.pos] === '\\' && s[this.pos + 1] === 'u' ? this.hex4(this.pos + 2) : -1;
						if (!(lo >= 0xdc00 && lo <= 0xdfff)) throw new InputError('lone_surrogate', `\\u${u.toString(16)} not followed by a low surrogate`);
						this.pos += 6;
						parts.push(String.fromCharCode(u, lo));
					} else if (u >= 0xdc00 && u <= 0xdfff) {
						throw new InputError('lone_surrogate', `\\u${u.toString(16)} not after a high surrogate`);
					} else {
						parts.push(String.fromCharCode(u));
					}
					break;
				}
				default:
					if (e === undefined) throw new InputError('invalid_json', 'unterminated string');
					throw new InputError('invalid_json', `bad escape at ${this.pos - 2}`);
			}
		}
	}

	/** The value of the four hex digits at i, or -1 if there are not four. */
	hex4(i: number): number {
		const h = this.s.slice(i, i + 4);
		return /^[0-9a-fA-F]{4}$/.test(h) ? parseInt(h, 16) : -1;
	}

	digits(): number {
		const start = this.pos;
		for (let c = this.s.charCodeAt(this.pos); c >= 0x30 && c <= 0x39; c = this.s.charCodeAt(++this.pos));
		return this.pos - start;
	}

	/** A number (JSON's grammar), written as its exact value. */
	number(): string {
		const s = this.s;
		const neg = s[this.pos] === '-';
		if (neg) this.pos++;
		const start = this.pos;
		if (s[this.pos] === '0') this.pos++;
		else if (s[this.pos] >= '1' && s[this.pos] <= '9') this.digits();
		else throw this.unexpected();
		const whole = s.slice(start, this.pos);
		let frac = '';
		if (s[this.pos] === '.') {
			this.pos++;
			const fs = this.pos;
			if (this.digits() === 0) throw this.unexpected();
			frac = s.slice(fs, this.pos);
		}
		let exp = 0;
		if (s[this.pos] === 'e' || s[this.pos] === 'E') {
			this.pos++;
			let eneg = false;
			if (s[this.pos] === '+' || s[this.pos] === '-') eneg = s[this.pos++] === '-';
			const es = this.pos;
			if (this.digits() === 0) throw this.unexpected();
			exp = exponentValue(s.slice(es, this.pos));
			if (eneg) exp = -exp;
		}
		return decimalForm(neg, whole + frac, exp - frac.length);
	}
}

/**
 * A written exponent's value, held at 10^17 when it is larger: no text is long
 * enough for its fraction or trailing zeros to bring that back within ±10^15.
 * Up to 2^53 the double is exact; past it, it is too far from ±10^15 for the
 * rounding to matter.
 */
function exponentValue(ds: string): number {
	ds = ds.replace(/^0+/, '');
	if (ds.length > 17) return 1e17;
	return ds === '' ? 0 : Number(ds);
}

/** The value digits×10^exp as c×10^e, c without leading or trailing zeros. */
function decimalForm(neg: boolean, digits: string, exp: number): string {
	let start = 0;
	while (start < digits.length && digits[start] === '0') start++;
	if (start === digits.length) return '0';
	let end = digits.length;
	while (digits[end - 1] === '0') end--;
	exp += digits.length - end;
	const c = digits.slice(start, end);
	if (exp > MAX_EXPONENT || exp < -MAX_EXPONENT) throw new InputError('exponent_out_of_range', `the exponent of ${c}e${exp} is beyond ±10^15`);
	return (neg ? '-' : '') + c + (exp !== 0 ? 'e' + exp : '');
}
