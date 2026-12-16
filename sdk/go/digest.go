package kairo

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"slices"
	"strconv"
	"strings"
	"unicode/utf8"
)

// The kinds of inputError: the same names in every SDK
// (sdk/testdata/digests.jsonl).
const (
	inputInvalidJSON       = "invalid_json"          // not JSON text (trailing data, a malformed number, a bad escape, ...)
	inputDuplicateKey      = "duplicate_key"         // an object has a key twice (after escapes are decoded)
	inputLoneSurrogate     = "lone_surrogate"        // a \uXXXX escape of a surrogate not in a pair
	inputExponentTooLarge  = "exponent_out_of_range" // a number c×10^e with |e| > 10^15
	inputRequestNotUnicode = "request_not_unicode"   // kind, name or destination is not Unicode text (bytes not UTF-8, a surrogate)
)

// maxInputExponent bounds e in a number's canonical form c×10^e.
const maxInputExponent = 1_000_000_000_000_000

// inputError is why an input has no digest (ADR 0099, decisions 3 and 6):
// its JSON text has no canonical form, or the request is not Unicode text.
// Kind is one of the names above.
type inputError struct {
	Kind   string
	Detail string
}

func (e *inputError) Error() string {
	if e.Kind == inputRequestNotUnicode {
		return "kairo: request is not Unicode text (" + e.Kind + "): " + e.Detail
	}
	return "kairo: input is not canonical JSON (" + e.Kind + "): " + e.Detail
}

func invalidInput(kind, detail string) error { return &inputError{Kind: kind, Detail: detail} }

// inputDigest is the digest a run or a call keeps of its input (ADR 0099,
// decision 6): sha256 of the JSON array [kind,name,destination,canonical]
// (digestOf), in lowercase hex. kind is "workflow" (a run of a workflow, at
// the top or a child: name is the workflow's), "action" (a call: name is
// the action's, destination its destination or nil) or "wait" (name is the
// wait's); destination is nil but for an action with one. It is not a call's
// id (callID), which hashes the input's float64 canonical form.
//
// The request is checked before the input: kind, name and destination that
// are not Unicode text are request_not_unicode whatever the input.
func inputDigest(kind, name string, destination *string, text []byte) (string, error) {
	if err := checkRequest(kind, name, destination); err != nil {
		return "", err
	}
	canon, err := canonicalInput(text)
	if err != nil {
		return "", err
	}
	return digestOf(kind, name, destination, canon)
}

// checkRequest rejects kind, name and destination that are not Unicode text:
// bytes that are not UTF-8 (a surrogate encoded among them) have no UTF-16
// form to write as JSON.stringify does, and would otherwise be written as
// U+FFFD, the same as a name that has U+FFFD itself. Every SDK rejects them
// with the same kind (a TypeScript or Python string with a surrogate not in
// a pair; a Rust &str cannot hold one).
func checkRequest(kind, name string, destination *string) error {
	for _, f := range [...]struct {
		field string
		s     *string
	}{{"kind", &kind}, {"name", &name}, {"destination", destination}} {
		if f.s != nil && !utf8.ValidString(*f.s) {
			return invalidInput(inputRequestNotUnicode, f.field+" "+strconv.Quote(*f.s)+" is not UTF-8")
		}
	}
	return nil
}

// digestOf is the digest of an input already in canonical form: the array's
// strings as JSON.stringify writes them (a NUL as \u0000), so that no two
// requests are the same text. A request that is not Unicode text is an
// error (checkRequest).
func digestOf(kind, name string, destination *string, canon string) (string, error) {
	if err := checkRequest(kind, name, destination); err != nil {
		return "", err
	}
	var b bytes.Buffer
	b.WriteByte('[')
	writeJSString(&b, kind)
	b.WriteByte(',')
	writeJSString(&b, name)
	b.WriteByte(',')
	if destination == nil {
		b.WriteString("null")
	} else {
		writeJSString(&b, *destination)
	}
	b.WriteByte(',')
	b.WriteString(canon)
	b.WriteByte(']')
	h := sha256.Sum256(b.Bytes())
	return hex.EncodeToString(h[:]), nil
}

// canonicalInput is JSON text in the form inputs are compared in (ADR 0099,
// decision 3), read from the text itself so that no number is rounded:
//
//   - a number is its exact decimal value c×10^e (c an integer without
//     trailing zeros): c alone when e is 0, else c, "e" and e (1e2, 25e-2,
//     -15e-1); every zero is 0;
//   - a string as JSON.stringify writes it (only ", \ and control characters
//     escaped);
//   - object keys in UTF-16 code unit order, as call ids have them;
//   - no whitespace.
//
// Text that is not JSON, an object with a key twice, an escaped surrogate
// not in a pair and a number whose e is beyond ±10^15 are errors
// (inputError). The parser keeps its own stack: no nesting is too deep.
func canonicalInput(text []byte) (string, error) {
	if !utf8.Valid(text) {
		return "", invalidInput(inputInvalidJSON, "not UTF-8")
	}
	p := &inputParser{s: text}
	var stack []*inputNode
	p.ws()
	for {
		v, err := p.value()
		if err != nil {
			return "", err
		}
		if v.open != 0 {
			stack = append(stack, v)
			if v.open == '{' {
				if err := p.member(v); err != nil {
					return "", err
				}
			}
			continue
		}
		// v is a whole value: it goes in its container, which may end here.
		for {
			if len(stack) == 0 {
				p.ws()
				if p.pos != len(p.s) {
					return "", invalidInput(inputInvalidJSON, "data after the value at byte "+strconv.Itoa(p.pos))
				}
				var b bytes.Buffer
				v.writeTo(&b)
				return b.String(), nil
			}
			f := stack[len(stack)-1]
			f.kids = append(f.kids, v)
			p.ws()
			c := p.peek()
			if c == ',' {
				p.pos++
				p.ws()
				if f.open == '{' {
					if err := p.member(f); err != nil {
						return "", err
					}
				}
				break
			}
			if c == f.open+2 { // } or ]
				p.pos++
				f.close()
				v = f
				stack = stack[:len(stack)-1]
				continue
			}
			return "", p.unexpected()
		}
	}
}

// inputNode is a value read: a scalar's canonical text, or an array or
// object ({ or [ in open; empty ones are scalars).
type inputNode struct {
	text string
	open byte
	kids []*inputNode
	keys []string // an object's, as kids has them; sorted once it is closed
	seen map[string]struct{}
}

// close sorts an object's members by key, in UTF-16 code units.
func (n *inputNode) close() {
	n.seen = nil
	if n.open != '{' {
		return
	}
	idx := make([]int, len(n.keys))
	for i := range idx {
		idx[i] = i
	}
	slices.SortFunc(idx, func(a, b int) int {
		switch ka, kb := n.keys[a], n.keys[b]; {
		case ka == kb:
			return 0
		case lessUTF16(ka, kb):
			return -1
		}
		return 1
	})
	keys, kids := make([]string, len(idx)), make([]*inputNode, len(idx))
	for i, j := range idx {
		keys[i], kids[i] = n.keys[j], n.kids[j]
	}
	n.keys, n.kids = keys, kids
}

// writeTo writes the canonical form, with its own stack.
func (n *inputNode) writeTo(b *bytes.Buffer) {
	type step struct {
		n *inputNode
		i int
	}
	stack := []step{{n: n}}
	for len(stack) > 0 {
		top := &stack[len(stack)-1]
		cur := top.n
		if cur.open == 0 {
			b.WriteString(cur.text)
			stack = stack[:len(stack)-1]
			continue
		}
		if top.i == 0 {
			b.WriteByte(cur.open)
		}
		if top.i == len(cur.kids) {
			b.WriteByte(cur.open + 2) // } or ]
			stack = stack[:len(stack)-1]
			continue
		}
		if top.i > 0 {
			b.WriteByte(',')
		}
		if cur.open == '{' {
			writeJSString(b, cur.keys[top.i])
			b.WriteByte(':')
		}
		next := cur.kids[top.i]
		top.i++
		stack = append(stack, step{n: next})
	}
}

type inputParser struct {
	s   []byte
	pos int
}

func (p *inputParser) peek() byte {
	if p.pos < len(p.s) {
		return p.s[p.pos]
	}
	return 0
}

func (p *inputParser) ws() {
	for p.pos < len(p.s) {
		switch p.s[p.pos] {
		case ' ', '\t', '\n', '\r':
			p.pos++
		default:
			return
		}
	}
}

func (p *inputParser) unexpected() error {
	if p.pos >= len(p.s) {
		return invalidInput(inputInvalidJSON, "unexpected end of the text")
	}
	return invalidInput(inputInvalidJSON, "unexpected "+strconv.QuoteRune(rune(p.s[p.pos]))+" at byte "+strconv.Itoa(p.pos))
}

// value reads a value: a scalar, or a non-empty array or object it opens
// (its first member not read yet).
func (p *inputParser) value() (*inputNode, error) {
	switch c := p.peek(); {
	case c == '{' || c == '[':
		p.pos++
		p.ws()
		if c == '{' && p.peek() == '}' {
			p.pos++
			return &inputNode{text: "{}"}, nil
		}
		if c == '[' && p.peek() == ']' {
			p.pos++
			return &inputNode{text: "[]"}, nil
		}
		n := &inputNode{open: c}
		if c == '{' {
			n.seen = map[string]struct{}{}
		}
		return n, nil
	case c == '"':
		s, err := p.str()
		if err != nil {
			return nil, err
		}
		var b bytes.Buffer
		writeJSString(&b, s)
		return &inputNode{text: b.String()}, nil
	case c == '-' || c >= '0' && c <= '9':
		n, err := p.number()
		return &inputNode{text: n}, err
	default:
		for _, lit := range [...]string{"true", "false", "null"} {
			if bytes.HasPrefix(p.s[p.pos:], []byte(lit)) {
				p.pos += len(lit)
				return &inputNode{text: lit}, nil
			}
		}
		return nil, p.unexpected()
	}
}

// member reads an object's key and the colon after it.
func (p *inputParser) member(f *inputNode) error {
	if p.peek() != '"' {
		return p.unexpected()
	}
	k, err := p.str()
	if err != nil {
		return err
	}
	if _, dup := f.seen[k]; dup {
		return invalidInput(inputDuplicateKey, "key "+strconv.Quote(k)+" twice")
	}
	f.seen[k] = struct{}{}
	f.keys = append(f.keys, k)
	p.ws()
	if p.peek() != ':' {
		return p.unexpected()
	}
	p.pos++
	p.ws()
	return nil
}

// str reads a string, its escapes decoded.
func (p *inputParser) str() (string, error) {
	p.pos++ // "
	var b strings.Builder
	for {
		start := p.pos
		for p.pos < len(p.s) && p.s[p.pos] != '"' && p.s[p.pos] != '\\' && p.s[p.pos] >= 0x20 {
			p.pos++
		}
		b.Write(p.s[start:p.pos])
		if p.pos >= len(p.s) {
			return "", invalidInput(inputInvalidJSON, "unterminated string")
		}
		switch c := p.s[p.pos]; {
		case c == '"':
			p.pos++
			return b.String(), nil
		case c < 0x20:
			return "", invalidInput(inputInvalidJSON, "control character in a string at byte "+strconv.Itoa(p.pos))
		}
		// A backslash.
		p.pos++
		if p.pos >= len(p.s) {
			return "", invalidInput(inputInvalidJSON, "unterminated string")
		}
		e := p.s[p.pos]
		p.pos++
		switch e {
		case '"', '\\', '/':
			b.WriteByte(e)
		case 'b':
			b.WriteByte('\b')
		case 'f':
			b.WriteByte('\f')
		case 'n':
			b.WriteByte('\n')
		case 'r':
			b.WriteByte('\r')
		case 't':
			b.WriteByte('\t')
		case 'u':
			u, ok := p.hex4(p.pos)
			if !ok {
				return "", invalidInput(inputInvalidJSON, "bad \\u escape at byte "+strconv.Itoa(p.pos-2))
			}
			p.pos += 4
			switch {
			case u >= 0xd800 && u <= 0xdbff:
				// A pair is \uD8xx\uDCxx: anything else after the high half
				// leaves it alone.
				lo, ok := p.hex4(p.pos + 2)
				if !ok || p.pos+1 >= len(p.s) || p.s[p.pos] != '\\' || p.s[p.pos+1] != 'u' || lo < 0xdc00 || lo > 0xdfff {
					return "", invalidInput(inputLoneSurrogate, "\\u"+strconv.FormatUint(uint64(u), 16)+" not followed by a low surrogate")
				}
				p.pos += 6
				b.WriteRune(rune((u-0xd800)<<10|(lo-0xdc00)) + 0x10000)
			case u >= 0xdc00 && u <= 0xdfff:
				return "", invalidInput(inputLoneSurrogate, "\\u"+strconv.FormatUint(uint64(u), 16)+" not after a high surrogate")
			default:
				b.WriteRune(rune(u))
			}
		default:
			return "", invalidInput(inputInvalidJSON, "bad escape at byte "+strconv.Itoa(p.pos-2))
		}
	}
}

// hex4 is the value of the four hex digits at i, if there are four.
func (p *inputParser) hex4(i int) (uint32, bool) {
	if i < 0 || i+4 > len(p.s) {
		return 0, false
	}
	var u uint32
	for _, c := range p.s[i : i+4] {
		switch {
		case c >= '0' && c <= '9':
			u = u<<4 | uint32(c-'0')
		case c >= 'a' && c <= 'f':
			u = u<<4 | uint32(c-'a'+10)
		case c >= 'A' && c <= 'F':
			u = u<<4 | uint32(c-'A'+10)
		default:
			return 0, false
		}
	}
	return u, true
}

func (p *inputParser) digits() int {
	start := p.pos
	for p.pos < len(p.s) && p.s[p.pos] >= '0' && p.s[p.pos] <= '9' {
		p.pos++
	}
	return p.pos - start
}

// number reads a number (JSON's grammar) and writes its exact value.
func (p *inputParser) number() (string, error) {
	neg := p.peek() == '-'
	if neg {
		p.pos++
	}
	start := p.pos
	switch c := p.peek(); {
	case c == '0':
		p.pos++
	case c >= '1' && c <= '9':
		p.digits()
	default:
		return "", p.unexpected()
	}
	whole := string(p.s[start:p.pos])
	frac := ""
	if p.peek() == '.' {
		p.pos++
		fs := p.pos
		if p.digits() == 0 {
			return "", p.unexpected()
		}
		frac = string(p.s[fs:p.pos])
	}
	var exp int64
	if c := p.peek(); c == 'e' || c == 'E' {
		p.pos++
		eneg := false
		if c := p.peek(); c == '+' || c == '-' {
			eneg = c == '-'
			p.pos++
		}
		es := p.pos
		if p.digits() == 0 {
			return "", p.unexpected()
		}
		exp = exponentValue(string(p.s[es:p.pos]))
		if eneg {
			exp = -exp
		}
	}
	return decimalForm(neg, whole+frac, exp-int64(len(frac)))
}

// exponentValue is a written exponent's value, held at 10^17 when it is
// larger: no text is long enough for its fraction or trailing zeros to
// bring that back within ±10^15.
func exponentValue(ds string) int64 {
	ds = strings.TrimLeft(ds, "0")
	if len(ds) > 17 {
		return 100_000_000_000_000_000
	}
	if ds == "" {
		return 0
	}
	n, _ := strconv.ParseInt(ds, 10, 64)
	return n
}

// decimalForm writes the value digits×10^exp (digits a run of decimal
// digits) as c×10^e, c without leading or trailing zeros.
func decimalForm(neg bool, digits string, exp int64) (string, error) {
	digits = strings.TrimLeft(digits, "0")
	if digits == "" {
		return "0", nil
	}
	end := len(digits)
	for digits[end-1] == '0' {
		end--
	}
	exp += int64(len(digits) - end)
	digits = digits[:end]
	if exp > maxInputExponent || exp < -maxInputExponent {
		return "", invalidInput(inputExponentTooLarge, "the exponent of "+digits+"e"+strconv.FormatInt(exp, 10)+" is beyond ±10^15")
	}
	var b strings.Builder
	if neg {
		b.WriteByte('-')
	}
	b.WriteString(digits)
	if exp != 0 {
		b.WriteByte('e')
		b.WriteString(strconv.FormatInt(exp, 10))
	}
	return b.String(), nil
}
