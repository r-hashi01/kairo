// Package inputdigest is the input digest of a run or a call written as code
// (ADR 0099, decisions 3 and 6): the canonical form of its input, read from
// the JSON text so that no number is rounded, and the digest of the request
// it was made for. The SDKs and kairod (ADR 0102) derive it alike;
// sdk/testdata/digests.jsonl is the answer every implementation gives.
package inputdigest

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"slices"
	"strconv"
	"strings"
	"unicode/utf16"
	"unicode/utf8"
)

// The kinds of Error: the same names in every SDK
// (sdk/testdata/digests.jsonl).
const (
	InvalidJSON        = "invalid_json"          // not JSON text (trailing data, a malformed number, a bad escape, ...)
	DuplicateKey       = "duplicate_key"         // an object has a key twice (after escapes are decoded)
	LoneSurrogate      = "lone_surrogate"        // a \uXXXX escape of a surrogate not in a pair
	ExponentOutOfRange = "exponent_out_of_range" // a number c×10^e with |e| > 10^15
	RequestNotUnicode  = "request_not_unicode"   // kind, name or destination is not Unicode text (bytes not UTF-8, a surrogate)
)

// MaxExponent bounds e in a number's canonical form c×10^e.
const MaxExponent = 1_000_000_000_000_000

// Error is why an input has no digest (ADR 0099, decisions 3 and 6):
// its JSON text has no canonical form, or the request is not Unicode text.
// Kind is one of the names above.
type Error struct {
	Kind   string
	Detail string
}

func (e *Error) Error() string {
	if e.Kind == RequestNotUnicode {
		return "kairo: request is not Unicode text (" + e.Kind + "): " + e.Detail
	}
	return "kairo: input is not canonical JSON (" + e.Kind + "): " + e.Detail
}

func invalidInput(kind, detail string) error { return &Error{Kind: kind, Detail: detail} }

// Digest is the digest a run or a call keeps of its input (ADR 0099,
// decision 6): sha256 of the JSON array [kind,name,destination,canonical]
// (Of), in lowercase hex. kind is "workflow" (a run of a workflow, at
// the top or a child: name is the workflow's), "action" (a call: name is
// the action's, destination its destination or nil) or "wait" (name is the
// wait's); destination is nil but for an action with one. It is not a call's
// id (callID), which hashes the input's float64 canonical form.
//
// The request is checked before the input: kind, name and destination that
// are not Unicode text are request_not_unicode whatever the input.
func Digest(kind, name string, destination *string, text []byte) (string, error) {
	if err := CheckRequest(kind, name, destination); err != nil {
		return "", err
	}
	canon, err := Canonical(text)
	if err != nil {
		return "", err
	}
	return Of(kind, name, destination, canon)
}

// CheckRequest rejects kind, name and destination that are not Unicode text:
// bytes that are not UTF-8 (a surrogate encoded among them) have no UTF-16
// form to write as JSON.stringify does, and would otherwise be written as
// U+FFFD, the same as a name that has U+FFFD itself. Every SDK rejects them
// with the same kind (a TypeScript or Python string with a surrogate not in
// a pair; a Rust &str cannot hold one).
func CheckRequest(kind, name string, destination *string) error {
	for _, f := range [...]struct {
		field string
		s     *string
	}{{"kind", &kind}, {"name", &name}, {"destination", destination}} {
		if f.s != nil && !utf8.ValidString(*f.s) {
			return invalidInput(RequestNotUnicode, f.field+" "+strconv.Quote(*f.s)+" is not UTF-8")
		}
	}
	return nil
}

// Of is the digest of an input already in canonical form: the array's
// strings as JSON.stringify writes them (a NUL as \u0000), so that no two
// requests are the same text. A request that is not Unicode text is an
// error (CheckRequest).
func Of(kind, name string, destination *string, canon string) (string, error) {
	if err := CheckRequest(kind, name, destination); err != nil {
		return "", err
	}
	var b bytes.Buffer
	b.Grow(len(kind) + len(name) + len(canon) + 16)
	b.WriteByte('[')
	WriteJSString(&b, kind)
	b.WriteByte(',')
	WriteJSString(&b, name)
	b.WriteByte(',')
	if destination == nil {
		b.WriteString("null")
	} else {
		WriteJSString(&b, *destination)
	}
	b.WriteByte(',')
	b.WriteString(canon)
	b.WriteByte(']')
	h := sha256.Sum256(b.Bytes())
	return hex.EncodeToString(h[:]), nil
}

// Canonical is JSON text in the form inputs are compared in (ADR 0099,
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
// (Error). The parser keeps its own stack: no nesting is too deep.
func Canonical(text []byte) (string, error) {
	if !utf8.Valid(text) {
		return "", invalidInput(InvalidJSON, "not UTF-8")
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
					return "", invalidInput(InvalidJSON, "data after the value at byte "+strconv.Itoa(p.pos))
				}
				var b bytes.Buffer
				b.Grow(len(p.s)) // the canonical form is about as long as the text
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
		case LessUTF16(ka, kb):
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
			WriteJSString(b, cur.keys[top.i])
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
		return invalidInput(InvalidJSON, "unexpected end of the text")
	}
	return invalidInput(InvalidJSON, "unexpected "+strconv.QuoteRune(rune(p.s[p.pos]))+" at byte "+strconv.Itoa(p.pos))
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
		b.Grow(len(s) + 2) // its text and quotes, unless it has escapes
		WriteJSString(&b, s)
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
		return invalidInput(DuplicateKey, "key "+strconv.Quote(k)+" twice")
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
	start := p.pos
	p.plain()
	if p.pos < len(p.s) && p.s[p.pos] == '"' {
		// Nothing escaped: the string is its text.
		p.pos++
		return string(p.s[start : p.pos-1]), nil
	}
	var b strings.Builder
	b.Write(p.s[start:p.pos])
	for {
		if p.pos >= len(p.s) {
			return "", invalidInput(InvalidJSON, "unterminated string")
		}
		switch c := p.s[p.pos]; {
		case c == '"':
			p.pos++
			return b.String(), nil
		case c < 0x20:
			return "", invalidInput(InvalidJSON, "control character in a string at byte "+strconv.Itoa(p.pos))
		}
		// A backslash.
		p.pos++
		if p.pos >= len(p.s) {
			return "", invalidInput(InvalidJSON, "unterminated string")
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
				return "", invalidInput(InvalidJSON, "bad \\u escape at byte "+strconv.Itoa(p.pos-2))
			}
			p.pos += 4
			switch {
			case u >= 0xd800 && u <= 0xdbff:
				// A pair is \uD8xx\uDCxx: anything else after the high half
				// leaves it alone.
				lo, ok := p.hex4(p.pos + 2)
				if !ok || p.pos+1 >= len(p.s) || p.s[p.pos] != '\\' || p.s[p.pos+1] != 'u' || lo < 0xdc00 || lo > 0xdfff {
					return "", invalidInput(LoneSurrogate, "\\u"+strconv.FormatUint(uint64(u), 16)+" not followed by a low surrogate")
				}
				p.pos += 6
				b.WriteRune(rune((u-0xd800)<<10|(lo-0xdc00)) + 0x10000)
			case u >= 0xdc00 && u <= 0xdfff:
				return "", invalidInput(LoneSurrogate, "\\u"+strconv.FormatUint(uint64(u), 16)+" not after a high surrogate")
			default:
				b.WriteRune(rune(u))
			}
		default:
			return "", invalidInput(InvalidJSON, "bad escape at byte "+strconv.Itoa(p.pos-2))
		}
		start := p.pos
		p.plain()
		b.Write(p.s[start:p.pos])
	}
}

// plain moves past the text of a string up to its end, an escape or a
// control character: what the string has as it is written.
func (p *inputParser) plain() {
	for p.pos < len(p.s) && p.s[p.pos] != '"' && p.s[p.pos] != '\\' && p.s[p.pos] >= 0x20 {
		p.pos++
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
	if exp > MaxExponent || exp < -MaxExponent {
		return "", invalidInput(ExponentOutOfRange, "the exponent of "+digits+"e"+strconv.FormatInt(exp, 10)+" is beyond ±10^15")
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

// WriteJSString writes s as JSON.stringify does: only ", \ and control
// characters are escaped (not <, >, & or U+2028/U+2029, as encoding/json
// would).
func WriteJSString(b *bytes.Buffer, s string) {
	const hexd = "0123456789abcdef"
	b.WriteByte('"')
	start := 0 // s[start:i] is written as it is
	for i := 0; i < len(s); {
		c := s[i]
		if c >= utf8.RuneSelf {
			r, n := utf8.DecodeRuneInString(s[i:])
			if r != utf8.RuneError || n > 1 {
				i += n
				continue
			}
			// A byte that is not UTF-8 is written as U+FFFD, as ranging
			// over s gives it.
			b.WriteString(s[start:i])
			b.WriteRune(utf8.RuneError)
			i++
			start = i
			continue
		}
		if c >= 0x20 && c != '"' && c != '\\' {
			i++
			continue
		}
		b.WriteString(s[start:i])
		switch c {
		case '"':
			b.WriteString(`\"`)
		case '\\':
			b.WriteString(`\\`)
		case '\b':
			b.WriteString(`\b`)
		case '\f':
			b.WriteString(`\f`)
		case '\n':
			b.WriteString(`\n`)
		case '\r':
			b.WriteString(`\r`)
		case '\t':
			b.WriteString(`\t`)
		default:
			b.WriteString(`\u00`)
			b.WriteByte(hexd[c>>4])
			b.WriteByte(hexd[c&0xf])
		}
		i++
		start = i
	}
	b.WriteString(s[start:])
	b.WriteByte('"')
}

// LessUTF16 orders strings by their UTF-16 code units, as JavaScript sorts
// object keys.
func LessUTF16(a, b string) bool {
	ua, ub := utf16.Encode([]rune(a)), utf16.Encode([]rune(b))
	for i := 0; i < len(ua) && i < len(ub); i++ {
		if ua[i] != ub[i] {
			return ua[i] < ub[i]
		}
	}
	return len(ua) < len(ub)
}
