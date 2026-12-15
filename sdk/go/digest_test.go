package kairo

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand/v2"
	"os"
	"slices"
	"strconv"
	"strings"
	"testing"
)

// The digests every SDK makes of the inputs in sdk/testdata/digests.jsonl
// (ADR 0099, decision 6): the canonical form and digest of each input, or
// the kind of error that rejects it.
func TestInputDigestsMatchTestdata(t *testing.T) {
	f, err := os.Open("../testdata/digests.jsonl")
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	sc := bufio.NewScanner(f)
	valid, rejected := 0, 0
	for sc.Scan() {
		var c struct {
			Kind, Name, Input, Canonical, Digest, Error string
			Destination                                 *string
		}
		if err := json.Unmarshal(sc.Bytes(), &c); err != nil {
			t.Fatal(err)
		}
		canon, err := canonicalInput([]byte(c.Input))
		if c.Error != "" {
			rejected++
			if got := inputErrorKind(err); got != c.Error {
				t.Errorf("canonicalInput(%q) = %q, %v; want error %s", c.Input, canon, err, c.Error)
			}
			continue
		}
		valid++
		if err != nil || canon != c.Canonical {
			t.Errorf("canonicalInput(%q) = %q, %v; want %q", c.Input, canon, err, c.Canonical)
			continue
		}
		if d, err := inputDigest(c.Kind, c.Name, c.Destination, []byte(c.Input)); err != nil || d != c.Digest {
			t.Errorf("inputDigest(%q, %q, %v, %q) = %s, %v; want %s", c.Kind, c.Name, c.Destination, c.Input, d, err, c.Digest)
		}
	}
	if err := sc.Err(); err != nil {
		t.Fatal(err)
	}
	if valid < 100 || rejected < 50 {
		t.Fatalf("%d valid and %d rejected cases", valid, rejected)
	}
}

func inputErrorKind(err error) string {
	var ie *inputError
	if errors.As(err, &ie) {
		return ie.Kind
	}
	if err != nil {
		return "not an inputError: " + err.Error()
	}
	return ""
}

// Only the byte form of an input can be other than Unicode text.
func TestCanonicalInputRejectsInvalidUTF8(t *testing.T) {
	for _, in := range []string{"\"\xff\"", "\"\xed\xa0\x80\"", "1\xc3"} {
		if _, err := canonicalInput([]byte(in)); inputErrorKind(err) != inputInvalidJSON {
			t.Errorf("canonicalInput(%q): %v", in, err)
		}
	}
}

// The parser keeps its own stack: nesting does not run out of one.
func TestCanonicalInputDeepNesting(t *testing.T) {
	const n = 100_000
	in := strings.Repeat(`{"a":[`, n) + "1.0" + strings.Repeat("]}", n)
	want := strings.Repeat(`{"a":[`, n) + "1" + strings.Repeat("]}", n)
	if got, err := canonicalInput([]byte(in)); err != nil || got != want {
		t.Fatalf("%d levels: %v", n, err)
	}
}

// Properties, on JSON values made from a fixed seed: the canonical form is
// the value's (written out from the value itself), canonicalizing it again
// changes nothing, any writing of the value has the same digest, and an
// integer beyond 2^53 one apart has another.
func TestCanonicalInputProperties(t *testing.T) {
	r := rand.New(rand.NewPCG(20261215, 99))
	for i := range 2000 {
		v := genJSON(r, 0)
		want := v.canonical()
		a, b := v.write(r), v.write(r)
		ca, err := canonicalInput([]byte(a))
		if err != nil || ca != want {
			t.Fatalf("case %d: canonicalInput(%q) = %q, %v; want %q", i, a, ca, err, want)
		}
		if again, err := canonicalInput([]byte(ca)); err != nil || again != ca {
			t.Fatalf("case %d: canonicalInput(%q) = %q, %v: not idempotent", i, ca, again, err)
		}
		if !json.Valid([]byte(ca)) {
			t.Fatalf("case %d: %q is not JSON", i, ca)
		}
		da, _ := inputDigest("workflow", "w", nil, []byte(a))
		db, err := inputDigest("workflow", "w", nil, []byte(b))
		if err != nil || da != db {
			t.Fatalf("case %d: %q and %q: digests %s and %s (%v)", i, a, b, da, db, err)
		}
	}
	for i := range 500 {
		n := genBigInt(r)
		m := incDecimal(n)
		dn, _ := inputDigest("workflow", "w", nil, []byte(n))
		dm, _ := inputDigest("workflow", "w", nil, []byte(m))
		if dn == dm {
			t.Fatalf("case %d: %s and %s: the same digest", i, n, m)
		}
		sign, abs := "", n
		if n[0] == '-' {
			sign, abs = "-", n[1:]
		}
		for _, same := range []string{n + ".0", n + "e0", n + "0e-1", sign + "0." + abs + "e" + strconv.Itoa(len(abs))} {
			if d, err := inputDigest("workflow", "w", nil, []byte(same)); err != nil || d != dn {
				t.Fatalf("case %d: %s and %s: digests differ (%v)", i, n, same, err)
			}
		}
	}
}

// The request is part of the digest, its strings unambiguous: requests
// made of the same characters, split otherwise or with a NUL inside, a
// destination or none, have other digests.
func TestInputDigestRequests(t *testing.T) {
	r := rand.New(rand.NewPCG(20261215, 7))
	pool := []rune{'a', 'b', 0, '/', '"', '\\', 0x1f600}
	type request struct {
		kind, name string
		dest       *string
	}
	seen := map[string]request{}
	for range 3000 {
		q := request{kind: genString(r, pool, 3), name: genString(r, pool, 3)}
		if r.IntN(2) == 0 {
			d := genString(r, pool, 2)
			q.dest = &d
		}
		d := digestOf(q.kind, q.name, q.dest, "1")
		if p, ok := seen[d]; ok && (p.kind != q.kind || p.name != q.name || (p.dest == nil) != (q.dest == nil) || p.dest != nil && *p.dest != *q.dest) {
			t.Fatalf("%+v and %+v: the same digest", p, q)
		}
		seen[d] = q
	}
}

// TestInputDigestDriver computes the cases scripts/qualification/sdk-digests.sh
// writes (KAIRO_DIGEST_CASES) into KAIRO_DIGEST_OUT, for the SDKs to compare.
func TestInputDigestDriver(t *testing.T) {
	in, out := os.Getenv("KAIRO_DIGEST_CASES"), os.Getenv("KAIRO_DIGEST_OUT")
	if in == "" || out == "" {
		t.Skip("KAIRO_DIGEST_CASES and KAIRO_DIGEST_OUT are for scripts/qualification/sdk-digests.sh")
	}
	f, err := os.Open(in)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	var w bytes.Buffer
	sc := bufio.NewScanner(f)
	sc.Buffer(nil, 64<<20)
	for sc.Scan() {
		var c struct {
			Kind, Name, Input string
			Destination       *string
		}
		if err := json.Unmarshal(sc.Bytes(), &c); err != nil {
			t.Fatal(err)
		}
		canon, err := canonicalInput([]byte(c.Input))
		if err != nil {
			fmt.Fprintf(&w, "error %s\n", inputErrorKind(err))
			continue
		}
		fmt.Fprintf(&w, "ok %s %s\n", digestOf(c.Kind, c.Name, c.Destination, canon), canon)
	}
	if err := sc.Err(); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(out, w.Bytes(), 0o644); err != nil {
		t.Fatal(err)
	}
}

// jsonValue is a JSON value for the properties: numbers as c×10^e (digits
// without leading or trailing zeros, or "0"), strings as code points.
type jsonValue struct {
	kind   byte // 'n' null, 't' true, 'f' false, 'd' number, 's' string, 'a' array, 'o' object
	neg    bool
	digits string
	exp    int64
	s      string
	items  []jsonValue
	keys   []string
}

var (
	genRunes = []rune{'a', 'B', 'z', '0', ' ', '"', '\\', '/', 0, 1, 0x1f, '\b', '\n', '\t', 0x7f,
		'é', 0x2028, 0xe000, 0xff61, 0xffff, 0x1f600, 0x10000, 0x10ffff}
	genKeyRunes = []rune{'a', 'b', 'B', 'é', 0xe000, 0xff61, 0x1f600, 0x10ffff}
)

func genJSON(r *rand.Rand, depth int) jsonValue {
	k := r.IntN(10)
	if depth >= 3 && k >= 8 {
		k = r.IntN(8)
	}
	switch k {
	case 0:
		return jsonValue{kind: 'n'}
	case 1:
		return jsonValue{kind: "tf"[r.IntN(2)]}
	case 2, 3, 4:
		return genNumber(r)
	case 5, 6, 7:
		return jsonValue{kind: 's', s: genString(r, genRunes, 6)}
	case 8:
		v := jsonValue{kind: 'a'}
		for range r.IntN(5) {
			v.items = append(v.items, genJSON(r, depth+1))
		}
		return v
	default:
		v := jsonValue{kind: 'o'}
		for range r.IntN(5) {
			key := genString(r, genKeyRunes, 3)
			if slices.Contains(v.keys, key) {
				continue
			}
			v.keys = append(v.keys, key)
			v.items = append(v.items, genJSON(r, depth+1))
		}
		return v
	}
}

func genNumber(r *rand.Rand) jsonValue {
	if r.IntN(12) == 0 {
		return jsonValue{kind: 'd', digits: "0"}
	}
	v := jsonValue{kind: 'd', neg: r.IntN(3) == 0}
	switch r.IntN(4) {
	case 0:
		v.digits = strconv.Itoa(1 + r.IntN(999))
	default:
		v.digits = genDigits(r, 1+r.IntN(25))
	}
	v.digits = strings.TrimRight(v.digits, "0")
	switch r.IntN(5) {
	case 0, 1:
	case 2:
		v.exp = int64(r.IntN(41) - 20)
	case 3:
		v.exp = int64(r.IntN(801) - 400)
	default:
		v.exp = maxInputExponent - int64(r.IntN(4))
		if r.IntN(2) == 0 {
			v.exp = -v.exp
		}
	}
	return v
}

// genDigits is n digits, the first not 0.
func genDigits(r *rand.Rand, n int) string {
	b := []byte{byte('1' + r.IntN(9))}
	for len(b) < n {
		b = append(b, byte('0'+r.IntN(10)))
	}
	return string(b)
}

func genString(r *rand.Rand, pool []rune, max int) string {
	var b strings.Builder
	for range r.IntN(max + 1) {
		b.WriteRune(pool[r.IntN(len(pool))])
	}
	return b.String()
}

func genBigInt(r *rand.Rand) string {
	n := genDigits(r, 17+r.IntN(24))
	if r.IntN(2) == 0 {
		return "-" + n
	}
	return n
}

// incDecimal is the integer n (decimal, maybe negative) one further from 0.
func incDecimal(n string) string {
	neg := strings.HasPrefix(n, "-")
	b := []byte(strings.TrimPrefix(n, "-"))
	i := len(b) - 1
	for ; i >= 0 && b[i] == '9'; i-- {
		b[i] = '0'
	}
	if i < 0 {
		b = append([]byte{'1'}, b...)
	} else {
		b[i]++
	}
	if neg {
		return "-" + string(b)
	}
	return string(b)
}

// canonical is the value's canonical form, from the value itself.
func (v jsonValue) canonical() string {
	switch v.kind {
	case 'n':
		return "null"
	case 't':
		return "true"
	case 'f':
		return "false"
	case 'd':
		if v.digits == "0" {
			return "0"
		}
		s := v.digits
		if v.neg {
			s = "-" + s
		}
		if v.exp != 0 {
			s += "e" + strconv.FormatInt(v.exp, 10)
		}
		return s
	case 's':
		var b bytes.Buffer
		writeJSString(&b, v.s)
		return b.String()
	case 'a':
		parts := make([]string, len(v.items))
		for i, e := range v.items {
			parts[i] = e.canonical()
		}
		return "[" + strings.Join(parts, ",") + "]"
	}
	idx := make([]int, len(v.keys))
	for i := range idx {
		idx[i] = i
	}
	slices.SortFunc(idx, func(a, b int) int {
		if lessUTF16(v.keys[a], v.keys[b]) {
			return -1
		}
		if lessUTF16(v.keys[b], v.keys[a]) {
			return 1
		}
		return 0
	})
	var b bytes.Buffer
	b.WriteByte('{')
	for i, j := range idx {
		if i > 0 {
			b.WriteByte(',')
		}
		writeJSString(&b, v.keys[j])
		b.WriteByte(':')
		b.WriteString(v.items[j].canonical())
	}
	b.WriteByte('}')
	return b.String()
}

// write is one of the ways to write the value: whitespace, member order,
// escapes, and where a number's point and exponent go.
func (v jsonValue) write(r *rand.Rand) string {
	var b strings.Builder
	v.writeTo(&b, r)
	ws(&b, r)
	return b.String()
}

func ws(b *strings.Builder, r *rand.Rand) {
	for r.IntN(4) == 0 {
		b.WriteByte(" \t\n\r"[r.IntN(4)])
	}
}

func (v jsonValue) writeTo(b *strings.Builder, r *rand.Rand) {
	ws(b, r)
	switch v.kind {
	case 'n':
		b.WriteString("null")
	case 't':
		b.WriteString("true")
	case 'f':
		b.WriteString("false")
	case 'd':
		b.WriteString(writeNumber(r, v))
	case 's':
		writeString(b, r, v.s)
	case 'a':
		b.WriteByte('[')
		for i, e := range v.items {
			if i > 0 {
				b.WriteByte(',')
			}
			e.writeTo(b, r)
			ws(b, r)
		}
		if len(v.items) == 0 {
			ws(b, r)
		}
		b.WriteByte(']')
	default:
		b.WriteByte('{')
		order := r.Perm(len(v.keys))
		for i, j := range order {
			if i > 0 {
				b.WriteByte(',')
			}
			ws(b, r)
			writeString(b, r, v.keys[j])
			ws(b, r)
			b.WriteByte(':')
			v.items[j].writeTo(b, r)
			ws(b, r)
		}
		if len(order) == 0 {
			ws(b, r)
		}
		b.WriteByte('}')
	}
}

func writeNumber(r *rand.Rand, v jsonValue) string {
	if v.digits == "0" {
		return [...]string{"0", "-0", "0.0", "0e5", "-0.000E-3", "0E+0"}[r.IntN(6)]
	}
	zeros := r.IntN(4)
	d := v.digits + strings.Repeat("0", zeros)
	e := v.exp - int64(zeros)
	frac := r.IntN(len(d) + 3)
	e += int64(frac)
	var s string
	if frac >= len(d) {
		s = "0." + strings.Repeat("0", frac-len(d)) + d
	} else if frac > 0 {
		s = d[:len(d)-frac] + "." + d[len(d)-frac:]
	} else {
		s = d
	}
	if v.neg {
		s = "-" + s
	}
	if e != 0 || r.IntN(3) == 0 {
		s += [...]string{"e", "E"}[r.IntN(2)]
		switch {
		case e < 0:
			s += "-"
		case r.IntN(2) == 0:
			s += "+"
		}
		abs := e
		if abs < 0 {
			abs = -abs
		}
		s += strings.Repeat("0", r.IntN(3)) + strconv.FormatInt(abs, 10)
	}
	return s
}

func writeString(b *strings.Builder, r *rand.Rand, s string) {
	hex4 := func(u rune) string {
		h := fmt.Sprintf(`\u%04x`, u)
		if r.IntN(2) == 0 {
			h = `\u` + strings.ToUpper(h[2:])
		}
		return h
	}
	b.WriteByte('"')
	for _, c := range s {
		short := map[rune]string{'"': `\"`, '\\': `\\`, '\b': `\b`, '\f': `\f`, '\n': `\n`, '\r': `\r`, '\t': `\t`}[c]
		switch {
		case short != "" && r.IntN(3) > 0:
			b.WriteString(short)
		case c < 0x20 || c == '"' || c == '\\' || r.IntN(5) == 0:
			if c >= 0x10000 {
				c -= 0x10000
				b.WriteString(hex4(0xd800 + c>>10))
				b.WriteString(hex4(0xdc00 + c&0x3ff))
			} else {
				b.WriteString(hex4(c))
			}
		case c == '/' && r.IntN(2) == 0:
			b.WriteString(`\/`)
		default:
			b.WriteRune(c)
		}
	}
	b.WriteByte('"')
}
