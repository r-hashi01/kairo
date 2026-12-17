package kairo

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"github.com/r-hashi01/kairo/internal/inputdigest"
	"sort"
	"strconv"
)

// canonical is v as JSON with object keys sorted, byte for byte what the
// TypeScript SDK's canonical makes of the same value (JSON.stringify of
// each leaf, keys in JavaScript's sort order): equal values, equal text,
// in every SDK (ADR 0058).
func canonical(v any) (string, error) {
	raw, err := json.Marshal(v)
	if err != nil {
		return "", err
	}
	return canonicalText(raw)
}

// canonicalText is canonical of the value JSON text raw is: of the text a
// call's input was made once into, so that its id is of the text its row
// keeps and its handler gets (ADR 0099).
func canonicalText(raw []byte) (string, error) {
	var x any
	if err := json.Unmarshal(raw, &x); err != nil {
		return "", err
	}
	var b bytes.Buffer
	writeCanonical(&b, x)
	return b.String(), nil
}

func writeCanonical(b *bytes.Buffer, v any) {
	switch x := v.(type) {
	case nil:
		b.WriteString("null")
	case bool:
		b.WriteString(strconv.FormatBool(x))
	case float64:
		// encoding/json formats numbers as JavaScript does (ES6 shortest
		// round trip; exponent beyond 1e21 and under 1e-6), except -0.
		if x == 0 {
			b.WriteString("0")
			return
		}
		n, _ := json.Marshal(x)
		b.Write(n)
	case string:
		writeJSString(b, x)
	case []any:
		b.WriteByte('[')
		for i, e := range x {
			if i > 0 {
				b.WriteByte(',')
			}
			writeCanonical(b, e)
		}
		b.WriteByte(']')
	case map[string]any:
		keys := make([]string, 0, len(x))
		for k := range x {
			keys = append(keys, k)
		}
		// JavaScript's default sort: by UTF-16 code units.
		sort.Slice(keys, func(i, j int) bool { return lessUTF16(keys[i], keys[j]) })
		b.WriteByte('{')
		for i, k := range keys {
			if i > 0 {
				b.WriteByte(',')
			}
			writeJSString(b, k)
			b.WriteByte(':')
			writeCanonical(b, x[k])
		}
		b.WriteByte('}')
	default:
		panic(fmt.Sprintf("kairo: canonical: unexpected %T", v))
	}
}

// writeJSString writes s as JSON.stringify does (inputdigest.WriteJSString).
func writeJSString(b *bytes.Buffer, s string) { inputdigest.WriteJSString(b, s) }

// lessUTF16 orders strings by UTF-16 code units (inputdigest.LessUTF16).
func lessUTF16(a, b string) bool { return inputdigest.LessUTF16(a, b) }

// callID is a call's run id (ADR 0049): the workflow's id, a hash of the
// call's kind and input, and how many such calls came before.
func callID(workflow, kind, canon string, n int) string {
	h := sha256.Sum256([]byte(kind + "\x00" + canon))
	return workflow + "/" + hex.EncodeToString(h[:])[:24] + "." + strconv.Itoa(n)
}
