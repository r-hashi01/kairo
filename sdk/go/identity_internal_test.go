package kairo

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func mustRequest(t *testing.T, kind, name string, dest *string, in string) *request {
	t.Helper()
	q, err := newRequest(kind, name, dest, []byte(in))
	if err != nil {
		t.Fatal(err)
	}
	return q
}

func ptr(s string) *string { return &s }

// waitCondition waits until cond holds (a deadline only against a hang).
func waitCondition(t *testing.T, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatal("condition not reached")
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// verifyRequest decides a request found against a run's row (ADR 0099):
// by the row's digest; a row without one (written before it) by the input
// it keeps; a malformed digest, or such a row's input unreadable, cannot be
// checked.
func TestVerifyRequest(t *testing.T) {
	form := func(digest string) int {
		if digest == "" {
			return 0
		}
		return inputDigestVersion
	}
	wf := func(name, in, digest string) *RunRow {
		return &RunRow{Plan: planWorkflow, Workflow: name, Input: json.RawMessage(`{"input":` + in + `,"version":"v1","workflow":"` + name + `"}`), InputDigestVersion: form(digest), InputDigest: digest}
	}
	call := func(action, input, digest string) *RunRow {
		return &RunRow{Plan: planCall + action, Input: json.RawMessage(input), InputDigestVersion: form(digest), InputDigest: digest}
	}
	withForm := func(r *RunRow, version int, digest string) *RunRow {
		r.InputDigestVersion, r.InputDigest = version, digest
		return r
	}
	order := mustRequest(t, requestWorkflow, "order", nil, `9007199254740992`)
	order2 := mustRequest(t, requestWorkflow, "order", nil, `9007199254740993`)
	refund := mustRequest(t, requestWorkflow, "refund", nil, `9007199254740992`)
	pay := mustRequest(t, requestAction, "pay", nil, `{"a":1}`)
	payEU := mustRequest(t, requestAction, "pay", ptr("eu"), `{"a":1}`)
	wait := mustRequest(t, requestWait, "go", nil, `null`)
	for _, tc := range []struct {
		name    string
		row     *RunRow
		q       *request
		differs []string // nil: matches
		unverif bool
	}{
		{"digest same", wf("order", `9007199254740992`, order.digest), order, nil, false},
		{"digest, the version not compared", &RunRow{Plan: planWorkflow, Input: json.RawMessage(`{"input":9007199254740992,"version":"v9","workflow":"order"}`), InputDigestVersion: 1, InputDigest: order.digest}, order, nil, false},
		{"digest, another input", wf("order", `9007199254740992`, order.digest), order2, []string{"input"}, false},
		{"digest, another workflow", wf("order", `9007199254740992`, order.digest), refund, []string{"name"}, false},
		{"digest, another kind", wf("pay", `{"a":1}`, mustRequest(t, requestWorkflow, "pay", nil, `{"a":1}`).digest), pay, []string{"kind"}, false},
		{"digest, another destination", call("pay", `{"in":{"a":1}}`, pay.digest), payEU, []string{"destination"}, false},
		{"digest, of the destination", call("pay", `{"destination":"eu","in":{"a":1}}`, payEU.digest), payEU, nil, false},
		{"digest of a wait with a timeout", &RunRow{Plan: planWait + "go@5000", Input: json.RawMessage(`{"in":null}`), InputDigestVersion: 1, InputDigest: wait.digest}, wait, nil, false},
		{"legacy, the input written otherwise", wf("order", `9.007199254740992e15`, ""), order, nil, false},
		{"legacy, another input", wf("order", `9007199254740992`, ""), order2, []string{"input"}, false},
		{"legacy, another workflow and input", wf("order", `1`, ""), refund, []string{"name", "input"}, false},
		{"legacy call", call("pay", `{"in":{"a":1.0}}`, ""), pay, nil, false},
		{"legacy call, another destination", call("pay", `{"in":{"a":1}}`, ""), payEU, []string{"destination"}, false},
		{"legacy call without in (TypeScript's undefined)", call("pay", `{}`, ""), mustRequest(t, requestAction, "pay", nil, `null`), nil, false},
		{"legacy wait", &RunRow{Plan: planWait + "go", Input: json.RawMessage(`{"in":null}`)}, wait, nil, false},
		{"legacy, input not readable", call("pay", `not json`, ""), pay, nil, true},
		{"legacy workflow, no workflow input", &RunRow{Plan: planWorkflow, Workflow: "order", Input: json.RawMessage(`{"other":1}`)}, order, nil, true},
		{"legacy, input without canonical form", call("pay", `{"in":{"a":1,"a":2}}`, ""), pay, nil, true},
		{"malformed digest", wf("order", `9007199254740992`, "lost"), order, nil, true},
		{"uppercase digest", wf("order", `9007199254740992`, strings.ToUpper(order.digest)), order, nil, true},
		{"malformed digest, the same input", call("pay", `{"in":{"a":1}}`, strings.Repeat("g", 64)), pay, nil, true},
		{"form 1 without a digest", withForm(wf("order", `9007199254740992`, ""), 1, ""), order, nil, true},
		{"form 0 with a digest", withForm(wf("order", `9007199254740992`, ""), 0, order.digest), order, nil, true},
		{"an unknown form", withForm(wf("order", `9007199254740992`, ""), 2, order.digest), order, nil, true},
		{"a negative form", withForm(wf("order", `9007199254740992`, ""), -1, ""), order, nil, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := verifyRequest("r", tc.row, tc.q)
			var m *RequestMismatchError
			var u *RequestUnverifiableError
			switch {
			case tc.unverif:
				if !errors.As(err, &u) || !errors.Is(err, ErrRequestUnverifiable) || u.RunID != "r" || u.Reason == "" {
					t.Fatalf("want unverifiable: %v", err)
				}
			case tc.differs == nil:
				if err != nil {
					t.Fatalf("want a match: %v", err)
				}
			default:
				if !errors.As(err, &m) || !errors.Is(err, ErrRequestMismatch) || m.RunID != "r" || !slices.Equal(m.Differs, tc.differs) {
					t.Fatalf("want a mismatch in %v: %v", tc.differs, err)
				}
			}
		})
	}
}

// The two integers are one call id (the call-id rules are not changed, ADR
// 0049) but two digests (ADR 0099, decision 3).
func TestCallIDCollidesDigestDoesNot(t *testing.T) {
	c1, err := canonical(int64(9007199254740992))
	if err != nil {
		t.Fatal(err)
	}
	c2, err := canonical(int64(9007199254740993))
	if err != nil {
		t.Fatal(err)
	}
	if callID("w", planCall+"pay", c1, 0) != callID("w", planCall+"pay", c2, 0) {
		t.Fatal("the call ids differ: the call-id rules changed")
	}
	q1, err := callRequest(planCall+"pay", json.RawMessage("9007199254740992"), "")
	if err != nil {
		t.Fatal(err)
	}
	q2, err := callRequest(planCall+"pay", json.RawMessage("9007199254740993"), "")
	if err != nil {
		t.Fatal(err)
	}
	if q1.digest == q2.digest {
		t.Fatal("one digest for two inputs")
	}
}

// racingStore lets another process make the run of id first, between this
// transaction's read (no row) and its write, which then fails: what two
// processes starting one id at once do on PostgreSQL.
type racingStore struct {
	*MemStore
	id    string
	armed atomic.Bool
	other func()
}

func (s *racingStore) WithRun(ctx context.Context, id string, fn func(*RunRow) (*Changes, error)) error {
	if id == s.id && s.armed.CompareAndSwap(true, false) {
		s.other()
		if _, err := fn(nil); err != nil { // read before the other's commit
			return err
		}
		return errors.New("duplicate key value violates unique constraint")
	}
	return s.MemStore.WithRun(ctx, id, fn)
}

// The submission that lost the race to make a run is checked with the run
// it then finds, in a transaction of its own: refused if that run is of
// another input, not taken as its own (ADR 0099, decision 2).
func TestLosingStartIsChecked(t *testing.T) {
	for _, same := range []bool{false, true} {
		mem := NewMemStore()
		s := &racingStore{MemStore: mem, id: "same"}
		ctx := context.Background()
		open := func(store Store) *Kairo {
			k, err := Open(ctx, Options{Store: store, Mode: Suspend})
			if err != nil {
				t.Fatal(err)
			}
			Workflow(k, "hold", func(ctx *Context, in string) (string, error) { return WaitFor[string](ctx, "go") })
			if err := k.Start(ctx); err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { k.Close() })
			return k
		}
		other := open(mem)
		s.other = func() {
			if _, err := other.Submit(ctx, "hold", "first", WithID("same")); err != nil {
				t.Error(err)
			}
		}
		k := open(s)
		s.armed.Store(true)
		in := "second"
		if same {
			in = "first"
		}
		_, err := k.Submit(ctx, "hold", in, WithID("same"))
		if same {
			if err != nil {
				t.Fatalf("the same input: %v", err)
			}
			continue
		}
		var m *RequestMismatchError
		if !errors.As(err, &m) || !slices.Equal(m.Differs, []string{"input"}) {
			t.Fatalf("the losing start: %v", err)
		}
		row, err := mem.Get(ctx, "same")
		if err != nil || row == nil || string(row.Input) != `{"call_id_rule":1,"input":"first","workflow":"hold"}` {
			t.Fatalf("the run: %+v %v", row, err)
		}
	}
}

// Every run is made with the digest of its request (ADR 0099, decision 6):
// a workflow's (submitted, a child, attached from outside), an action
// call's (with its destination), a builtin's, a wait's (reached, or made by
// a signal sent ahead of it).
func TestEveryRunKeepsItsDigest(t *testing.T) {
	ctx := context.Background()
	mem := NewMemStore()
	k, err := Open(ctx, Options{Store: mem})
	if err != nil {
		t.Fatal(err)
	}
	defer k.Close()
	Action(k, "pay", Real, func(_ *TaskContext, in map[string]any) (string, error) { return "paid", nil })
	Workflow(k, "kid", func(ctx *Context, in []int) (int, error) { return len(in), nil })
	Workflow(k, "w", func(ctx *Context, in map[string]any) (string, error) {
		if _, err := Call[string](ctx, "pay", in, CallDestination("eu")); err != nil {
			return "", err
		}
		if _, err := ctx.Now(); err != nil {
			return "", err
		}
		if _, err := Child[int](ctx, "kid", []int{1, 2}); err != nil {
			return "", err
		}
		if _, err := WaitFor[string](ctx, "first"); err != nil {
			return "", err
		}
		if _, err := WaitFor[string](ctx, "early"); err != nil {
			return "", err
		}
		return WaitFor[string](ctx, "late", WaitTimeout(time.Hour))
	})
	if err := k.Start(ctx); err != nil {
		t.Fatal(err)
	}
	in := map[string]any{"amount": json.Number("12.50"), "who": "<a&b>"}
	if _, err := k.Submit(ctx, "w", in, WithID("d")); err != nil {
		t.Fatal(err)
	}
	waitFor := func(wait string) {
		waitCondition(t, func() bool {
			kids, _ := mem.Children(ctx, "d")
			return slices.ContainsFunc(kids, func(r RunRow) bool { return strings.HasPrefix(r.Plan, planWait+wait) })
		})
	}
	waitFor("first")
	// Ahead of its wait: the signal makes the wait's run.
	if err := k.Signal(ctx, "d", "early", "x"); err != nil {
		t.Fatal(err)
	}
	if err := k.Signal(ctx, "d", "first", "x"); err != nil {
		t.Fatal(err)
	}
	waitFor("late")
	if _, err := k.Submit(ctx, "kid", []int{3}, WithID("attached"), Parent("d")); err != nil {
		t.Fatal(err)
	}
	tree, err := mem.Tree(ctx, "d")
	if err != nil {
		t.Fatal(err)
	}
	kinds := map[string]bool{}
	for _, r := range tree {
		kind, name, dest, input, ok := rowRequest(&r.Run)
		if !ok {
			t.Fatalf("%s: unreadable", r.Run.ID)
		}
		want, err := inputDigest(kind, name, dest, input)
		if err != nil || r.Run.InputDigestVersion != inputDigestVersion || r.Run.InputDigest != want {
			t.Fatalf("%s (%s %s): digest %q, want %q (%v)", r.Run.ID, kind, name, r.Run.InputDigest, want, err)
		}
		kinds[kind+" "+name] = true
	}
	for _, k := range []string{"workflow w", "action pay", "action kairo.now", "workflow kid", "wait first", "wait early", "wait late"} {
		if !kinds[k] {
			t.Fatalf("no run of %s: %v", k, kinds)
		}
	}
	if row, _ := mem.Get(ctx, "attached"); row == nil || row.InputDigestVersion != 1 || row.InputDigest != mustRequest(t, requestWorkflow, "kid", nil, `[3]`).digest {
		t.Fatalf("the attached run: %+v", row)
	}
}

// An input with no canonical form (here a key twice; a request whose name
// is not UTF-8) is not submitted or called: nothing is made (ADR 0099,
// decision 3).
func TestInputWithoutCanonicalFormIsRejected(t *testing.T) {
	ctx := context.Background()
	mem := NewMemStore()
	k, err := Open(ctx, Options{Store: mem, Mode: Suspend})
	if err != nil {
		t.Fatal(err)
	}
	defer k.Close()
	Action(k, "pay", Real, func(_ *TaskContext, in any) (string, error) { return "paid", nil })
	var callErr atomic.Value
	Workflow(k, "w", func(ctx *Context, in any) (string, error) {
		_, err := Call[string](ctx, "pay", json.RawMessage(`{"a":1,"a":2}`))
		callErr.Store(err)
		return "", err
	})
	Workflow(k, "bad\xff", func(ctx *Context, in any) (string, error) { return "", nil })
	if err := k.Start(ctx); err != nil {
		t.Fatal(err)
	}
	var ie *inputError
	if _, err := k.Submit(ctx, "w", json.RawMessage(`{"a":1,"a":2}`), WithID("dup")); !errors.As(err, &ie) || ie.Kind != inputDuplicateKey {
		t.Fatalf("submitting a key twice: %v", err)
	}
	if _, err := k.Submit(ctx, "bad\xff", nil, WithID("bad")); !errors.As(err, &ie) || ie.Kind != inputRequestNotUnicode {
		t.Fatalf("a workflow name not UTF-8: %v", err)
	}
	for _, id := range []string{"dup", "bad"} {
		if row, _ := mem.Get(ctx, id); row != nil {
			t.Fatalf("%s was made: %+v", id, row)
		}
	}
	_, _ = k.Submit(ctx, "w", nil, WithID("calls"))
	if err, _ := callErr.Load().(error); !errors.As(err, &ie) || ie.Kind != inputDuplicateKey {
		t.Fatalf("calling with a key twice: %v", err)
	}
	if kids, _ := mem.Children(ctx, "calls"); len(kids) != 0 {
		t.Fatalf("a call was made: %+v", kids)
	}
}
