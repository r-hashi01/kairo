package kairo_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/r-hashi01/kairo/engine"
	kairo "github.com/r-hashi01/kairo/sdk/go"
)

// ADR 0103, decision 4: a kairod that does not check a resubmission's
// request is found when connecting, before anything is submitted.
func TestConnectRefusesAKairodThatDoesNotCheck(t *testing.T) {
	var submitted bool
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPost {
			submitted = true
		}
		http.NotFound(w, r)
	}))
	defer srv.Close()
	if _, err := kairo.Connect(context.Background(), srv.URL, "", kairo.Options{}); !errors.Is(err, kairo.ErrKairodOutdated) {
		t.Fatalf("Connect to a kairod without the check: %v", err)
	}
	if submitted {
		t.Fatal("submitted to it")
	}
}

// ADR 0103, decision 3: a workflow's drive on kairod makes and reaches its
// calls and child workflows naming the parent run it drives, by its
// generation; a run kairod gave a process to drive is not submitted again
// (no submission names a parent without its generation).
func TestKairodCallsNameTheParentRun(t *testing.T) {
	target, sock := startKairod(t)
	u, err := url.Parse(target)
	if err != nil {
		t.Fatal(err)
	}
	var mu sync.Mutex
	var bodies []map[string]any
	rp := httputil.NewSingleHostReverseProxy(u)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPost && r.URL.Path == "/v1/runs" {
			b, _ := io.ReadAll(r.Body)
			r.Body = io.NopCloser(bytes.NewReader(b))
			var m map[string]any
			if json.Unmarshal(b, &m) == nil {
				mu.Lock()
				bodies = append(bodies, m)
				mu.Unlock()
			}
		}
		rp.ServeHTTP(w, r)
	}))
	defer srv.Close()
	ctx := context.Background()
	k, err := kairo.Connect(ctx, srv.URL, sock, kairo.Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer k.Close()
	kairo.Action(k, "act", kairo.Unprotected, func(_ *kairo.TaskContext, in string) (string, error) { return "did " + in, nil })
	kairo.Workflow(k, "child", func(ctx *kairo.Context, _ any) (string, error) {
		return kairo.Call[string](ctx, "act", "y")
	})
	kairo.Workflow(k, "w", func(ctx *kairo.Context, _ any) (string, error) {
		if _, err := kairo.Child[string](ctx, "child", nil); err != nil {
			return "", err
		}
		return kairo.Call[string](ctx, "act", "x")
	})
	if err := k.Start(ctx); err != nil {
		t.Fatal(err)
	}
	if out, err := kairo.Run[string](ctx, k, "w", nil, kairo.WithID("wf")); err != nil || out != "did x" {
		t.Fatalf("run: %q %v", out, err)
	}
	resp, err := http.Get(target + "/v1/runs/wf")
	if err != nil {
		t.Fatal(err)
	}
	var wf struct {
		Generation string `json:"generation"`
	}
	err = json.NewDecoder(resp.Body).Decode(&wf)
	resp.Body.Close()
	if err != nil || wf.Generation == "" {
		t.Fatalf("the workflow's generation: %+v %v", wf, err)
	}
	mu.Lock()
	defer mu.Unlock()
	calls, children := 0, 0
	for _, b := range bodies {
		if b["parent"] != nil && b["parent_gen"] == nil {
			t.Fatalf("submitted naming a parent without its generation: %v", b)
		}
		if b["parent"] != "wf" {
			continue
		}
		if b["parent_gen"] != wf.Generation {
			t.Fatalf("submitted under wf as %v, want its generation %s", b, wf.Generation)
		}
		switch b["plan"] {
		case "kairo.call/act":
			calls++
		case "kairo.workflow":
			children++
		}
	}
	if calls == 0 || children == 0 {
		t.Fatalf("calls %d, child workflows %d submitted under wf", calls, children)
	}
}

// ADR 0103: a run kairod gave this process to drive is driven only as the
// run of the generation given: a claim of another run of the id stops it,
// its function not run.
func TestKairodDriveGivenForAnotherRunIsStopped(t *testing.T) {
	target, sock := startKairod(t)
	u, err := url.Parse(target)
	if err != nil {
		t.Fatal(err)
	}
	rp := httputil.NewSingleHostReverseProxy(u)
	rp.ModifyResponse = func(resp *http.Response) error {
		if resp.Request.URL.Path != "/v1/workflow-drives/claim" || resp.StatusCode != http.StatusOK {
			return nil
		}
		body, err := io.ReadAll(resp.Body)
		resp.Body.Close()
		if err != nil {
			return err
		}
		var out map[string]any
		if json.Unmarshal(body, &out) == nil {
			if claim, ok := out["claim"].(map[string]any); ok {
				if run, ok := claim["run"].(map[string]any); ok {
					run["generation"] = "00000000000000000000000000000001"
					if body, err = json.Marshal(out); err != nil {
						return err
					}
				}
			}
		}
		resp.Body = io.NopCloser(bytes.NewReader(body))
		resp.ContentLength = int64(len(body))
		resp.Header.Del("Content-Length")
		return nil
	}
	srv := httptest.NewServer(rp)
	defer srv.Close()
	ctx := context.Background()
	k, err := kairo.Connect(ctx, srv.URL, sock, kairo.Options{Mode: kairo.Suspend})
	if err != nil {
		t.Fatal(err)
	}
	defer k.Close()
	var ran sync.Mutex
	runs := 0
	kairo.Workflow(k, "w", func(ctx *kairo.Context, _ any) (string, error) {
		ran.Lock()
		runs++
		ran.Unlock()
		return "done", nil
	})
	if err := k.Start(ctx); err != nil {
		t.Fatal(err)
	}
	if out, err := kairo.Run[string](ctx, k, "w", nil, kairo.WithID("stale")); err == nil {
		t.Fatalf("driven as another run of the id: %q", out)
	}
	ran.Lock()
	defer ran.Unlock()
	if runs != 0 {
		t.Fatalf("the function ran %d times", runs)
	}
}

// holdProxy forwards to kairod, holding one request the test picks (hold)
// until it is released: before it is forwarded, or once kairod answered it.
// Whatever the test does meanwhile comes between.
type holdProxy struct {
	*httptest.Server
	mu     sync.Mutex
	pick   func(r *http.Request, body map[string]any) bool
	before bool
	held   chan struct{}
	free   chan struct{}
	posted []map[string]any // the submissions, in order
}

func newHoldProxy(t *testing.T, target string) *holdProxy {
	t.Helper()
	u, err := url.Parse(target)
	if err != nil {
		t.Fatal(err)
	}
	hp := &holdProxy{}
	rp := httputil.NewSingleHostReverseProxy(u)
	rp.ModifyResponse = func(resp *http.Response) error {
		if resp.Request.Header.Get("X-Test-Hold") != "" {
			hp.wait()
		}
		return nil
	}
	hp.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var m map[string]any
		if r.Method == http.MethodPost {
			b, _ := io.ReadAll(r.Body)
			r.Body = io.NopCloser(bytes.NewReader(b))
			_ = json.Unmarshal(b, &m)
		}
		hp.mu.Lock()
		if r.Method == http.MethodPost && r.URL.Path == "/v1/runs" {
			hp.posted = append(hp.posted, m)
		}
		picked, before := hp.pick != nil && hp.pick(r, m), hp.before
		if picked {
			hp.pick = nil
		}
		hp.mu.Unlock()
		if picked && before {
			hp.wait()
		} else if picked {
			r.Header.Set("X-Test-Hold", "1")
		}
		rp.ServeHTTP(w, r)
	}))
	t.Cleanup(hp.Close)
	return hp
}

func (hp *holdProxy) wait() {
	hp.mu.Lock()
	held, free := hp.held, hp.free
	hp.mu.Unlock()
	close(held)
	<-free
}

// hold holds the next request pick takes, before it is forwarded or once
// kairod answered it: held is closed then, and release lets it go on.
func (hp *holdProxy) hold(before bool, pick func(*http.Request, map[string]any) bool) (held <-chan struct{}, release func()) {
	hp.mu.Lock()
	defer hp.mu.Unlock()
	hp.pick, hp.before = pick, before
	hp.held, hp.free = make(chan struct{}), make(chan struct{})
	free := hp.free
	return hp.held, sync.OnceFunc(func() { close(free) })
}

// submitted picks the submission of run id.
func submitted(id string) func(*http.Request, map[string]any) bool {
	return func(r *http.Request, b map[string]any) bool {
		return r.Method == http.MethodPost && r.URL.Path == "/v1/runs" && b["run_id"] == id
	}
}

// submitRaw submits body to kairod as is.
func submitRaw(t *testing.T, target string, body map[string]any) {
	t.Helper()
	b, _ := json.Marshal(body)
	resp, err := http.Post(target+"/v1/runs", "application/json", bytes.NewReader(b))
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode/100 != 2 {
		t.Fatalf("submit %v: %s", body, resp.Status)
	}
}

// waitRaw waits on kairod for run id to finish.
func waitRaw(t *testing.T, target, id string) {
	t.Helper()
	resp, err := http.Get(target + "/v1/runs/" + url.PathEscape(id) + "/wait?timeout=60s")
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("wait %s: %s", id, resp.Status)
	}
}

// kairodWithClock is kairod on one shard keeping one recent run, its clock
// skew's: a run's marker expires when skew passes IdempotencyTTL.
func kairodWithClock(t *testing.T, skew *atomic.Int64) (url, sock string) {
	t.Helper()
	return startKairodWith(t, engine.Config{Shards: 1, RecentRuns: 1, Now: func() time.Time { return time.Now().Add(time.Duration(skew.Load())) }})
}

// ADR 0103, decision 2: Run returns the result of the run kairod made or
// checked its request with, not another's. The run of the id finished, and
// its id was made again (its marker expired), while a resubmission was
// between kairod's answer and the result: ResultLostError, in both modes,
// wherever the result is read.
func TestKairodRunResultIsOfTheRunChecked(t *testing.T) {
	for _, tc := range []struct {
		name   string
		mode   kairo.Mode
		before bool
		pick   func(*http.Request, map[string]any) bool
		submit bool // Submit, not Run
	}{
		{"answered/suspend", kairo.Suspend, false, submitted("wf"), false},
		{"answered/submit", kairo.Suspend, false, submitted("wf"), true},
		{"answered/wait", kairo.Wait, false, submitted("wf"), false},
		{"driven", kairo.Suspend, true, func() func(*http.Request, map[string]any) bool {
			n := 0 // the second read of its input: the drive's, after Run's
			return func(r *http.Request, _ map[string]any) bool {
				if r.Method == http.MethodGet && r.URL.Path == "/v1/runs/wf" && r.URL.Query().Get("input") == "true" {
					n++
				}
				return n == 2
			}
		}(), false},
		{"awaited", kairo.Wait, true, func(r *http.Request, _ map[string]any) bool {
			return r.Method == http.MethodGet && r.URL.Path == "/v1/runs/wf/wait"
		}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var skew atomic.Int64
			target, sock := kairodWithClock(t, &skew)
			hp := newHoldProxy(t, target)
			ctx := context.Background()
			connect := func() *kairo.Kairo {
				k, err := kairo.Connect(ctx, hp.URL, sock, kairo.Options{Mode: tc.mode})
				if err != nil {
					t.Fatal(err)
				}
				kairo.Workflow(k, "echo", func(_ *kairo.Context, in string) (string, error) { return in, nil })
				if err := k.Start(ctx); err != nil {
					t.Fatal(err)
				}
				return k
			}
			// The first run, by another process: closed, nothing of it goes
			// on through the proxy once the request is held.
			k := connect()
			if out, err := kairo.Run[string](ctx, k, "echo", "first", kairo.WithID("wf")); err != nil || out != "first" {
				t.Fatalf("first: %q %v", out, err)
			}
			k.Close()
			k = connect()
			defer k.Close()
			run := func(id, in string) (string, error) { return kairo.Run[string](ctx, k, "echo", in, kairo.WithID(id)) }
			held, release := hp.hold(tc.before, tc.pick)
			defer release()
			type result struct {
				out string
				err error
			}
			again := make(chan result, 1)
			go func() {
				if tc.submit {
					_, err := k.Submit(ctx, "echo", "first", kairo.WithID("wf"))
					again <- result{"", err}
					return
				}
				out, err := run("wf", "first")
				again <- result{out, err}
			}()
			select {
			case <-held: // checked with the first run
			case r := <-again:
				t.Fatalf("not held: %q %v", r.out, r.err)
			}
			if out, err := run("other", "evict"); err != nil || out != "evict" {
				t.Fatalf("other: %q %v", out, err)
			}
			skew.Add(int64(25 * time.Hour)) // wf's marker expires
			if out, err := run("wf", "second"); err != nil || out != "second" {
				t.Fatalf("second: %q %v", out, err)
			}
			release()
			if r := <-again; !errors.Is(r.err, kairo.ErrResultLost) {
				t.Fatalf("the resubmission checked with the first run returned %q, %v", r.out, r.err)
			}
		})
	}
}

// ADR 0103, decision 2: so too for a call a workflow's replay reaches: its
// result is the call's run kairod checked, not a later run of its id: the
// call's result is lost, in both modes.
func TestKairodCallResultIsOfTheRunChecked(t *testing.T) {
	for _, mode := range []kairo.Mode{kairo.Suspend, kairo.Wait} {
		t.Run(map[kairo.Mode]string{kairo.Suspend: "suspend", kairo.Wait: "wait"}[mode], func(t *testing.T) {
			var skew atomic.Int64
			target, sock := kairodWithClock(t, &skew)
			hp := newHoldProxy(t, target)
			ctx := context.Background()
			var mu sync.Mutex
			var saw []string               // the call's results the workflow went on with
			lost := make(chan error, 1)    // what the call gave instead
			made1 := make(chan struct{})   // the first drive went on with the call's result
			wentOn := make(chan string, 1) // a later drive went on with a result
			connect := func() *kairo.Kairo {
				k, err := kairo.Connect(ctx, hp.URL, sock, kairo.Options{Mode: mode})
				if err != nil {
					t.Fatal(err)
				}
				kairo.Action(k, "act", kairo.Unprotected, func(_ *kairo.TaskContext, in string) (string, error) { return "did " + in, nil })
				kairo.Workflow(k, "echo", func(_ *kairo.Context, in string) (string, error) { return in, nil })
				kairo.Workflow(k, "w", func(ctx *kairo.Context, _ any) (string, error) {
					x, err := kairo.Call[string](ctx, "act", "x")
					if err != nil {
						select {
						case lost <- err:
						default:
						}
						return "", err
					}
					mu.Lock()
					if saw = append(saw, x); len(saw) == 1 {
						close(made1)
					} else {
						select {
						case wentOn <- x:
						default:
						}
					}
					mu.Unlock()
					return kairo.WaitFor[string](ctx, "go")
				})
				if err := k.Start(ctx); err != nil {
					t.Fatal(err)
				}
				return k
			}
			k := connect()
			defer func() { k.Close() }()
			// The first drive makes the call, and waits.
			if mode == kairo.Suspend {
				if _, err := kairo.Run[string](ctx, k, "w", nil, kairo.WithID("wf")); !errors.Is(err, kairo.ErrSuspended) {
					t.Fatalf("first drive: %v", err)
				}
			} else if _, err := k.Submit(ctx, "w", nil, kairo.WithID("wf")); err != nil {
				t.Fatal(err)
			}
			<-made1
			hp.mu.Lock()
			var call map[string]any
			for _, b := range hp.posted {
				if b["plan"] == "kairo.call/act" {
					call = b
				}
			}
			hp.mu.Unlock()
			if call == nil {
				t.Fatal("the call was not submitted")
			}
			callID, _ := call["run_id"].(string)
			// The next drive replays the call: in suspend mode Run's, in wait
			// mode another process's, once this one stopped and handed the
			// workflow back.
			held, release := hp.hold(false, submitted(callID))
			defer release()
			if mode == kairo.Suspend {
				go func() { _, _ = kairo.Run[string](ctx, k, "w", nil, kairo.WithID("wf")) }()
			} else {
				k.Close()
				k = connect()
			}
			<-held // the replay's call, checked with the call's run, answered
			if out, err := kairo.Run[string](ctx, k, "echo", "evict", kairo.WithID("other")); err != nil || out != "evict" {
				t.Fatalf("other: %q %v", out, err)
			}
			skew.Add(int64(25 * time.Hour)) // the call's marker expires
			made := map[string]any{"input": map[string]any{"in": "y"}}
			for key, v := range call {
				if key != "parent" && key != "parent_gen" && key != "input" {
					made[key] = v
				}
			}
			submitRaw(t, target, made) // another run of the call's id, for another input
			waitRaw(t, target, callID)
			release()
			var err error
			select {
			case err = <-lost:
			case x := <-wentOn:
				t.Fatalf("the replay went on with the call's result %q", x)
			}
			var rl *kairo.ResultLostError
			if !errors.As(err, &rl) || rl.Call != callID || rl.Workflow != "wf" || rl.Reason != kairo.ReasonRunReplaced {
				t.Fatalf("the call gave %v", err)
			}
			mu.Lock()
			defer mu.Unlock()
			if len(saw) != 1 {
				t.Fatalf("the workflow went on with the call's results %v", saw)
			}
		})
	}
}

// ADR 0103, decision 2: nor does Run drive a later run of the id, given it
// to drive once the run checked finished and the id was made again: its
// function is not run for it with this request's input.
func TestKairodRunDrivesOnlyTheRunChecked(t *testing.T) {
	var skew atomic.Int64
	target, sock := kairodWithClock(t, &skew)
	hp := newHoldProxy(t, target)
	ctx := context.Background()
	k, err := kairo.Connect(ctx, hp.URL, sock, kairo.Options{Mode: kairo.Suspend})
	if err != nil {
		t.Fatal(err)
	}
	defer k.Close()
	var mu sync.Mutex
	var ran []string // the inputs the function ran with
	kairo.Workflow(k, "echo", func(_ *kairo.Context, in string) (string, error) { return in, nil })
	kairo.Workflow(k, "w", func(ctx *kairo.Context, in string) (string, error) {
		mu.Lock()
		ran = append(ran, in)
		mu.Unlock()
		s, err := kairo.WaitFor[string](ctx, "go")
		return in + "/" + s, err
	})
	if err := k.Start(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := kairo.Run[string](ctx, k, "w", "first", kairo.WithID("wf")); !errors.Is(err, kairo.ErrSuspended) {
		t.Fatalf("first: %v", err)
	}
	var first map[string]any
	hp.mu.Lock()
	for _, b := range hp.posted {
		if b["run_id"] == "wf" {
			first = b
		}
	}
	hp.mu.Unlock()
	held, release := hp.hold(true, func(r *http.Request, _ map[string]any) bool {
		return r.Method == http.MethodPost && r.URL.Path == "/v1/workflow-drives/claim"
	})
	defer release()
	again := make(chan error, 1)
	go func() { _, err := kairo.Run[string](ctx, k, "w", "first", kairo.WithID("wf")); again <- err }()
	select {
	case <-held: // checked with the first run, unfinished: about to be claimed
	case err := <-again:
		t.Fatalf("not held: %v", err)
	}
	if err := k.Signal(ctx, "wf", "go", "s"); err != nil { // the first run finishes
		t.Fatal(err)
	}
	waitRaw(t, target, "wf")
	if out, err := kairo.Run[string](ctx, k, "echo", "evict", kairo.WithID("other")); err != nil || out != "evict" {
		t.Fatalf("other: %q %v", out, err)
	}
	skew.Add(int64(25 * time.Hour)) // wf's marker expires
	second := map[string]any{}
	for key, v := range first {
		second[key] = v
	}
	in, _ := json.Marshal(first["input"])
	var wi map[string]any
	_ = json.Unmarshal(in, &wi)
	wi["input"] = "second"
	second["input"] = wi
	submitRaw(t, target, second) // a later run of wf, not driven yet
	release()
	if err := <-again; !errors.Is(err, kairo.ErrResultLost) {
		t.Fatalf("the resubmission checked with the first run: %v", err)
	}
	mu.Lock()
	defer mu.Unlock()
	for _, in := range ran {
		if in != "first" {
			t.Fatalf("the function ran with %v", ran)
		}
	}
}

// ADR 0103, decision 2: so too for a child workflow a workflow's drive
// makes: its result is the child run kairod made or checked, not a later
// run of its id given to drive once that one finished and its id was free
// again. The child's result is lost; the later run is not driven for it.
func TestKairodChildResultIsOfTheRunChecked(t *testing.T) {
	for _, finished := range []bool{false, true} {
		t.Run(map[bool]string{false: "later run waiting", true: "later run finished"}[finished], func(t *testing.T) {
			testKairodChildResultIsOfTheRunChecked(t, finished)
		})
	}
}

// testKairodChildResultIsOfTheRunChecked: the later run of the child's id
// waits to be driven (claimed by the parent's drive), or finished (read).
func testKairodChildResultIsOfTheRunChecked(t *testing.T, finished bool) {
	var skew atomic.Int64
	target, sock := kairodWithClock(t, &skew)
	hp := newHoldProxy(t, target)
	ctx := context.Background()
	k, err := kairo.Connect(ctx, hp.URL, sock, kairo.Options{Mode: kairo.Suspend})
	if err != nil {
		t.Fatal(err)
	}
	defer k.Close()
	var mu sync.Mutex
	var ran []string // the inputs echo ran with
	lost := make(chan error, 1)
	kairo.Workflow(k, "echo", func(_ *kairo.Context, in string) (string, error) {
		mu.Lock()
		ran = append(ran, in)
		mu.Unlock()
		return in, nil
	})
	kairo.Workflow(k, "parent", func(c *kairo.Context, _ any) (string, error) {
		out, err := kairo.Child[string](c, "echo", "first")
		if err != nil {
			select {
			case lost <- err:
			default:
			}
		}
		return out, err
	})
	if err := k.Start(ctx); err != nil {
		t.Fatal(err)
	}
	// The answer to the child's submission is held: meanwhile the child
	// finishes, its id is free again, and another run of it is made.
	held, release := hp.hold(false, func(r *http.Request, b map[string]any) bool {
		return r.Method == http.MethodPost && r.URL.Path == "/v1/runs" && b["parent"] == "p"
	})
	defer release()
	type result struct {
		out string
		err error
	}
	done := make(chan result, 1)
	go func() {
		out, err := kairo.Run[string](ctx, k, "parent", nil, kairo.WithID("p"))
		done <- result{out, err}
	}()
	select {
	case <-held:
	case r := <-done:
		t.Fatalf("not held: %q %v", r.out, r.err)
	}
	var child map[string]any
	hp.mu.Lock()
	for _, b := range hp.posted {
		if b["parent"] == "p" {
			child = b
		}
	}
	hp.mu.Unlock()
	id, _ := child["run_id"].(string)
	if out, err := kairo.Run[string](ctx, k, "echo", "first", kairo.WithID(id)); err != nil || out != "first" {
		t.Fatalf("the child: %q %v", out, err)
	}
	if out, err := kairo.Run[string](ctx, k, "echo", "evict", kairo.WithID("other")); err != nil || out != "evict" {
		t.Fatalf("other: %q %v", out, err)
	}
	skew.Add(int64(25 * time.Hour)) // the child's marker expires
	later := map[string]any{}
	for key, v := range child {
		if key != "parent" && key != "parent_gen" && key != "drive" {
			later[key] = v
		}
	}
	in, _ := json.Marshal(child["input"])
	var wi map[string]any
	_ = json.Unmarshal(in, &wi)
	wi["input"] = "second"
	later["input"] = wi
	if finished {
		if out, err := kairo.Run[string](ctx, k, "echo", "second", kairo.WithID(id)); err != nil || out != "second" {
			t.Fatalf("the later run: %q %v", out, err)
		}
	} else {
		submitRaw(t, target, later) // a later run of the child's id, not driven yet
	}
	release()
	r := <-done
	if r.out == "second" || r.err == nil {
		t.Fatalf("the parent returned %q, %v", r.out, r.err)
	}
	var rl *kairo.ResultLostError
	if err := <-lost; !errors.As(err, &rl) || rl.Call != id || rl.Workflow != "p" || rl.Reason != kairo.ReasonRunReplaced {
		t.Fatalf("the child gave %v", err)
	}
	mu.Lock()
	defer mu.Unlock()
	for _, in := range ran {
		if in != "first" && in != "evict" && !(finished && in == "second") {
			t.Fatalf("echo ran with %v", ran)
		}
	}
}

// ADR 0099: a child workflow that finished is not driven again, by the
// parent's replay: its result is taken, the run kairod checked (ADR 0103).
func TestKairodFinishedChildIsTakenByTheReplay(t *testing.T) {
	target, sock := startKairod(t)
	ctx := context.Background()
	k, err := kairo.Connect(ctx, target, sock, kairo.Options{Mode: kairo.Suspend})
	if err != nil {
		t.Fatal(err)
	}
	defer k.Close()
	var calls atomic.Int32
	kairo.Workflow(k, "child", func(_ *kairo.Context, in string) (string, error) { calls.Add(1); return in, nil })
	kairo.Workflow(k, "parent", func(c *kairo.Context, _ any) (string, error) {
		s, err := kairo.Child[string](c, "child", "receipt")
		if err != nil {
			return "", err
		}
		who, err := kairo.WaitFor[string](c, "approve")
		return s + ":" + who, err
	})
	if err := k.Start(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := kairo.Run[string](ctx, k, "parent", nil, kairo.WithID("p")); !errors.Is(err, kairo.ErrSuspended) {
		t.Fatalf("the first drive: %v", err)
	}
	if err := k.Signal(ctx, "p", "approve", "alice"); err != nil { // its replay reaches the finished child
		t.Fatal(err)
	}
	if out, err := kairo.Await[string](ctx, k, "p"); err != nil || out != "receipt:alice" || calls.Load() != 1 {
		t.Fatalf("after the approval: %q %v, the child ran %d times", out, err, calls.Load())
	}
}

// getRaw reads run id on kairod, as its HTTP API gives it.
func getRaw(t *testing.T, target, id string) map[string]any {
	t.Helper()
	resp, err := http.Get(target + "/v1/runs/" + url.PathEscape(id))
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	var ri map[string]any
	if err := json.NewDecoder(resp.Body).Decode(&ri); err != nil {
		t.Fatal(err)
	}
	return ri
}

// ADR 0099, 0101, 0103: the run kairod answered a submission with finished,
// and its retention ended, before the SDK read it: its result is lost
// (ResultLostError, ReasonNotKept), not an unknown run. For a call (an
// action's call, a wait, a child workflow), the workflow is not failed for
// it and the call is not made again: its drive stops, the workflow left
// running.
func TestKairodResultNotKeptIsLost(t *testing.T) {
	for _, tc := range []struct {
		name   string
		before bool
		pick   func(*http.Request, map[string]any) bool
	}{
		// kairod's answer to the resubmission, held once kairod answered
		{"run/answered", false, submitted("wf")},
		// the drive's read of the run, held before it is forwarded (the
		// second read of its input: Run's own is the first)
		{"run/driven", true, func() func(*http.Request, map[string]any) bool {
			n := 0
			return func(r *http.Request, _ map[string]any) bool {
				if r.Method == http.MethodGet && r.URL.Path == "/v1/runs/wf" && r.URL.Query().Get("input") == "true" {
					n++
				}
				return n == 2
			}
		}()},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var skew atomic.Int64
			target, sock := kairodWithClock(t, &skew)
			hp := newHoldProxy(t, target)
			ctx := context.Background()
			k, err := kairo.Connect(ctx, hp.URL, sock, kairo.Options{Mode: kairo.Suspend})
			if err != nil {
				t.Fatal(err)
			}
			defer k.Close()
			kairo.Workflow(k, "echo", func(_ *kairo.Context, in string) (string, error) { return in, nil })
			if err := k.Start(ctx); err != nil {
				t.Fatal(err)
			}
			if out, err := kairo.Run[string](ctx, k, "echo", "first", kairo.WithID("wf")); err != nil || out != "first" {
				t.Fatalf("first: %q %v", out, err)
			}
			held, release := hp.hold(tc.before, tc.pick)
			defer release()
			again := make(chan error, 1)
			go func() { _, err := kairo.Run[string](ctx, k, "echo", "first", kairo.WithID("wf")); again <- err }()
			select {
			case <-held:
			case err := <-again:
				t.Fatalf("not held: %v", err)
			}
			if _, err := kairo.Run[string](ctx, k, "echo", "evict", kairo.WithID("other")); err != nil {
				t.Fatal(err)
			}
			skew.Add(int64(25 * time.Hour)) // wf's retention ends; no other run of its id
			release()
			var rl *kairo.ResultLostError
			if err := <-again; !errors.As(err, &rl) || rl.Reason != kairo.ReasonNotKept || rl.Workflow != "wf" || rl.Call != "" {
				t.Fatalf("the run gave %v", err)
			}
		})
	}
	for _, call := range []string{"action", "wait", "child"} {
		t.Run(call, func(t *testing.T) { testKairodCallResultNotKept(t, call) })
	}
}

// testKairodCallResultNotKept: workflow wf's first drive makes its call (an
// action's, a wait, a child workflow); its replay submits it again, and
// kairod's answer is held while the call finishes and its retention ends.
func testKairodCallResultNotKept(t *testing.T, call string) {
	var skew atomic.Int64
	target, sock := kairodWithClock(t, &skew)
	hp := newHoldProxy(t, target)
	ctx := context.Background()
	k, err := kairo.Connect(ctx, hp.URL, sock, kairo.Options{Mode: kairo.Suspend})
	if err != nil {
		t.Fatal(err)
	}
	defer k.Close()
	var mu sync.Mutex
	ran := 0         // how many times the call's work ran
	var lost []error // what the call gave the workflow instead of a result
	kairo.Action(k, "act", kairo.Unprotected, func(_ *kairo.TaskContext, in string) (string, error) {
		mu.Lock()
		ran++
		mu.Unlock()
		return "did " + in, nil
	})
	kairo.Workflow(k, "echo", func(_ *kairo.Context, in string) (string, error) {
		mu.Lock()
		ran++
		mu.Unlock()
		return in, nil
	})
	kairo.Workflow(k, "w", func(ctx *kairo.Context, _ any) (string, error) {
		var out string
		var err error
		switch call {
		case "action":
			out, err = kairo.Call[string](ctx, "act", "x")
		case "wait":
			out, err = kairo.WaitFor[string](ctx, "go")
		case "child":
			out, err = kairo.Child[string](ctx, "echo", "x")
		}
		if err != nil {
			if !errors.Is(err, kairo.ErrSuspended) { // the first drive's wait waits
				mu.Lock()
				lost = append(lost, err)
				mu.Unlock()
			}
			return "", err
		}
		_, err = kairo.WaitFor[string](ctx, "more")
		return out, err
	})
	if err := k.Start(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := kairo.Run[string](ctx, k, "w", nil, kairo.WithID("wf")); !errors.Is(err, kairo.ErrSuspended) {
		t.Fatalf("first drive: %v", err)
	}
	plan := map[string]string{"action": "kairo.call/act", "wait": "kairo.wait/go", "child": "kairo.workflow"}[call]
	var callID string
	hp.mu.Lock()
	for _, b := range hp.posted {
		if b["parent"] == "wf" && b["plan"] == plan {
			callID, _ = b["run_id"].(string)
			break
		}
	}
	hp.mu.Unlock()
	if callID == "" {
		t.Fatal("the call was not submitted")
	}
	if call == "wait" {
		// The wait finishes: its signal comes.
		resp, err := http.Post(target+"/v1/runs/"+url.PathEscape(callID)+"/signals/go", "application/json", bytes.NewReader([]byte(`"s"`)))
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		waitRaw(t, target, callID)
	}
	mu.Lock()
	before := ran
	mu.Unlock()
	held, release := hp.hold(false, submitted(callID))
	defer release()
	again := make(chan error, 1)
	go func() { _, err := kairo.Run[string](ctx, k, "w", nil, kairo.WithID("wf")); again <- err }()
	select {
	case <-held: // the replay's call, answered with its finished run
	case err := <-again:
		t.Fatalf("not held: %v", err)
	}
	if _, err := kairo.Run[string](ctx, k, "echo", "evict", kairo.WithID("other")); err != nil {
		t.Fatal(err)
	}
	skew.Add(int64(25 * time.Hour)) // the call's retention ends; no other run of its id
	release()
	// The drive stopped on the call's result lost: Run tells why.
	var stopped *kairo.ResultLostError
	if err := <-again; !errors.Is(err, kairo.ErrSuspended) || !errors.As(err, &stopped) || stopped.Call != callID || stopped.Reason != kairo.ReasonNotKept {
		t.Fatalf("the workflow's Run gave %v", err)
	}
	mu.Lock()
	defer mu.Unlock()
	var rl *kairo.ResultLostError
	if len(lost) != 1 || !errors.As(lost[0], &rl) || rl.Reason != kairo.ReasonNotKept || rl.Call != callID || rl.Workflow != "wf" {
		t.Fatalf("the call gave %v", lost)
	}
	if ran != before+1 { // the evicting run of echo, only
		t.Fatalf("the call's work ran again: %d, %d before", ran, before)
	}
	if ri := getRaw(t, target, "wf"); ri["status"] != "running" {
		t.Fatalf("the workflow is %v: failed for its call's result lost", ri["status"])
	}
}
