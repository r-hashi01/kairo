package kairo_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	kairo "github.com/r-hashi01/kairo/sdk/go"
)

// A run that is stuck (its replay left its record, a call's result is lost,
// a call-id rule version is not known here) is given back to kairod without
// a retry: kairod does not take it up again at once, so one stuck run does
// not make Tick or the claiming loop spin, and the others go on (ADR 0060,
// 0063, 0084).

// spinLimit is how many times one run may be claimed before the test stops
// the spin and fails: a count, not a time.
const spinLimit = 10

// driveProxy sits between the SDK and kairod. It counts the drives claimed
// per run; past spinLimit claims of one run it holds every further claim
// (so a spin ends, and the test fails with the reason); and, armed, it
// reports the calls of a run's prefix as finished but no longer kept.
type driveProxy struct {
	URL string

	mu      sync.Mutex
	claims  map[string]int
	tripped string
	onTrip  func() // called once, when a run is claimed past spinLimit
	lose    string // run id prefix of the calls reported lost
	done    chan struct{}
}

func newDriveProxy(t *testing.T, target string) *driveProxy {
	t.Helper()
	u, err := url.Parse(target)
	if err != nil {
		t.Fatal(err)
	}
	p := &driveProxy{claims: map[string]int{}, done: make(chan struct{})}
	rp := httputil.NewSingleHostReverseProxy(u)
	rp.ModifyResponse = p.modify
	srv := httptest.NewServer(rp)
	p.URL = srv.URL
	t.Cleanup(func() {
		close(p.done)
		srv.Close()
	})
	return p
}

func (p *driveProxy) modify(resp *http.Response) error {
	req := resp.Request
	switch {
	case req.Method == http.MethodPost && req.URL.Path == "/v1/workflow-drives/claim" && resp.StatusCode == http.StatusOK:
		body, err := io.ReadAll(resp.Body)
		resp.Body.Close()
		if err != nil {
			return err
		}
		resp.Body = io.NopCloser(bytes.NewReader(body))
		var out struct {
			Claim *struct {
				Run struct {
					RunID string `json:"run_id"`
				} `json:"run"`
			} `json:"claim"`
		}
		if json.Unmarshal(body, &out) != nil || out.Claim == nil {
			return nil
		}
		id := out.Claim.Run.RunID
		p.mu.Lock()
		p.claims[id]++
		over := p.claims[id] > spinLimit
		first := over && p.tripped == ""
		if first {
			p.tripped = id
		}
		onTrip := p.onTrip
		p.mu.Unlock()
		if first && onTrip != nil {
			onTrip()
		}
		if over {
			<-p.done
		}
	case req.Method == http.MethodGet && p.lost(req.URL.Path) && resp.StatusCode/100 == 2:
		id := strings.TrimPrefix(req.URL.Path, "/v1/runs/")
		id, _, _ = strings.Cut(id, "/quiescent")
		id, _, _ = strings.Cut(id, "/wait")
		body, _ := json.Marshal(map[string]any{"run_id": id, "plan": "kairo.call/act", "status": "failed", "trimmed": true})
		resp.Body.Close()
		resp.Body = io.NopCloser(bytes.NewReader(body))
		resp.ContentLength = int64(len(body))
		resp.Header.Set("Content-Length", string(rune('0' + 0))[:0]+strconv.Itoa(len(body)))
		resp.StatusCode, resp.Status = http.StatusOK, "200 OK"
	}
	return nil
}

// lost: path reads a call of the run armed (not its children, signals...).
func (p *driveProxy) lost(path string) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	rest, ok := strings.CutPrefix(path, "/v1/runs/"+p.lose)
	if p.lose == "" || !ok {
		return false
	}
	if rest == "children" {
		return false
	}
	return !strings.Contains(rest, "/") || strings.HasSuffix(rest, "/wait") || strings.HasSuffix(rest, "/quiescent")
}

func (p *driveProxy) loseCallsOf(workflow string) {
	p.mu.Lock()
	p.lose = workflow + "/"
	p.mu.Unlock()
}

// reportTruthfully ends what loseCallsOf armed.
func (p *driveProxy) reportTruthfully() {
	p.mu.Lock()
	p.lose = ""
	p.mu.Unlock()
}

func (p *driveProxy) claimed(id string) int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.claims[id]
}

// noSpin fails the test if a run was claimed more than spinLimit times.
func (p *driveProxy) noSpin(t *testing.T) {
	t.Helper()
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.tripped != "" {
		t.Fatalf("run %s was claimed more than %d times: the drive spins", p.tripped, spinLimit)
	}
}

// stuckEnv is a process connected to kairod with the workflows of these
// tests; kinds of stuck run each have a workflow of their own.
type stuckEnv struct {
	k     *kairo.Kairo
	proxy *driveProxy
	url   string

	acts    atomic.Int32 // action handler runs
	flaky   atomic.Int32 // drives of "flaky"
	phase   atomic.Int32 // 1: "diverge" makes a call it did not
	mu      sync.Mutex
	stuck   map[string]int // run.stuck observed, per run
	settled map[string]bool
	logs    lockedBuffer // what the process logged
}

// lockedBuffer is a log destination written from several goroutines.
type lockedBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (l *lockedBuffer) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.Write(p)
}

// retried: the lines that say the drive of run id is retried.
func (l *lockedBuffer) retried(id string) []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	var out []string
	for _, line := range strings.Split(l.b.String(), "\n") {
		if strings.Contains(line, "retrying") && strings.Contains(line, "workflow="+id+" ") {
			out = append(out, line)
		}
	}
	return out
}

// setup runs before the process starts (in wait mode, claims at once).
func newStuckEnv(t *testing.T, url, sock string, mode kairo.Mode, setup ...func(*stuckEnv)) *stuckEnv {
	t.Helper()
	e := &stuckEnv{proxy: newDriveProxy(t, url), url: url, stuck: map[string]int{}}
	k, err := kairo.Connect(context.Background(), e.proxy.URL, sock, kairo.Options{
		Mode:   mode,
		Logger: slog.New(slog.NewTextHandler(&e.logs, nil)),
		Observe: func(o kairo.Observation) {
			if o.Kind == kairo.ObsRunStuck {
				e.mu.Lock()
				e.stuck[o.RunID]++
				e.mu.Unlock()
			}
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { k.Close() })
	e.k = k
	kairo.Action(k, "act", kairo.Real, func(_ *kairo.TaskContext, in string) (string, error) {
		e.acts.Add(1)
		return "did " + in, nil
	})
	kairo.Action(k, "other", kairo.Real, func(_ *kairo.TaskContext, in string) (string, error) {
		e.acts.Add(1)
		return "other " + in, nil
	})
	kairo.Workflow(k, "echo", func(ctx *kairo.Context, in string) (string, error) { return "echo " + in, nil })
	// lost: its call's result is reported lost once armed.
	kairo.Workflow(k, "lost", func(ctx *kairo.Context, in string) (string, error) {
		if _, err := kairo.Call[string](ctx, "act", in); err != nil {
			return "", err
		}
		return kairo.WaitFor[string](ctx, "go")
	})
	// diverge: replays differently once phase is 1.
	kairo.Workflow(k, "diverge", func(ctx *kairo.Context, in string) (string, error) {
		if e.phase.Load() == 1 {
			if _, err := kairo.Call[string](ctx, "other", in); err != nil {
				return "", err
			}
		}
		if _, err := kairo.Call[string](ctx, "act", in); err != nil {
			return "", err
		}
		return kairo.WaitFor[string](ctx, "go")
	})
	// flaky: asks for a retry of the drive once, by its own choice.
	kairo.Workflow(k, "flaky", func(ctx *kairo.Context, in string) (string, error) {
		if e.flaky.Add(1) == 1 {
			return "", kairo.RetryWorkflow(errors.New("try again"))
		}
		return "flaky " + in, nil
	})
	for _, f := range setup {
		f(e)
	}
	if err := k.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	return e
}

func (e *stuckEnv) stuckCount(id string) int {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.stuck[id]
}

// firstDrive drives run id of workflow kind (lost or diverge) up to its wait
// for "go", in suspend mode.
func (e *stuckEnv) firstDrive(t *testing.T, ctx context.Context, kind, id string) {
	t.Helper()
	if _, err := kairo.Run[string](ctx, e.k, kind, "a", kairo.WithID(id)); !errors.Is(err, kairo.ErrSuspended) {
		t.Fatalf("%s first drive: %v", id, err)
	}
}

// arm makes the next drive of the run lostID's calls lose their results and
// of divergeID's replay differ, and gives both their event, so that both
// are ready.
func (e *stuckEnv) arm(t *testing.T, ctx context.Context, lostID, divergeID string) {
	t.Helper()
	e.proxy.loseCallsOf(lostID)
	e.phase.Store(1)
	for _, id := range []string{lostID, divergeID} {
		e.signalOnKairod(t, id, "go")
	}
}

// signalOnKairod sends signal name to the wait of workflow id on kairod
// itself: SendSignal, in suspend mode, drives the runs by a Tick of its
// own, and the tests need the runs ready, not driven.
func (e *stuckEnv) signalOnKairod(t *testing.T, id, name string) {
	t.Helper()
	get, err := http.Get(e.url + "/v1/runs/" + url.PathEscape(id) + "/children")
	if err != nil {
		t.Fatal(err)
	}
	var kids []struct {
		RunID string `json:"run_id"`
		Plan  string `json:"plan"`
	}
	err = json.NewDecoder(get.Body).Decode(&kids)
	get.Body.Close()
	if err != nil {
		t.Fatal(err)
	}
	for _, kid := range kids {
		if kid.Plan != "kairo.wait/"+name {
			continue
		}
		body := strings.NewReader(`{"payload":"now","signal_id":"` + kid.RunID + `"}`)
		resp, err := http.Post(e.url+"/v1/runs/"+url.PathEscape(kid.RunID)+"/signals/"+name+"/apply", "application/json", body)
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		if resp.StatusCode/100 != 2 {
			t.Fatalf("signalling %s: %s", id, resp.Status)
		}
		return
	}
	t.Fatalf("workflow %s has no wait for %q: %+v", id, name, kids)
}

// startUnknown starts run id of a call-id rule version not known here.
func (e *stuckEnv) startUnknown(t *testing.T, id string) {
	t.Helper()
	startOnKairod(t, e.url, id, "echo", map[string]any{"call_id_rule": 2, "workflow": "echo", "input": "a"})
}

// tick is Tick, and fails with the reason if a run spun meanwhile.
func (e *stuckEnv) tick(t *testing.T, ctx context.Context) {
	t.Helper()
	_, _, err := e.k.Tick(ctx)
	e.proxy.noSpin(t)
	if err != nil {
		t.Fatal(err)
	}
}

func (e *stuckEnv) status(t *testing.T, ctx context.Context, id string) string {
	t.Helper()
	ri, err := e.k.Get(ctx, id)
	if err != nil {
		t.Fatal(err)
	}
	return ri.Status
}

var stuckKinds = []string{"lost", "diverge", "unknown"}

// Suspend mode: a Tick with stuck runs returns, claims each once, and
// drives the ordinary run; the stuck runs stay running, their actions are
// not made again, an event takes them up once more, and an operator can
// cancel them.
func TestKairodStuckRunsDoNotSpinTick(t *testing.T) {
	url, sock := startKairod(t)
	e := newStuckEnv(t, url, sock, kairo.Suspend)
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	e.proxy.onTrip = cancel // a spin ends the test at once

	ids := map[string]string{}
	for _, kind := range stuckKinds {
		ids[kind] = "stuck-" + kind
	}
	e.firstDrive(t, ctx, "lost", ids["lost"])
	e.firstDrive(t, ctx, "diverge", ids["diverge"])
	e.arm(t, ctx, ids["lost"], ids["diverge"])
	e.startUnknown(t, ids["unknown"])
	startOnKairod(t, e.url, "ok-1", "echo", map[string]any{"workflow": "echo", "input": "a"})
	startOnKairod(t, e.url, "flaky-1", "flaky", map[string]any{"workflow": "flaky", "input": "a"})
	actsBefore := e.acts.Load()
	before := map[string]int{}
	for _, id := range ids {
		before[id] = e.proxy.claimed(id)
	}

	e.tick(t, ctx)
	e.proxy.noSpin(t)
	for kind, id := range ids {
		if got := e.proxy.claimed(id) - before[id]; got != 1 {
			t.Errorf("%s: claimed %d times in the Tick, want 1", kind, got)
		}
		if got := e.stuckCount(id); got != 1 {
			t.Errorf("%s: run.stuck %d times, want 1", kind, got)
		}
		if got := e.status(t, ctx, id); got != "running" {
			t.Errorf("%s: status %q, want running", kind, got)
		}
	}
	if e.acts.Load() != actsBefore {
		t.Errorf("actions ran %d times after the first drives, want none", e.acts.Load()-actsBefore)
	}
	// The others went on.
	if got := e.status(t, ctx, "ok-1"); got != "completed" {
		t.Errorf("the ordinary run: %q, want completed", got)
	}
	// A retry asked for by the workflow itself is driven again.
	if got := e.status(t, ctx, "flaky-1"); got != "completed" || e.flaky.Load() != 2 || e.proxy.claimed("flaky-1") != 2 {
		t.Errorf("the run that asked for a retry: %q after %d drives, %d claims, want completed, 2, 2", got, e.flaky.Load(), e.proxy.claimed("flaky-1"))
	}

	// Nothing of them is ready: another Tick claims none of them.
	e.tick(t, ctx)
	for kind, id := range ids {
		if got := e.proxy.claimed(id) - before[id]; got != 1 {
			t.Errorf("%s: claimed %d times by two Ticks, want 1", kind, got)
		}
	}

	// An event takes a stuck run up once more, once: the same id submitted
	// again is driven (and, still stuck, given back).
	for _, kind := range []string{"lost", "diverge"} {
		id := ids[kind]
		n := e.proxy.claimed(id)
		if _, err := kairo.Run[string](ctx, e.k, kind, "a", kairo.WithID(id)); !errors.Is(err, kairo.ErrSuspended) {
			t.Fatalf("%s submitted again: %v", kind, err)
		}
		if got := e.proxy.claimed(id) - n; got != 1 {
			t.Errorf("%s: claimed %d times for the event, want 1", kind, got)
		}
		e.tick(t, ctx)
		if got := e.proxy.claimed(id) - n; got != 1 {
			t.Errorf("%s: claimed %d times for the event and a Tick, want 1", kind, got)
		}
		// A stuck drive is reported (run.stuck), not logged as a retry.
		if lines := e.logs.retried(id); len(lines) > 0 {
			t.Errorf("%s: logged as retried: %q", kind, lines)
		}
	}
	e.proxy.noSpin(t)

	// An operator's cancellation ends them.
	e.proxy.reportTruthfully()
	for kind, id := range ids {
		if err := e.k.Cancel(ctx, id); err != nil {
			t.Fatalf("cancelling %s: %v", kind, err)
		}
		if got := e.status(t, ctx, id); got != "cancelled" {
			t.Errorf("%s after Cancel: %q, want cancelled", kind, got)
		}
	}
}

// Wait mode: the claiming loop does not spin on a stuck run: it takes it up
// once, and an ordinary run made after it is driven.
func TestKairodStuckRunsDoNotSpinWaitMode(t *testing.T) {
	url, sock := startKairod(t)
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	// The first drives are by a process in suspend mode, which stops them at
	// their wait; the claiming loop of the wait-mode process takes them up.
	s := newStuckEnv(t, url, sock, kairo.Suspend)
	ids := map[string]string{}
	for _, kind := range stuckKinds {
		ids[kind] = "stuck-" + kind
	}
	s.firstDrive(t, ctx, "lost", ids["lost"])
	s.firstDrive(t, ctx, "diverge", ids["diverge"])
	if err := s.k.Close(); err != nil {
		t.Fatal(err)
	}
	acts := s.acts.Load()

	// Ready, before the claiming loop starts: the events of the first drives
	// are already counted.
	s.signalOnKairod(t, ids["lost"], "go")
	s.signalOnKairod(t, ids["diverge"], "go")
	w := newStuckEnv(t, url, sock, kairo.Wait, func(w *stuckEnv) {
		w.proxy.loseCallsOf(ids["lost"])
		w.phase.Store(1)
	})
	w.startUnknown(t, ids["unknown"])
	// The ordinary run is made after the stuck ones.
	waitUntil(t, ctx, w.proxy, func() bool {
		for _, id := range ids {
			if w.proxy.claimed(id) < 1 {
				return false
			}
		}
		return true
	})
	startOnKairod(t, url, "ok-1", "echo", map[string]any{"workflow": "echo", "input": "a"})
	waitUntil(t, ctx, w.proxy, func() bool { return w.status(t, ctx, "ok-1") == "completed" })
	startOnKairod(t, url, "flaky-1", "flaky", map[string]any{"workflow": "flaky", "input": "a"})
	waitUntil(t, ctx, w.proxy, func() bool { return w.status(t, ctx, "flaky-1") == "completed" })
	w.proxy.noSpin(t)
	for kind, id := range ids {
		if got := w.proxy.claimed(id); got != 1 {
			t.Errorf("%s: claimed %d times, want 1", kind, got)
		}
		if got := w.stuckCount(id); got != 1 {
			t.Errorf("%s: run.stuck %d times, want 1", kind, got)
		}
		if got := w.status(t, ctx, id); got != "running" {
			t.Errorf("%s: status %q, want running", kind, got)
		}
	}
	if w.flaky.Load() != 2 || w.proxy.claimed("flaky-1") != 2 {
		t.Errorf("the run that asked for a retry: %d drives, %d claims, want 2, 2", w.flaky.Load(), w.proxy.claimed("flaky-1"))
	}
	if w.acts.Load() != 0 || s.acts.Load() != acts {
		t.Errorf("actions ran again: %d here, %d before", w.acts.Load(), s.acts.Load()-acts)
	}
	w.proxy.reportTruthfully()
	for kind, id := range ids {
		if err := w.k.Cancel(ctx, id); err != nil {
			t.Fatalf("cancelling %s: %v", kind, err)
		}
		waitUntil(t, ctx, w.proxy, func() bool { return w.status(t, ctx, id) == "cancelled" })
	}
}

// waitUntil waits for cond, checked as the proxy sees drives, without a
// fixed sleep: it yields between checks, and gives up with the context or
// when a run spins.
func waitUntil(t *testing.T, ctx context.Context, p *driveProxy, cond func() bool) {
	t.Helper()
	for !cond() {
		p.noSpin(t)
		if ctx.Err() != nil {
			t.Fatal("gave up waiting: ", ctx.Err())
		}
		time.Sleep(time.Millisecond)
	}
}
