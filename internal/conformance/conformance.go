// Package conformance is the shared runner of the SDKs' contract checks
// (docs/verification-model.ja.md, sections 6 and 7): one runner, one set of
// operation sequences (the traces TLC writes, and random ones), one truth
// and one judgment of the domain's properties; each SDK only gives a Driver,
// which operates its public API and reports what it observed. A contract
// defined here is checked on every SDK whose driver declares the feature.
//
// The runner owns kairod (its engine, HTTP API and worker socket, in this
// process, on a clock it moves) and a proxy before its HTTP API that holds
// a request where the test picks: the interleavings an SDK on kairod has.
package conformance

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/r-hashi01/kairo/api"
	"github.com/r-hashi01/kairo/engine"
	"github.com/r-hashi01/kairo/protocol"
)

// Outcome is what an SDK gave back: a value, or the kind of error (lost: a
// result lost, ResultLostError; refused:request, refused:parent: a
// submission refused as made for another request, or under another
// parent; resume-expired: a workflow past kairod's retention not resumed,
// ADR 0105; suspended: the workflow waits; error: any other, with its
// message in Detail).
type Outcome struct {
	Kind  string // ok, lost, refused:request, refused:parent, resume-expired, suspended, error
	Value string
	// Of a result lost: why (not-kept: its run gone, its result no longer
	// kept; replaced: another run of its id in its place), and the id of
	// the call whose result it is ("": the run's own).
	Reason, Call string
	// Suspended: the workflow's Run stopped short of its end (suspend
	// mode), whatever its Kind tells of why: it waits, or its drive
	// stopped at a call (a result lost, a refusal).
	Suspended bool
	Detail    string
}

// Driver operates one SDK on kairod through its public API, and reports
// what it observed. It decides nothing.
//
// The fixtures every driver registers:
//
//	echo    a workflow returning its input (a string); each run of its
//	        function is counted by its input (Effects)
//	parent  a workflow calling the child workflow echo with "x", then
//	        waiting for signal "go", and returning the child's result; each
//	        child result its function was given is reported (ChildSeen)
type Driver interface {
	// Start connects to kairod at url (its worker socket sock), in suspend
	// mode, with the fixtures registered.
	Start(ctx context.Context, url, sock string) error
	// Run runs workflow name with input under id, and gives back what Run
	// gave back.
	Run(ctx context.Context, name, id, input string) Outcome
	// Signal sends signal name with payload to workflow id (a run of
	// parent), then runs it again under id (its replay, in suspend mode),
	// and gives back what that Run gave back.
	Signal(ctx context.Context, id, name, payload string) Outcome
	// Effects: how many times echo's function ran, by input.
	Effects() map[string]int
	// ChildSeen: the child results parent's function was given, in order.
	ChildSeen() []Outcome
	Close() error
}

// kairod: its engine, HTTP API and worker socket, in this process, as
// cmd/kairod assembles them, on a clock the runner moves (skew).
type kairod struct {
	url, sock string
	skew      *atomic.Int64
	proxy     *holdProxy
	e         *engine.Engine
}

func startKairod(t *testing.T) *kairod {
	t.Helper()
	dir, err := os.MkdirTemp("", "kc") // short: a unix socket's path is
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(dir) })
	k := &kairod{skew: &atomic.Int64{}}
	e, err := engine.New(engine.Config{Shards: 1, RecentRuns: 1, DataDir: filepath.Join(dir, "data"), NoSync: true,
		Now: func() time.Time { return time.Now().Add(time.Duration(k.skew.Load())) }})
	if err != nil {
		t.Fatal(err)
	}
	if err := e.Start(); err != nil {
		t.Fatal(err)
	}
	k.e = e
	k.sock = filepath.Join(dir, "w.sock")
	l, err := net.Listen("unix", k.sock)
	if err != nil {
		t.Fatal(err)
	}
	go (&protocol.Server{E: e}).Serve(l)
	srv := httptest.NewServer((&api.API{E: e}).Handler())
	k.proxy = newHoldProxy(t, srv.URL)
	k.url = srv.URL
	t.Cleanup(func() {
		srv.Close()
		l.Close()
		e.Close()
	})
	return k
}

// holdProxy forwards to kairod, holding one request the runner picks, once
// kairod answered it, until released; and records the submissions.
type holdProxy struct {
	*httptest.Server
	t      *testing.T
	mu     sync.Mutex
	pick   func(body map[string]any) bool
	before bool // hold the request before it reaches kairod, not its answer
	held   chan struct{}
	free   chan struct{}
	posted []map[string]any
}

func newHoldProxy(t *testing.T, target string) *holdProxy {
	t.Helper()
	u, err := url.Parse(target)
	if err != nil {
		t.Fatal(err)
	}
	hp := &holdProxy{t: t}
	rp := httputil.NewSingleHostReverseProxy(u)
	rp.ModifyResponse = func(resp *http.Response) error {
		if resp.Request.Header.Get("X-Conformance-Hold") != "" {
			hp.mu.Lock()
			held, free := hp.held, hp.free
			hp.mu.Unlock()
			close(held)
			<-free
		}
		return nil
	}
	hp.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPost && r.URL.Path == "/v1/runs" {
			b, _ := io.ReadAll(r.Body)
			r.Body = io.NopCloser(bytes.NewReader(b))
			var m map[string]any
			_ = json.Unmarshal(b, &m)
			hp.mu.Lock()
			hp.posted = append(hp.posted, m)
			before := false
			var held, free chan struct{}
			if hp.pick != nil && hp.pick(m) {
				hp.pick = nil
				if hp.before {
					before, held, free = true, hp.held, hp.free
				} else {
					r.Header.Set("X-Conformance-Hold", "1")
				}
			}
			hp.mu.Unlock()
			if before {
				close(held)
				<-free // kairod has not seen it yet
			}
		}
		rp.ServeHTTP(w, r)
	}))
	t.Cleanup(hp.Close)
	return hp
}

// hold holds the answer to the next submission pick takes: held is closed
// once kairod answered it; release lets it go on. It is released when the
// test ends too, however it ends: a test that failed holding it still
// closes the proxy (whose Close waits for the held request).
func (hp *holdProxy) hold(pick func(map[string]any) bool) (held <-chan struct{}, release func()) {
	return hp.holdAt(pick, false)
}

// holdBefore holds the next submission pick takes before it reaches
// kairod: held is closed once it is held; release lets it go on to kairod.
func (hp *holdProxy) holdBefore(pick func(map[string]any) bool) (held <-chan struct{}, release func()) {
	return hp.holdAt(pick, true)
}

func (hp *holdProxy) holdAt(pick func(map[string]any) bool, before bool) (held <-chan struct{}, release func()) {
	hp.mu.Lock()
	defer hp.mu.Unlock()
	hp.pick, hp.before = pick, before
	hp.held, hp.free = make(chan struct{}), make(chan struct{})
	free := hp.free
	release = sync.OnceFunc(func() { close(free) })
	hp.t.Cleanup(release) // before the proxy's Close (cleanups run last first)
	return hp.held, release
}

// drop withdraws a hold nothing took (the request it waited for did not
// come).
func (hp *holdProxy) drop() {
	hp.mu.Lock()
	defer hp.mu.Unlock()
	hp.pick = nil
}

// last: the last submission pick takes, as it was posted.
func (hp *holdProxy) last(pick func(map[string]any) bool) map[string]any {
	hp.mu.Lock()
	defer hp.mu.Unlock()
	for i := len(hp.posted) - 1; i >= 0; i-- {
		if pick(hp.posted[i]) {
			return hp.posted[i]
		}
	}
	return nil
}

// marked: run id finished and its marker is in kairod's index: kairod
// answers for it (Get finds it) while it is not among its recent runs
// (Engine.Finished), which a finished run leaves only once marked.
func (k *kairod) marked(t *testing.T, id string) bool {
	return !k.e.Finished(id) && k.status(t, id) != "none"
}

// status: run id's status as kairod keeps it (its HTTP API, not through
// the proxy nor any SDK): what the runner observes of a run's state.
func (k *kairod) status(t *testing.T, id string) string {
	t.Helper()
	resp, err := http.Get(k.url + "/v1/runs/" + url.PathEscape(id))
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusNotFound {
		return "none"
	}
	var ri struct {
		Status string `json:"status"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&ri); err != nil {
		t.Fatal(err)
	}
	return ri.Status
}

// submitRaw submits body to kairod as it is (a run made, not driven).
func (k *kairod) submitRaw(t *testing.T, body map[string]any) {
	t.Helper()
	b, _ := json.Marshal(body)
	resp, err := http.Post(k.url+"/v1/runs", "application/json", bytes.NewReader(b))
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode/100 != 2 {
		t.Fatalf("submit %v: %s", body, resp.Status)
	}
}
