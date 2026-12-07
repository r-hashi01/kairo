package daemon

import (
	"context"
	"testing"

	"github.com/r-hashi01/kairo/core"
	"github.com/r-hashi01/kairo/engine"
	"github.com/r-hashi01/kairo/ir"
)

// A notice that another generation of a run id was abandoned (ADR 0094)
// is not sent to Dify, which knows the run by its id only and would end
// the run that answers for it; it counts as acknowledged. The notice of
// the generation that answers is sent.
func TestAbandonNoticeOfAnotherGenerationIsNotSent(t *testing.T) {
	ctx := context.Background()
	e, err := engine.New(engine.Config{Shards: 1, Registry: ir.NewRegistry()})
	if err != nil {
		t.Fatal(err)
	}
	def, err := ir.ParseDefinition([]byte(`{"name":"gate","root":{"kind":"wait","id":"w","signal":"go"}}`))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := e.RegisterPlan(def); err != nil {
		t.Fatal(err)
	}
	if err := e.Start(); err != nil {
		t.Fatal(err)
	}
	defer e.Close()
	if _, err := e.Submit(ctx, engine.SubmitRequest{Plan: "gate", Tenant: "t", RunID: "x"}); err != nil {
		t.Fatal(err)
	}
	ri, err := e.Get(ctx, "x")
	if err != nil || ri.Generation == "" {
		t.Fatalf("Get: %+v %v", ri, err)
	}
	d := &Daemon{E: e, plans: map[string]*ir.Plan{}}
	f := newFeed(d, 1)
	c := &conn{id: 1, parts: map[int]int{0: 0}, changed: make(chan struct{}, 1)}
	f.parts[0].holder = c
	notice := func(lsn uint64, gen string) engine.FeedEntry {
		tr := core.Trace{Kind: core.TrRunAbandoned, Status: "failed", ErrType: engine.ErrorCodeRunAbandoned}
		return engine.FeedEntry{Cursor: engine.Cursor{Tier: engine.TierFile, LSN: lsn}, RunID: "x", Generation: gen, Trace: &tr}
	}
	f.add(ctx, notice(5, "0123456789abcdef0123456789abcdef"))
	f.add(ctx, notice(6, ri.Generation))
	evs := f.next(c, 10)
	if len(evs) != 1 || evs[0].ID != entryID(engine.Cursor{Tier: engine.TierFile, LSN: 6}) || evs[0].Kind != "run_abandoned" {
		t.Fatalf("sent %+v, want only the notice of the generation that answers", evs)
	}
}
