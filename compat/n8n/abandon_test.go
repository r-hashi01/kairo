package n8n

import (
	"context"
	"testing"

	"github.com/r-hashi01/kairo/core"
	"github.com/r-hashi01/kairo/engine"
	"github.com/r-hashi01/kairo/ir"
)

// A notice that a run was abandoned (ADR 0094) ends the execution only if
// it is about the generation the execution follows: another generation of
// the run id, abandoned, leaves it as it is.
func TestAbandonNoticeEndsOnlyItsGeneration(t *testing.T) {
	d := &Daemon{runs: map[string]*runInfo{"x": {exec: &Execution{ID: "x", WorkflowID: "wf"}, gen: "b", plan: &ir.Plan{}}}}
	notice := func(gen string) []engine.FeedEntry {
		tr := core.Trace{Kind: core.TrRunAbandoned, Status: "failed", ErrType: engine.ErrorCodeRunAbandoned}
		return []engine.FeedEntry{{Cursor: engine.Cursor{Tier: engine.TierFile, LSN: 7}, RunID: "x", Generation: gen, Trace: &tr}}
	}
	b, err := d.read(context.Background(), notice("a"))
	if err != nil {
		t.Fatal(err)
	}
	if len(b.events) != 0 || len(b.ended) != 0 || len(b.w) != 0 || d.runs["x"] == nil {
		t.Fatalf("another generation's notice: %+v", b)
	}
	b, err = d.read(context.Background(), notice("b"))
	if err != nil {
		t.Fatal(err)
	}
	if len(b.events) != 1 || b.events[0].Type != "execution:failed" || len(b.ended) != 1 || d.runs["x"] != nil {
		t.Fatalf("its own generation's notice: %+v", b)
	}
}
