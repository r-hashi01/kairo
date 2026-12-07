package engine

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/r-hashi01/kairo/core"
	"github.com/r-hashi01/kairo/wal"
)

// Issue 173: the traces recovery produces again reach the feed in the
// order of their log positions within a shard and tier, whatever the
// order of the runs. A subscriber acknowledging each entry as it reads it
// acknowledges every earlier position too: none of them may come later.
func TestTracesProducedAgainInLogOrder(t *testing.T) {
	const gate = `{"name":"gate","root":{"kind":"wait","id":"w","signal":"go"}}`
	st := newSharedStorage()
	feeds := []string{"f"}
	start := func() *Engine {
		c := st.config()
		c.Feeds = feeds
		e := newEngine(t, c)
		mustPlan(t, e, gate)
		if err := e.Start(); err != nil {
			t.Fatal(err)
		}
		return e
	}
	e1 := start()
	f, err := e1.Subscribe("f")
	if err != nil {
		t.Fatal(err)
	}
	ft := TierFile
	if _, err := submit(e1, SubmitRequest{Plan: "gate", Tenant: "t", Tier: &ft, RunID: "before"}); err != nil {
		t.Fatal(err)
	}
	// An acknowledged position, so that what follows is produced again.
	for acked := false; !acked; {
		es, err := f.Next(context.Background(), 0)
		if err != nil {
			t.Fatal(err)
		}
		for _, en := range es {
			if en.RunID == "before" {
				if err := f.Ack(en.Cursor); err != nil {
					t.Fatal(err)
				}
				acked = true
			}
		}
	}
	gatePlan := e1.plan("gate")
	e1.Close()

	// y's records, then z's, then y's signal: y is found first, but its
	// last event is past z's.
	var b []byte
	for i, id := range []string{"y", "z"} {
		m := &startMeta{RunID: id, Plan: "gate", PlanHash: gatePlan.Hash, Tenant: "t", Tier: TierFile, Gen: runGen{byte(i + 1)}}
		b = wal.Frame(b, encodeStart(nil, m))
		b = wal.Frame(b, encodeEvent(nil, id, &core.Event{Kind: core.EvStart, At: 1, Data: json.RawMessage(`{}`)}))
	}
	b = wal.Frame(b, encodeEvent(nil, "y", &core.Event{Kind: core.EvSignal, At: time.Now().UnixMilli(), Name: "go", Data: json.RawMessage(`1`)}))
	if err := st.sink("file-0").Append(b); err != nil {
		t.Fatal(err)
	}

	e2 := start()
	defer e2.Close()
	f2, err := e2.Subscribe("f")
	if err != nil {
		t.Fatal(err)
	}
	var last uint64
	seen := map[string]bool{}
	// Bounded, so that an entry skipped fails the test instead of hanging
	// it: this is no time the test measures.
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	for !seen["y-end"] || !seen["z"] {
		es, err := f2.Next(ctx, 1)
		if err != nil {
			t.Fatalf("after %v: %v (an entry was skipped)", seen, err)
		}
		en := es[0]
		if en.Cursor.LSN < last {
			t.Fatalf("%s's entry at LSN %d after LSN %d", en.RunID, en.Cursor.LSN, last)
		}
		last = en.Cursor.LSN
		if err := f2.Ack(en.Cursor); err != nil {
			t.Fatal(err)
		}
		seen[en.RunID] = true
		if en.RunID == "y" && en.Trace != nil && en.Trace.Kind == core.TrRunEnd {
			seen["y-end"] = true
		}
	}
}
