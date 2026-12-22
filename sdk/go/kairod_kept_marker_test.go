package kairo_test

import (
	"context"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/r-hashi01/kairo/blob"
	"github.com/r-hashi01/kairo/engine"
	kairo "github.com/r-hashi01/kairo/sdk/go"
)

// gatedKept holds the keeping of run id's output (its blob kept/<id>#...)
// until free is closed; entered is closed once it is being kept.
type gatedKept struct {
	*blob.Mem
	id            string
	entered, free chan struct{}
}

func (b *gatedKept) Put(key string, data []byte) error {
	if strings.HasPrefix(key, "kept/"+b.id+"#") {
		close(b.entered)
		<-b.free
	}
	return b.Mem.Put(key, data)
}

// Issue 261: a finished run whose output is being kept, its marker not
// made yet, is found all along: not dropped meanwhile with the recent runs
// other runs move on. Its marker's time is when it finished, not when the
// marker is made: its retention runs from its end.
func TestKairodRunFoundWhileItsOutputIsKept(t *testing.T) {
	for _, tc := range []string{"found", "retention-from-its-end"} {
		t.Run(tc, func(t *testing.T) {
			var skew atomic.Int64
			b := &gatedKept{Mem: blob.NewMem(), id: "wf", entered: make(chan struct{}), free: make(chan struct{})}
			resume := sync.OnceFunc(func() { close(b.free) })
			target, sock := startKairodWith(t, engine.Config{Shards: 1, RecentRuns: 1, Blobs: b,
				Now: func() time.Time { return time.Now().Add(time.Duration(skew.Load())) }})
			defer resume()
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
			run := func(id string) (string, error) {
				return kairo.Run[string](ctx, k, "echo", "first", kairo.WithID(id))
			}
			if out, err := run("wf"); err != nil || out != "first" {
				t.Fatalf("wf: %q %v", out, err)
			}
			<-b.entered // its output being kept: no marker yet
			finishedAt := getRaw(t, target, "wf")["finished_at"]
			switch tc {
			case "found":
				held, release := hp.hold(false, submitted("wf"))
				defer release()
				again := make(chan error, 1)
				go func() {
					out, err := run("wf")
					if err == nil && out != "first" {
						t.Errorf("wf again: %q", out)
					}
					again <- err
				}()
				<-held
				if _, err := run("evict"); err != nil { // wf is past RecentRuns now
					t.Fatal(err)
				}
				if ri := getRaw(t, target, "wf"); ri["status"] != "completed" || ri["finished_at"] != finishedAt {
					t.Fatalf("wf while its output is kept, past the recent runs: %v", ri)
				}
				release()
				if err := <-again; err != nil {
					t.Fatalf("wf again, within its retention: %v", err)
				}
				resume()
			case "retention-from-its-end":
				skew.Add(int64(25 * time.Hour)) // its retention ends while its output is kept
				if _, err := run("evict"); err != nil {
					t.Fatal(err)
				}
				resume()
				// Once marked, it goes: its marker is of its end, 25 hours
				// before. Until then, it is found as it finished.
				deadline := time.Now().Add(10 * time.Second)
				for {
					ri := getRaw(t, target, "wf")
					if _, unknown := ri["error"]; unknown {
						break
					}
					if ri["finished_at"] != finishedAt {
						t.Fatalf("wf's finish moved to %v from %v", ri["finished_at"], finishedAt)
					}
					if time.Now().After(deadline) {
						t.Fatalf("wf is still found, its retention ended: %v", ri)
					}
					time.Sleep(time.Millisecond)
				}
			}
		})
	}
}
