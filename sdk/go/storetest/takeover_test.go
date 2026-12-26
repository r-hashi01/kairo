package storetest

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	kairo "github.com/r-hashi01/kairo/sdk/go"
)

// commitWorld is a PostgreSQL database where the COMMIT that settles a call
// waits for the test, and a workflow w on it that waits for a signal and,
// beside that, runs a step until let go.
type commitWorld struct {
	t      *testing.T
	db     *sql.DB
	holder *sql.Conn
	store  kairo.Store
	prefix string
	key    int64

	running, letGo chan struct{} // of the step
	letStepGo      func()
	letCommit      func()
}

func newCommitWorld(t *testing.T) *commitWorld {
	dsn := os.Getenv("KAIRO_SDK_PG_DSN")
	if dsn == "" {
		t.Skip("KAIRO_SDK_PG_DSN not set")
	}
	w := &commitWorld{t: t, prefix: fmt.Sprintf("kgo%d_%d_", os.Getpid(), pgSeq.Add(1)), key: int64(os.Getpid())<<20 + pgSeq.Add(1),
		running: make(chan struct{}), letGo: make(chan struct{}), letCommit: func() {}}
	w.letStepGo = sync.OnceFunc(func() { close(w.letGo) })
	var err error
	if w.db, err = sql.Open("pgx", dsn); err != nil {
		t.Fatal(err)
	}
	if w.holder, err = w.db.Conn(context.Background()); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		w.holder.Close()
		for _, tbl := range []string{"run", "event", "timer", "lease", "rate", "counter"} {
			w.db.ExecContext(context.Background(), "DROP TABLE IF EXISTS "+w.prefix+tbl)
		}
		w.db.ExecContext(context.Background(), "DROP FUNCTION IF EXISTS "+w.prefix+"hold()")
		w.db.Close()
	})
	if w.store, err = kairo.NewSQLStore(w.db, kairo.Postgres, w.prefix); err != nil {
		t.Fatal(err)
	}
	return w
}

func (w *commitWorld) open(owner string) *kairo.Kairo {
	w.t.Helper()
	ctx := context.Background()
	k, err := kairo.Open(ctx, kairo.Options{Store: w.store, Mode: kairo.Suspend, Owner: owner, Lease: time.Minute})
	if err != nil {
		w.t.Fatal(err)
	}
	kairo.Action(k, "step", kairo.Real, func(*kairo.TaskContext, any) (string, error) {
		close(w.running)
		<-w.letGo
		return "stepped", nil
	})
	kairo.Workflow(k, "w", func(c *kairo.Context, _ any) (string, error) {
		err := kairo.Parallel(c, func(c *kairo.Context) error {
			_, err := kairo.WaitFor[string](c, "go")
			return err
		}, func(c *kairo.Context) error {
			_, err := kairo.Call[string](c, "step", nil)
			return err
		})
		return "both", err
	})
	if err := k.Start(ctx); err != nil {
		w.t.Fatal(err)
	}
	w.t.Cleanup(func() { // whatever failed, nothing is left to wait for
		w.letStepGo()
		w.letCommit()
		k.Close()
	})
	return k
}

func (w *commitWorld) run(k *kairo.Kairo) chan error {
	res := make(chan error, 1)
	go func() {
		_, err := kairo.Run[string](context.Background(), k, "w", nil, kairo.WithID("w1"))
		res <- err
	}()
	select {
	case <-w.running:
	case <-time.After(20 * time.Second):
		w.t.Fatal("the step did not start")
	}
	w.until("the wait was not made", func() bool { return w.count(`SELECT count(*) FROM `+w.prefix+`run WHERE parent = 'w1'`) == 2 })
	return res
}

// holdCommit has the COMMIT that settles a call of plan wait, until
// letCommit.
func (w *commitWorld) holdCommit(plan string) {
	w.exec(fmt.Sprintf(`SELECT pg_advisory_lock(%d)`, w.key))
	w.exec(fmt.Sprintf(`CREATE FUNCTION %shold() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN PERFORM pg_advisory_xact_lock(%d); RETURN NULL; END $$`, w.prefix, w.key))
	w.exec(fmt.Sprintf(`CREATE CONSTRAINT TRIGGER hold AFTER UPDATE ON %srun DEFERRABLE INITIALLY DEFERRED
		FOR EACH ROW WHEN (NEW.status = 'completed' AND NEW.plan LIKE '%%%s%%') EXECUTE FUNCTION %shold()`, w.prefix, plan, w.prefix))
	w.letCommit = sync.OnceFunc(func() { w.exec(fmt.Sprintf(`SELECT pg_advisory_unlock(%d)`, w.key)) })
}

func (w *commitWorld) exec(q string) {
	w.t.Helper()
	if _, err := w.holder.ExecContext(context.Background(), q); err != nil {
		w.t.Fatal(err)
	}
}

func (w *commitWorld) count(q string, args ...any) (n int) {
	w.t.Helper()
	if err := w.db.QueryRowContext(context.Background(), q, args...).Scan(&n); err != nil {
		w.t.Fatal(err)
	}
	return n
}

// committing: a COMMIT waits for the test.
func (w *commitWorld) committing() bool {
	return w.count(`SELECT count(*) FROM pg_locks WHERE locktype = 'advisory' AND NOT granted AND ((classid::bigint << 32) | objid::bigint) = $1`, w.key) > 0
}

// blocked: a statement on the store's table waits for a transaction.
func (w *commitWorld) blocked(table string) bool {
	return w.count(`SELECT count(*) FROM pg_stat_activity WHERE wait_event_type = 'Lock' AND wait_event = 'transactionid' AND query LIKE '%' || $1 || '%'`, w.prefix+table) > 0
}

func (w *commitWorld) until(otherwise string, cond func() bool) {
	w.t.Helper()
	for deadline := time.Now().Add(10 * time.Second); !cond(); time.Sleep(5 * time.Millisecond) {
		if time.Now().After(deadline) {
			w.t.Fatal(otherwise)
		}
	}
}

func (w *commitWorld) goesOn() {
	w.t.Helper()
	w.until("w1 is not driven on", func() bool {
		return w.count(`SELECT count(*) FROM `+w.prefix+`run WHERE id = 'w1' AND status = 'completed'`) == 1
	})
}

// A process takes a drive lease over while the outcome of a step, run by the
// process that had it, is being committed: that transaction found the lease
// held, and left out what tells to drive on. The replay of the process that
// took over waits for it, and reads the outcome (ADR 0107).
func TestPostgresTakeOverReadsTheOutcomeUnderWay(t *testing.T) {
	w := newCommitWorld(t)
	ctx := context.Background()
	p, q := w.open("p"), w.open("q")
	w.run(p)
	if err := q.Signal(ctx, "w1", "go", "s"); err != nil {
		t.Fatal(err)
	}
	w.holdCommit("step")
	w.letStepGo()
	w.until("the outcome's COMMIT does not wait", w.committing)
	// The drive lease alone is over, and q takes it.
	w.exec(`UPDATE ` + w.prefix + `lease SET until = 1 WHERE run = 'w1' AND act = 0`)
	ticked := make(chan error, 1)
	go func() { _, _, err := q.Tick(ctx); ticked <- err }()
	w.until("q's replay does not wait for the outcome", func() bool {
		select {
		case err := <-ticked:
			t.Fatalf("q's tick did not wait: %v", err)
		default:
		}
		return w.blocked("run")
	})
	w.letCommit()
	if err := <-ticked; err != nil {
		t.Fatal(err)
	}
	w.goesOn()
}

// getGate holds the first Get of a run of plan, once it is read.
type getGate struct {
	kairo.Store
	plan        string
	on          atomic.Bool
	held, letGo chan struct{}
}

func (g *getGate) Get(ctx context.Context, id string) (*kairo.RunRow, error) {
	row, err := g.Store.Get(ctx, id)
	if row != nil && strings.Contains(row.Plan, g.plan) && g.on.CompareAndSwap(true, false) {
		close(g.held)
		<-g.letGo
	}
	return row, err
}

// A signal settles a wait that a replay here has found and not read yet. The
// replay does not wait for it, as for a step it runs: it reads the wait
// unsettled before the signal's COMMIT, which leaves the workflow to be
// driven on.
func TestPostgresSignalUnderWayAsTheReplayReads(t *testing.T) {
	w := newCommitWorld(t)
	gate := &getGate{Store: w.store, plan: "go", held: make(chan struct{}), letGo: make(chan struct{})}
	letGet := sync.OnceFunc(func() { close(gate.letGo) })
	w.store = gate
	p := w.open("p")
	t.Cleanup(letGet) // before p closes
	first := w.run(p)
	w.letStepGo()
	if err := <-first; !errors.Is(err, kairo.ErrSuspended) {
		t.Fatalf("the first drive: %v", err)
	}
	gate.on.Store(true)
	res := make(chan error, 1)
	go func() {
		_, err := kairo.Run[string](context.Background(), p, "w", nil, kairo.WithID("w1"))
		res <- err
	}()
	select {
	case <-gate.held:
	case <-time.After(20 * time.Second):
		t.Fatal("the replay did not find the wait")
	}
	w.holdCommit("go")
	sent := make(chan error, 1)
	go func() { sent <- p.Signal(context.Background(), "w1", "go", "s") }()
	w.until("the signal's COMMIT does not wait", w.committing)
	letGet()
	// The replay read the wait, unsettled: its drive ends, or waits to end
	// for the lease the signal's transaction wrote.
	ended := false
	w.until("the drive does not end", func() bool {
		select {
		case err := <-res:
			if !errors.Is(err, kairo.ErrSuspended) {
				t.Fatalf("the drive: %v", err)
			}
			ended = true
		default:
		}
		return ended || w.blocked("lease")
	})
	w.letCommit()
	if err := <-sent; err != nil {
		t.Fatal(err)
	}
	w.goesOn()
}
