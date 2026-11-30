package engine

import (
	"crypto/rand"
	"encoding/hex"

	"github.com/r-hashi01/kairo/blob"
	"github.com/r-hashi01/kairo/task"
)

// runGen identifies one run among the runs that reused its id over time
// (ADR 0092). It is drawn at random when a run starts and is durable with
// its start: a retry of the same run keeps it. It says which run a record,
// a snapshot, a blob or a result belongs to; it says nothing of their
// order.
//
// The zero value is a run that predates generations (a legacy run): its
// records, snapshot and blobs keep their earlier formats and keys.
type runGen [16]byte

func newRunGen() (runGen, error) {
	var g runGen
	_, err := rand.Read(g[:])
	return g, err
}

func (g runGen) legacy() bool { return g == runGen{} }

func (g runGen) String() string {
	if g.legacy() {
		return "legacy"
	}
	return hex.EncodeToString(g[:])
}

// The keys of a run's objects. A legacy run keeps its earlier keys. A run
// with a generation appends "#" and the generation to the run id: "#"
// sorts before "/", so a legacy run's group ("run/<id>", deleted as the
// names starting with "run/<id>/") never covers a later run's
// ("run/<id>#<gen>"), and neither do its snapshot and kept output.

// runGenOf returns the generation of the run with id in memory, if any.
func (e *Engine) runGenOf(id string) (runGen, bool) {
	reply := make(chan runGen, 1)
	e.shardFor(id).inbox.Push(msg{kind: mQueryGen, runID: id, genReply: reply})
	select {
	case g := <-reply:
		return g, !g.legacy()
	case <-e.stopped:
		return runGen{}, false
	}
}

func snapKey(id string, g runGen) string {
	if g.legacy() {
		return "snap/" + id
	}
	return "snap/" + id + "#" + g.String()
}

// putRunContent stores data in the group of the run t belongs to: the
// generation t was sent for, whatever run has its id now (ADR 0092).
func (e *Engine) putRunContent(t *task.Task, data []byte) (string, error) {
	k := runGroup(t.RunID, runGen(t.Gen)) + "/" + blob.ContentKey(data)
	return k, e.blobs.Put(k, data)
}

func runGroup(id string, g runGen) string {
	if g.legacy() {
		return blob.RunGroup(id)
	}
	return blob.RunGroup(id + "#" + g.String())
}
