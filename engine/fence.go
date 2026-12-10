package engine

import (
	"errors"
	"log"

	"github.com/r-hashi01/kairo/blob"
	"github.com/r-hashi01/kairo/wal"
)

// Losing the storage to a newer owner (ADR 0091). The storage refuses every
// change from this engine from then on (a log append, a snapshot, a blob).
// The engine stops: it hands out no new command, accepts nothing, and
// releases everyone waiting with ErrFenced, which says the outcome is
// unknown. It never claims the storage back; a restart is a new owner.

// checkFenced stops the engine if err says the storage was taken over.
func (e *Engine) checkFenced(err error) {
	if err != nil && errors.Is(err, wal.ErrFenced) {
		e.fence(err)
	}
}

func (e *Engine) fence(err error) {
	e.fenceOnce.Do(func() {
		log.Printf("kairo: the storage was taken over by a newer owner; this engine stops: %v", err)
		close(e.fenced) // waiters and new requests get ErrFenced from here on
		// No new command from here on: what was handed out sees its
		// context end, as when the engine closes.
		e.closeDispatcher()
		e.notifyDrive() // long polls for a workflow claim ask again, and get ErrFenced
		// The rest of Close waits for the shard loops, and this may run on
		// one: stop from a goroutine of its own (once per engine), after
		// Start, which may be running (recovery writes too), is done.
		go func() {
			e.startMu.Lock()
			e.startMu.Unlock()
			e.Close()
		}()
	})
}

func (e *Engine) closeDispatcher() { e.dispOnce.Do(e.disp.Close) }

// StorageError tells the engine of an error from a write to its storage
// made outside it, such as kairod's plan catalog (ADR 0087). If the
// storage was taken over, the engine stops as if it had seen it itself
// (ADR 0091). Other errors are left to the caller.
func (e *Engine) StorageError(err error) { e.checkFenced(err) }

// Fenced is ErrFenced once the engine stopped because its storage was
// taken over, nil otherwise. Requests that return nothing (Signal,
// Resolve, ...) are dropped from then on; a caller that answers someone
// checks it to say so.
func (e *Engine) Fenced() error {
	select {
	case <-e.fenced:
		return ErrFenced
	default:
		return nil
	}
}

// closedErr is the error of a request refused because the engine stopped.
func (e *Engine) closedErr() error {
	select {
	case <-e.fenced:
		return ErrFenced
	default:
		return ErrClosed
	}
}

// fenceStore reports a change refused because the store was taken over
// to the engine. It keeps the inner store's groups (ADR 0024).
type fenceStore struct {
	blob.Store
	e *Engine
}

func (s *fenceStore) Put(key string, data []byte) error {
	err := s.Store.Put(key, data)
	s.e.checkFenced(err)
	return err
}

func (s *fenceStore) Delete(key string) error {
	err := s.Store.Delete(key)
	s.e.checkFenced(err)
	return err
}

// DeleteIf deletes key if match takes its content, if the store can (ADR
// 0096).
func (s *fenceStore) DeleteIf(key string, match func(content []byte) bool) error {
	cd, ok := s.Store.(blob.ConditionalDeleter)
	if !ok {
		return blob.ErrNoConditionalDelete
	}
	err := cd.DeleteIf(key, match)
	s.e.checkFenced(err)
	return err
}

// DeleteListed deletes a listed object of group if match takes its
// content, if the store can (ADR 0096).
func (s *fenceStore) DeleteListed(group, name string, match func(stored []byte) bool) error {
	ld, ok := s.Store.(blob.ListedDeleter)
	if !ok {
		return blob.ErrNoConditionalDelete
	}
	err := ld.DeleteListed(group, name, match)
	s.e.checkFenced(err)
	return err
}

// ListedNamesAreKeys: as the store says.
func (s *fenceStore) ListedNamesAreKeys() bool { return blob.ListedNamesAreKeys(s.Store) }

// CanDeleteListed: the store deletes listed objects conditionally.
func (s *fenceStore) CanDeleteListed() bool { return blob.CanDeleteListed(s.Store) }

// CanDeleteIf: the store deletes conditionally.
func (s *fenceStore) CanDeleteIf() bool { return blob.CanDeleteIf(s.Store) }

// ListGroup lists the group's objects, if the store can (ADR 0096). It
// changes nothing: no fence to check.
func (s *fenceStore) ListGroup(group string, fn func(name string, stored []byte) error) error {
	l, ok := s.Store.(blob.GroupLister)
	if !ok {
		return blob.ErrNoListing
	}
	return l.ListGroup(group, fn)
}

func (s *fenceStore) DeleteGroup(group string) error {
	g, ok := s.Store.(blob.Grouper)
	if !ok {
		return blob.ErrNoGroups
	}
	err := g.DeleteGroup(group)
	s.e.checkFenced(err)
	return err
}
