package blob

import (
	"errors"
	"sync"

	"github.com/r-hashi01/kairo/seal"
)

// Encrypted wraps a store so objects are sealed (ADR 0021) and their names
// hidden: the stored name is a keyed hash, so it reveals neither run ids
// nor, for content-addressed blobs, a hash of the plaintext.
func Encrypted(inner Store, keys seal.Keys) Store {
	return &encStore{inner: inner, keys: keys, openers: sync.Pool{New: func() any { return seal.NewOpener(keys) }}}
}

type encStore struct {
	inner   Store
	keys    seal.Keys
	openers sync.Pool
}

// ErrNoGroups: the inner store cannot delete groups.
var ErrNoGroups = errors.New("blob: store does not support DeleteGroup")

func aad(name string) []byte { return append([]byte("kairo-blob\x00"), name...) }

// storedName hides key; a grouped key keeps a (hidden) group, so the
// inner store can still delete the group at once.
func (s *encStore) storedName(key string) (string, error) {
	name, err := seal.Name(s.keys, key)
	if err != nil {
		return "", err
	}
	if g, ok := GroupOf(key); ok {
		hg, err := seal.Name(s.keys, g)
		if err != nil {
			return "", err
		}
		return "run/" + hg[2:] + "/" + name, nil
	}
	return name, nil
}

func (s *encStore) DeleteGroup(group string) error {
	g, ok := s.inner.(Grouper)
	if !ok {
		return ErrNoGroups
	}
	hg, err := seal.Name(s.keys, group)
	if err != nil {
		return err
	}
	return g.DeleteGroup("run/" + hg[2:])
}

// ListGroup lists group's objects by their names in the inner store, with
// their sealed content: neither key is recovered.
func (s *encStore) ListGroup(group string, fn func(name string, stored []byte) error) error {
	l, ok := s.inner.(GroupLister)
	if !ok {
		return ErrNoListing
	}
	hg, err := seal.Name(s.keys, group)
	if err != nil {
		return err
	}
	return l.ListGroup("run/"+hg[2:], fn)
}

func (s *encStore) Put(key string, data []byte) error {
	name, err := s.storedName(key)
	if err != nil {
		return err
	}
	b, err := seal.NewBatch(s.keys)
	if err != nil {
		return err
	}
	return s.inner.Put(name, b.Seal(nil, data, aad(key)))
}

func (s *encStore) Get(key string) ([]byte, error) {
	name, err := s.storedName(key)
	if err != nil {
		return nil, err
	}
	env, err := s.inner.Get(name)
	if err != nil {
		return nil, err
	}
	o := s.openers.Get().(*seal.Opener)
	defer s.openers.Put(o)
	return o.Open(env, aad(key))
}

// DeleteIf deletes key in the inner store, if match takes its decrypted
// content, as the inner store's DeleteIf does.
func (s *encStore) DeleteIf(key string, match func(content []byte) bool) error {
	cd, ok := s.inner.(ConditionalDeleter)
	if !ok {
		return ErrNoConditionalDelete
	}
	name, err := s.storedName(key)
	if err != nil {
		return err
	}
	return cd.DeleteIf(name, func(env []byte) bool {
		o := s.openers.Get().(*seal.Opener)
		defer s.openers.Put(o)
		content, err := o.Open(env, aad(key))
		return err == nil && match(content)
	})
}

// DeleteListed deletes group's object name (its name in the inner store, as
// ListGroup gives it), if match takes its sealed content: neither key is
// recovered.
// DeleteListed deletes group's object name, as ListGroup listed it, by the
// inner store's DeleteListed of the hidden group: the name is resolved
// where ListGroup found it (in the innermost store), and neither key is
// recovered.
func (s *encStore) DeleteListed(group, name string, match func(stored []byte) bool) error {
	ld, ok := s.inner.(ListedDeleter)
	if !ok {
		return ErrNoConditionalDelete
	}
	hg, err := seal.Name(s.keys, group)
	if err != nil {
		return err
	}
	return ld.DeleteListed("run/"+hg[2:], name, match)
}

// CanDeleteListed: the inner store deletes listed objects.
func (s *encStore) CanDeleteListed() bool { return CanDeleteListed(s.inner) }

// ListedNamesAreKeys: the names ListGroup gives are the inner store's, not
// keys of this one.
func (s *encStore) ListedNamesAreKeys() bool { return false }

// CanDeleteIf: the inner store deletes conditionally.
func (s *encStore) CanDeleteIf() bool { return CanDeleteIf(s.inner) }

func (s *encStore) Delete(key string) error {
	name, err := s.storedName(key)
	if err != nil {
		return err
	}
	return s.inner.Delete(name)
}
