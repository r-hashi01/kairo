// Package blobtest is a conformance suite for blob.Store implementations.
package blobtest

import (
	"bytes"
	"errors"
	"testing"

	"github.com/r-hashi01/kairo/blob"
)

// Options select optional checks.
type Options struct {
	// ArbitraryNames: any string is a valid object name (quotes, SQL,
	// non-ASCII, path-like). Every store in this repository passes it.
	ArbitraryNames bool
}

func Run(t *testing.T, s blob.Store, o Options) {
	if _, err := s.Get("snap/none"); !errors.Is(err, blob.ErrNotFound) {
		t.Fatalf("Get of a missing key: %v, want ErrNotFound", err)
	}
	if err := s.Put("snap/a", []byte("one")); err != nil {
		t.Fatal(err)
	}
	if err := s.Put("snap/a", []byte("two")); err != nil { // replace
		t.Fatal(err)
	}
	big := bytes.Repeat([]byte{7}, 1<<20)
	key, err := blob.PutContent(s, big)
	if err != nil {
		t.Fatal(err)
	}
	if got, _ := s.Get("snap/a"); string(got) != "two" {
		t.Fatalf("Get after replace: %q", got)
	}
	if got, _ := s.Get(key); !bytes.Equal(got, big) {
		t.Fatal("large object changed")
	}
	if err := s.Delete("snap/a"); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Get("snap/a"); !errors.Is(err, blob.ErrNotFound) {
		t.Fatalf("Get after Delete: %v", err)
	}
	if err := s.Delete("snap/a"); err != nil {
		t.Fatalf("Delete of a missing key: %v", err)
	}

	// Large objects (split into parts by SQL stores), replaced by a
	// smaller one: no stale parts remain.
	huge := bytes.Repeat([]byte("0123456789abcdef"), 220_000) // 3.5 MB
	if err := s.Put("snap/huge", huge); err != nil {
		t.Fatal(err)
	}
	if got, _ := s.Get("snap/huge"); !bytes.Equal(got, huge) {
		t.Fatal("large object changed")
	}
	if err := s.Put("snap/huge", []byte("small")); err != nil {
		t.Fatal(err)
	}
	if got, _ := s.Get("snap/huge"); string(got) != "small" {
		t.Fatalf("after shrinking: %d bytes", len(got))
	}
	// Empty values round-trip (Oracle stores an empty BLOB as NULL).
	if err := s.Put("snap/empty", nil); err != nil {
		t.Fatal(err)
	}
	if got, err := s.Get("snap/empty"); err != nil || len(got) != 0 {
		t.Fatalf("empty: %q %v", got, err)
	}

	if o.ArbitraryNames {
		arbitraryNames(t, s)
	}
	if g, ok := s.(blob.Grouper); ok {
		groups(t, s, g)
	}
	if l, ok := s.(blob.GroupLister); ok {
		listing(t, s, l)
	}
	if cd, ok := s.(blob.ConditionalDeleter); ok && blob.CanDeleteIf(s) {
		conditional(t, s, cd)
	}
	if ld, ok := s.(blob.ListedDeleter); ok && blob.CanDeleteListed(s) {
		listedDelete(t, s, ld)
	}
}

// listedDelete: DeleteListed deletes, by the name ListGroup gave, only the
// object of the group, only while its content as listed is the one taken.
func listedDelete(t *testing.T, s blob.Store, ld blob.ListedDeleter) {
	l, ok := s.(blob.GroupLister)
	if !ok {
		t.Fatal("a store that deletes listed objects does not list them")
	}
	group := blob.RunGroup("deleted-by-name")
	for _, k := range []string{group + "/a", group + "/b"} {
		if err := s.Put(k, []byte(k)); err != nil {
			t.Fatal(err)
		}
	}
	listed := map[string][]byte{}
	if err := l.ListGroup(group, func(name string, stored []byte) error {
		listed[name] = append([]byte(nil), stored...)
		return nil
	}); err != nil || len(listed) != 2 {
		t.Fatalf("ListGroup: %d objects, %v", len(listed), err)
	}
	var name string
	var stored []byte
	for n, b := range listed {
		name, stored = n, b
		break
	}
	if err := ld.DeleteListed(blob.RunGroup("another"), name, func([]byte) bool { return true }); !errors.Is(err, blob.ErrNotFound) {
		t.Fatalf("DeleteListed with another group: %v, want ErrNotFound", err)
	}
	// Not an object of the group: one of a group under it, and one of no
	// group, are not deleted by it.
	for _, k := range []string{group + "/b/x", "snap/deleted-by-name"} {
		if err := s.Put(k, []byte(k)); err != nil {
			t.Fatal(err)
		}
		var under string
		if err := l.ListGroup(blob.RunGroup("deleted-by-name/b"), func(n string, _ []byte) error { under = n; return nil }); err != nil {
			t.Fatal(err)
		}
		for _, n := range []string{k, under} {
			if n == "" {
				continue
			}
			if err := ld.DeleteListed(group, n, func([]byte) bool { return true }); !errors.Is(err, blob.ErrNotFound) {
				t.Fatalf("DeleteListed of %s, not the group's: %v, want ErrNotFound", n, err)
			}
		}
		if _, err := s.Get(k); err != nil {
			t.Fatalf("%s, not the group's, after DeleteListed: %v", k, err)
		}
	}
	if err := ld.DeleteListed(group, name, func(b []byte) bool { return false }); !errors.Is(err, blob.ErrChanged) {
		t.Fatalf("DeleteListed not taken: %v, want ErrChanged", err)
	}
	if err := ld.DeleteListed(group, name, func(b []byte) bool { return bytes.Equal(b, stored) }); err != nil {
		t.Fatalf("DeleteListed taken: %v", err)
	}
	if err := ld.DeleteListed(group, name, func([]byte) bool { return true }); !errors.Is(err, blob.ErrNotFound) {
		t.Fatalf("DeleteListed again: %v, want ErrNotFound", err)
	}
	left := 0
	if err := l.ListGroup(group, func(n string, _ []byte) error {
		if n == name {
			t.Errorf("%s still listed", n)
		}
		left++
		return nil
	}); err != nil || left != 1 {
		t.Fatalf("after DeleteListed: %d objects left, %v; want 1", left, err)
	}
}

// conditional: DeleteIf deletes only content its caller takes, given as
// it was put (ADR 0096).
func conditional(t *testing.T, s blob.Store, cd blob.ConditionalDeleter) {
	if err := cd.DeleteIf("snap/conditional", func([]byte) bool { return true }); !errors.Is(err, blob.ErrNotFound) {
		t.Fatalf("DeleteIf of a missing key: %v, want ErrNotFound", err)
	}
	if err := s.Put("snap/conditional", []byte("checked")); err != nil {
		t.Fatal(err)
	}
	var seen []byte
	if err := cd.DeleteIf("snap/conditional", func(c []byte) bool { seen = append([]byte(nil), c...); return false }); !errors.Is(err, blob.ErrChanged) {
		t.Fatalf("DeleteIf not taken: %v, want ErrChanged", err)
	}
	if string(seen) != "checked" {
		t.Fatalf("DeleteIf gave %q, want the content put", seen)
	}
	if got, err := s.Get("snap/conditional"); err != nil || string(got) != "checked" {
		t.Fatalf("after DeleteIf not taken: %q %v, want it kept", got, err)
	}
	if err := cd.DeleteIf("snap/conditional", func(c []byte) bool { return string(c) == "checked" }); err != nil {
		t.Fatalf("DeleteIf taken: %v", err)
	}
	if _, err := s.Get("snap/conditional"); !errors.Is(err, blob.ErrNotFound) {
		t.Fatalf("after DeleteIf taken: %v, want ErrNotFound", err)
	}
}

// listing: ListGroup lists exactly the group's objects, each once, by
// names that stay the same while they are there (ADR 0096).
func listing(t *testing.T, s blob.Store, l blob.GroupLister) {
	list := func() map[string][]byte {
		t.Helper()
		got := map[string][]byte{}
		err := l.ListGroup(blob.RunGroup("listed"), func(name string, stored []byte) error {
			if _, dup := got[name]; dup {
				t.Errorf("%s listed twice", name)
			}
			got[name] = append([]byte(nil), stored...)
			return nil
		})
		if err != nil {
			t.Fatalf("ListGroup: %v", err)
		}
		return got
	}
	if got := list(); len(got) != 0 {
		t.Fatalf("an empty group lists %d objects", len(got))
	}
	in := []string{blob.RunGroup("listed") + "/a", blob.RunGroup("listed") + "/b"}
	// Not the group's: another group, a group under it (a run whose id
	// starts with "listed/"), and an object of no group.
	others := []string{blob.RunGroup("listed-not") + "/c", blob.RunGroup("listed/x") + "/y", "snap/listed"}
	for _, k := range append(in, others...) {
		if err := s.Put(k, []byte(k)); err != nil {
			t.Fatal(err)
		}
	}
	// A large object (split into parts by SQL stores) is listed whole: its
	// content as stored is not shorter than what was put (sealing adds).
	bigKey := blob.RunGroup("listed") + "/big"
	big := bytes.Repeat([]byte("0123456789abcdef"), 220_000) // 3.5 MB
	if err := s.Put(bigKey, big); err != nil {
		t.Fatal(err)
	}
	withBig := list()
	if len(withBig) != 3 {
		t.Fatalf("the group with a large object lists %d objects, want 3", len(withBig))
	}
	bigListed := false
	for _, stored := range withBig {
		if len(stored) >= len(big) {
			bigListed = true
		}
	}
	if !bigListed {
		t.Fatal("the large object is not listed whole")
	}
	if err := s.Delete(bigKey); err != nil {
		t.Fatal(err)
	}
	first := list()
	if len(first) != 2 {
		t.Fatalf("the group lists %d objects, want 2", len(first))
	}
	second := list()
	for name, stored := range first {
		if again, ok := second[name]; !ok || !bytes.Equal(again, stored) {
			t.Errorf("%s is not listed the same way twice", name)
		}
	}
	// Put again with other content: listed by the same name, with what it
	// holds now.
	if err := s.Put(in[1], []byte("changed")); err != nil {
		t.Fatal(err)
	}
	third := list()
	if len(third) != 2 {
		t.Fatalf("after a replace, the group lists %d objects, want 2", len(third))
	}
	changed := 0
	for name, stored := range third {
		before, ok := first[name]
		if !ok {
			t.Fatalf("%s: a new name after a replace", name)
		}
		if !bytes.Equal(before, stored) {
			changed++
		}
	}
	if changed != 1 {
		t.Fatalf("%d objects listed with other content after one replace, want 1", changed)
	}
	if err := s.Delete(in[0]); err != nil {
		t.Fatal(err)
	}
	if got := list(); len(got) != 1 {
		t.Fatalf("after a delete, the group lists %d objects, want 1", len(got))
	}
}

// groups: DeleteGroup removes exactly the group's objects (ADR 0024).
func groups(t *testing.T, s blob.Store, g blob.Grouper) {
	put := func(k string) {
		if err := s.Put(k, []byte(k)); err != nil {
			t.Fatalf("Put(%q): %v", k, err)
		}
	}
	victims := []string{"run/a/sha256:1", "run/a/sha256:2"}
	// "run/a#<generation>" is a later run with id "a" (ADR 0092): deleting
	// the group of the run without a generation must not reach it.
	survivors := []string{"run/a0/sha256:1", "run/ab/sha256:1", "run/A/sha256:1", "snap/a", "run/b/sha256:1",
		"run/a#0123456789abcdef0123456789abcdef/sha256:1", "snap/a#0123456789abcdef0123456789abcdef"}
	for _, k := range append(append([]string{}, victims...), survivors...) {
		put(k)
	}
	if err := g.DeleteGroup(blob.RunGroup("a")); err != nil {
		t.Fatalf("DeleteGroup: %v", err)
	}
	for _, k := range victims {
		if _, err := s.Get(k); !errors.Is(err, blob.ErrNotFound) {
			t.Errorf("%s survived DeleteGroup: %v", k, err)
		}
	}
	for _, k := range survivors {
		if got, err := s.Get(k); err != nil || string(got) != k {
			t.Errorf("%s was deleted with another group: %q %v", k, got, err)
		}
	}
	if err := g.DeleteGroup(blob.RunGroup("nothing-here")); err != nil {
		t.Fatalf("DeleteGroup of an empty group: %v", err)
	}
}

// arbitraryNames: names are data, never SQL or paths.
func arbitraryNames(t *testing.T, s blob.Store) {
	odd := []string{`snap/'; DROP TABLE kairo_blob; --`, `snap/"quoted"`, "snap/日本語", "snap/a%_b", `snap/..\..\x`, "snap/../../escape", "snap/Case", "snap/case"}
	for _, k := range odd {
		if err := s.Put(k, []byte(k)); err != nil {
			t.Fatalf("Put(%q): %v", k, err)
		}
	}
	for _, k := range odd {
		if got, err := s.Get(k); err != nil || string(got) != k {
			t.Fatalf("Get(%q) = %q, %v", k, got, err)
		}
	}
	if _, err := s.Get("snap/a_b"); !errors.Is(err, blob.ErrNotFound) {
		t.Fatal("LIKE-style wildcard matched another name")
	}
}
