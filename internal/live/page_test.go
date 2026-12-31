// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package live

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"

	"github.com/varveio/swath/reader/listing"
)

// answering is a store whose every listing is lvl.
type answering struct{ lvl Level }

func (answering) Location() string { return "answering" }

func (a answering) List(context.Context, []byte, string, int) (*Level, error) {
	return &a.lvl, nil
}

func (answering) Lookup(context.Context, []byte) (listing.LookupResult, error) {
	return listing.LookupResult{}, nil
}

func (answering) Walk(context.Context, Walk, Sink) error { return nil }

func (answering) Close() error { return nil }

// TestPageLimitCountsChildren: Limit bounds a page's children, and the
// entry at exactly the prefix comes beside them; more children than asked
// for is ErrInvalidPage.
func TestPageLimitCountsChildren(t *testing.T) {
	size := int64(1)
	object := func(key string) listing.Entry {
		return listing.Entry{Key: []byte(key), Kind: listing.KindObject, Size: &size}
	}
	req := listing.PageRequest{Prefix: []byte("a/"), Limit: 2}

	src := NewSource(answering{Level{Objects: []listing.Entry{object("a/"), object("a/x"), object("a/y")}}}, false)
	page, err := src.Page(context.Background(), req)
	if err != nil || page.Self == nil || len(page.Entries) != 2 {
		t.Fatalf("Self and two children: %+v, %v", page, err)
	}

	src = NewSource(answering{Level{Objects: []listing.Entry{object("a/w"), object("a/x"), object("a/y")}}}, false)
	if _, err := src.Page(context.Background(), req); !errors.Is(err, listing.ErrInvalidPage) {
		t.Fatalf("three children: %v, want ErrInvalidPage", err)
	}
}

// TestPageDirectoriesAndByteKeys: a level may hold directories as KindDir
// entries, one name and a "/" each, and a store of byte keys may list and
// be asked for a key that is not UTF-8; a store of UTF-8 keys may not.
func TestPageDirectoriesAndByteKeys(t *testing.T) {
	ctx := context.Background()
	size := int64(4096)
	entry := func(key string, kind listing.Kind) listing.Entry {
		return listing.Entry{Key: []byte(key), Kind: kind, Size: &size}
	}
	lvl := Level{Objects: []listing.Entry{entry("a/", listing.KindDir), entry("a/d/", listing.KindDir), entry("a/\xff", listing.KindFile)}}
	req := listing.PageRequest{Prefix: []byte("a/"), Limit: 10}

	page, err := NewSource(answering{lvl}, true).Page(ctx, req)
	if err != nil || page.Self == nil || page.Self.Kind != listing.KindDir || len(page.Entries) != 2 ||
		page.Entries[0].Kind != listing.KindDir || page.Entries[0].Size == nil || string(page.Entries[1].Key) != "a/\xff" {
		t.Fatalf("byte keys: %+v, %v", page, err)
	}
	if _, err := NewSource(answering{lvl}, true).Lookup(ctx, []byte("a/\xff")); err != nil {
		t.Errorf("byte keys, a lookup: %v", err)
	}

	if _, err := NewSource(answering{lvl}, false).Page(ctx, req); !errors.Is(err, listing.ErrInvalidPage) {
		t.Errorf("UTF-8 keys, a page: %v, want ErrInvalidPage", err)
	}
	if _, err := NewSource(answering{lvl}, false).Lookup(ctx, []byte("a/\xff")); !errors.Is(err, listing.ErrInvalidRequest) {
		t.Errorf("UTF-8 keys, a lookup: %v, want ErrInvalidRequest", err)
	}
	deep := Level{Objects: []listing.Entry{entry("a/d/e/", listing.KindDir)}}
	if _, err := NewSource(answering{deep}, true).Page(ctx, req); !errors.Is(err, listing.ErrInvalidPage) {
		t.Errorf("a directory below a child: %v, want ErrInvalidPage", err)
	}
}

// TestPagePrefixesInAnyOrder: a store need not list common prefixes in
// byte order (Backblaze B2 sorts a page's by their URL-encoded text, so
// "é/" comes before "-/"); the page merges them with the keys in byte
// order. Keys out of order and a repeated prefix are still refused.
func TestPagePrefixesInAnyOrder(t *testing.T) {
	ctx := context.Background()
	size := int64(1)
	object := func(key string) listing.Entry {
		return listing.Entry{Key: []byte(key), Kind: listing.KindObject, Size: &size}
	}
	req := listing.PageRequest{Prefix: []byte("p/"), Limit: 10}
	lvl := Level{Objects: []listing.Entry{object("p/-x"), object("p/e")},
		Prefixes: [][]byte{[]byte("p/\xc3\xa9/"), []byte("p/-/"), []byte("p/e\xcc\x81/"), []byte("p/e/")}}
	page, err := NewSource(answering{lvl}, false).Page(ctx, req)
	if err != nil {
		t.Fatal(err)
	}
	var got []string
	for _, e := range page.Entries {
		got = append(got, string(e.Key))
	}
	want := []string{"p/-/", "p/-x", "p/e", "p/e/", "p/e\xcc\x81/", "p/\xc3\xa9/"}
	if len(got) != len(want) {
		t.Fatalf("%q, want %q", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("%q, want %q", got, want)
		}
	}
	if string(lvl.Prefixes[0]) != "p/\xc3\xa9/" {
		t.Error("the store's slice was reordered in place")
	}

	repeated := Level{Prefixes: [][]byte{[]byte("p/b/"), []byte("p/a/"), []byte("p/b/")}}
	if _, err := NewSource(answering{repeated}, false).Page(ctx, req); !errors.Is(err, listing.ErrInvalidPage) {
		t.Errorf("a repeated prefix: %v, want ErrInvalidPage", err)
	}
	keys := Level{Objects: []listing.Entry{object("p/b"), object("p/a")}}
	if _, err := NewSource(answering{keys}, false).Page(ctx, req); !errors.Is(err, listing.ErrInvalidPage) {
		t.Errorf("keys out of order: %v, want ErrInvalidPage", err)
	}
}

// keyStore lists one flat level of keys as S3 does: in byte order, after
// the key its token names, at most max entries a page, the entry at
// exactly the prefix counted among them. repeat makes its token resume one
// key early, so a page begins with the last key of the one before. empty
// answers the requests it holds (by their index) with an empty page that
// goes on from where it was asked, as a JSON API may.
type keyStore struct {
	answering
	keys   []string // in byte order
	repeat bool
	empty  map[int]bool
	asked  []int    // each request's max
	sent   []string // each request's token
}

func (k *keyStore) List(_ context.Context, prefix []byte, token string, max int) (*Level, error) {
	k.asked, k.sent = append(k.asked, max), append(k.sent, token)
	if k.empty[len(k.sent)-1] {
		return &Level{Truncated: true, Next: "+" + token}, nil
	}
	token = strings.TrimLeft(token, "+")
	size := int64(1)
	lvl := &Level{}
	for i, key := range k.keys {
		if !strings.HasPrefix(key, string(prefix)) || token != "" && key <= token {
			continue
		}
		if len(lvl.Objects) == max {
			lvl.Truncated, lvl.Next = true, string(lvl.Objects[max-1].Key)
			if k.repeat && max > 1 {
				lvl.Next = string(lvl.Objects[max-2].Key)
			}
			break
		}
		lvl.Objects = append(lvl.Objects, listing.Entry{Key: []byte(k.keys[i]), Kind: listing.KindObject, Size: &size})
	}
	return lvl, nil
}

// pageAll pages req's level to its end: its Self and its children.
func pageAll(t *testing.T, src *Source, req listing.PageRequest) (self string, children []string, err error) {
	t.Helper()
	for pages := 0; pages < 100; pages++ {
		page, err := src.Page(context.Background(), req)
		if err != nil {
			return self, children, err
		}
		if len(page.Entries) > req.Limit {
			t.Fatalf("%d children, Limit %d", len(page.Entries), req.Limit)
		}
		if page.Self != nil {
			if self != "" {
				t.Fatalf("Self %q again", page.Self.Key)
			}
			self = string(page.Self.Key)
		}
		for _, e := range page.Entries {
			children = append(children, string(e.Key))
		}
		if page.Next == "" {
			return self, children, nil
		}
		req.Token = page.Next
	}
	t.Fatal("the level does not end")
	return
}

// TestPageLimitOneAsksTwo: a page of Limit 1 asks the store for two
// children (minAsk), since at one S3-compatible stores end a delimited
// listing early. When two come it returns the first, and the next page
// reads the same answer again, from the same store token, after it: every
// child comes once, in order, the Self once.
func TestPageLimitOneAsksTwo(t *testing.T) {
	k := &keyStore{keys: []string{"a/", "a/1", "a/2", "a/3", "a/4", "b"}}
	self, children, err := pageAll(t, NewSource(k, false), listing.PageRequest{Prefix: []byte("a/"), Limit: 1})
	if err != nil || self != "a/" || !slices.Equal(children, []string{"a/1", "a/2", "a/3", "a/4"}) {
		t.Fatalf("Self %q, children %q, %v", self, children, err)
	}
	// [a/ a/1] [a/2 a/3] cut, again [a/2 a/3], [a/4]
	if !slices.Equal(k.asked, []int{2, 2, 2, 2}) || !slices.Equal(k.sent, []string{"", "a/1", "a/1", "a/3"}) {
		t.Fatalf("asked %v with tokens %q", k.asked, k.sent)
	}
	k = &keyStore{keys: []string{"a/1", "a/2", "a/3"}}
	if _, children, err := pageAll(t, NewSource(k, false), listing.PageRequest{Prefix: []byte("a/"), Limit: 1}); err != nil ||
		!slices.Equal(children, []string{"a/1", "a/2", "a/3"}) || !slices.Equal(k.sent, []string{"", "", "a/2"}) {
		t.Fatalf("no Self: children %q, %v, tokens %q", children, err, k.sent)
	}
	// The answer read again comes empty and goes on: the page after it
	// still leaves out the keys the cut page returned.
	k = &keyStore{keys: []string{"a/1", "a/2", "a/3", "a/4"}, empty: map[int]bool{1: true}}
	if _, children, err := pageAll(t, NewSource(k, false), listing.PageRequest{Prefix: []byte("a/"), Limit: 1}); err != nil ||
		!slices.Equal(children, []string{"a/1", "a/2", "a/3", "a/4"}) {
		t.Fatalf("an empty page read again: children %q, %v, tokens %q", children, err, k.sent)
	}
}

// TestPageRepeatRefused: keys repeat only where a token lets them
// (cursor.repeats, after a page cut its answer); a store token that resumes
// at or before the page's last key is ErrInvalidPage, as is an answer of
// more children than asked for.
func TestPageRepeatRefused(t *testing.T) {
	for _, limit := range []int{1, 3} {
		k := &keyStore{keys: []string{"a/1", "a/2", "a/3", "a/4", "a/5", "a/6", "a/7"}, repeat: true}
		if _, children, err := pageAll(t, NewSource(k, false), listing.PageRequest{Prefix: []byte("a/"), Limit: limit}); !errors.Is(err, listing.ErrInvalidPage) {
			t.Errorf("limit %d: children %q, %v: want ErrInvalidPage", limit, children, err)
		}
	}
	size := int64(1)
	three := Level{Objects: []listing.Entry{{Key: []byte("a/w"), Kind: listing.KindObject, Size: &size},
		{Key: []byte("a/x"), Kind: listing.KindObject, Size: &size}, {Key: []byte("a/y"), Kind: listing.KindObject, Size: &size}}}
	if _, err := NewSource(answering{three}, false).Page(context.Background(), listing.PageRequest{Prefix: []byte("a/"), Limit: 1}); !errors.Is(err, listing.ErrInvalidPage) {
		t.Errorf("three children at Limit 1: %v, want ErrInvalidPage", err)
	}
}

// refusing is a store that must not be asked to List.
type refusing struct {
	answering
	t *testing.T
}

func (r refusing) List(context.Context, []byte, string, int) (*Level, error) {
	r.t.Error("the store was asked to list")
	return &Level{}, nil
}

// TestPageAfterUnsupported: a live source continues only from a token, and
// says so before any request.
func TestPageAfterUnsupported(t *testing.T) {
	src := NewSource(refusing{t: t}, false)
	for _, req := range []listing.PageRequest{
		{After: []byte("a"), Limit: 1},
		{Prefix: []byte("a/"), After: []byte("b"), Limit: 1}, // no child's key
	} {
		if _, err := src.Page(context.Background(), req); !errors.Is(err, listing.ErrUnsupported) {
			t.Fatalf("a page of %q after %q: %v, want ErrUnsupported", req.Prefix, req.After, err)
		}
	}
	if _, err := src.Page(context.Background(), listing.PageRequest{After: []byte("a"), Token: "t", Limit: 1}); !errors.Is(err, listing.ErrInvalidRequest) {
		t.Fatalf("a page after a key and a token: %v, want ErrInvalidRequest", err)
	}
}
