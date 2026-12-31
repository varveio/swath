// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package view

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"math"
	"slices"
	"strings"
	"testing"

	seekparquet "github.com/varveio/seekparquet/go"

	"github.com/varveio/swath/reader"
	"github.com/varveio/swath/reader/listing"
)

// scopes are the root, every prefix of every key at a "/", and on an
// object store prefixes that end elsewhere or hold nothing (a local
// directory that does not exist is ErrNotFound).
func scopes(rs []rec, isLocal bool) []string {
	out := []string{""}
	if !isLocal {
		out = append(out, "zz-empty/", "a/nothing/", "a", "bu", "a/b")
	}
	for _, r := range rs {
		for i := range len(r.key) {
			if r.key[i] == '/' {
				out = append(out, r.key[:i+1])
			}
		}
	}
	slices.Sort(out)
	return slices.Compact(out)
}

// level pages through prefix's level, checking each page's shape, and
// returns its Self and entries.
func level(t *testing.T, inv *Inventory, prefix string, limit int) (*listing.Entry, []listing.Entry) {
	t.Helper()
	var self *listing.Entry
	var entries []listing.Entry
	token := ""
	for n := 0; ; n++ {
		p, err := inv.Page(context.Background(), listing.PageRequest{Prefix: []byte(prefix), Token: token, Limit: limit})
		if err != nil {
			t.Fatalf("page %d of %q by %d: %v", n, prefix, limit, err)
		}
		if len(p.Entries) > limit || p.Next != "" && len(p.Entries) != limit {
			t.Fatalf("page %d of %q by %d holds %d entries, next %q", n, prefix, limit, len(p.Entries), p.Next)
		}
		if p.Self != nil && n > 0 {
			t.Fatalf("page %d of %q has Self", n, prefix)
		}
		if n == 0 {
			self = p.Self
		}
		entries = append(entries, p.Entries...)
		if p.Next == "" {
			return self, entries
		}
		token = p.Next
	}
}

// TestPageMatchesTheRecordsPageByPage pages every level of the S3, GCS,
// Azure, local and external fixtures in pages of several sizes, across key
// pages and parts, and checks each against the level the records alone
// give: the children in byte order, the entry at exactly the prefix as
// Self, every value as written, a common prefix's Self the record at its
// key, and the SubtreeEntries of a prefix or directory the records under
// it, its own included. No other entry has either. Every count is known
// once every part is checked; where none was, one may be nil.
func TestPageMatchesTheRecordsPageByPage(t *testing.T) {
	bare := func(e listing.Entry) bool { return e.Self == nil && e.SubtreeEntries == nil }
	for _, id := range append(slices.Clone(objectSchemas), reader.LocalV1, reader.ExternalV1) {
		rs, isTree := markerObjects(), true
		switch id {
		case reader.LocalV1:
			rs = tree()
		case reader.ExternalV1:
			rs = externalConformanceRows()
		default:
			isTree = false
		}
		byKey, under := map[string]rec{}, map[string]int64{}
		for _, r := range rs {
			byKey[r.key] = r
			for i := range len(r.key) {
				if r.key[i] == '/' {
					under[r.key[:i+1]]++
				}
			}
		}
		dir := write(t, fixture{id: id, rows: rs, groupRows: 32})
		for _, checked := range []bool{true, false} {
			t.Run(fmt.Sprintf("%s/checked=%t", id, checked), func(t *testing.T) {
				inv := open(t, dir)
				if !checked {
					inv, _ = cold(t, dir)
				}
				known := 0
				for _, prefix := range scopes(rs, isTree) {
					wantSelf, want := children(rs, prefix, isTree)
					for _, limit := range []int{1, 2, 7, 1000} {
						self, got := level(t, inv, prefix, limit)
						if (self == nil) != (wantSelf == nil) || self != nil && !(sameEntry(*self, *wantSelf, isTree) && bare(*self)) {
							t.Fatalf("Self of %q by %d = %+v, want %+v", prefix, limit, self, wantSelf)
						}
						if len(got) != len(want) {
							t.Fatalf("%q by %d: %d entries, want %d (%v)", prefix, limit, len(got), len(want), want)
						}
						for i, e := range got {
							if string(e.Key) != want[i].key || e.Kind != want[i].kind {
								t.Fatalf("%q by %d entry %d = %q %s, want %q %s", prefix, limit, i, e.Key, e.Kind, want[i].key, want[i].kind)
							}
							r, ok := byKey[want[i].key]
							if e.Kind == listing.KindPrefix {
								if (e.Self != nil) != ok || ok && !(sameEntry(*e.Self, r, isTree) && bare(*e.Self)) {
									t.Fatalf("%q by %d: %q has Self %+v, want %+v (%t)", prefix, limit, e.Key, e.Self, r, ok)
								}
							} else if e.Self != nil || ok && !sameEntry(e, r, isTree) {
								t.Fatalf("%q entry %+v, want %+v and no Self", prefix, e, r)
							}
							n, parent := under[want[i].key]
							switch {
							case e.SubtreeEntries != nil:
								known++
								if !parent || *e.SubtreeEntries != n {
									t.Fatalf("%q by %d: %q has SubtreeEntries %d, want %d (%t)", prefix, limit, e.Key, *e.SubtreeEntries, n, parent)
								}
							case parent && checked:
								t.Fatalf("%q by %d: %q has no SubtreeEntries, want %d", prefix, limit, e.Key, n)
							}
						}
					}
				}
				if known == 0 {
					t.Fatal("no entry has SubtreeEntries")
				}
			})
		}
	}
}

// TestPageAtItsBounds: a level that ends exactly at the page's limit is one
// page with no next token, Self included; one entry fewer leaves the last
// child for a second page that ends the level; the greatest limit a page
// takes lists the whole level, and the next is refused.
func TestPageAtItsBounds(t *testing.T) {
	ctx := context.Background()
	for _, id := range []reader.SchemaID{reader.S3ObjectsV1, reader.LocalV1} {
		t.Run(string(id), func(t *testing.T) {
			isLocal := id == reader.LocalV1
			rs := objects()
			if isLocal {
				rs = tree()
			}
			inv := open(t, write(t, fixture{id: id, rows: rs}))
			page := func(prefix string, token string, limit int) listing.Page {
				t.Helper()
				p, err := inv.Page(ctx, listing.PageRequest{Prefix: []byte(prefix), Token: token, Limit: limit})
				if err != nil {
					t.Fatalf("%q by %d: %v", prefix, limit, err)
				}
				return p
			}
			for _, prefix := range scopes(rs, isLocal) {
				wantSelf, want := children(rs, prefix, isLocal)
				if len(want) == 0 {
					continue
				}
				for _, limit := range []int{len(want), math.MaxInt - 2} {
					p := page(prefix, "", limit)
					if len(p.Entries) != len(want) || p.Next != "" || (p.Self == nil) != (wantSelf == nil) {
						t.Fatalf("%q by %d: %d entries, next %q, Self %v; want %d, no next, Self %t", prefix, limit,
							len(p.Entries), p.Next, p.Self, len(want), wantSelf != nil)
					}
				}
				if len(want) > 1 {
					first := page(prefix, "", len(want)-1)
					if len(first.Entries) != len(want)-1 || first.Next == "" || (first.Self == nil) != (wantSelf == nil) {
						t.Fatalf("%q by %d: %d entries, next %q, Self %v", prefix, len(want)-1, len(first.Entries), first.Next, first.Self)
					}
					last := page(prefix, first.Next, len(want)-1)
					if len(last.Entries) != 1 || string(last.Entries[0].Key) != want[len(want)-1].key || last.Next != "" || last.Self != nil {
						t.Fatalf("%q, the second page by %d: %+v", prefix, len(want)-1, last)
					}
				}
			}
			if _, err := inv.Page(ctx, listing.PageRequest{Limit: math.MaxInt - 1}); !errors.Is(err, listing.ErrInvalidRequest) {
				t.Fatalf("a limit of MaxInt-1: %v, want ErrInvalidRequest", err)
			}
		})
	}
}

// TestPageTokens: a token continues only the level it was issued for, of
// the inventory that issued it.
func TestPageTokens(t *testing.T) {
	ctx := context.Background()
	inv := open(t, write(t, fixture{id: reader.S3ObjectsV1, rows: objects()}))
	other := open(t, write(t, fixture{id: reader.S3ObjectsV1, rows: objects()[:5]}))
	first, err := inv.Page(ctx, listing.PageRequest{Prefix: []byte("a/"), Limit: 1})
	if err != nil || first.Next == "" || !strings.HasPrefix(first.Next, tokenVersion+".") {
		t.Fatalf("first page = %+v, %v", first, err)
	}
	if p, err := inv.Page(ctx, listing.PageRequest{Prefix: []byte("a/"), Token: first.Next, Limit: 3}); err != nil || string(p.Entries[0].Key) != "a/b0" {
		t.Fatalf("second page, another limit = %+v, %v", p, err)
	}
	for name, c := range map[string]struct {
		inv    *Inventory
		prefix string
		token  string
	}{
		"another prefix":    {inv, "a", first.Next},
		"another inventory": {other, "a/", first.Next},
		"another version":   {inv, "a/", "inv2" + strings.TrimPrefix(first.Next, tokenVersion)},
		"garbage":           {inv, "a/", "inv1.x.y"},
		"no cursor":         {inv, "a/", first.Next[:strings.LastIndexByte(first.Next, '.')]},
	} {
		if _, err := c.inv.Page(ctx, listing.PageRequest{Prefix: []byte(c.prefix), Token: c.token, Limit: 1}); !errors.Is(err, listing.ErrInvalidToken) {
			t.Errorf("%s: %v, want ErrInvalidToken", name, err)
		}
	}
	// A cursor outside the level or below a child of it, whose rest it would
	// list, bound as a real token is: refused.
	bind := inv.binding([]byte("a/"))
	for _, c := range []*seekparquet.Cursor{seekparquet.RowCursor([]byte("b"), 0), seekparquet.RowCursor([]byte("a/c/d"), 0), seekparquet.PrefixCursor([]byte("a/c/e/"))} {
		token, err := encodeToken(bind, c)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := decodeToken([]byte("a/"), bind, token); !errors.Is(err, listing.ErrInvalidToken) {
			t.Errorf("cursor %+v: %v, want ErrInvalidToken", c, err)
		}
	}
}

// TestPageTokensIssued: the tokens earlier versions issued, whole as they
// were for a manifest of a fixed digest, each continue their level.
func TestPageTokensIssued(t *testing.T) {
	for _, c := range []struct {
		id     reader.SchemaID
		prefix string
		keys   []string
		token  string
	}{
		{reader.S3ObjectsV1, "a/", []string{"a/b", "a/c"}, "inv1.Y3_N6-YozKdbJe_gG-794g.spc1.r.YS9i.0"},
		{reader.S3ObjectsV1, "a/", []string{"a/", "a/c"}, "inv1.Y3_N6-YozKdbJe_gG-794g.spc1.r.YS8.0"},
		{reader.S3ObjectsV1, "a/", []string{"a/b/c", "a/c"}, "inv1.Y3_N6-YozKdbJe_gG-794g.spc1.p.YS9iLw"},
		{reader.S3ObjectsV1, "a/", []string{"a//c", "a/c"}, "inv1.Y3_N6-YozKdbJe_gG-794g.spc1.p.YS8v"},
		{reader.LocalV1, "a/", []string{"a//c", "a/c"}, "inv1.Y3_N6-YozKdbJe_gG-794g.spc1.p.YS8v"},
		{reader.LocalV1, "", []string{"\xff", "\xff\xff"}, "inv1.KYyQLrtW4O7630gmwdpXdg.spc1.r._w.0"},
	} {
		inv, _ := cold(t, write(t, fixture{id: c.id, rows: files(c.keys)}))
		inv.digest = sha256.Sum256([]byte("manifest"))
		p, err := inv.Page(t.Context(), listing.PageRequest{Prefix: []byte(c.prefix), Token: c.token, Limit: 1})
		if err != nil || len(p.Entries) != 1 || string(p.Entries[0].Key) != c.keys[1] {
			t.Errorf("%s %q from %s: %+v, %v; want %q", c.id, c.keys, c.token, p.Entries, err, c.keys[1])
		}
	}
}

func files(keys []string) []rec {
	rows := make([]rec, len(keys))
	for i, k := range keys {
		rows[i] = rec{key: k, kind: "file"}
	}
	return rows
}

// TestPageTokensOfMalformedKeys: a page never issues a token that the next
// refuses, whatever keys an inventory no one checked holds.
func TestPageTokensOfMalformedKeys(t *testing.T) {
	for _, c := range []struct {
		fixture
		prefixes []string
	}{
		{fixture{id: reader.S3ObjectsV1, binaryKey: true, rows: files([]string{"b\xff", "b\xff/", "b\xff/\xfe", "b\xff/\xff/x", "c", "\xc3"})},
			[]string{"", "b", "b\xff", "b\xff/", "\xc3"}},
		{fixture{id: reader.LocalV1, rows: files([]string{"/x", "d//x", "d/y", "d/\xff/x", "e"})},
			[]string{"", "d/", "d//"}},
	} {
		inv, _ := cold(t, write(t, c.fixture))
		for _, prefix := range c.prefixes {
			_, whole := level(t, inv, prefix, 1000)
			if _, byOne := level(t, inv, prefix, 1); len(byOne) != len(whole) {
				t.Errorf("%s %q: %d children by one, want %d", c.id, prefix, len(byOne), len(whole))
			}
		}
	}
}

// TestPageScope: an inventory of one prefix pages only inside it.
func TestPageScope(t *testing.T) {
	ctx := context.Background()
	ext := extension(reader.S3ObjectsV1)
	ext["scope"] = map[string]any{"kind": "prefix", "prefix": "a/"}
	inv := open(t, write(t, fixture{id: reader.S3ObjectsV1, ext: ext, rows: objects()[1:5]}))
	for _, prefix := range []string{"", "a", "b/"} {
		if _, err := inv.Page(ctx, listing.PageRequest{Prefix: []byte(prefix), Limit: 5}); !errors.Is(err, listing.ErrOutOfScope) {
			t.Errorf("page of %q = %v, want ErrOutOfScope", prefix, err)
		}
	}
	p, err := inv.Page(ctx, listing.PageRequest{Prefix: []byte("a/"), Limit: 5})
	if err != nil || p.Self == nil || len(p.Entries) != 3 || !bytes.Equal(p.Evidence.Scope, []byte("a/")) {
		t.Fatalf("page of the scope = %+v, %v", p, err)
	}
}

// TestPageMissingDirectory: a local directory the inventory has as another
// kind, or below a symbolic link, is ErrNotDirectory; one it lacks is
// ErrNotFound when it proves the
// absence, an empty page otherwise, and always at or under an entry of
// unknown kind; an empty directory is its Self alone.
func TestPageMissingDirectory(t *testing.T) {
	ctx := context.Background()
	complete := open(t, write(t, fixture{id: reader.LocalV1, rows: tree()}))
	partial := open(t, write(t, fixture{id: reader.LocalV1, rows: tree(),
		ext: coverage(extension(reader.LocalV1), map[string]any{"complete": false, "unreadable": 1})}))
	page := func(inv *Inventory, prefix string) (listing.Page, error) {
		return inv.Page(ctx, listing.PageRequest{Prefix: []byte(prefix), Limit: 10})
	}
	if _, err := page(complete, "missing/"); !errors.Is(err, listing.ErrNotFound) {
		t.Errorf("missing directory: %v, want ErrNotFound", err)
	}
	for _, inv := range []*Inventory{complete, partial} {
		if _, err := page(inv, "a.txt/"); !errors.Is(err, listing.ErrNotDirectory) {
			t.Errorf("a file: %v, want ErrNotDirectory", err)
		}
	}
	// A symbolic link is never followed: a directory below one is not
	// reached, never absent.
	for _, prefix := range []string{"link/", "link/x/"} {
		if _, err := page(complete, prefix); !errors.Is(err, listing.ErrNotDirectory) {
			t.Errorf("%q through a symbolic link: %v, want ErrNotDirectory", prefix, err)
		}
	}
	if p, err := page(partial, "missing/"); err != nil || len(p.Entries) != 0 || p.Self != nil {
		t.Errorf("missing directory, absence unproven: %+v, %v", p, err)
	}
	// An entry of unknown kind may be a directory the listing did not
	// read: neither it nor anything under it is another kind or absent.
	for _, prefix := range []string{"u/", "u/x/"} {
		if p, err := page(complete, prefix); err != nil || len(p.Entries) != 0 || p.Self != nil {
			t.Errorf("%q under an entry of unknown kind: %+v, %v", prefix, p, err)
		}
	}
	if p, err := page(complete, "empty/"); err != nil || len(p.Entries) != 0 || p.Self == nil || p.Self.Kind != listing.KindDir {
		t.Errorf("empty directory: %+v, %v", p, err)
	}
	// An object store has no directories: a prefix with nothing under it
	// is an empty page.
	objects := open(t, write(t, fixture{id: reader.S3ObjectsV1, rows: objects()}))
	if p, err := page(objects, "missing/"); err != nil || len(p.Entries) != 0 {
		t.Errorf("object store, empty prefix: %+v, %v", p, err)
	}
}
