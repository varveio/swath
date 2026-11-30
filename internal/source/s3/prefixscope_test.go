// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package s3

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/varveio/swath/internal/order"
	"github.com/varveio/swath/internal/source"
	"github.com/varveio/swath/internal/source/keyrange"
	"github.com/varveio/swath/internal/source/s3/client"
)

// foldedSlashes is SeaweedFS 4.55 as measured on 2026-11-29: a key holding
// "//" is stored with "/" in its place, and a prefix holding "//" is
// matched as folded too, so a listing of prefix "d/a//" answers d/a/b and
// d/a/c, keys that do not start with it.
type foldedSlashes struct{ textTokens }

func (f *foldedSlashes) ListObjectsV2(ctx context.Context, in *client.ListInput) (*client.Page, error) {
	q := *in
	for strings.Contains(q.Prefix, "//") {
		q.Prefix = strings.ReplaceAll(q.Prefix, "//", "/")
	}
	return f.textTokens.ListObjectsV2(ctx, &q)
}

// TestKeysOutsidePrefixStop: a page holding a key or a folder that does not
// start with the request's prefix is a protocol violation. Before, Swath
// listed s3://b/d/a// on SeaweedFS as d/a/b and d/a/c and exited 0, live
// and here.
func TestKeysOutsidePrefixStop(t *testing.T) {
	keys := []string{"d/a/b", "d/a/c", "d/x/y", "e"}
	for _, c := range tokenPolicies {
		t.Run(c.name, func(t *testing.T) {
			f := &foldedSlashes{textTokens{keys: keys, opaque: true}}
			p, err := New(context.Background(), Options{Bucket: "b", Prefix: "d/a//", Client: f, Workers: c.workers, Policy: c.pol})
			if err != nil {
				t.Fatal(err)
			}
			col := &collect{}
			_, err = order.Run[Range, Object](context.Background(), p, col, &Schema, order.Options{Workers: c.workers, Budget: 100 * 256})
			if !errors.Is(err, source.ErrProtocol) || !strings.Contains(err.Error(), `"d/a/b"`) {
				t.Fatalf("listed %q, err %v: want a protocol violation naming d/a/b", keysOf(col.rows), err)
			}
		})
	}
}

// foldedVersions is SeaweedFS's prefix folding on ListObjectVersions.
type foldedVersions struct{ textMarkers }

func (f *foldedVersions) ListObjectVersions(ctx context.Context, in *client.VersionsInput) (*client.VersionPage, error) {
	q := *in
	for strings.Contains(q.Prefix, "//") {
		q.Prefix = strings.ReplaceAll(q.Prefix, "//", "/")
	}
	return f.textMarkers.ListObjectVersions(ctx, &q)
}

// TestFoldersOutsidePrefixStop: a delimited listing (the seed's) of d/a//
// on SeaweedFS answers the folder d/a/x/, which does not start with it: the
// page is a protocol violation naming the folder, for current objects and
// for versions. The page is fetched as the engine fetches it, since a run
// also sends listings without the delimiter, which stop on a key first.
func TestFoldersOutsidePrefixStop(t *testing.T) {
	ctx := context.Background()
	q := &keyrange.Query{Prefix: "d/a//", Delimiter: "/"}
	const want = `returned the folder "d/a/x/"`
	p, err := New(ctx, Options{Bucket: "b", Prefix: q.Prefix, Workers: 1,
		Client: &foldedSlashes{textTokens{keys: []string{"d/a/x/y", "e"}, opaque: true}}})
	if err != nil {
		t.Fatal(err)
	}
	if pg, err := p.fetch(ctx, q); !errors.Is(err, source.ErrProtocol) || !strings.Contains(err.Error(), want) {
		t.Errorf("objects: page %+v, err %v: want a protocol violation naming d/a/x/", pg, err)
	}
	if n := p.Stats().Counters.Value("violations.raw_prefix"); n != 1 {
		t.Errorf("objects: violations.raw_prefix %d, want 1", n)
	}

	f := &pagedVersions{t: t, pages: []client.VersionPage{{CommonPrefixes: []string{"d/a/x/"}}}}
	v, err := NewVersions(ctx, Options{Bucket: "b", Prefix: q.Prefix, Workers: 1, Client: f})
	if err != nil {
		t.Fatal(err)
	}
	if pg, err := v.fetchVersions(ctx, f, q); !errors.Is(err, source.ErrProtocol) || !strings.Contains(err.Error(), want) {
		t.Errorf("versions: page %+v, err %v: want a protocol violation naming d/a/x/", pg, err)
	}
	if n := v.Stats().Counters.Value("violations.raw_prefix"); n != 1 {
		t.Errorf("versions: violations.raw_prefix %d, want 1", n)
	}
}

// TestVersionsOutsidePrefixStop: the same check on a versions listing.
func TestVersionsOutsidePrefixStop(t *testing.T) {
	entries := []client.Version{ver("d/a/b", "v1", true, false), ver("d/a/c", "v1", true, false), ver("e", "v1", true, false)}
	for _, workers := range []int{1, 8} {
		f := &foldedVersions{textMarkers{entries: entries, exact: true}}
		p, err := NewVersions(context.Background(), Options{Bucket: "b", Prefix: "d/a//", Client: f, Workers: workers})
		if err != nil {
			t.Fatal(err)
		}
		sink := &versionCollector{}
		_, err = order.Run(context.Background(), p, &lockedVersions{c: sink}, &VersionsSchema, order.Options{Workers: workers, Budget: 1 << 20, Groups: true})
		if !errors.Is(err, source.ErrProtocol) || !strings.Contains(err.Error(), `"d/a/b"`) {
			t.Fatalf("workers %d: listed %q, err %v: want a protocol violation naming d/a/b", workers, entryIDs(sink.rows), err)
		}
	}
}
