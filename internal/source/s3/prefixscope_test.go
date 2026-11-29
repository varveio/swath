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
