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

// strayRiskyKey answers a truncated page ending on a key outside its prefix
// that XML cannot carry, and refuses every later request.
type strayRiskyKey struct {
	API
	calls int
}

func (s *strayRiskyKey) ListObjectsV2(context.Context, *client.ListInput) (*client.Page, error) {
	if s.calls++; s.calls > 1 {
		return nil, errors.New("asked again")
	}
	return &client.Page{Contents: []client.Object{{Key: "d/x\x01"}}, IsTruncated: true, NextContinuationToken: "t"}, nil
}

// TestStrayKeyBeforeTokenCheck: a key outside the prefix is the violation
// the run reports and counts, before the token check asks after it.
func TestStrayKeyBeforeTokenCheck(t *testing.T) {
	p, err := New(context.Background(), Options{Bucket: "b", Prefix: "d/a/", Client: &strayRiskyKey{}, Workers: 1})
	if err != nil {
		t.Fatal(err)
	}
	_, err = order.Run(context.Background(), p, &collect{}, &Schema, order.Options{Workers: 1, Budget: 1 << 20})
	if !errors.Is(err, source.ErrProtocol) || p.Stats().Counters.Value("violations.raw_prefix") != 1 {
		t.Errorf("error %v, violations.raw_prefix %d: want one violation", err, p.Stats().Counters.Value("violations.raw_prefix"))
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

// strayFolder answers the seed's delimited listings with the folder d/a/x/,
// whatever their prefix, and its first data page with a key under d/a//,
// more to come: only the folder shows the store's folding.
type strayFolder struct{ API }

func (strayFolder) ListObjectsV2(_ context.Context, in *client.ListInput) (*client.Page, error) {
	if in.Delimiter != "" {
		return &client.Page{CommonPrefixes: []string{"d/a/x/"}}, nil
	}
	return &client.Page{Contents: []client.Object{{Key: "d/a//b"}}, IsTruncated: true, NextContinuationToken: "t"}, nil
}

func (strayFolder) ListObjectVersions(_ context.Context, in *client.VersionsInput) (*client.VersionPage, error) {
	if in.Delimiter != "" {
		return &client.VersionPage{CommonPrefixes: []string{"d/a/x/"}}, nil
	}
	return &client.VersionPage{Versions: []client.Version{ver("d/a//b", "v1", true, false)}, IsTruncated: true, NextKeyMarker: "d/a//b", NextVersionIDMarker: "v1"}, nil
}

// TestFoldersOutsidePrefixStop: a delimited listing (the seed's) of d/a//
// on SeaweedFS answers the folder d/a/x/, which does not start with it: the
// page is a protocol violation naming the folder, for current objects and
// for versions, and the report counts it.
func TestFoldersOutsidePrefixStop(t *testing.T) {
	ctx := context.Background()
	opt := Options{Bucket: "b", Prefix: "d/a//", Workers: 4, Client: strayFolder{}, Policy: keyrange.Policy{Seed: true}}
	check := func(what string, err error, st Stats) {
		t.Helper()
		if !errors.Is(err, source.ErrProtocol) || !strings.Contains(err.Error(), `returned the folder "d/a/x/"`) {
			t.Errorf("%s: err %v: want a protocol violation naming d/a/x/", what, err)
		}
		if n := st.Counters.Value("violations.raw_prefix"); n != 1 {
			t.Errorf("%s: violations.raw_prefix %d, want 1", what, n)
		}
	}
	p, err := New(ctx, opt)
	if err != nil {
		t.Fatal(err)
	}
	_, err = order.Run(ctx, p, &collect{}, &Schema, order.Options{Workers: 4, Budget: 1 << 20})
	check("objects", err, p.Stats())
	v, err := NewVersions(ctx, opt)
	if err != nil {
		t.Fatal(err)
	}
	_, err = order.Run(ctx, v, &lockedVersions{c: &versionCollector{}}, &VersionsSchema, order.Options{Workers: 4, Budget: 1 << 20, Groups: true})
	check("versions", err, v.Stats())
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
