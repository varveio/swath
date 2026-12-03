// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package refresh_test

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/varveio/swath/internal/inventory"
	"github.com/varveio/swath/internal/live"
	"github.com/varveio/swath/internal/source/tree"
	vercelsource "github.com/varveio/swath/internal/source/vercel"
	"github.com/varveio/swath/internal/source/vercel/verceltest"
	"github.com/varveio/swath/refresh"
	"github.com/varveio/swath/source"
)

// TestPrepareVercel: a Vercel Blob store, which the fake lists in reverse
// byte order, takes a refresh of a prefix through its live store, by the
// folder walk the command lists it with: every row of the new version
// under the prefix, a whole prefix or one that does not end at a "/", is
// a fresh listing's, column for column, and every row outside it the
// first listing's.
func TestPrepareVercel(t *testing.T) {
	ctx := context.Background()
	at := time.Date(2026, 11, 1, 0, 0, 0, 0, time.UTC)
	put := func(blobs map[string]verceltest.Blob, grow int64, keys ...string) {
		for _, k := range keys {
			blobs[k] = verceltest.Blob{Size: int64(len(k)) + grow, UploadedAt: at.Add(time.Duration(grow) * time.Second), ETag: fmt.Sprintf(`"%s-%d"`, k, grow)}
		}
	}
	base := map[string]verceltest.Blob{}
	put(base, 0, "a", "a/", "a/1", "a/2", "a/b/1", "a/b/c/2", "a0", "ab/1", "b/1", "c")

	f := verceltest.New(base)
	list := func() string {
		ds := filepath.Join(t.TempDir(), "ds")
		_, err := inventory.Run(ctx, inventory.Config{Output: inventory.OutputConfig{Dir: ds}, Source: inventory.SourceConfig{
			URI: "vercel://" + verceltest.Store, Options: &vercelsource.Options{Token: verceltest.Token, HTTPClient: f.Client()}}})
		if err != nil {
			t.Fatal(err)
		}
		return ds
	}

	for _, prefix := range []string{"a/", "a"} {
		t.Run(prefix, func(t *testing.T) {
			f.Set(base)
			ds := list()
			first := initialDigest(t, ds)

			changed := map[string]verceltest.Blob{}
			for k, b := range base {
				changed[k] = b
			}
			delete(changed, "a/2")
			put(changed, 7, "a/1", "a/b/c/new", "a/z/q", "a-1", "b/2")
			f.Set(changed)

			st, err := vercelsource.OpenLive(ctx, verceltest.Store, vercelsource.Options{Token: verceltest.Token, HTTPClient: f.Client()})
			if err != nil {
				t.Fatal(err)
			}
			src := (*source.Source)(live.NewBucketSource(st, nil))
			defer src.Close()
			sent := len(f.Sent())
			res := prepareBucket(t, src, ds, first, prefix)
			if !slices.Contains(f.Sent()[sent:], "a/b/c/") {
				t.Fatalf("the refresh listed %q: not folder by folder", f.Sent()[sent:])
			}

			fresh := list()
			newRows := rawRows(t, openDataset(t, ds, res.ManifestSHA256), "")
			compareRows(t, "the refreshed prefix", rawRows(t, openDataset(t, ds, res.ManifestSHA256), prefix), rawRows(t, openDataset(t, fresh, initialDigest(t, fresh)), prefix))
			firstRows := rawRows(t, openDataset(t, ds, first), "")
			for _, rows := range []map[string]map[string]string{newRows, firstRows} {
				maps.DeleteFunc(rows, func(k string, _ map[string]string) bool { return strings.HasPrefix(k, prefix) })
			}
			compareRows(t, "the rows outside the prefix", newRows, firstRows)
		})
	}
}

// TestPrepareVercelFolderLimit: a refresh lists within the folder bound
// the live store was opened with, as a walk does: a folder larger than it
// fails the refresh with the bound's error.
func TestPrepareVercelFolderLimit(t *testing.T) {
	ctx := context.Background()
	blobs := map[string]verceltest.Blob{}
	for i := range 64 {
		blobs[fmt.Sprintf("a/%03d", i)] = verceltest.Blob{Size: 1, UploadedAt: time.Date(2026, 11, 1, 0, 0, 0, 0, time.UTC), ETag: `"e"`}
	}
	f := verceltest.New(blobs)
	ds := filepath.Join(t.TempDir(), "ds")
	if _, err := inventory.Run(ctx, inventory.Config{Output: inventory.OutputConfig{Dir: ds}, Source: inventory.SourceConfig{
		URI: "vercel://" + verceltest.Store, Options: &vercelsource.Options{Token: verceltest.Token, HTTPClient: f.Client()}}}); err != nil {
		t.Fatal(err)
	}
	base := initialDigest(t, ds)

	st, err := vercelsource.OpenLive(ctx, verceltest.Store, vercelsource.Options{Token: verceltest.Token, HTTPClient: f.Client(), FolderBytes: 512})
	if err != nil {
		t.Fatal(err)
	}
	src := (*source.Source)(live.NewBucketSource(st, nil))
	defer src.Close()
	_, err = refresh.Prepare(ctx, refresh.Request{Source: src, DatasetDir: ds, BaseManifestSHA256: base, Prefix: []byte("a/"), Workers: 4})
	if _, ok := errors.AsType[*tree.FolderLimitError](err); !ok {
		t.Fatalf("Prepare: %v, want the folder bound's error", err)
	}
}
