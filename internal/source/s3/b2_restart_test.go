// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package s3

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"

	"github.com/varveio/swath/internal/source/objhttp"
	"github.com/varveio/swath/internal/source/s3/client"
	"github.com/varveio/swath/internal/source/s3/s3test"
)

// onR2 is a client whose route is a Cloudflare R2 endpoint.
type onR2 struct{ *client.Client }

func (onR2) Route(string) string { return "https://account.r2.cloudflarestorage.com" }

// TestB2RestartNotOnR2: on an endpoint known as Cloudflare R2, the folder
// walk goes by R2's tokens alone even with Compat b2: R2 lists a key after
// its extensions, so a restart after a long key would lose the shorter one.
func TestB2RestartNotOnR2(t *testing.T) {
	s3test.NoCredentials(t)
	keys := []string{"a", "b", "b" + strings.Repeat("0", 1023), "z"}
	f, url := r2Bucket(t, keys)
	c, err := client.New(context.Background(), client.Config{Endpoint: url, PathStyle: true, Anonymous: true, Region: "auto"})
	if err != nil {
		t.Fatal(err)
	}
	opt := Options{Client: onR2{c}, Listing: ListingTree, Compat: CompatB2}
	opt.Policy.PageSize = 2
	rows, _, err := treeList(t, "s3://"+s3test.Name, opt, 1)
	if err != nil || len(rows) != len(keys) {
		t.Fatalf("%d of %d keys, %v", len(rows), len(keys), err)
	}
	noSeek(t, f)
}

// TestB2TreeRestartsOnce: after a long key the folder walk takes the
// restart's page whole and goes on by B2's own tokens, so a small page size
// restarts once for the key, not for every page after it.
func TestB2TreeRestartsOnce(t *testing.T) {
	keys := []string{"a", "b" + strings.Repeat("0", 1023)}
	for c := 'c'; c <= 'z'; c++ {
		keys = append(keys, string(c))
	}
	opt := Options{Endpoint: b2Folders(t, keys), PathStyle: true, Anonymous: true, Region: "us-east-005", Compat: CompatB2, Listing: ListingTree}
	opt.Policy.PageSize = 2
	rows, o, err := treeList(t, "s3://"+s3test.Name, opt, 1)
	if err != nil || len(rows) != len(keys) {
		t.Fatalf("%d of %d keys, %v", len(rows), len(keys), err)
	}
	if n := o.t.Stats().Counters.Value("b2.long_key_restarts"); n != 1 {
		t.Errorf("%d restarts, want 1", n)
	}
}

type onePage client.Page

func (p onePage) ListObjectsV2(context.Context, *client.ListInput) (*client.Page, error) {
	out := client.Page(p)
	out.Contents = slices.Clone(p.Contents)
	return &out, nil
}

// TestB2RestartChecksPrefix: an entry outside the folder is a violation on
// a restart's page also when it sorts at or below the restart, among the
// entries dropped as listed before.
func TestB2RestartChecksPrefix(t *testing.T) {
	restart := b2Restart + "p/b" + strings.Repeat("0", 1021)
	for key, bad := range map[string]bool{"other/z": true, "p/a": false} {
		_, _, err := b2List(context.Background(), onePage{Contents: []client.Object{{Key: key}}}, client.ListInput{Prefix: "p/", ContinuationToken: restart}, true)
		if errors.Is(err, objhttp.ErrInvalidPage) || (err != nil) != bad {
			t.Errorf("%q: %v", key, err)
		}
	}
}

// TestB2RestartWithoutToken: a truncated page without a token is handed on
// as it is, for the caller to refuse, not cut and given a restart.
func TestB2RestartWithoutToken(t *testing.T) {
	restart := b2Restart + strings.Repeat("a", 1024)
	pg := onePage{Contents: []client.Object{{Key: "b"}, {Key: "c"}}, IsTruncated: true}
	out, _, err := b2List(context.Background(), pg, client.ListInput{ContinuationToken: restart, MaxKeys: 1}, true)
	if err != nil || !out.IsTruncated || out.NextContinuationToken != "" {
		t.Fatalf("%+v, %v", out, err)
	}
}
