// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package all_test

import (
	"cmp"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"sync/atomic"
	"testing"

	"github.com/varveio/swath/internal/live"
	"github.com/varveio/swath/internal/source/azblob/azblobtest"
	"github.com/varveio/swath/internal/source/gcs/gcstest"
	"github.com/varveio/swath/internal/source/s3/s3test"
	"github.com/varveio/swath/internal/source/vercel"
	"github.com/varveio/swath/internal/source/vercel/verceltest"
	"github.com/varveio/swath/reader/listing"
	"github.com/varveio/swath/source"
)

// TestTokenBinding: on every store the library opens, a page token works
// only for the level it was issued for. On another prefix, or on another
// store with the same keys, it is ErrInvalidToken, before any request; so is
// a token that is not one. The other store is another endpoint with a bucket
// of the same name, another Vercel store ID, or another local directory
// (which has no requests to count).
func TestTokenBinding(t *testing.T) {
	s3test.NoCredentials(t)
	keys := []string{"a/1", "a/2", "b/1", "b/2"}
	var sent atomic.Int64
	serve := func(t *testing.T, h http.Handler) string {
		return s3test.Serve(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			sent.Add(1)
			h.ServeHTTP(w, r)
		}))
	}
	address := func(t *testing.T, address string, opts source.Options) *source.Source {
		opts.Anonymous = true
		src, err := source.Open(t.Context(), address, opts)
		if err != nil {
			t.Fatal(err)
		}
		return src
	}
	// open opens the nth store of each scheme ("" for the local provider).
	open := map[string]func(t *testing.T, n int) *source.Source{
		"": func(t *testing.T, _ int) *source.Source { return openLocal(t, keys...) },
		"az": func(t *testing.T, _ int) *source.Source {
			endpoint := serve(t, azblobtest.Handler(azblobtest.NewStore(keys), "account", "container"))
			return address(t, "az://account/container", source.Options{Endpoint: endpoint, Azure: source.AzureOptions{AssumeFlat: true}})
		},
		"gs": func(t *testing.T, _ int) *source.Source {
			return address(t, "gs://bkt", source.Options{Endpoint: serve(t, gcstest.NewStrict(keys)) + gcstest.Path})
		},
		"s3": func(t *testing.T, _ int) *source.Source {
			endpoint := serve(t, s3test.Handler(s3test.Backend(t, keys)))
			return address(t, "s3://"+s3test.Name, source.Options{Endpoint: endpoint, S3: source.S3Options{Region: "us-east-1", PathStyle: true}})
		},
		"vercel": func(t *testing.T, n int) *source.Source {
			blobs := map[string]verceltest.Blob{}
			for _, k := range keys {
				blobs[k] = verceltest.Blob{Size: 1}
			}
			f := verceltest.New(blobs)
			f.Answer(func(*http.Request) (*http.Response, error) {
				sent.Add(1)
				return nil, nil
			})
			// The fake answers the first store's token.
			store, token := verceltest.Store, verceltest.Token
			if n > 0 {
				store, token = fmt.Sprintf("store_Other%d", n), fmt.Sprintf("vercel_blob_rw_Other%d_fixture-secret", n)
			}
			st, err := vercel.OpenLive(t.Context(), store, vercel.Options{Token: token, HTTPClient: f.Client()})
			if err != nil {
				t.Fatal(err)
			}
			return (*source.Source)(live.NewBucketSource(st, nil))
		},
	}
	for _, scheme := range append(live.Schemes(), "") {
		t.Run(cmp.Or(scheme, "local"), func(t *testing.T) {
			if open[scheme] == nil {
				t.Fatal("no store to test: add it to open")
			}
			src, elsewhere := open[scheme](t, 0), open[scheme](t, 1)
			t.Cleanup(func() { src.Close(); elsewhere.Close() })
			page, err := src.Page(t.Context(), listing.PageRequest{Prefix: []byte("a/"), Limit: 1})
			if err != nil || page.Next == "" {
				t.Fatalf("%+v, %v", page, err)
			}
			rest, err := src.Page(t.Context(), listing.PageRequest{Prefix: []byte("a/"), Limit: 1, Token: page.Next})
			if err != nil || len(rest.Entries) != 1 || slices.Equal(rest.Entries[0].Key, page.Entries[0].Key) {
				t.Fatalf("the token on its own level: %+v, %v", rest, err)
			}

			before := sent.Load()
			for _, c := range []struct {
				name, prefix, token string
				src                 *source.Source
			}{
				{"another prefix", "b/", page.Next, src},
				{"another store", "a/", page.Next, elsewhere},
				{"not a token", "a/", "x", src},
			} {
				if _, err := c.src.Page(t.Context(), listing.PageRequest{Prefix: []byte(c.prefix), Limit: 1, Token: c.token}); !errors.Is(err, listing.ErrInvalidToken) {
					t.Errorf("%s: %v, want ErrInvalidToken", c.name, err)
				}
			}
			if n := sent.Load() - before; n != 0 {
				t.Errorf("%d requests for the refused tokens", n)
			}
		})
	}
}
