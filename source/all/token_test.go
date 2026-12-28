// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package all_test

import (
	"bytes"
	"cmp"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"sync/atomic"
	"testing"

	"github.com/varveio/swath/internal/live"
	"github.com/varveio/swath/internal/source/azblob/azblobtest"
	"github.com/varveio/swath/internal/source/gcs/gcstest"
	"github.com/varveio/swath/internal/source/s3/s3test"
	"github.com/varveio/swath/internal/source/vercel"
	"github.com/varveio/swath/internal/source/vercel/verceltest"
	"github.com/varveio/swath/objfile"
	"github.com/varveio/swath/reader/listing"
	"github.com/varveio/swath/source"
)

// tokenStore is an opened store that counts its requests: those its server
// is sent, and those the observer of its pages is told of, the only ones a
// local directory has.
type tokenStore struct {
	*source.Source
	sent atomic.Int64
}

func (s *tokenStore) page(t *testing.T, prefix string, limit int, token string) (listing.Page, error) {
	return s.Page(objfile.WithObserver(t.Context(), s), listing.PageRequest{Prefix: []byte(prefix), Limit: limit, Token: token})
}

func (s *tokenStore) Begin(objfile.Request) func(objfile.RequestResult) {
	s.sent.Add(1)
	return func(objfile.RequestResult) {}
}

func (s *tokenStore) BatchPlanned(int64, int64, int64) {}

func (s *tokenStore) CacheHit(int64) {}

// serve serves h, counting its requests, and returns its endpoint.
func (s *tokenStore) serve(t *testing.T, h http.Handler) string {
	return s3test.Serve(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		s.sent.Add(1)
		h.ServeHTTP(w, r)
	}))
}

// open opens address, closed when t ends.
func (s *tokenStore) open(t *testing.T, address string, opts source.Options) {
	t.Helper()
	opts.Anonymous = true
	src, err := source.Open(t.Context(), address, opts)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { src.Close() })
	s.Source = src
}

// TestTokenBinding: on every store the library opens, a page token works
// only for the level it was issued for. On another prefix, or on another
// store with the same keys, it is ErrInvalidToken, before any request; so is
// a token that is not one. The other store is another endpoint with a bucket
// of the same name, another Vercel store ID, or another local directory.
// Both forms of token are tried: a page of one child asks for two and is cut,
// so its token reads the same answer again, and a page of two goes on from
// the store's own token.
func TestTokenBinding(t *testing.T) {
	s3test.NoCredentials(t)
	var keys []string
	for i := range 5 {
		keys = append(keys, fmt.Sprintf("a/%d", i), fmt.Sprintf("b/%d", i))
	}
	// open opens s as the nth store of a scheme ("" for the local provider).
	open := map[string]func(t *testing.T, s *tokenStore, n int){
		"": func(t *testing.T, s *tokenStore, _ int) {
			s.Source = openLocal(t, keys...)
			t.Cleanup(func() { s.Close() })
		},
		"az": func(t *testing.T, s *tokenStore, _ int) {
			endpoint := s.serve(t, azblobtest.Handler(azblobtest.NewStore(keys), "account", "container"))
			s.open(t, "az://account/container", source.Options{Endpoint: endpoint, Azure: source.AzureOptions{AssumeFlat: true}})
		},
		"gs": func(t *testing.T, s *tokenStore, _ int) {
			s.open(t, "gs://bkt", source.Options{Endpoint: s.serve(t, gcstest.NewStrict(keys)) + gcstest.Path})
		},
		"s3": func(t *testing.T, s *tokenStore, _ int) {
			endpoint := s.serve(t, s3test.Handler(s3test.Backend(t, keys)))
			s.open(t, "s3://"+s3test.Name, source.Options{Endpoint: endpoint, S3: source.S3Options{Region: "us-east-1", PathStyle: true}})
		},
		"vercel": func(t *testing.T, s *tokenStore, n int) {
			blobs := map[string]verceltest.Blob{}
			for _, k := range keys {
				blobs[k] = verceltest.Blob{Size: 1}
			}
			fake := verceltest.New(blobs)
			dialVercel(t, s.serve(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				resp, err := fake.RoundTrip(r)
				if err != nil {
					http.Error(w, err.Error(), http.StatusBadRequest)
					return
				}
				defer resp.Body.Close()
				w.WriteHeader(resp.StatusCode)
				io.Copy(w, resp.Body)
			})))
			// The fake answers the first store's token.
			store, token := verceltest.Store, verceltest.Token
			if n > 0 {
				store, token = "store_Other1", "vercel_blob_rw_Other1_fixture-secret"
			}
			t.Setenv(vercel.TokenEnv, token)
			s.open(t, "vercel://"+store, source.Options{})
		},
	}
	var liveSchemes []string
	for _, scheme := range live.Schemes() {
		if p, ok := live.Lookup(scheme); ok && p.Open != nil {
			liveSchemes = append(liveSchemes, scheme)
		}
	}
	for _, scheme := range append(liveSchemes, "") {
		t.Run(cmp.Or(scheme, "local"), func(t *testing.T) {
			if open[scheme] == nil {
				t.Fatal("no store to test: add it to open")
			}
			var src, elsewhere tokenStore
			open[scheme](t, &src, 0)
			open[scheme](t, &elsewhere, 1)
			for _, limit := range []int{1, 2} {
				page, err := src.page(t, "a/", limit, "")
				if err != nil || page.Next == "" || len(page.Entries) != limit {
					t.Fatalf("limit %d: %+v, %v", limit, page, err)
				}
				rest, err := src.page(t, "a/", limit, page.Next)
				if err != nil || len(rest.Entries) != limit || bytes.Compare(rest.Entries[0].Key, page.Entries[limit-1].Key) <= 0 {
					t.Fatalf("limit %d: the token on its own level: %+v, %v", limit, rest, err)
				}

				before := src.sent.Load()
				if before == 0 {
					t.Fatal("no request counted for the pages")
				}
				for _, c := range []struct {
					name, prefix, token string
					store               *tokenStore
				}{
					{"another prefix", "b/", page.Next, &src},
					{"a prefix that holds the token's last key", "", page.Next, &src},
					{"another store", "a/", page.Next, &elsewhere},
					{"not of a token's form", "a/", "x", &src},
					{"of a token's form, never issued", "a/", "live1.x.y.z", &src},
				} {
					if _, err := c.store.page(t, c.prefix, limit, c.token); !errors.Is(err, listing.ErrInvalidToken) {
						t.Errorf("limit %d, %s: %v, want ErrInvalidToken", limit, c.name, err)
					}
				}
				if n := src.sent.Load() - before; n != 0 {
					t.Errorf("limit %d: %d requests for the refused tokens", limit, n)
				}
			}
			if n := elsewhere.sent.Load(); n != 0 {
				t.Errorf("the other store was sent %d requests, want none", n)
			}
		})
	}
}

// dialVercel sends the requests of the Vercel stores opened from now on to
// the plain HTTP server at url: their endpoint is fixed, and their transport
// is a copy of the default one.
func dialVercel(t *testing.T, url string) {
	addr := url[len("http://"):]
	old := http.DefaultTransport
	t.Cleanup(func() { http.DefaultTransport = old })
	http.DefaultTransport = &http.Transport{DialTLSContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
		return new(net.Dialer).DialContext(ctx, "tcp", addr)
	}}
}
