// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package vercel

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	vercelsource "github.com/varveio/swath/internal/source/vercel"
	"github.com/varveio/swath/internal/source/vercel/verceltest"
	"github.com/varveio/swath/objfile"
	"github.com/varveio/swath/reader/listing"
	"github.com/varveio/swath/source"
)

// TestOpen: a store opened with the token in its options, or with the one
// in BLOB_READ_WRITE_TOKEN or the variable its options name, pages, looks up and walks the store, and
// describes its fixed endpoint.
func TestOpen(t *testing.T) {
	blobs := map[string]verceltest.Blob{}
	for _, k := range []string{"a/1", "a/2", "b", "c/d/e"} {
		blobs[k] = verceltest.Blob{Size: int64(len(k)), UploadedAt: time.Unix(1767225600, 0)}
	}
	f := verceltest.New(blobs)
	const other = "vercel_blob_rw_Other1_fixture-secret"
	for _, tc := range []struct {
		name       string
		opts       Options
		env, media string // BLOB_READ_WRITE_TOKEN's and MEDIA_READ_WRITE_TOKEN's values
	}{
		{"option", Options{Token: verceltest.Token}, other, other},
		{"environment", Options{}, verceltest.Token, other},
		{"named variable", Options{TokenEnv: "MEDIA_READ_WRITE_TOKEN"}, other, verceltest.Token},
		{"option beside a named variable", Options{Token: verceltest.Token, TokenEnv: "MEDIA_READ_WRITE_TOKEN"}, other, other},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv(vercelsource.TokenEnv, tc.env)
			t.Setenv("MEDIA_READ_WRITE_TOKEN", tc.media)
			src, err := open(t.Context(), verceltest.Store, tc.opts, f.Client())
			if err != nil {
				t.Fatal(err)
			}
			defer src.Close()

			page, err := src.Page(t.Context(), listing.PageRequest{Limit: 10})
			var keys []string
			for _, e := range page.Entries {
				keys = append(keys, string(e.Key))
			}
			if err != nil || strings.Join(keys, " ") != "a/ b c/" {
				t.Fatalf("page %q, %v", keys, err)
			}
			if r, err := src.Lookup(t.Context(), []byte("a/2")); err != nil || r.State != listing.LookupPresent || *r.Entry.Size != 3 {
				t.Fatalf("lookup %+v, %v", r, err)
			}
			sum, err := src.Walk(t.Context(), listing.WalkRequest{Prefix: []byte("c/")}, func(listing.WalkBatch) error { return nil })
			if err != nil || sum.Entries != 1 || !sum.Complete {
				t.Fatalf("walk %+v, %v", sum, err)
			}
			d, err := src.Describe(t.Context())
			if err != nil || d.RequestURL.String() != "https://vercel.com/api/blob" || d.Location != "" {
				t.Fatalf("describe %+v, %v", d, err)
			}
		})
	}
}

// TestOpenRefusals: a store ID of the wrong form and a negative limit are
// ErrInvalidRequest; a token that is missing, malformed or another
// store's is ErrAuth, its secret unquoted. None sends a request.
func TestOpenRefusals(t *testing.T) {
	f := verceltest.New(nil)
	t.Setenv(vercelsource.TokenEnv, verceltest.Token)
	for _, tc := range []struct {
		store string
		opts  Options
		want  error
	}{
		{"Test123", Options{}, listing.ErrInvalidRequest},
		{"store_Test123/logs", Options{}, listing.ErrInvalidRequest},
		{"", Options{}, listing.ErrInvalidRequest},
		{verceltest.Store, Options{MaxRequests: -1}, listing.ErrInvalidRequest},
		{verceltest.Store, Options{RequestRate: -1}, listing.ErrInvalidRequest},
		{verceltest.Store, Options{TokenEnv: "AWS_SECRET_ACCESS_KEY"}, listing.ErrInvalidRequest},
		{verceltest.Store, Options{TokenEnv: "media_READ_WRITE_TOKEN"}, listing.ErrInvalidRequest},
		{verceltest.Store, Options{TokenEnv: "READ_WRITE_TOKEN"}, listing.ErrInvalidRequest},
		{verceltest.Store, Options{Token: verceltest.Token, TokenEnv: "HOME"}, listing.ErrInvalidRequest},
		{verceltest.Store, Options{Token: "fixture-secret"}, listing.ErrAuth},
		{verceltest.Store, Options{Token: "vercel_blob_rw_Other1_fixture-secret"}, listing.ErrAuth},
	} {
		_, err := open(t.Context(), tc.store, tc.opts, f.Client())
		if !errors.Is(err, tc.want) || strings.Contains(err.Error(), "fixture-secret") {
			t.Errorf("%q %+v: %v, want %v", tc.store, tc.opts, err, tc.want)
		}
	}
	t.Setenv(vercelsource.TokenEnv, "")
	if _, err := Open(t.Context(), verceltest.Store, Options{}); !errors.Is(err, listing.ErrAuth) {
		t.Errorf("no token: %v, want ErrAuth", err)
	}
	t.Setenv(vercelsource.TokenEnv, verceltest.Token)
	t.Setenv("MEDIA_READ_WRITE_TOKEN", "")
	if _, err := Open(t.Context(), verceltest.Store, Options{TokenEnv: "MEDIA_READ_WRITE_TOKEN"}); !errors.Is(err, listing.ErrAuth) || !strings.Contains(err.Error(), "set MEDIA_READ_WRITE_TOKEN") {
		t.Errorf("an unset named variable: %v, want ErrAuth naming it", err)
	}
	if len(f.Sent()) != 0 {
		t.Fatalf("sent %q", f.Sent())
	}
}

// TestOpenAddress: source.Open takes vercel://store_ID once this package
// is linked, with the token from the environment and sending nothing; an
// address with a prefix is ErrInvalidRequest and one whose token is
// another store's ErrAuth.
func TestOpenAddress(t *testing.T) {
	ctx := context.Background()
	t.Setenv(vercelsource.TokenEnv, verceltest.Token)
	src, err := source.Open(ctx, "vercel://"+verceltest.Store+"/", source.Options{MaxRequests: 2, RequestRate: 5})
	if err != nil {
		t.Fatal(err)
	}
	src.Close()
	u, err := source.RequestURL(ctx, "vercel://"+verceltest.Store, source.Options{})
	if err != nil || u.String() != "https://vercel.com/api/blob" {
		t.Fatalf("request URL %v, %v", u, err)
	}
	if _, err := source.Open(ctx, "vercel://"+verceltest.Store+"/logs/", source.Options{}); !errors.Is(err, listing.ErrInvalidRequest) {
		t.Fatalf("an address with a prefix: %v", err)
	}
	if _, err := source.Open(ctx, "vercel://store_Other1", source.Options{}); !errors.Is(err, listing.ErrAuth) {
		t.Fatalf("another store's token: %v", err)
	}
	t.Setenv("OTHER_READ_WRITE_TOKEN", "vercel_blob_rw_Other1_fixture-secret")
	src, err = source.Open(ctx, "vercel://store_Other1", source.Options{Vercel: source.VercelOptions{TokenEnv: "OTHER_READ_WRITE_TOKEN"}})
	if err != nil {
		t.Fatalf("the token of the variable the options name: %v", err)
	}
	src.Close()
}

// observed is an objfile.Observer that records each request and its
// outcome.
type observed struct {
	mu   sync.Mutex
	seen []string
}

func (o *observed) Begin(r objfile.Request) func(objfile.RequestResult) {
	return func(res objfile.RequestResult) {
		o.mu.Lock()
		defer o.mu.Unlock()
		o.seen = append(o.seen, fmt.Sprintf("%v %q retry=%t failed=%t read=%t", r.Kind, r.Name, r.Retry, res.Err != nil, res.Bytes > 0))
	}
}

func (o *observed) BatchPlanned(int64, int64, int64) {}

func (o *observed) CacheHit(int64) {}

// TestObserved: every request a call sends, retries included, reaches the
// observer on its context as a list request: a page answered 503 and then
// retried, and a lookup's listing of its key.
func TestObserved(t *testing.T) {
	f := verceltest.New(map[string]verceltest.Blob{"a/1": {Size: 1, UploadedAt: time.Unix(1767225600, 0)}})
	var once sync.Once
	f.Answer(func(*http.Request) (resp *http.Response, err error) {
		once.Do(func() { resp = &http.Response{StatusCode: http.StatusServiceUnavailable, Body: http.NoBody} })
		return resp, nil
	})
	src, err := open(t.Context(), verceltest.Store, Options{Token: verceltest.Token}, f.Client())
	if err != nil {
		t.Fatal(err)
	}
	defer src.Close()
	obs := &observed{}
	ctx := objfile.WithObserver(t.Context(), obs)

	if _, err := src.Page(ctx, listing.PageRequest{Prefix: []byte("a/"), Limit: 10}); err != nil {
		t.Fatal(err)
	}
	if r, err := src.Lookup(ctx, []byte("a/2")); err != nil || r.State != listing.LookupAbsent {
		t.Fatalf("%+v, %v", r, err)
	}
	want := []string{
		`list "a/" retry=false failed=true read=false`,
		`list "a/" retry=true failed=false read=true`,
		`list "a/2" retry=false failed=false read=true`,
	}
	if !slices.Equal(obs.seen, want) {
		t.Errorf("observed %q, want %q", obs.seen, want)
	}
}
