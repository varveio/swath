// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package cli

import (
	"errors"
	"io"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/varveio/swath/internal/order"
	"github.com/varveio/swath/internal/registry"
	"github.com/varveio/swath/internal/source/azblob"
	"github.com/varveio/swath/internal/source/azblob/azblobtest"
	azclient "github.com/varveio/swath/internal/source/azblob/client"
	"github.com/varveio/swath/internal/source/gcs"
	gcsclient "github.com/varveio/swath/internal/source/gcs/client"
	"github.com/varveio/swath/internal/source/gcs/gcstest"
	"github.com/varveio/swath/internal/source/keyrange"
	"github.com/varveio/swath/internal/source/objhttp"
	"github.com/varveio/swath/internal/source/s3"
	s3client "github.com/varveio/swath/internal/source/s3/client"
	"github.com/varveio/swath/internal/source/s3/s3test"
	"github.com/varveio/swath/internal/source/vercel"
	vercelclient "github.com/varveio/swath/internal/source/vercel/client"
	"github.com/varveio/swath/internal/source/vercel/verceltest"
	"github.com/varveio/swath/internal/textout"
)

// badAnswers answers each listing request with status and body the first
// bad times it is sent, and then as next does.
type badAnswers struct {
	next   http.RoundTripper
	status int
	body   string
	bad    int

	mu   sync.Mutex
	sent map[string]int // by URL
}

func (a *badAnswers) RoundTrip(r *http.Request) (*http.Response, error) {
	if r.URL.Query().Get("restype") == "account" { // Azure's admission
		return a.next.RoundTrip(r)
	}
	a.mu.Lock()
	a.sent[r.URL.String()]++
	n := a.sent[r.URL.String()]
	a.mu.Unlock()
	if n > a.bad {
		return a.next.RoundTrip(r)
	}
	return &http.Response{StatusCode: a.status, Header: http.Header{"Content-Type": {"application/xml"}}, Body: io.NopCloser(strings.NewReader(a.body)), Request: r}, nil
}

// most is how often the request asked most was sent.
func (a *badAnswers) most() (n int) {
	a.mu.Lock()
	defer a.mu.Unlock()
	for _, sent := range a.sent {
		n = max(n, sent)
	}
	return n
}

// TestMalformedListing: in every object store's listing, a 200 that does
// not parse is asked again past the client's retries, but ends the listing
// once one page has spent them five times, though the next answer would
// do; each page counts its own, and a 503 is asked again without end.
// (HDFS: its TestMalformedPageStops.)
func TestMalformedListing(t *testing.T) {
	s3test.NoCredentials(t)
	defer keyrange.SetRequeueBackoff(time.Millisecond, time.Millisecond)()
	const attempts, malformed = 3, `<ListBucketResult><Contents><Key>a`

	retry := objhttp.Retry{MaxAttempts: attempts, BaseBackoff: time.Nanosecond, MaxBackoff: time.Nanosecond}
	keys := gcstest.Keys(20)
	s3ep, r2 := s3test.Bucket(t, keys), s3test.Serve(t, s3test.NewR2(treeKeys))
	versions := s3test.Serve(t, http.HandlerFunc(serveVersions))
	gcsep := gcstest.Bucket(t, keys, 0)
	az := azblobtest.Serve(t, keys)
	hns := s3test.Serve(t, azblobtest.TreeHandler(azblobtest.NewTreeStore([]string{"a/x", "b"}), "acct", "c"))
	blobs := verceltest.New(map[string]verceltest.Blob{"a": {}, "b/c": {}})

	s3Options := func(endpoint string, opt s3.Options) func(*http.Client) (any, error) {
		return func(hc *http.Client) (any, error) {
			c, err := s3client.New(t.Context(), s3client.Config{Retry: retry, Endpoint: endpoint, PathStyle: true, Region: "us-east-1", Anonymous: true, HTTPClient: hc})
			opt.Client = c
			return &opt, err
		}
	}
	azOptions := func(endpoint, account string) func(*http.Client) (any, error) {
		return func(hc *http.Client) (any, error) {
			c, err := azclient.New(t.Context(), azclient.Config{Retry: retry, Endpoint: endpoint, Account: account, Anonymous: true, HTTPClient: hc})
			return &azblob.Options{Client: c, Policy: keyrange.Policy{PageSize: 5}}, err
		}
	}
	for _, src := range []struct {
		name, root string
		next       http.RoundTripper
		options    func(*http.Client) (any, error)
		rows       int64
	}{
		{"s3 ranges", "s3://bkt", http.DefaultTransport, s3Options(s3ep, s3.Options{Policy: keyrange.Policy{PageSize: 5}}), 20},
		{"s3 versions", "s3://bkt", http.DefaultTransport, s3Options(versions, s3.Options{AllVersions: true, Policy: keyrange.Policy{PageSize: 5}}), 18},
		{"s3 tree", "s3://bkt", http.DefaultTransport, s3Options(r2, s3.Options{Listing: s3.ListingTree}), int64(len(treeKeys))},
		{"gcs", "gs://bkt", http.DefaultTransport, func(hc *http.Client) (any, error) {
			c, err := gcsclient.New(t.Context(), gcsclient.Config{Retry: retry, Endpoint: gcsep, Anonymous: true, HTTPClient: hc})
			return &gcs.Options{Client: c, Policy: keyrange.Policy{PageSize: 5}}, err
		}, 20},
		{"azblob", "az://" + az.Account + "/" + az.Container, http.DefaultTransport, azOptions(azblobBase(az), az.Account), 20},
		{"azblob hierarchical", "az://acct/c", http.DefaultTransport, azOptions(hns, "acct"), 3},
		{"vercel", "vercel://" + verceltest.Store, blobs, func(hc *http.Client) (any, error) {
			c, err := vercelclient.New(vercelclient.Config{Retry: retry, Token: verceltest.Token, HTTPClient: hc})
			return &vercel.Options{Client: c, PageSize: 1}, err
		}, 2},
	} {
		for _, tc := range []struct {
			name   string
			status int
			bad    int
			ends   bool
		}{
			{"malformed within the retries", http.StatusOK, attempts - 1, false},
			{"malformed for four rounds", http.StatusOK, 4 * attempts, false},
			{"malformed for five rounds", http.StatusOK, 5 * attempts, true},
			{"busy for seven rounds", http.StatusServiceUnavailable, 7 * attempts, false},
		} {
			t.Run(src.name+"/"+tc.name, func(t *testing.T) {
				a := &badAnswers{next: src.next, status: tc.status, body: malformed, bad: tc.bad, sent: map[string]int{}}
				opt, err := src.options(&http.Client{Transport: a})
				if err != nil {
					t.Fatal(err)
				}
				s, err := factory(t, src.root).Open(t.Context(), registry.Request{Root: src.root, Options: opt, Workers: 2, Warn: func(string, string) {}})
				if err != nil {
					t.Fatal(err)
				}
				out, err := textout.Open(textout.Config{Format: textout.JSONL, Stdout: io.Discard})
				if err != nil {
					t.Fatal(err)
				}
				defer out.Abort()
				st, _, err := s.Run(t.Context(), registry.Env{Text: out, Order: order.Options{Workers: 2, Budget: 1 << 20}})
				var ex *objhttp.ExhaustedError
				switch {
				case tc.ends && (!errors.Is(err, objhttp.ErrSyntax) || !errors.As(err, &ex) || ex.Attempts != attempts || objhttp.Label(err) != string(objhttp.ClassParse) || !strings.Contains(err.Error(), "after 3 attempts: malformed listing response: ") || !strings.HasSuffix(err.Error(), "(the page was asked for 5 times)") || a.most() != tc.bad):
					t.Fatalf("%v, a request sent %d times; want the malformed answer's failure after %d", err, a.most(), tc.bad)
				case !tc.ends && (err != nil || st.Rows != src.rows || a.most() < tc.bad+1):
					t.Fatalf("%v, %d rows of %d, a request sent %d times; want a whole listing after %d bad answers", err, st.Rows, src.rows, a.most(), tc.bad)
				}
			})
		}
	}
}
