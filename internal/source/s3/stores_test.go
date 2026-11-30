// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package s3

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/varveio/swath/internal/source/keyrange"
	"github.com/varveio/swath/internal/source/objhttp"
	"github.com/varveio/swath/internal/source/s3/s3test"
)

// replay serves the answers a store sent (client/testdata/stores, whose
// PROVENANCE names each request), in turn, to the request that drew them:
// a ListObjectsV2 by its continuation token (or "start-after " and its
// start key), a ListObjectVersions by its
// markers ("key-marker|version-id-marker"), the empty string for the
// first page. Any other request, or one asked more often than it has
// answers, is an error and is answered 400, so a listing that misreads a
// page stops at once.
type replay struct {
	t      *testing.T
	prefix string
	pages  map[string][]string
	mu     sync.Mutex
	asked  []string
}

func (r *replay) ServeHTTP(w http.ResponseWriter, req *http.Request) {
	q := req.URL.Query()
	k := q.Get("continuation-token")
	if sa, ok := q["start-after"]; ok {
		k = "start-after " + sa[0]
	}
	if _, ok := q["versions"]; ok {
		k = ""
		if _, ok := q["key-marker"]; ok {
			k = q.Get("key-marker") + "|" + q.Get("version-id-marker")
		}
	}
	r.mu.Lock()
	r.asked = append(r.asked, k)
	names, ok := r.pages[k]
	if ok {
		r.pages[k] = names[1:]
		if len(names) == 1 {
			delete(r.pages, k)
		}
	}
	r.mu.Unlock()
	if !ok || q.Get("prefix") != r.prefix || q.Get("encoding-type") != "url" {
		r.t.Errorf("unexpected or repeated request %q: %s", k, req.URL.RawQuery)
		w.WriteHeader(http.StatusBadRequest)
		fmt.Fprint(w, `<?xml version="1.0" encoding="UTF-8"?><Error><Code>InvalidArgument</Code><Message>not in the replay</Message></Error>`)
		return
	}
	b, err := os.ReadFile(filepath.Join("client", "testdata", "stores", names[0]+".xml"))
	if err != nil {
		r.t.Error(err)
	}
	w.Write(b)
}

// replayOptions lists r's store one entry a page, in one chain.
func replayOptions(t *testing.T, r *replay) Options {
	s3test.NoCredentials(t)
	return Options{Bucket: "bkt", Prefix: r.prefix, Endpoint: s3test.Serve(t, r), PathStyle: true, Anonymous: true, Workers: 1,
		Policy: keyrange.Policy{Sequential: true, PageSize: 1}}
}

// replayVersions lists r's store's versions: the keys of the rows, in
// order, and the run's error.
func replayVersions(t *testing.T, r *replay) ([]string, *VersionsProvider, error) {
	t.Helper()
	p, err := NewVersions(context.Background(), replayOptions(t, r))
	if err != nil {
		t.Fatal(err)
	}
	rows, err := runVersions(t, p)
	var keys []string
	for _, row := range rows {
		keys = append(keys, row.Key)
	}
	return keys, p, err
}

// TestLocalStackMarkerAsSent: LocalStack sends NextKeyMarker as the key
// ("p/100%") while it encodes <Key>. Decoded, it did not decode, and the
// page was asked again without end. Taken as sent it goes back exactly;
// LocalStack, which compares key-marker with its encoded keys, answers
// the same page with the same markers, and the run stops with an invalid
// page at once (live, LocalStack 4.14.0).
func TestLocalStackMarkerAsSent(t *testing.T) {
	r := &replay{t: t, prefix: "p/", pages: map[string][]string{
		"":                                     {"localstack-pct-00"},
		"p/0|AaIodovWTJy5CZQqooxpx1ZQG1hmxVtA": {"localstack-pct-01"},
		"p/0|AaIodovVHvr2DlkSMFD6DCIcP3j9X.17": {"localstack-pct-02"},
		"p/100%|AaIodovYzbsZj4mF5BaPg_xXnATdee11": {"localstack-pct-03"},
	}}
	_, p, err := replayVersions(t, r)
	if !errors.Is(err, objhttp.ErrInvalidPage) || !strings.Contains(err.Error(), "did not advance") || len(r.pages) != 0 {
		t.Fatalf("%v (asked %q)", err, r.asked)
	}
	if n := p.Stats().Counters.Value("versions.markers_as_sent"); n != 1 {
		t.Fatalf("versions.markers_as_sent %d, want 1", n)
	}
}
