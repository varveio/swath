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
	"slices"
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

// TestCephTokenResumes: Ceph RGW's continuation token is the last key as
// XML text, U+0001 as a character reference ("P/c&#x01;/x"); read as that
// key and sent back, it resumes at the next key (live, Ceph 19.2.0).
func TestCephTokenResumes(t *testing.T) {
	r := &replay{t: t, prefix: "P/", pages: map[string][]string{
		"":          {"ceph-list-00"},
		"P/a0":      {"ceph-list-01"},
		"P/a1":      {"ceph-list-02"},
		"P/c\x01/x": {"ceph-list-03"},
		"P/c\x01/y": {"ceph-list-04"},
		// The token check's request, once after each page that ends on a
		// key holding U+0001; the same answer both times.
		"start-after P/c": {"ceph-list-sa-c", "ceph-list-sa-c"},
	}}
	rows, _ := list(t, replayOptions(t, r), 1)
	if want := []string{"P/a0", "P/a1", "P/c\x01/x", "P/c\x01/y", "P/d"}; !slices.Equal(keysOf(rows), want) {
		t.Fatalf("keys %q, want %q (asked %q)", keysOf(rows), want, r.asked)
	}
}

// TestCephVersionsEchoes: Ceph RGW echoes Prefix and KeyMarker unencoded
// under encoding-type=url. With a "%" in them (prefix "50%/", key
// "50%/100%done") every page used to fail to decode, and was asked again
// without end; nothing reads them, and the listing is whole.
func TestCephVersionsEchoes(t *testing.T) {
	r := &replay{t: t, prefix: "50%/", pages: map[string][]string{
		"": {"ceph-versions-00"},
		"50%/100%done|xL-8ov-SKTWucRPyZm2vh1PSAUueXy3": {"ceph-versions-01"},
		"50%/100%done|BpcYEOW3rBVmZCWpf.PxXAb5A1MQ-lU": {"ceph-versions-02"},
		"50%/a|siI2evhiTteVw5xe.NDp7sdUKzImzvw":        {"ceph-versions-03"},
		"50%/a|e-7S-Yf0UvUHGg-BNATZJV5CSnTbVxi":        {"ceph-versions-04"},
		"50%/c\x01|n.Rsmhw6MlH4K5pXobn7n-zbg-IphuA":    {"ceph-versions-05"},
		"50%/c\x01|PasRfy7VN1OmW7QfUPlFzyzutAnO.-h":    {"ceph-versions-06"},
		"50%/z|vd5KsoVRDu4yLbavhDYpCc4jfOJ02RW":        {"ceph-versions-07"},
	}}
	keys, _, err := replayVersions(t, r)
	want := []string{"50%/100%done", "50%/100%done", "50%/a", "50%/a", "50%/c\x01", "50%/c\x01", "50%/z", "50%/z"}
	if err != nil || !slices.Equal(keys, want) {
		t.Fatalf("%v: keys %q, want %q (asked %q)", err, keys, want, r.asked)
	}
}

// TestMotoVersionsRaw: moto sends no EncodingType echo and keys and
// markers raw, U+0001 included; they are read as sent and resume exactly.
func TestMotoVersionsRaw(t *testing.T) {
	r := &replay{t: t, prefix: "p/", pages: map[string][]string{
		"": {"moto-versions-00"},
		"p/a|8b825823-e1eb-4ae6-9329-ee37dbd2d3af":      {"moto-versions-01"},
		"p/a|f24c060a-fdbb-4298-91ee-a6208f51f9d7":      {"moto-versions-02"},
		"p/x\x01|086c960a-a703-4806-868a-ec6750e03eb2":  {"moto-versions-03"},
		"p/x\x01|6af152d5-b4b3-43ed-acdc-ef1b13dccc3a":  {"moto-versions-04"},
		"p/x\x01a|4a82e794-9b9f-4a60-81d7-9371ab0780d2": {"moto-versions-05"},
		"p/x\x01a|41fcc962-949c-4363-938a-2ea6118904e0": {"moto-versions-06"},
		"p/z|0d945a94-b6c6-4167-909e-f9ebab7f3bc6":      {"moto-versions-07"},
	}}
	keys, p, err := replayVersions(t, r)
	want := []string{"p/a", "p/a", "p/x\x01", "p/x\x01", "p/x\x01a", "p/x\x01a", "p/z", "p/z"}
	if err != nil || !slices.Equal(keys, want) || p.Stats().Counters.Value("versions.markers_as_sent") != 0 {
		t.Fatalf("%v: keys %q, want %q (asked %q)", err, keys, want, r.asked)
	}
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
