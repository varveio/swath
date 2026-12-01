// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package gcs_test

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/binary"
	"errors"
	"hash/crc32"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/varveio/swath/objfile"
	"github.com/varveio/swath/objfile/gcs"
	"github.com/varveio/swath/objfile/gcs/gcsfake"
	"github.com/varveio/swath/objfile/internal/objfiletest"
)

// TestSpecialObjectNames verifies that object names containing '/', ' ', '+',
// '?', '#', and '%' are segment-escaped on the wire (%2F, %20, %2B, %3F, %23,
// %25) while still matching ranged.Observe's path-suffix check.
func TestSpecialObjectNames(t *testing.T) {
	const name = "dir/a b+c?d#e%2Ff"
	const wantEscaped = "/storage/v1/b/" + bucket + "/o/dir%2Fa%20b%2Bc%3Fd%23e%252Ff"

	var (
		mu       sync.Mutex
		wirePath []string
	)
	wrap := func(h http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if strings.HasPrefix(r.URL.Path, "/storage/v1/b/"+bucket+"/o/") {
				mu.Lock()
				wirePath = append(wirePath, r.URL.EscapedPath())
				mu.Unlock()
			}
			h.ServeHTTP(w, r)
		})
	}

	f, c := observedClient(t, wrap)
	data := objfiletest.Data(1024, 7)

	// Upload via PutIfAbsent.
	w := gcs.NewWriter(c, bucket, gcs.WriteOptions{})
	rc, err := w.PutIfAbsent(context.Background(), name, data)
	if err != nil {
		t.Fatalf("PutIfAbsent: %v", err)
	}
	if stored, ok := f.Get(name); !ok || !bytes.Equal(stored.Data, data) {
		t.Fatalf("stored object missing or mismatched: ok=%v", ok)
	}

	// Open, ReadAt, and ReadObject with an observer attached.
	obs := &objfiletest.Observer{}
	ctx := objfile.WithObserver(context.Background(), obs)
	op := gcs.New(c, bucket)

	obj, err := op.Open(ctx, name)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	buf := make([]byte, 128)
	if _, err := obj.WithContext(ctx).ReadAt(buf, 64); err != nil {
		t.Fatalf("ReadAt: %v", err)
	}
	if !bytes.Equal(buf, data[64:192]) {
		t.Fatal("ReadAt returned wrong bytes")
	}
	whole, id, err := objfile.ReadObject(ctx, op, name, 1<<20)
	if err != nil || !bytes.Equal(whole, data) || id != rc.Identity {
		t.Fatalf("ReadObject = %d bytes, id=%q, err=%v", len(whole), id, err)
	}

	// Verify ranged.Observe matched all 3 read/metadata requests.
	if got := obs.Count(objfile.MetadataRequest); got != 1 {
		t.Fatalf("observed %d metadata requests, want 1", got)
	}
	if got := obs.Count(objfile.RangeRequest); got != 1 {
		t.Fatalf("observed %d range requests, want 1", got)
	}
	if got := obs.Count(objfile.WholeRequest); got != 1 {
		t.Fatalf("observed %d whole requests, want 1", got)
	}

	// DeleteIf using the same object URL builder.
	if err := w.DeleteIf(context.Background(), name, rc.Identity); err != nil {
		t.Fatalf("DeleteIf: %v", err)
	}
	if _, ok := f.Get(name); ok {
		t.Fatal("object still exists after DeleteIf")
	}

	mu.Lock()
	paths := append([]string(nil), wirePath...)
	mu.Unlock()
	if len(paths) != 4 {
		t.Fatalf("saw %d object-URL requests, want 4: %v", len(paths), paths)
	}
	for i, got := range paths {
		if got != wantEscaped {
			t.Errorf("request %d EscapedPath = %q, want %q", i, got, wantEscaped)
		}
	}
}

// TestMultiValueGoogHash verifies X-Goog-Hash parsing when crc32c is paired
// with md5 in a single comma-separated header or spread across multiple header
// lines.
func TestMultiValueGoogHash(t *testing.T) {
	data := objfiletest.Data(4096, 13)
	goodSum := crc32.Checksum(data, crc32.MakeTable(crc32.Castagnoli))
	encodeCRC := func(sum uint32) string {
		var b [4]byte
		binary.BigEndian.PutUint32(b[:], sum)
		return base64.StdEncoding.EncodeToString(b[:])
	}
	goodB64 := encodeCRC(goodSum)
	badB64 := encodeCRC(goodSum ^ 1)

	cases := []struct {
		name    string
		headers []string
		wantOK  bool
	}{
		{
			name:    "comma_separated_md5_then_crc32c_good",
			headers: []string{"md5=1B2M2Y8AsgTpgAmY7PhCfg==, crc32c=" + goodB64},
			wantOK:  true,
		},
		{
			name:    "comma_separated_crc32c_then_md5_bad",
			headers: []string{"crc32c=" + badB64 + ", md5=1B2M2Y8AsgTpgAmY7PhCfg=="},
			wantOK:  false,
		},
		{
			name:    "multiple_headers_md5_then_crc32c_good",
			headers: []string{"md5=1B2M2Y8AsgTpgAmY7PhCfg==", "crc32c=" + goodB64},
			wantOK:  true,
		},
		{
			name:    "multiple_headers_md5_then_crc32c_bad",
			headers: []string{"md5=1B2M2Y8AsgTpgAmY7PhCfg==", "crc32c=" + badB64},
			wantOK:  false,
		},
		{
			name:    "md5_only_no_crc32c",
			headers: []string{"md5=1B2M2Y8AsgTpgAmY7PhCfg=="},
			wantOK:  true,
		},
		{
			name:    "malformed_crc32c",
			headers: []string{"crc32c=not-valid-base64!!!"},
			wantOK:  false,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			url := wholeServer(t, data, func(w http.ResponseWriter, _ *http.Request, _ int32) {
				for _, h := range tc.headers {
					w.Header().Add("X-Goog-Hash", h)
				}
				w.Header().Set("Content-Length", strconv.Itoa(len(data)))
				_, _ = w.Write(data)
			})
			b, _, err := gcs.New(wholeClient(t, url, false), bucket).(objfile.ObjectReader).ReadObject(context.Background(), "obj", 1<<20)
			if tc.wantOK && (err != nil || !bytes.Equal(b, data)) {
				t.Fatalf("ReadObject = %d bytes, %v; want success", len(b), err)
			}
			if !tc.wantOK && err == nil {
				t.Fatal("ReadObject succeeded; want checksum error")
			}
		})
	}
}

type authTransport struct {
	base  http.RoundTripper
	token string
}

func (a authTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	clone := req.Clone(req.Context())
	clone.Header.Set("Authorization", "Bearer "+a.token)
	return a.base.RoundTrip(clone)
}

// TestRedirectRefused verifies that HTTP 302 redirects are never followed and
// never leak Authorization headers to redirect targets across metadata, reads,
// and writes.
func TestRedirectRefused(t *testing.T) {
	var leaked atomic.Bool
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		leaked.Store(true)
		w.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(target.Close)

	redirector := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, target.URL+"/steal", http.StatusFound)
	}))
	t.Cleanup(redirector.Close)

	cl, err := gcs.NewClient(gcs.ClientOptions{
		Endpoint: redirector.URL + "/storage/v1/",
		HTTPClient: &http.Client{
			Transport: authTransport{base: http.DefaultTransport, token: "super-secret-token"},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = cl.Close() })

	op := gcs.New(cl, bucket)
	w := gcs.NewWriter(cl, bucket, gcs.WriteOptions{MaxAttempts: 1})

	checkStatus302 := func(t *testing.T, what string, err error) {
		t.Helper()
		if err == nil {
			t.Fatalf("%s unexpectedly succeeded on 302", what)
		}
		var sc interface{ HTTPStatusCode() int }
		if !errors.As(err, &sc) || sc.HTTPStatusCode() != http.StatusFound {
			t.Fatalf("%s error = %v; want HTTP status 302", what, err)
		}
	}

	_, err = op.Open(context.Background(), "obj")
	checkStatus302(t, "Open", err)

	_, _, err = objfile.ReadObject(context.Background(), op, "obj", 1<<20)
	checkStatus302(t, "ReadObject", err)

	_, err = w.PutIfAbsent(context.Background(), "obj", []byte("payload"))
	checkStatus302(t, "PutIfAbsent", err)

	err = w.DeleteIf(context.Background(), "obj", "1")
	checkStatus302(t, "DeleteIf", err)

	if leaked.Load() {
		t.Fatal("redirect target was contacted; bearer token could have leaked")
	}
}

// TestChunkTransferTimeoutRetried verifies that a stalled chunk attempt is
// aborted by ChunkTransferTimeout and retried within ChunkRetryDeadline.
func TestChunkTransferTimeoutRetried(t *testing.T) {
	f := gcsfake.New(bucket)
	var stalledOnce atomic.Bool
	release := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("upload_id") != "" && strings.HasSuffix(r.Header.Get("Content-Range"), "/*") && stalledOnce.CompareAndSwap(false, true) {
			select {
			case <-r.Context().Done():
			case <-release:
			}
			return
		}
		f.ServeHTTP(w, r)
	}))
	t.Cleanup(func() {
		close(release)
		srv.Close()
	})

	cl, err := gcs.NewClient(gcs.ClientOptions{
		Endpoint: srv.URL + "/storage/v1/",
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = cl.Close() })

	var retried atomic.Int64
	w := gcs.NewWriter(cl, bucket, gcs.WriteOptions{
		ChunkSize:            chunk,
		MaxAttempts:          3,
		ChunkTransferTimeout: 80 * time.Millisecond,
		ChunkRetryDeadline:   3 * time.Second,
		Retried:              func(string, error) { retried.Add(1) },
	})
	data := objfiletest.Data(2*chunk+13, 19)
	if _, err := upload(t, w, "stalled", data); err != nil {
		t.Fatalf("upload failed after stalled chunk: %v", err)
	}
	if retried.Load() == 0 {
		t.Fatal("expected stalled chunk attempt to be retried")
	}
	if stored, ok := f.Get("stalled"); !ok || !bytes.Equal(stored.Data, data) {
		t.Fatal("stored bytes mismatch after stalled-chunk retry")
	}
}

// TestClientValidation checks NewClient endpoint handling.
func TestClientValidation(t *testing.T) {
	if c, err := gcs.NewClient(gcs.ClientOptions{}); err != nil {
		t.Fatalf("default options failed: %v", err)
	} else {
		_ = c.Close()
	}
	if _, err := gcs.NewClient(gcs.ClientOptions{Endpoint: "://bad"}); err == nil {
		t.Fatal("expected error for malformed endpoint")
	}
	if _, err := gcs.NewClient(gcs.ClientOptions{Endpoint: "/relative/path"}); err == nil {
		t.Fatal("expected error for relative endpoint without host")
	}
}
