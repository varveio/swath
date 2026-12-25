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
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/varveio/swath/internal/source/objhttp/objhttptest"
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
		ChunkTransferTimeout: 300 * time.Millisecond,
		ChunkRetryDeadline:   5 * time.Second,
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

// TestReadObjectCutChecksum verifies that when a known-length whole-object
// read carrying X-Goog-Hash is cut partway and recovered via ranged reads,
// CRC32C is still verified over the assembled bytes (catching corruption in
// the truncated prefix or recovered suffix).
func TestReadObjectCutChecksum(t *testing.T) {
	data := []byte("abcdef")
	sum := crc32.Checksum(data, crc32.MakeTable(crc32.Castagnoli))
	var sumBytes [4]byte
	binary.BigEndian.PutUint32(sumBytes[:], sum)
	crcHeader := "crc32c=" + base64.StdEncoding.EncodeToString(sumBytes[:])

	for _, corrupt := range []bool{false, true} {
		t.Run("corrupt="+strconv.FormatBool(corrupt), func(t *testing.T) {
			url := wholeServer(t, data, func(w http.ResponseWriter, _ *http.Request, _ int32) {
				w.Header().Set("Content-Length", strconv.Itoa(len(data)))
				w.Header().Set("X-Goog-Hash", crcHeader)
				prefix := append([]byte(nil), data[:3]...)
				if corrupt {
					prefix[0] = 'X'
				}
				_, _ = w.Write(prefix)
				w.(http.Flusher).Flush()
				panic(http.ErrAbortHandler)
			})
			for _, guard := range []bool{false, true} {
				b, _, err := gcs.New(wholeClient(t, url, guard), bucket).(objfile.ObjectReader).ReadObject(context.Background(), "obj", 1<<20)
				if corrupt {
					if err == nil || !strings.Contains(err.Error(), "CRC32C") {
						t.Fatalf("corrupt cut read (guard=%v): b=%q err=%v, want CRC32C mismatch", guard, b, err)
					}
				} else if err != nil || !bytes.Equal(b, data) {
					t.Fatalf("clean cut read (guard=%v): b=%q err=%v, want %q", guard, b, err, data)
				}
			}
		})
	}
}

// TestReadObjectChunkedAbortedNotCRC verifies that a chunked whole-object
// response with X-Goog-Hash cut partway reports the transport failure rather
// than masking it as a CRC32C mismatch.
func TestReadObjectChunkedAbortedNotCRC(t *testing.T) {
	data := objfiletest.Data(5000, 11)
	sum := crc32.Checksum(data, crc32.MakeTable(crc32.Castagnoli))
	var sumBytes [4]byte
	binary.BigEndian.PutUint32(sumBytes[:], sum)
	crcHeader := "crc32c=" + base64.StdEncoding.EncodeToString(sumBytes[:])

	url := wholeServer(t, data, func(w http.ResponseWriter, _ *http.Request, _ int32) {
		w.Header().Set("X-Goog-Hash", crcHeader)
		w.WriteHeader(http.StatusOK)
		w.(http.Flusher).Flush()
		_, _ = w.Write(data[:1000])
		w.(http.Flusher).Flush()
		panic(http.ErrAbortHandler)
	})
	for _, guard := range []bool{false, true} {
		_, _, err := gcs.New(wholeClient(t, url, guard), bucket).(objfile.ObjectReader).ReadObject(context.Background(), "obj", 1<<20)
		if err == nil {
			t.Fatalf("guard=%v: aborted chunked read succeeded", guard)
		}
		if strings.Contains(err.Error(), "CRC32C") {
			t.Fatalf("guard=%v: aborted chunked read masked transport error as CRC32C mismatch: %v", guard, err)
		}
	}
}

// TestResumable308MissingRangeAndNoProgress verifies that:
//  1. A 308 without a Range header means 0 bytes persisted (not full chunk committed).
//  2. Repeated no-progress 308 responses consume retry budget and respect
//     ChunkRetryDeadline instead of spinning forever.
func TestResumable308MissingRangeAndNoProgress(t *testing.T) {
	for _, mode := range []string{"missing_range", "no_progress"} {
		t.Run(mode, func(t *testing.T) {
			f := gcsfake.New(bucket)
			var chunkCalls atomic.Int64
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Query().Get("upload_id") != "" && strings.HasSuffix(r.Header.Get("Content-Range"), "/*") {
					chunkCalls.Add(1)
					w.Header().Set("X-Http-Status-Code-Override", "308")
					if mode == "no_progress" && strings.HasPrefix(r.Header.Get("Content-Range"), "bytes "+strconv.Itoa(chunk)+"-") {
						// Ack only the previous chunk (no forward progress on chunk 2).
						w.Header().Set("Range", "bytes=0-"+strconv.Itoa(chunk-1))
						w.WriteHeader(http.StatusOK)
						return
					}
					if mode == "missing_range" {
						// Omit Range header completely (0 bytes persisted).
						w.WriteHeader(http.StatusOK)
						return
					}
				}
				f.ServeHTTP(w, r)
			}))
			t.Cleanup(srv.Close)

			cl, err := gcs.NewClient(gcs.ClientOptions{Endpoint: srv.URL + "/storage/v1/"})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = cl.Close() })

			var retried atomic.Int64
			w := gcs.NewWriter(cl, bucket, gcs.WriteOptions{
				ChunkSize:          chunk,
				MaxAttempts:        2,
				ChunkRetryDeadline: 2 * time.Second,
				Retried: func(_ string, err error) {
					retried.Add(1)
					if strings.Contains(err.Error(), "upload_id") {
						t.Errorf("Retried callback received unredacted session URI: %v", err)
					}
				},
			})
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			u, err := w.NewWriter(ctx, "obj", objfile.CreateOnly)
			if err != nil {
				t.Fatal(err)
			}
			_, err = u.Write(objfiletest.Data(3*chunk+11, 5))
			_ = u.Abort()
			if err == nil {
				t.Fatalf("%s: upload Write succeeded despite server saving nothing", mode)
			}
			if _, ok := f.Get("obj"); ok {
				t.Fatalf("%s: failed upload created object", mode)
			}
			if got := chunkCalls.Load(); got > 5 {
				t.Fatalf("%s: made %d chunk requests (unbounded spin), want bounded <= 5", mode, got)
			}
			if retried.Load() == 0 {
				t.Fatalf("%s: expected bounded retry callback to fire", mode)
			}
		})
	}
}

// TestResumableFinalChunkPartialCommit verifies that a 308 response on the
// final chunk (server saved only a prefix of the final bytes) resumes and
// completes the object with the uncommitted suffix.
func TestResumableFinalChunkPartialCommit(t *testing.T) {
	f := gcsfake.New(bucket)
	data := objfiletest.Data(2*chunk+1000, 23)
	var splitOnce atomic.Bool
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		cr := r.Header.Get("Content-Range")
		if r.URL.Query().Get("upload_id") != "" && !strings.HasSuffix(cr, "/*") && splitOnce.CompareAndSwap(false, true) {
			// Save only the first 400 bytes of the final chunk by forwarding a
			// middle-chunk request for those 400 bytes to gcsfake.
			body := make([]byte, 400)
			if _, err := io.ReadFull(r.Body, body); err != nil {
				t.Errorf("reading final chunk prefix: %v", err)
				http.Error(w, "short read", http.StatusBadRequest)
				return
			}
			r2 := r.Clone(r.Context())
			r2.Body = http.NoBody
			r2.Body = &bytesReadCloser{bytes.NewReader(body)}
			r2.ContentLength = int64(len(body))
			r2.Header.Set("Content-Range", "bytes "+strconv.Itoa(2*chunk)+"-"+strconv.Itoa(2*chunk+399)+"/*")
			f.ServeHTTP(w, r2)
			return
		}
		f.ServeHTTP(w, r)
	}))
	t.Cleanup(srv.Close)

	cl, err := gcs.NewClient(gcs.ClientOptions{Endpoint: srv.URL + "/storage/v1/"})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = cl.Close() })

	w := gcs.NewWriter(cl, bucket, gcs.WriteOptions{ChunkSize: chunk, MaxAttempts: 3})
	rc, err := upload(t, w, "final-partial", data)
	if err != nil {
		t.Fatalf("upload failed on partial final chunk: %v", err)
	}
	if rc.Size != int64(len(data)) {
		t.Fatalf("receipt size = %d, want %d", rc.Size, len(data))
	}
	if got, ok := f.Get("final-partial"); !ok || !bytes.Equal(got.Data, data) {
		t.Fatal("stored object mismatch after partial final chunk recovery")
	}
}

type bytesReadCloser struct{ *bytes.Reader }

func (bytesReadCloser) Close() error { return nil }

// TestResponseHeaderTimeoutRetried verifies that an attempt-level
// http.Transport.ResponseHeaderTimeout (which wraps context.DeadlineExceeded
// even while the caller context is alive) is retried on metadata and reads.
func TestResponseHeaderTimeoutRetried(t *testing.T) {
	f := gcsfake.New(bucket)
	f.Put("obj", []byte("hello world"))
	var stalled atomic.Bool
	release := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if stalled.CompareAndSwap(false, true) {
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

	tr := http.DefaultTransport.(*http.Transport).Clone()
	tr.ResponseHeaderTimeout = 120 * time.Millisecond
	cl, err := gcs.NewClient(gcs.ClientOptions{
		Endpoint:    srv.URL + "/storage/v1/",
		MaxAttempts: 3,
		HTTPClient:  &http.Client{Transport: tr},
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = cl.Close() })

	obj, err := gcs.New(cl, bucket).Open(context.Background(), "obj")
	if err != nil {
		t.Fatalf("Open failed instead of retrying ResponseHeaderTimeout: %v", err)
	}
	if obj.Size() != 11 {
		t.Fatalf("size = %d, want 11", obj.Size())
	}
}

// TestCrossOriginSessionURIRefused verifies that a resumable upload Location
// pointing to another host is rejected so bearer tokens cannot be redirected.
func TestCrossOriginSessionURIRefused(t *testing.T) {
	var evilHit atomic.Bool
	evil := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		evilHit.Store(true)
		w.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(evil.Close)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Location", evil.URL+"/upload/storage/v1/b/"+bucket+"/o?upload_id=evil")
		w.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(srv.Close)

	cl, err := gcs.NewClient(gcs.ClientOptions{Endpoint: srv.URL + "/storage/v1/"})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = cl.Close() })

	w := gcs.NewWriter(cl, bucket, gcs.WriteOptions{ChunkSize: chunk, MaxAttempts: 1})
	if _, err := upload(t, w, "obj", objfiletest.Data(2*chunk+5, 3)); err == nil {
		t.Fatal("cross-origin Location was accepted")
	}
	if evilHit.Load() {
		t.Fatal("cross-origin upload target was contacted")
	}
}

// TestRedirectRefusedEvenWithCallerCheckRedirect verifies that even if a caller
// passes an HTTPClient with a permissive CheckRedirect, gcs.NewClient refuses
// redirects.
func TestRedirectRefusedEvenWithCallerCheckRedirect(t *testing.T) {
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
			CheckRedirect: func(*http.Request, []*http.Request) error { return nil },
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = cl.Close() })

	if _, err := gcs.New(cl, bucket).Open(context.Background(), "obj"); err == nil {
		t.Fatal("Open unexpectedly followed redirect")
	}
	if leaked.Load() {
		t.Fatal("redirect target was contacted despite gcs.NewClient protection")
	}
}

// TestChunkRetryDeadlineNotExceeded verifies retries stop before dispatching a
// second attempt once ChunkRetryDeadline has elapsed (for both multipart and
// resumable chunks) and do not invoke Retried for an undispatched retry.
func TestChunkRetryDeadlineNotExceeded(t *testing.T) {
	for _, tc := range []struct {
		name string
		size int
	}{
		{"multipart", 10},
		{"resumable", 2*chunk + 5},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				f := gcsfake.New(bucket)
				var failAttempts atomic.Int64
				hc := objhttptest.InMemory(func(w http.ResponseWriter, r *http.Request) {
					isTarget := (tc.name == "multipart" && r.URL.Query().Get("uploadType") == "multipart") ||
						(tc.name == "resumable" && r.URL.Query().Get("upload_id") != "" && strings.HasSuffix(r.Header.Get("Content-Range"), "/*"))
					if isTarget {
						failAttempts.Add(1)
						time.Sleep(40 * time.Millisecond) // past the 20ms ChunkRetryDeadline
						http.Error(w, `{"error":{"code":503,"message":"busy"}}`, http.StatusServiceUnavailable)
						return
					}
					f.ServeHTTP(w, r)
				})
				cl, err := gcs.NewClient(gcs.ClientOptions{Endpoint: "http://store.example/storage/v1/", HTTPClient: hc})
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() { _ = cl.Close() })

				var retried atomic.Int64
				w := gcs.NewWriter(cl, bucket, gcs.WriteOptions{
					ChunkSize:          chunk,
					MaxAttempts:        5,
					ChunkRetryDeadline: 20 * time.Millisecond,
					Retried:            func(string, error) { retried.Add(1) },
				})
				if _, err := upload(t, w, "deadline", objfiletest.Data(tc.size, 7)); err == nil {
					t.Fatal("expected failure")
				}
				if got := failAttempts.Load(); got != 1 {
					t.Fatalf("got %d attempts past deadline, want exactly 1", got)
				}
				if got := retried.Load(); got != 0 {
					t.Fatalf("Retried called %d times for undispatched retry, want 0", got)
				}
			})
		})
	}
}

type tempCredError struct{ temporary bool }

func (e tempCredError) Error() string   { return "token endpoint error" }
func (e tempCredError) Temporary() bool { return e.temporary }

type tempCredTransport struct {
	base      http.RoundTripper
	failOnce  atomic.Bool
	temporary bool
}

func (tr *tempCredTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	if tr.failOnce.CompareAndSwap(true, false) {
		return nil, tempCredError{temporary: tr.temporary}
	}
	return tr.base.RoundTrip(req)
}

// TestTemporaryCredentialErrorRetried verifies that a wrapped Temporary()==true
// credential error (matching cloud.google.com/go/auth *auth.Error on 503) is
// retried, while a non-temporary credential error fails immediately.
func TestTemporaryCredentialErrorRetried(t *testing.T) {
	f := gcsfake.New(bucket)
	f.Put("obj", []byte("ok"))
	srv := httptest.NewServer(f)
	t.Cleanup(srv.Close)

	for _, temporary := range []bool{true, false} {
		tr := &tempCredTransport{base: http.DefaultTransport, temporary: temporary}
		tr.failOnce.Store(true)
		cl, err := gcs.NewClient(gcs.ClientOptions{
			Endpoint:    srv.URL + "/storage/v1/",
			MaxAttempts: 3,
			HTTPClient:  &http.Client{Transport: tr},
		})
		if err != nil {
			t.Fatal(err)
		}
		_, err = gcs.New(cl, bucket).Open(context.Background(), "obj")
		_ = cl.Close()
		if temporary && err != nil {
			t.Fatalf("temporary credential error was not retried: %v", err)
		}
		if !temporary && err == nil {
			t.Fatal("permanent credential error unexpectedly succeeded")
		}
	}
}

// TestWholeObjectPartialContentRangeRejected verifies that a 200 whole-object
// response carrying a partial Content-Range header is refused rather than
// returned as a complete object.
func TestWholeObjectPartialContentRangeRejected(t *testing.T) {
	data := []byte("abcdef")
	url := wholeServer(t, data, func(w http.ResponseWriter, _ *http.Request, _ int32) {
		w.Header().Set("Content-Range", "bytes 0-2/6")
		w.Header().Set("Content-Length", "3")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(data[:3])
	})
	if b, _, err := gcs.New(wholeClient(t, url, false), bucket).(objfile.ObjectReader).ReadObject(context.Background(), "obj", 1<<20); err == nil {
		t.Fatalf("whole-object read accepted partial Content-Range: %q", b)
	}
}

// TestEndpointAndSessionErrorSecrecy verifies that invalid credential-bearing
// endpoints and malformed relative Location headers do not leak secrets.
func TestEndpointAndSessionErrorSecrecy(t *testing.T) {
	for _, ep := range []string{
		"https://user:supersecret@example.com/%zz",
		"https://user:supersecret@example.com/storage/v1/",
	} {
		_, err := gcs.NewClient(gcs.ClientOptions{Endpoint: ep})
		if err == nil {
			t.Fatalf("NewClient(%q) succeeded, want error", ep)
		}
		if strings.Contains(err.Error(), "supersecret") {
			t.Fatalf("NewClient error leaked credentials: %v", err)
		}
	}

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Location", "/upload/%zz?upload_id=top-secret-session")
		w.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(srv.Close)
	cl, err := gcs.NewClient(gcs.ClientOptions{Endpoint: srv.URL + "/storage/v1/"})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = cl.Close() })
	w := gcs.NewWriter(cl, bucket, gcs.WriteOptions{ChunkSize: chunk, MaxAttempts: 1})
	_, err = upload(t, w, "obj", objfiletest.Data(2*chunk+1, 2))
	if err == nil {
		t.Fatal("malformed relative Location accepted")
	}
	if strings.Contains(err.Error(), "top-secret-session") || strings.Contains(err.Error(), "upload_id") {
		t.Fatalf("malformed relative Location leaked session URI: %v", err)
	}
}
