// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package gcs_test

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/varveio/swath/objfile"
	"github.com/varveio/swath/objfile/gcs"
	"github.com/varveio/swath/objfile/internal/objfiletest"
	"github.com/varveio/swath/objfile/internal/ranged"
)

// misserve serves one object, "obj" at generation 7, answering its ranged
// reads with serve, which is told the requested bytes and the attempt.
func misserve(t *testing.T, data []byte, serve func(w http.ResponseWriter, start, end int, attempt int32)) string {
	var attempts atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasPrefix(r.URL.Path, "/storage/v1/") && r.URL.Query().Get("alt") != "media" {
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]string{"bucket": bucket, "name": "obj", "size": strconv.Itoa(len(data)), "generation": "7"})
			return
		}
		var start, end int
		if _, err := fmt.Sscanf(r.Header.Get("Range"), "bytes=%d-%d", &start, &end); err != nil {
			http.Error(w, "bad range", http.StatusRequestedRangeNotSatisfiable)
			return
		}
		w.Header().Set("X-Goog-Generation", "7")
		serve(w, start, end, attempts.Add(1))
	}))
	t.Cleanup(srv.Close)
	return srv.URL
}

// partial writes data[first:last+1] as a 206 stating that range.
func partial(w http.ResponseWriter, data []byte, first, last int) {
	w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", first, last, len(data)))
	w.Header().Set("Content-Length", strconv.Itoa(last-first+1))
	w.WriteHeader(http.StatusPartialContent)
	_, _ = w.Write(data[first : last+1])
}

// TestServedRange: a read returns exactly the requested bytes of the pinned
// object or fails, when the store ignores the range or serves another one,
// both on the first request and when objfile requests the rest of a body cut
// short. Both plain and guarded clients reject shifted/ignored ranges and
// never silently reopen cut bodies.
func TestServedRange(t *testing.T) {
	data := objfiletest.Data(1<<16, 3)
	const off, n = 1000, 4000
	const exact, fails, wrong = "exact", "fails", "wrong bytes"
	for _, c := range []struct {
		name               string
		unguarded, guarded string
		cut                bool
		serve              func(w http.ResponseWriter, start, end int, attempt int32)
	}{
		{"exact", exact, exact, false, func(w http.ResponseWriter, start, end int, _ int32) { partial(w, data, start, end) }},
		{"ignored", fails, fails, false, func(w http.ResponseWriter, _, _ int, _ int32) {
			w.Header().Set("Content-Length", strconv.Itoa(len(data)))
			_, _ = w.Write(data)
		}},
		{"shifted", fails, fails, false, func(w http.ResponseWriter, start, end int, _ int32) { partial(w, data, start+1, end+1) }},
		{"cut, then the rest", exact, exact, true, func(w http.ResponseWriter, start, end int, attempt int32) {
			if attempt == 1 {
				cut(w, data, start, end, 2)
				return
			}
			partial(w, data, start, end)
		}},
		{"cut, then the rest shifted", fails, fails, true, func(w http.ResponseWriter, start, end int, attempt int32) {
			if attempt == 1 {
				cut(w, data, start, end, 2)
				return
			}
			partial(w, data, start+1, end+1)
		}},
		{"gzip, cut at a quarter, then the rest", exact, exact, true, func(w http.ResponseWriter, start, end int, attempt int32) {
			w.Header().Set("Content-Encoding", "gzip")
			if attempt == 1 {
				cut(w, data, start, end, 4)
				return
			}
			partial(w, data, start, end)
		}},
	} {
		for _, guard := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/guarded=%t", c.name, guard), func(t *testing.T) {
				url := misserve(t, data, c.serve)
				var tr http.RoundTripper = http.DefaultTransport
				if guard {
					tr = ranged.Transport(tr)
				}
				client, err := gcs.NewClient(gcs.ClientOptions{
					Endpoint:   url + "/storage/v1/",
					HTTPClient: &http.Client{Transport: tr},
				})
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() { _ = client.Close() })
				f, err := gcs.New(client, bucket).Open(context.Background(), "obj")
				if err != nil {
					t.Fatal(err)
				}
				obs := &objfiletest.Observer{}
				p := make([]byte, n)
				_, err = f.WithContext(objfile.WithObserver(context.Background(), obs)).ReadAt(p, off)
				got := fails
				if err == nil {
					got = wrong
					if bytes.Equal(p, data[off:off+n]) {
						got = exact
					}
				}
				want := c.unguarded
				if guard {
					want = c.guarded
				}
				if got != want {
					t.Fatalf("read: %s (%v), want %s", got, err, want)
				}
				wantReqs := 1
				if c.cut {
					wantReqs = 2 // the first and objfile's request for the rest
				}
				if reqs := obs.Count(objfile.RangeRequest); c.cut && reqs != wantReqs {
					t.Fatalf("objfile made %d range requests, want %d", reqs, wantReqs)
				}
			})
		}
	}
}

// cut writes the first 1/part of the range's body, then breaks the
// connection.
func cut(w http.ResponseWriter, data []byte, start, end, part int) {
	w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, end, len(data)))
	w.Header().Set("Content-Length", strconv.Itoa(end-start+1))
	w.WriteHeader(http.StatusPartialContent)
	_, _ = w.Write(data[start : start+(end-start+1)/part])
	w.(http.Flusher).Flush()
	panic(http.ErrAbortHandler)
}

// wholeServer serves one object, "obj" at generation 7, gzip-labelled: a
// read of the whole object is answered by whole (with the attempt number);
// a ranged read, closed or to the end, by a 206 of that range.
func wholeServer(t *testing.T, data []byte, whole func(w http.ResponseWriter, r *http.Request, attempt int32)) string {
	var attempts atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasPrefix(r.URL.Path, "/storage/v1/") && r.URL.Query().Get("alt") != "media" {
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]string{"bucket": bucket, "name": "obj", "size": strconv.Itoa(len(data)), "generation": "7"})
			return
		}
		w.Header().Set("X-Goog-Generation", "7")
		w.Header().Set("Content-Encoding", "gzip")
		rng := r.Header.Get("Range")
		if rng == "" {
			whole(w, r, attempts.Add(1))
			return
		}
		start, end := 0, len(data)-1
		if open, ok := strings.CutSuffix(rng, "-"); ok {
			_, _ = fmt.Sscanf(open, "bytes=%d", &start)
		} else {
			_, _ = fmt.Sscanf(rng, "bytes=%d-%d", &start, &end)
		}
		partial(w, data, start, end)
	}))
	t.Cleanup(srv.Close)
	return srv.URL
}

func wholeClient(t *testing.T, url string, guard bool) *gcs.Client {
	return wholeClientOver(t, url, guard, http.DefaultTransport)
}

// wholeClientOver is wholeClient over base.
func wholeClientOver(t *testing.T, url string, guard bool, base http.RoundTripper) *gcs.Client {
	if guard {
		base = ranged.Transport(base)
	}
	client, err := gcs.NewClient(gcs.ClientOptions{
		Endpoint:   url + "/storage/v1/",
		HTTPClient: &http.Client{Transport: base},
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = client.Close() })
	return client
}

// TestReadObjectCut: a whole-object read of a gzip-labelled object whose
// body is cut at a quarter reads the object at its generation, resuming the
// rest via objfile's checked ranged read for both plain and guarded clients.
func TestReadObjectCut(t *testing.T) {
	data := objfiletest.Data(10000, 4) // a quarter is not a multiple of Data's period
	for _, guard := range []bool{false, true} {
		url := wholeServer(t, data, func(w http.ResponseWriter, _ *http.Request, attempt int32) {
			w.Header().Set("Content-Length", strconv.Itoa(len(data)))
			if attempt == 1 {
				_, _ = w.Write(data[:len(data)/4])
				w.(http.Flusher).Flush()
				panic(http.ErrAbortHandler)
			}
			_, _ = w.Write(data)
		})
		obs := &objfiletest.Observer{}
		ctx := objfile.WithObserver(context.Background(), obs)
		b, id, err := gcs.New(wholeClient(t, url, guard), bucket).(objfile.ObjectReader).ReadObject(ctx, "obj", 1<<20)
		if err != nil || !bytes.Equal(b, data) || id != "7" {
			t.Fatalf("ReadObject of a cut body (guarded=%t): %d bytes, %q, %v; want the object", guard, len(b), id, err)
		}
		const wantReqs = 1 // objfile's checked ranged request for the rest
		if reqs := obs.Count(objfile.RangeRequest); reqs != wantReqs {
			t.Fatalf("ReadObject of a cut body (guarded=%t): objfile made %d range requests for the rest, want %d", guard, reqs, wantReqs)
		}
	}
}

// TestReadObjectChunked: a whole-object answer without Content-Length is
// read to its end, within the limit.
func TestReadObjectChunked(t *testing.T) {
	data := objfiletest.Data(5000, 5)
	url := wholeServer(t, data, func(w http.ResponseWriter, r *http.Request, _ int32) {
		w.WriteHeader(http.StatusOK)
		w.(http.Flusher).Flush() // headers sent with no length: the body is chunked
		_, _ = w.Write(data)
	})
	for _, guard := range []bool{false, true} {
		o := gcs.New(wholeClient(t, url, guard), bucket).(objfile.ObjectReader)
		if b, _, err := o.ReadObject(context.Background(), "obj", 1<<20); err != nil || !bytes.Equal(b, data) {
			t.Fatalf("ReadObject of a chunked answer (guarded=%t) = %d bytes, %v; want %d", guard, len(b), err, len(data))
		}
		if _, _, err := o.ReadObject(context.Background(), "obj", 4999); !errors.Is(err, objfile.ErrTooLarge) {
			t.Fatalf("ReadObject of a chunked answer over the limit (guarded=%t) = %v", guard, err)
		}
	}

	// A chunked body broken part way, or cancelled part way (once the client
	// has read some of the body), is a failure, not the object: its end is
	// not the object's end.
	for _, guard := range []bool{false, true} {
		for _, c := range []struct {
			name   string
			cancel bool
		}{{"aborted", false}, {"cancelled", true}} {
			ctx, cancel := context.WithCancel(context.Background())
			url := wholeServer(t, data, func(w http.ResponseWriter, r *http.Request, _ int32) {
				w.WriteHeader(http.StatusOK)
				w.(http.Flusher).Flush()
				_, _ = w.Write(data[:1000])
				w.(http.Flusher).Flush()
				if c.cancel {
					<-r.Context().Done() // until the client, cancelled reading the body, has gone
				}
				panic(http.ErrAbortHandler)
			})
			base := http.RoundTripper(http.DefaultTransport)
			if c.cancel {
				base = onBodyRead{base: base, read: cancel} // cancelled as the body streams
			}
			b, _, err := gcs.New(wholeClientOver(t, url, guard, base), bucket).(objfile.ObjectReader).ReadObject(ctx, "obj", 1<<20)
			if err == nil {
				t.Fatalf("%s chunked answer (guarded=%t): ReadObject = %d bytes, nil; want an error", c.name, guard, len(b))
			}
			if c.cancel && !errors.Is(err, context.Canceled) {
				t.Fatalf("cancelled chunked answer (guarded=%t): %v, want context.Canceled", guard, err)
			}
			cancel()
		}
	}
}

// onBodyRead calls read once a response body has given the client bytes.
type onBodyRead struct {
	base http.RoundTripper
	read func()
}

func (o onBodyRead) RoundTrip(r *http.Request) (*http.Response, error) {
	res, err := o.base.RoundTrip(r)
	if err == nil {
		res.Body = &readSignal{ReadCloser: res.Body, read: o.read}
	}
	return res, err
}

type readSignal struct {
	io.ReadCloser
	read func()
	once sync.Once
}

func (b *readSignal) Read(p []byte) (int, error) {
	n, err := b.ReadCloser.Read(p)
	if n > 0 {
		b.once.Do(b.read)
	}
	return n, err
}

// TestReadObjectChecksum: a whole-object answer whose bytes do not match
// its x-goog-hash crc32c fails ReadObject.
func TestReadObjectChecksum(t *testing.T) {
	data := objfiletest.Data(5000, 6)
	for _, c := range []struct {
		name string
		sum  uint32
		ok   bool
	}{{"right", crc32.Checksum(data, crc32.MakeTable(crc32.Castagnoli)), true}, {"wrong", 12345, false}} {
		url := wholeServer(t, data, func(w http.ResponseWriter, _ *http.Request, _ int32) {
			var b [4]byte
			binary.BigEndian.PutUint32(b[:], c.sum)
			w.Header().Set("X-Goog-Hash", "crc32c="+base64.StdEncoding.EncodeToString(b[:]))
			w.Header().Set("Content-Length", strconv.Itoa(len(data)))
			_, _ = w.Write(data)
		})
		for _, guard := range []bool{false, true} {
			b, _, err := gcs.New(wholeClient(t, url, guard), bucket).(objfile.ObjectReader).ReadObject(context.Background(), "obj", 1<<20)
			if c.ok != (err == nil) || c.ok && !bytes.Equal(b, data) {
				t.Fatalf("%s checksum, guarded=%v: ReadObject = %d bytes, %v; want ok=%v", c.name, guard, len(b), err, c.ok)
			}
		}
	}
}
