// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package store_test

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	seekparquet "github.com/varveio/seekparquet/go"

	"github.com/varveio/swath/internal/replay/server"
	"github.com/varveio/swath/internal/replay/store"
)

// faultyFile fails its next read once armed.
type faultyFile struct {
	seekparquet.SourceFile
	armed *atomic.Bool
}

func (f faultyFile) ReadAt(p []byte, off int64) (int, error) {
	if f.armed.CompareAndSwap(true, false) {
		return 0, &fsError{syscall.EIO}
	}
	return f.SourceFile.ReadAt(p, off)
}

type fsError struct{ errno syscall.Errno }

func (e *fsError) Error() string { return "read: " + e.errno.Error() }
func (e *fsError) Unwrap() error { return e.errno }

// TestAFixtureReadErrorFailsItsRequest: the store reads a SeekParquet
// fixture without speculation, so a read error is not masked by a second
// read of the same bytes (the module's speculative windows discarded a
// failed read and read again from storage): a delimited listing whose
// first fixture read fails once is answered 500 InternalError (internal,
// no detail), and the same request after it is answered as before the
// fault.
func TestAFixtureReadErrorFailsItsRequest(t *testing.T) {
	var armed atomic.Bool
	store.SetPartFile(t, func(_ string, f seekparquet.SourceFile) seekparquet.SourceFile { return faultyFile{f, &armed} })
	st, _, err := store.Open(context.Background(), store.WriteWide(t, 300, 400), store.Options{Readers: 1})
	if err != nil {
		t.Fatal(err)
	}
	s, err := server.New(server.Config{
		Bucket: "bucket", Host: "127.0.0.1", MetricsPort: -1, MaxConcurrentRequests: server.DefaultMaxConcurrentRequests,
		ResponseBufferBudget: server.DefaultResponseBufferBudget, MaxResponseBytes: server.DefaultMaxResponseBytes,
		StopTimeout: time.Second, IdleTimeout: time.Second, WriteTimeout: time.Second, SlowRequestLog: -1,
		Store: st, ServingMode: "SORTED", FixtureIdentity: "test", Log: io.Discard,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Listen(); err != nil {
		t.Fatal(err)
	}
	go s.Serve()
	t.Cleanup(func() { s.Shutdown(time.Second) })
	get := func() (int, string, string) {
		resp, err := http.Get(fmt.Sprintf("http://127.0.0.1:%d/bucket?list-type=2&delimiter=/&prefix=p0007/", s.Port()))
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		b, _ := io.ReadAll(resp.Body)
		return resp.StatusCode, resp.Header.Get("x-swath-replay-error"), string(b)
	}
	armed.Store(true)
	status, reason, body := get()
	if armed.Load() {
		t.Fatal("the listing read nothing from the fixture: the fault was not met")
	}
	if status != 500 || reason != "internal" {
		t.Fatalf("listing over a failed read: %d %q %s", status, reason, body)
	}
	status, reason, body = get()
	if status != 200 || reason != "" {
		t.Fatalf("the next listing: %d %q %s", status, reason, body)
	}
}
