// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

//go:build unix

package command

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/varveio/swath/internal/source/gcs/gcstest"
)

var statusOnce sync.Once

// TestStatusSignal (G4): SIGUSR1 to a running list command prints one
// progress record on stderr, without -v or --progress, in the log's
// format: a plain record in text, a progress event in json.
func TestStatusSignal(t *testing.T) {
	statusOnce.Do(statusOnSignal)
	for _, c := range []struct{ format, want string }{{"text", `(?m)^  \w+ · `}, {"json", `(?m)^\{.*"event":"progress"`}} {
		listing := make(chan struct{}) // the run waits on the service: it answers the signal
		var once sync.Once
		hung := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			once.Do(func() { close(listing) })
			<-r.Context().Done()
		}))
		t.Cleanup(hung.Close)
		stderr := watchStderr(t, c.want)
		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan error, 1)
		go func() {
			done <- run(ctx, []string{"gs://bkt", "--endpoint-url", hung.URL + gcstest.Path, "--anonymous", "--stall-timeout", "10m",
				"--log-format", c.format, "-o", filepath.Join(t.TempDir(), "ds")}, io.Discard, false)
		}()
		select {
		case <-listing:
		case err := <-done:
			t.Fatalf("%s: ended before its first request: %v", c.format, err)
		}
		if err := syscall.Kill(syscall.Getpid(), syscall.SIGUSR1); err != nil {
			t.Fatal(err)
		}
		select {
		case <-stderr.seen:
		case <-time.After(time.Minute): // a guard
			t.Errorf("%s: no progress record after SIGUSR1: %q", c.format, stderr)
		}
		cancel()
		<-done
	}
}
