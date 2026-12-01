// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

//go:build linux || darwin

package dataset

import (
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"
)

// TestHoldsRefusesAFIFO: a FIFO at a name being verified is refused at
// once; a blocking open would wait for a writer forever.
func TestHoldsRefusesAFIFO(t *testing.T) {
	ds := t.TempDir()
	sub := openSub(t, ds, "patches")
	if err := syscall.Mkfifo(filepath.Join(ds, "patches", "x.parquet"), 0o600); err != nil {
		t.Fatal(err)
	}

	done := make(chan error, 1)
	go func() { done <- sub.holds("x.parquet", strings.Repeat("0", 64)) }()
	select {
	case err := <-done:
		if !errors.Is(err, fs.ErrExist) {
			t.Fatalf("holds on a FIFO: %v, want fs.ErrExist", err)
		}
	case <-time.After(10 * time.Second):
		// Unblock the open so the goroutine ends, then fail.
		if f, err := os.OpenFile(filepath.Join(ds, "patches", "x.parquet"), os.O_WRONLY, 0); err == nil {
			f.Close()
		}
		t.Fatal("holds blocked on a FIFO")
	}
}
