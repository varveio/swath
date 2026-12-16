// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

//go:build unix

package hdfsfsimage

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
)

// fifo makes a named pipe.
func fifo(t *testing.T) string {
	t.Helper()
	p := filepath.Join(t.TempDir(), "fifo")
	if err := syscall.Mkfifo(p, 0o600); err != nil {
		t.Skip(err)
	}
	return p
}

// TestLoadFIFO: a named pipe as the image is refused without opening
// it: an open would block until a writer came, and none does.
func TestLoadFIFO(t *testing.T) {
	_, err := load(context.Background(), Options{Image: fifo(t), Nameservice: "emu"}, defaults)
	if err == nil || !strings.Contains(err.Error(), "not a regular file") {
		t.Fatalf("%v, want the FIFO refused as no regular file", err)
	}
}

// TestVersionFileBounded: no more of the VERSION file is read than its
// bound, also when it never ends: the reader stops, and the writer's next
// write fails.
func TestVersionFileBounded(t *testing.T) {
	p := fifo(t)
	wrote := make(chan error, 1)
	go func() {
		w, err := os.OpenFile(p, os.O_WRONLY, 0)
		if err != nil {
			wrote <- err
			return
		}
		defer w.Close()
		if _, err := w.Write(make([]byte, maxVersionFile+1)); err != nil {
			wrote <- err
			return
		}
		_, err = w.Write(make([]byte, 1<<20)) // more than a pipe holds
		wrote <- err
	}()
	dir := filepath.Join("testdata", "emulator", "plain")
	_, err := load(context.Background(), Options{Image: filepath.Join(dir, "fsimage"), Nameservice: "emu", VersionFile: p}, defaults)
	if err == nil || !strings.Contains(err.Error(), "VERSION file over") {
		t.Fatalf("%v, want the VERSION file refused as too long", err)
	}
	if err := <-wrote; err == nil {
		t.Fatal("the VERSION file was read past its bound")
	}
}
