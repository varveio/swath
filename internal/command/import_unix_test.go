// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

//go:build unix

package command

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"os"
	"path/filepath"
	"syscall"
	"testing"

	"github.com/varveio/swath/internal/inventory"
)

// TestImportStoppedInProbe: a signal while --duckdb is asked its version ends
// the import as a signal does, its report written; it is no usage error.
func TestImportStoppedInProbe(t *testing.T) {
	captureStderr(t)
	dir := t.TempDir()
	started, bin := filepath.Join(dir, "started"), filepath.Join(dir, "duckdb")
	if err := syscall.Mkfifo(started, 0o600); err != nil {
		t.Skip(err)
	}
	// Open for both, so that neither end waits for the other to open it.
	f, err := os.OpenFile(started, os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	// It says it runs, then waits for what never comes.
	if err := os.WriteFile(bin, []byte("#!/bin/sh\necho > '"+started+"'\nexec tail -f /dev/null\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	src := csvInventory(t, `"bkt","a","1","2026-11-30T10:00:00.000Z"`)
	for sig, want := range map[syscall.Signal]int{syscall.SIGINT: 130, syscall.SIGTERM: 143} {
		ctx, cancel := context.WithCancelCause(context.Background())
		go func() {
			_, _ = f.Read(make([]byte, 1))
			cancel(&signalError{sig})
		}()
		report := filepath.Join(t.TempDir(), "r.json")
		err := dispatch(ctx, []string{"import", "s3-inventory", src, "-o", filepath.Join(t.TempDir(), "ds"), "--duckdb", bin, "--report", report}, &bytes.Buffer{})
		if code := exitCode(t, err); code != want {
			t.Errorf("%s: exit %d, %v", sig, code, err)
		}
		var rep struct{ Outcome inventory.Outcome }
		if b, rerr := os.ReadFile(report); rerr != nil || json.Unmarshal(b, &rep) != nil || rep.Outcome.ExitCode != want || rep.Outcome.Status != inventory.StatusFailed {
			t.Errorf("%s: outcome %+v (%v)", sig, rep.Outcome, rerr)
		}
	}
}

// TestImportInputsPipe: a manifest from a pipe is left in it for the import,
// which alone can read it.
func TestImportInputsPipe(t *testing.T) {
	const manifest = "the manifest"
	for _, k := range importKinds {
		if k.Name != "s3-inventory" && k.Name != "gcs-inventory" {
			continue
		}
		t.Run(k.Name, func(t *testing.T) {
			pipe := filepath.Join(t.TempDir(), "manifest.json")
			if err := syscall.Mkfifo(pipe, 0o600); err != nil {
				t.Skip(err)
			}
			wrote := make(chan error, 1)
			go func() { wrote <- os.WriteFile(pipe, []byte(manifest), 0) }() // waits for a reader
			k.Inputs(pipe, nil)
			r, err := os.OpenFile(pipe, os.O_RDONLY|syscall.O_NONBLOCK, 0) // lets the writer go
			if err != nil {
				t.Fatal(err)
			}
			defer r.Close()
			if err := <-wrote; err != nil {
				t.Fatal(err)
			}
			if b, err := io.ReadAll(r); err != nil || string(b) != manifest {
				t.Errorf("%q is left in the pipe (%v), want the manifest", b, err)
			}
		})
	}
}
