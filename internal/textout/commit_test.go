// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package textout

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/varveio/swath/internal/dataset"
	"github.com/varveio/swath/internal/faults"
)

// TestCommitStoppedKeepsThePreviousFile: the run stops while the commit's
// final flush writes the pending file, through the serial sink and the
// formatters'. The commit fails with the stop's cause and the destination
// still holds the previous file; before, the file was renamed over it and
// the commit reported success.
func TestCommitStoppedKeepsThePreviousFile(t *testing.T) {
	for _, formatters := range []int{1, 3} {
		t.Run(fmt.Sprintf("formatters %d", formatters), func(t *testing.T) {
			dir := t.TempDir()
			path := filepath.Join(dir, "keys.tsv")
			if err := os.WriteFile(path, []byte("old"), 0o644); err != nil {
				t.Fatal(err)
			}
			stop := errors.New("stopped")
			ctx, cancel := context.WithCancelCause(context.Background())
			defer cancel(nil)
			var writes atomic.Int64
			defer faults.SetIO(func(op, name string, b []byte) (int, error) {
				if op == "write" && strings.HasPrefix(filepath.Base(name), ".keys.tsv.") {
					writes.Add(1)
					cancel(stop) // the stop lands while the write is under way
				}
				return 0, nil
			})()
			var b balance
			o, err := Open(Config{Format: TSV, Path: path, Formatters: formatters, Account: b.add})
			if err != nil {
				t.Fatal(err)
			}
			k, err := NewSink(o, testSchema)
			if err != nil {
				t.Fatal(err)
			}
			segs := bigRows(1000) // below the buffer: every byte waits for the commit
			if err := k.Write(context.Background(), segs); err != nil {
				t.Fatal(err)
			}
			if writes.Load() != 0 {
				t.Fatal("the pending file was written before the commit: the test needs the final flush")
			}
			if err := o.Commit(ctx, 1000); !errors.Is(err, stop) {
				t.Fatalf("commit %v, want the stop's cause", err)
			}
			if writes.Load() == 0 {
				t.Fatal("the commit wrote nothing: the stop did not land during its write")
			}
			if got, _ := os.ReadFile(path); string(got) != "old" {
				t.Fatalf("destination replaced: %d bytes", len(got))
			}
			if ents, _ := os.ReadDir(dir); len(ents) != 1 {
				t.Fatalf("temporaries left: %v", ents)
			}
		})
	}
}

// TestCommitStoppedDuringSyncKeepsThePreviousFile: the run stops while the
// commit syncs the pending file, plain, gzip and zstd. The stop is seen
// just before the rename: the commit fails with its cause, the destination
// keeps the previous file and no temporary is left; before, the file was
// renamed over it and the commit reported success.
func TestCommitStoppedDuringSyncKeepsThePreviousFile(t *testing.T) {
	for _, comp := range []string{None, Gzip, Zstd} {
		t.Run(comp, func(t *testing.T) {
			dir := t.TempDir()
			path := filepath.Join(dir, "keys.tsv")
			if comp != None {
				path += "." + comp
			}
			if err := os.WriteFile(path, []byte("old"), 0o644); err != nil {
				t.Fatal(err)
			}
			stop := errors.New("stopped")
			ctx, cancel := context.WithCancelCause(context.Background())
			defer cancel(nil)
			var syncs atomic.Int64
			defer faults.SetIO(func(op, name string, b []byte) (int, error) {
				if op == "sync" && strings.HasPrefix(filepath.Base(name), "."+filepath.Base(path)+".") {
					syncs.Add(1)
					cancel(stop) // the stop lands while the file is synced
				}
				return 0, nil
			})()
			o, err := Open(Config{Format: TSV, Path: path, Compression: comp})
			if err != nil {
				t.Fatal(err)
			}
			k, err := NewSink(o, testSchema)
			if err != nil {
				t.Fatal(err)
			}
			if err := k.Write(context.Background(), bigRows(1000)); err != nil {
				t.Fatal(err)
			}
			if err := o.Commit(ctx, 1000); !errors.Is(err, stop) || syncs.Load() == 0 {
				t.Fatalf("commit %v after %d syncs, want the stop's cause after one", err, syncs.Load())
			}
			if got, _ := os.ReadFile(path); string(got) != "old" {
				t.Fatalf("destination replaced: %d bytes", len(got))
			}
			if ents, _ := os.ReadDir(dir); len(ents) != 1 {
				t.Fatalf("temporaries left: %v", ents)
			}
		})
	}
}

// TestCommitChecksRowsWritten: a commit told of more rows than the sink
// wrote fails with an invariant error and publishes nothing.
func TestCommitChecksRowsWritten(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "keys.tsv")
	if err := os.WriteFile(path, []byte("old"), 0o644); err != nil {
		t.Fatal(err)
	}
	o, err := Open(Config{Format: TSV, Path: path})
	if err != nil {
		t.Fatal(err)
	}
	k, err := NewSink(o, testSchema)
	if err != nil {
		t.Fatal(err)
	}
	if err := k.Write(context.Background(), bigRows(2)); err != nil {
		t.Fatal(err)
	}
	var ie *dataset.InvariantError
	if err := o.Commit(context.Background(), 3); !errors.As(err, &ie) {
		t.Fatalf("commit %v, want an invariant error", err)
	}
	if got, _ := os.ReadFile(path); string(got) != "old" {
		t.Fatalf("destination replaced: %q", got)
	}
	if ents, _ := os.ReadDir(dir); len(ents) != 1 {
		t.Fatalf("temporaries left: %v", ents)
	}
}
