// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package inventory

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"

	"github.com/varveio/swath/internal/faults"
	"github.com/varveio/swath/internal/source/s3/s3test"
	"github.com/varveio/swath/internal/textout"
)

// TestTextFormattersShareTheSpillingBudget: four formatters on one 128 KiB
// row budget the order stage shares with them, the first range held until
// the stage spills. The file is byte for byte the one-formatter
// run's; a write failure mid-stream is what the run reports, and a
// cancellation with spill live is the cancellation; after each, the
// destination is as it was and nothing is left beside it.
func TestTextFormattersShareTheSpillingBudget(t *testing.T) {
	s3test.NoCredentials(t)
	t.Setenv("TMPDIR", t.TempDir())
	run := func(ctx context.Context, out string, encoders int, fault faults.IOFault) (Report, error) {
		return spillingRun(ctx, t, textout.Config{Path: out, Format: textout.JSONL}, encoders, fault)
	}
	dir := t.TempDir()
	one := filepath.Join(dir, "one.jsonl")
	if _, err := run(context.Background(), one, 1, nil); err != nil {
		t.Fatal(err)
	}
	four := filepath.Join(dir, "four.jsonl")
	sum, err := run(context.Background(), four, 4, nil)
	if err != nil {
		t.Fatal(err)
	}
	if sp := sum.Resources.Spill; sp == nil || sp.Rows == 0 || sum.Text.Formatters != 4 {
		t.Fatalf("spill %+v, %d formatters: the test proves nothing", sp, sum.Text.Formatters)
	}
	a, err := os.ReadFile(one)
	if err != nil {
		t.Fatal(err)
	}
	b, err := os.ReadFile(four)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(a, b) || sum.Output.Text.Rows != int64(scratchShape.Keys) {
		t.Fatalf("four formatters wrote %d bytes (%d rows), one %d", len(b), sum.Output.Text.Rows, len(a))
	}

	failed := filepath.Join(dir, "failed.jsonl")
	if err := os.WriteFile(failed, []byte("old"), 0o644); err != nil {
		t.Fatal(err)
	}
	var writes atomic.Int64
	_, err = run(context.Background(), failed, 4, func(op, name string, _ []byte) (int, error) {
		if op == "write" && strings.HasPrefix(filepath.Base(name), ".failed.jsonl.") && writes.Add(1) == 3 {
			return 0, syscall.EIO
		}
		return 0, nil
	})
	if !errors.Is(err, syscall.EIO) {
		t.Fatalf("err %v, want the write's EIO", err)
	}
	cancelled := filepath.Join(dir, "cancelled.jsonl")
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	_, err = run(ctx, cancelled, 4, func(op, name string, _ []byte) (int, error) {
		if spillWrite(op, name) {
			cancel()
		}
		return 0, nil
	})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("err %v, want the cancellation at the first write of a spill file", err)
	}
	if got := entries(t, dir); !slices.Equal(got, []string{"failed.jsonl", "four.jsonl", "one.jsonl"}) {
		t.Fatalf("the output directory holds %v", got)
	}
	if got, _ := os.ReadFile(failed); string(got) != "old" {
		t.Fatalf("destination replaced on failure: %q", got)
	}
}
