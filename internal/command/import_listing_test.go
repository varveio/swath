// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package command

import (
	"bytes"
	"context"
	"encoding/json"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/parquet-go/parquet-go"

	"github.com/varveio/swath/internal/inventory"
)

// listingFile writes another tool's listing at path, in no order: a
// directory, two files of which one is a hard link, and one without a size.
func listingFile(t *testing.T, path string) string {
	t.Helper()
	type row struct {
		Key   string  `parquet:"key"`
		Size  *int64  `parquet:"size"`
		Kind  string  `parquet:"kind"`
		Link  *string `parquet:"link_target"`
		Layer string  `parquet:"layer"`
	}
	if err := parquet.WriteFile(path, []row{
		{Key: "pub/latest", Kind: "hardlink", Size: new(int64(5)), Link: new("pub/a")},
		{Key: "pub/b", Kind: "file"},
		{Key: "pub/a", Kind: "file", Size: new(int64(5)), Layer: "base"},
		{Key: "pub/", Kind: "dir", Size: new(int64(4096))},
	}); err != nil {
		t.Fatal(err)
	}
	return path
}

// TestListingReadBack: swath show and swath du read an imported listing: a
// directory adds no bytes, a hard link its name alone, and a size not known
// is counted as missing. Both the import and show say when it was made;
// one imported with --partial is partial, and no failure.
func TestListingReadBack(t *testing.T) {
	stderr := captureStderr(t)
	from := "from a listing another tool made, as of " + localTime(time.Date(2026, 11, 30, 10, 0, 0, 0, time.UTC))
	out := filepath.Join(t.TempDir(), "ds")
	var stdout bytes.Buffer
	do := func(args ...string) string {
		t.Helper()
		stdout.Reset()
		if err := dispatch(context.Background(), args, &stdout); err != nil {
			t.Fatalf("%q: %v", args, err)
		}
		return stdout.String()
	}
	do("import", "listing", listingFile(t, filepath.Join(t.TempDir(), "l.parquet")), "--source-uri", "https://example.org/pub/", "--listed-at", "2026-11-30T10:00:00Z", "-o", out)
	if !strings.HasPrefix(stderr.String(), "  complete: 4 entries in ") ||
		!strings.HasSuffix(stderr.String(), "\n  "+from+"\n") {
		t.Errorf("stderr: %s", stderr)
	}
	show := do("show", out)
	for _, want := range []string{"https://example.org/pub/ (whole source)", from, "4 entries", "swath/external-entries/v1"} {
		if !strings.Contains(show, want) {
			t.Errorf("swath show: no %q in\n%s", want, show)
		}
	}
	du := strings.Split(strings.TrimSpace(do("du", "--from-dataset", out, "-d", "1", "--format", "tsv")), "\n")
	head, total := strings.Split(du[0], "\t"), strings.Split(du[1], "\t")
	got := map[string]string{}
	for i, h := range head {
		got[h] = total[i]
	}
	if got["objects"] != "3" || got["dirs"] != "1" || got["size"] != "5" || got["size_missing"] != "1" {
		t.Errorf("totals %v", got)
	}
	stderr.Reset()
	do("import", "listing", listingFile(t, filepath.Join(t.TempDir(), "l.parquet")), "--source-uri", "https://example.org/pub/", "--partial", "-o", out, "--overwrite", "--report", "-")
	if !strings.HasPrefix(stderr.String(), "  partial: imported as lacking entries of the source; 4 entries in ") {
		t.Errorf("--partial: %s", stderr)
	}
	var rep struct{ Outcome inventory.Outcome }
	if err := json.Unmarshal(stdout.Bytes(), &rep); err != nil || rep.Outcome.Complete || rep.Outcome.StopReason != "source_partial" || rep.Outcome.Status != inventory.StatusCommitted || rep.Outcome.ExitCode != exitOK {
		t.Errorf("--partial: outcome %+v (%v)", rep.Outcome, err)
	}
}
