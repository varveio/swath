// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package command

import (
	"bytes"
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"slices"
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
// one imported with --partial is partial, exit 3, as a listing that lacks
// entries is.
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
	stdout.Reset()
	err := dispatch(context.Background(), []string{"import", "listing", listingFile(t, filepath.Join(t.TempDir(), "l.parquet")), "--source-uri", "https://example.org/pub/", "--partial", "-o", out, "--overwrite", "--report", "-"}, &stdout)
	if exitOf(err) != exitIncomplete || err.Error() != "the dataset is partial: it lacks entries of the source (source_partial)" {
		t.Errorf("--partial: exit %d: %v", exitOf(err), err)
	}
	if !strings.HasPrefix(stderr.String(), "  partial: imported as lacking entries of the source; 4 entries in ") {
		t.Errorf("--partial: %s", stderr)
	}
	var rep struct{ Outcome inventory.Outcome }
	if err := json.Unmarshal(stdout.Bytes(), &rep); err != nil || rep.Outcome.Complete || rep.Outcome.StopReason != "source_partial" || rep.Outcome.Status != inventory.StatusCommitted || rep.Outcome.ExitCode != exitIncomplete || rep.Outcome.Class != inventory.ClassIncomplete {
		t.Errorf("--partial: outcome %+v (%v)", rep.Outcome, err)
	}
}

// TestListingSkipped: what a directory holds besides its .parquet files is
// named, in a warning and in the report.
func TestListingSkipped(t *testing.T) {
	stderr := captureStderr(t)
	dir := t.TempDir()
	listingFile(t, filepath.Join(dir, "1.parquet"))
	for _, name := range []string{"2.csv", "3.csv", "4.csv", "5.csv", "6.csv", "README"} {
		if err := os.WriteFile(filepath.Join(dir, name), nil, 0o644); err != nil {
			t.Fatal(err)
		}
	}
	var stdout bytes.Buffer
	args := []string{"import", "listing", dir, "--source-uri", "https://example.org/", "-o", filepath.Join(t.TempDir(), "ds"), "--report", "-", "--log-format", "json"}
	if err := dispatch(context.Background(), args, &stdout); err != nil {
		t.Fatal(err)
	}
	var rep struct{ Skipped []string }
	if err := json.Unmarshal(stdout.Bytes(), &rep); err != nil || !slices.Equal(rep.Skipped, []string{"2.csv", "3.csv", "4.csv", "5.csv", "6.csv", "README"}) {
		t.Errorf("the report's skipped: %q (%v)", rep.Skipped, err)
	}
	if s := stderr.String(); !strings.Contains(s, `"code":"source_files_skipped"`) || !strings.Contains(s, "2.csv, 3.csv, 4.csv, 5.csv, 6.csv and 1 more") {
		t.Errorf("stderr %s", s)
	}
}
