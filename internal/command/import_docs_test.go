// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package command

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/varveio/swath/internal/dataset"
	"github.com/varveio/swath/internal/shapes"
)

// TestDocsImportReport: the page's first example imports an S3 Inventory
// report from a local directory, as the page shows it, and leaves the cut
// file a listing seeds from.
func TestDocsImportReport(t *testing.T) {
	const example = "swath import ./inventory/2026-12-01T01-00Z -o bucket-inventory"
	docBlock(t, "commands/swath-import.md", "import-report", "sh", example+"\n")

	report := csvInventory(t, `"bkt","a","1","2026-11-30T10:00:00.000Z"`, `"bkt","b","2","2026-11-30T10:00:00.000Z"`)
	t.Chdir(t.TempDir())
	if err := os.CopyFS(filepath.Join("inventory", "2026-12-01T01-00Z"), os.DirFS(report)); err != nil {
		t.Fatal(err)
	}
	stderr := captureStderr(t)
	if err := dispatch(context.Background(), strings.Fields(example)[1:], &bytes.Buffer{}); err != nil {
		t.Fatalf("%s: %v\n%s", example, err, stderr)
	}
	if !dataset.Committed("bucket-inventory") {
		t.Fatal("no dataset committed")
	}
	if _, err := os.Stat(filepath.Join("bucket-inventory", dataset.CutsName)); err != nil {
		t.Fatal(err)
	}
	keys, err := shapes.DatasetKeys("bucket-inventory")
	if err != nil {
		t.Fatal(err)
	}
	if want := []string{"a", "b"}; !slices.Equal(keys, want) {
		t.Fatalf("saved keys %q, want %q", keys, want)
	}
}

// TestDocsImportS3: the remote report and the seeded listing need an S3
// Inventory in a bucket, which no fixture serves, so the page's block is
// compared with the commands it describes and not run.
func TestDocsImportS3(t *testing.T) {
	docBlock(t, "commands/swath-import.md", "import-s3", "sh",
		"swath import s3://logs-inventory/logs/config/2026-12-01T01-00Z/manifest.json -o bucket-inventory --all-versions --report import.json\n"+
			"swath list s3://logs --seed-from bucket-inventory -o logs-listing\n")
}
