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
	"github.com/varveio/swath/internal/importer/gcsinsights"
	"github.com/varveio/swath/internal/importer/s3metadata"
	"github.com/varveio/swath/internal/shapes"
)

// docImport runs the first command of an import example, as the page
// shows it, in the current directory, with more arguments after it, each
// one argument (a path may hold a space).
func docImport(t *testing.T, example string, more ...string) {
	t.Helper()
	stderr := captureStderr(t)
	if err := dispatch(context.Background(), append(strings.Fields(example)[1:], more...), &bytes.Buffer{}); err != nil {
		t.Fatalf("%s %q: %v\n%s", example, more, err, stderr)
	}
}

// The kind page's report example imports an S3 Inventory report from a local
// directory and leaves the cut file a listing seeds from.
func TestDocsImportReport(t *testing.T) {
	const example = "swath import s3-inventory ./inventory/2026-12-01T01-00Z -o bucket-inventory"
	docBlock(t, "commands/swath-import-s3-inventory.md", "import-report", "sh", example+"\n")

	t.Chdir(t.TempDir())
	report := csvInventory(t, `"bkt","a","1","2026-11-30T10:00:00.000Z"`, `"bkt","b","2","2026-11-30T10:00:00.000Z"`)
	if err := os.Mkdir("inventory", 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.CopyFS(filepath.Join("inventory", "2026-12-01T01-00Z"), os.DirFS(report)); err != nil {
		t.Fatal(err)
	}
	docImport(t, example)
	if !dataset.Committed("bucket-inventory") {
		t.Fatal("no dataset committed")
	}
	if _, err := os.Stat(filepath.Join("bucket-inventory", "cuts.txt")); err != nil {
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

// The remote report and the seeded listing need an S3 Inventory in a
// bucket, which no fixture serves, so the page's block is compared with
// the commands it describes and not run.
func TestDocsImportS3(t *testing.T) {
	docBlock(t, "commands/swath-import-s3-inventory.md", "import-s3", "sh",
		"swath import s3-inventory s3://logs-inventory/logs/config/2026-12-01T01-00Z/manifest.json -o bucket-inventory --all-versions --report import.json\n"+
			"swath list s3://logs --seed-from bucket-inventory -o logs-listing\n")
}

// The kind page's local example imports a copy of an S3 Metadata table's
// directory; its commands on a bucket need AWS, so they are compared with
// the kind's own examples and not run.
func TestDocsImportMetadata(t *testing.T) {
	const page = "commands/swath-import-s3-metadata.md"
	docBlock(t, page, "import-table", "sh", s3metadata.Kind.Help.Examples[0]+"\n"+
		"swath list s3://logs --seed-from logs-inventory -o logs-listing\n")
	docBlock(t, page, "import-versions", "sh", s3metadata.Kind.Help.Examples[1]+"\n")
	docBlock(t, page, "import-extensions", "sh", "duckdb -c \"INSTALL iceberg; INSTALL httpfs; INSTALL aws\"\n")
	const local = "swath import s3-metadata ./table -o logs-inventory"
	docBlock(t, page, "import-local", "sh", local+"\n")

	table, bin := metadataTable(t)
	t.Chdir(t.TempDir())
	if err := os.CopyFS("table", os.DirFS(table)); err != nil {
		t.Fatal(err)
	}
	docImport(t, local, "--duckdb", bin)
	keys, err := shapes.DatasetKeys("logs-inventory")
	if err != nil {
		t.Fatal(err)
	}
	if len(keys) != 11 {
		t.Fatalf("%d keys, want 11", len(keys))
	}
}

// The kind page's examples read a dataset in BigQuery; the first runs on a
// fake one, with the flags that reach it, the others are compared with the
// commands they describe.
func TestDocsImportInsights(t *testing.T) {
	const page = "commands/swath-import-gcs-insights.md"
	docBlock(t, page, "import-bucket", "sh", gcsinsights.Kind.Help.Examples[0]+"\n"+
		"swath list gs://logs --seed-from logs-inventory -o logs-listing\n")
	docBlock(t, page, "import-generations", "sh", gcsinsights.Kind.Help.Examples[1]+"\n")
	docBlock(t, page, "import-billing", "sh", "swath import gcs-insights bq://my-project.my_insights --bucket logs -o logs-inventory --billing-project analytics --max-bytes-billed 5GiB\n")

	s := insightsServer(t, "a", "b")
	t.Chdir(t.TempDir())
	docImport(t, gcsinsights.Kind.Help.Examples[0], "--endpoint-url", s.Endpoint(), "--gcs-credentials-file", s.CredentialsFile())
	keys, err := shapes.DatasetKeys("logs-inventory")
	if err != nil {
		t.Fatal(err)
	}
	if want := []string{"a", "b"}; !slices.Equal(keys, want) {
		t.Fatalf("saved keys %q, want %q", keys, want)
	}
}

// The overview's examples are each kind's first, as its help shows them,
// in the kinds' order; the kind pages run them.
func TestDocsImportKinds(t *testing.T) {
	var b strings.Builder
	for _, k := range importKinds {
		b.WriteString(k.Help.Examples[0] + "\n")
	}
	docBlock(t, "commands/swath-import.md", "import-kinds", "sh", b.String())
}
