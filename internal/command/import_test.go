// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package command

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/varveio/swath/internal/dataset"
)

// csvInventory writes a one-file CSV S3 Inventory report of lines into a
// new directory and returns it.
func csvInventory(t *testing.T, lines ...string) string {
	t.Helper()
	dir := t.TempDir()
	if err := os.MkdirAll(filepath.Join(dir, "data"), 0o755); err != nil {
		t.Fatal(err)
	}
	var b bytes.Buffer
	zw := gzip.NewWriter(&b)
	zw.Write([]byte(strings.Join(lines, "\n") + "\n"))
	if err := zw.Close(); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "data", "f.csv.gz"), b.Bytes(), 0o644); err != nil {
		t.Fatal(err)
	}
	m, _ := json.Marshal(map[string]any{"sourceBucket": "bkt", "fileFormat": "CSV", "fileSchema": "Bucket, Key, Size, LastModifiedDate",
		"files": []map[string]any{{"key": "inv/data/f.csv.gz", "size": b.Len()}}})
	if err := os.WriteFile(filepath.Join(dir, "manifest.json"), m, 0o644); err != nil {
		t.Fatal(err)
	}
	return dir
}

// TestImportCommand: swath import writes the dataset and its report, and
// refuses a malformed command line as a usage error.
func TestImportCommand(t *testing.T) {
	stderr := captureStderr(t)
	src := csvInventory(t, `"bkt","a%2Bb","1","2026-11-30T10:00:00.000Z"`, `"bkt","c","2","2026-11-30T10:00:00.000Z"`)
	out := filepath.Join(t.TempDir(), "ds")
	var stdout bytes.Buffer
	if err := dispatch(context.Background(), []string{"import", src, "-o", out, "--report", "-"}, &stdout); err != nil {
		t.Fatalf("import: %v\n%s", err, stderr)
	}
	var rep struct {
		Rows     int64  `json:"rows"`
		ModeUsed string `json:"mode_used"`
		SchemaID string `json:"schema_id"`
	}
	if err := json.Unmarshal(stdout.Bytes(), &rep); err != nil {
		t.Fatalf("report: %v\n%s", err, stdout.String())
	}
	if rep.Rows != 2 || rep.ModeUsed != "stream" || rep.SchemaID != "swath/s3-objects/v1" || !dataset.Committed(out) {
		t.Fatalf("report %+v", rep)
	}
	if !strings.Contains(stderr.String(), "swath: imported 2 rows into "+out) {
		t.Fatalf("stderr: %s", stderr)
	}
	for _, args := range [][]string{
		{"import", src},                                               // no -o
		{"import", "-o", out},                                         // no SOURCE
		{"import", src, src, "-o", out},                               // two SOURCEs
		{"import", src, "-o", out, "--bogus"},                         // an unknown flag
		{"import", src, "-o", out, "--output-s3-region", "eu-west-1"}, // a bucket's option with a local -o
	} {
		var u usageError
		if err := dispatch(context.Background(), args, &bytes.Buffer{}); !errors.As(err, &u) {
			t.Errorf("%q: %v, want a usage error", args, err)
		}
	}
	// A dataset in -o is replaced only with --overwrite.
	if err := dispatch(context.Background(), []string{"import", src, "-o", out}, &bytes.Buffer{}); err == nil {
		t.Fatal("an import over a dataset without --overwrite")
	}
	if err := dispatch(context.Background(), []string{"import", src, "-o", out, "--overwrite", "-q"}, &bytes.Buffer{}); err != nil {
		t.Fatalf("--overwrite: %v", err)
	}
}

// TestImportReportSidePath: --report is checked as swath list's is, before
// the import runs: never a file of the local output (the manifest, the
// cut file, inside data/, the directory itself), nor inside another
// dataset, nor a name whose directory does not exist. Stdout, a name
// outside, and an ordinary name directly in the output are written.
func TestImportReportSidePath(t *testing.T) {
	captureStderr(t)
	src := csvInventory(t, `"bkt","a","1","2026-11-30T10:00:00.000Z"`)
	base := t.TempDir()
	out, other := filepath.Join(base, "ds"), filepath.Join(base, "other")
	for _, o := range []string{out, other} {
		if err := dispatch(context.Background(), []string{"import", src, "-o", o, "-q"}, &bytes.Buffer{}); err != nil {
			t.Fatal(err)
		}
	}
	manifest := filepath.Join(out, dataset.ManifestName)
	committed, err := os.ReadFile(manifest)
	if err != nil {
		t.Fatal(err)
	}
	for _, report := range []string{
		manifest,
		filepath.Join(out, dataset.CutsName),
		filepath.Join(out, "data", "r.json"),
		out,
		filepath.Join(other, "r.json"),
		filepath.Join(other, dataset.ManifestName),
		filepath.Join(base, "missing", "r.json"),
	} {
		var u usageError
		err := dispatch(context.Background(), []string{"import", src, "-o", out, "--overwrite", "-q", "--report", report}, &bytes.Buffer{})
		if !errors.As(err, &u) || !strings.Contains(err.Error(), "--report") {
			t.Errorf("--report %s: %v, want a usage error", report, err)
		}
	}
	if b, err := os.ReadFile(manifest); err != nil || !bytes.Equal(b, committed) {
		t.Fatalf("a refused --report changed the dataset: %v\n%s", err, b)
	}
	if _, err := os.Stat(filepath.Join(other, "r.json")); !os.IsNotExist(err) {
		t.Fatalf("a report was written inside another dataset: %v", err)
	}
	for _, report := range []string{"-", filepath.Join(base, "r.json"), filepath.Join(out, "r.json")} {
		var stdout bytes.Buffer
		if err := dispatch(context.Background(), []string{"import", src, "-o", out, "--overwrite", "-q", "--report", report}, &stdout); err != nil {
			t.Fatalf("--report %s: %v", report, err)
		}
		b := stdout.Bytes()
		if report != "-" {
			b, _ = os.ReadFile(report)
		}
		if !strings.Contains(string(b), `"schema_id"`) {
			t.Fatalf("--report %s: %s", report, b)
		}
	}
}

// TestImportRedacted: credentials in SOURCE reach neither the error nor
// the report nor stderr.
func TestImportRedacted(t *testing.T) {
	stderr := captureStderr(t)
	report := filepath.Join(t.TempDir(), "r.json")
	err := dispatch(context.Background(), []string{"import", "s3://user:secret@bucket/manifest.json", "-o", filepath.Join(t.TempDir(), "ds"), "--report", report}, &bytes.Buffer{})
	if err == nil {
		t.Fatal("no error")
	}
	b, rerr := os.ReadFile(report)
	if rerr != nil {
		t.Fatal(rerr)
	}
	if strings.Contains(err.Error(), "secret") || strings.Contains(string(b), "secret") || strings.Contains(stderr.String(), "secret") {
		t.Fatalf("a credential is shown:\nerror: %v\nreport: %s\nstderr: %s", err, b, stderr)
	}
}
