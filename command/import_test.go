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
	"testing"

	"github.com/parquet-go/parquet-go"
	seekparquet "github.com/varveio/seekparquet/go"

	"github.com/varveio/swath/reader"
)

func openAndCountDataset(t *testing.T, dir string, wantSchema reader.SchemaID, wantOrigin string, wantRows int64) {
	t.Helper()
	ctx := context.Background()
	ds, err := reader.OpenDir(ctx, dir, seekparquet.OpenOptions{})
	if err != nil {
		t.Fatalf("reader.OpenDir(%s): %v", dir, err)
	}
	defer ds.Close()
	if err := ds.CheckSchema(ctx); err != nil {
		t.Fatalf("CheckSchema(%s): %v", dir, err)
	}
	meta := ds.Metadata()
	if meta.SchemaID != wantSchema || meta.OriginKind() != wantOrigin {
		t.Errorf("dataset meta: schema=%s origin=%s, want schema=%s origin=%s", meta.SchemaID, meta.OriginKind(), wantSchema, wantOrigin)
	}
	var gotRows int64
	if err := ds.SeekParquet().Scan(ctx, seekparquet.Query{Columns: []string{"key"}}, nil, func(b *seekparquet.Batch) error {
		gotRows += int64(b.Len())
		return nil
	}); err != nil {
		t.Fatalf("Scan(%s): %v", dir, err)
	}
	if gotRows != wantRows {
		t.Errorf("dataset scanned %d rows, want %d", gotRows, wantRows)
	}
}

func writeListingFixture(t *testing.T, path string) string {
	t.Helper()
	type row struct {
		Key  string `parquet:"key"`
		Size *int64 `parquet:"size"`
		Kind string `parquet:"kind"`
	}
	szA, szB := int64(10), int64(25)
	if err := parquet.WriteFile(path, []row{
		{Key: "pub/b", Kind: "file", Size: &szB},
		{Key: "pub/a", Kind: "file", Size: &szA},
		{Key: "pub/", Kind: "dir"},
	}); err != nil {
		t.Fatal(err)
	}
	return path
}

func writeS3InventoryFixture(t *testing.T, lines ...string) string {
	t.Helper()
	dir := t.TempDir()
	if err := os.MkdirAll(filepath.Join(dir, "data"), 0o755); err != nil {
		t.Fatal(err)
	}
	var buf bytes.Buffer
	zw := gzip.NewWriter(&buf)
	for _, line := range lines {
		if _, err := zw.Write([]byte(line + "\n")); err != nil {
			t.Fatal(err)
		}
	}
	if err := zw.Close(); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "data", "part.csv.gz"), buf.Bytes(), 0o644); err != nil {
		t.Fatal(err)
	}
	manifest, err := json.Marshal(map[string]any{
		"sourceBucket": "my-bucket",
		"fileFormat":   "CSV",
		"fileSchema":   "Bucket, Key, Size, LastModifiedDate",
		"files":        []map[string]any{{"key": "inv/data/part.csv.gz", "size": buf.Len()}},
	})
	if err != nil {
		t.Fatal(err)
	}
	manifestPath := filepath.Join(dir, "manifest.json")
	if err := os.WriteFile(manifestPath, manifest, 0o644); err != nil {
		t.Fatal(err)
	}
	return manifestPath
}

func TestImportListingEndToEndAndPolicy(t *testing.T) {
	src := writeListingFixture(t, filepath.Join(t.TempDir(), "listing.parquet"))

	// Local listing fails with ErrUsage when AllowLocal is false, before touching Output.
	blockedOut := filepath.Join(t.TempDir(), "blocked")
	res, err := Import(context.Background(), ImportOptions{
		Format:  reader.OriginListing,
		Source:  src,
		Output:  blockedOut,
		Options: map[string]string{"source_uri": "https://example.org/pub/"},
	})
	if !errors.Is(err, ErrUsage) || res.Status != ListFailed || res.ExitCode != 2 {
		t.Fatalf("AllowLocal=false: got res=%+v err=%v, want ErrUsage", res, err)
	}
	if _, statErr := os.Stat(blockedOut); !os.IsNotExist(statErr) {
		t.Fatalf("AllowLocal=false touched output path %s (%v)", blockedOut, statErr)
	}

	// Succeeds with AllowLocal: true and produces a valid Swath dataset readable by reader.Open.
	out := filepath.Join(t.TempDir(), "ds")
	work := filepath.Join(t.TempDir(), "work")
	reportPath := filepath.Join(t.TempDir(), "import-report.json")
	res, err = Import(context.Background(), ImportOptions{
		Format:     reader.OriginListing,
		Source:     src,
		Output:     out,
		WorkDir:    work,
		Report:     reportPath,
		Workers:    2,
		AllowLocal: true,
		Options: map[string]string{
			"source_uri": "https://example.org/pub/",
			"listed_at":  "2026-11-30T10:00:00Z",
		},
	})
	if err != nil {
		t.Fatalf("Import(listing): %v", err)
	}
	if res.Status != ListCompleted || res.Format != reader.OriginListing || res.SchemaID != reader.ExternalV1 || res.Rows != 3 || res.Parts != 1 || !res.Complete {
		t.Fatalf("unexpected ImportResult: %+v", res)
	}

	openAndCountDataset(t, out, reader.ExternalV1, reader.OriginListing, 3)
	if _, err := os.Stat(reportPath); err != nil {
		t.Errorf("expected report file %s: %v", reportPath, err)
	}
}

func TestImportHDFSFSImageEndToEndAndPolicy(t *testing.T) {
	imgPath := filepath.Join("..", "internal", "importer", "hdfsfsimage", "testdata", "fsimage")

	// Refused when AllowLocal is false.
	blockedOut := filepath.Join(t.TempDir(), "blocked-hdfs")
	res, err := Import(context.Background(), ImportOptions{
		Format:  reader.OriginHDFSImage,
		Source:  imgPath,
		Output:  blockedOut,
		Options: map[string]string{"hdfs_nameservice": "analytics"},
	})
	if !errors.Is(err, ErrUsage) || res.Status != ListFailed {
		t.Fatalf("AllowLocal=false hdfs: got res=%+v err=%v, want ErrUsage", res, err)
	}
	if _, statErr := os.Stat(blockedOut); !os.IsNotExist(statErr) {
		t.Fatalf("AllowLocal=false touched output path %s (%v)", blockedOut, statErr)
	}

	// Succeeds with AllowLocal: true; DuckDBPath set globally by runner is safely ignored for hdfs-fsimage.
	out := filepath.Join(t.TempDir(), "hdfs-ds")
	res, err = Import(context.Background(), ImportOptions{
		Format:     reader.OriginHDFSImage,
		Source:     imgPath,
		Output:     out,
		WorkDir:    filepath.Join(t.TempDir(), "scratch"),
		DuckDBPath: "/nonexistent/duckdb-ignored-for-hdfs",
		AllowLocal: true,
		Options:    map[string]string{"hdfs_nameservice": "analytics"},
	})
	if err != nil {
		t.Fatalf("Import(hdfs-fsimage): %v", err)
	}
	if res.Status != ListCompleted || res.SchemaID != reader.HDFSEntriesV1 || res.Rows != 813 || !res.Complete {
		t.Fatalf("unexpected hdfs ImportResult: %+v", res)
	}

	openAndCountDataset(t, out, reader.HDFSEntriesV1, reader.OriginHDFSImage, 813)
}

func TestImportS3InventoryEndToEndAndPolicies(t *testing.T) {
	manifest := writeS3InventoryFixture(t,
		`"my-bucket","a/one.txt","10","2026-11-30T10:00:00.000Z"`,
		`"my-bucket","b/two.txt","20","2026-11-30T10:00:00.000Z"`,
	)

	// Succeeds with local manifest when AllowLocal: true.
	out := filepath.Join(t.TempDir(), "s3inv-ds")
	var stdout bytes.Buffer
	res, err := Import(context.Background(), ImportOptions{
		Format:     reader.OriginS3Inventory,
		Source:     manifest,
		Output:     out,
		Report:     "-",
		WorkDir:    filepath.Join(t.TempDir(), "scratch"),
		Workers:    2,
		PartSize:   1 << 20,
		AllowLocal: true,
		Stdout:     &stdout,
	})
	if err != nil {
		t.Fatalf("Import(s3-inventory): %v", err)
	}
	if res.Status != ListCompleted || res.Format != reader.OriginS3Inventory || res.SchemaID != reader.S3ObjectsV1 || res.Rows != 2 || res.Parts != 1 || !res.Complete {
		t.Fatalf("unexpected s3-inventory ImportResult: %+v", res)
	}
	var rep map[string]any
	if err := json.Unmarshal(stdout.Bytes(), &rep); err != nil || rep["kind"] != reader.OriginS3Inventory {
		t.Errorf("report stdout invalid: %v (%s)", err, stdout.String())
	}

	openAndCountDataset(t, out, reader.S3ObjectsV1, reader.OriginS3Inventory, 2)

	// Policy refusals fail with ErrUsage BEFORE touching filesystem or cloud client.
	refusals := []struct {
		name string
		opts ImportOptions
	}{
		{
			name: "ClassLocal duckdb refused when AllowLocal false",
			opts: ImportOptions{
				Format:  reader.OriginS3Inventory,
				Source:  "s3://inv/manifest.json",
				Output:  filepath.Join(t.TempDir(), "o1"),
				Options: map[string]string{"duckdb": "/usr/bin/duckdb"},
			},
		},
		{
			name: "ClassLocal seed_from refused when AllowLocal false",
			opts: ImportOptions{
				Format:  reader.OriginS3Inventory,
				Source:  "s3://inv/manifest.json",
				Output:  filepath.Join(t.TempDir(), "o2"),
				Options: map[string]string{"seed_from": out},
			},
		},
		{
			name: "AllowAllVersions false refuses all_versions=true",
			opts: ImportOptions{
				Format:     reader.OriginS3Inventory,
				Source:     manifest,
				Output:     filepath.Join(t.TempDir(), "o3"),
				AllowLocal: true,
				Options:    map[string]string{"all_versions": "true"},
			},
		},
		{
			name: "AllowEndpointOverride false refuses endpoint_url",
			opts: ImportOptions{
				Format:  reader.OriginS3Inventory,
				Source:  "s3://inv/manifest.json",
				Output:  filepath.Join(t.TempDir(), "o4"),
				Options: map[string]string{"endpoint_url": "https://s3.example.com"},
			},
		},
		{
			name: "AllowCredentialRef false refuses s3_profile",
			opts: ImportOptions{
				Format:  reader.OriginS3Inventory,
				Source:  "s3://inv/manifest.json",
				Output:  filepath.Join(t.TempDir(), "o5"),
				Options: map[string]string{"s3_profile": "prod"},
			},
		},
		{
			name: "missing Output refused",
			opts: ImportOptions{
				Format:     reader.OriginS3Inventory,
				Source:     manifest,
				AllowLocal: true,
			},
		},
		{
			name: "DuckDBPath conflicts with caller duckdb option",
			opts: ImportOptions{
				Format:     reader.OriginS3Inventory,
				Source:     manifest,
				Output:     filepath.Join(t.TempDir(), "o6"),
				DuckDBPath: "/usr/bin/duckdb",
				AllowLocal: true,
				Options:    map[string]string{"duckdb": "/opt/duckdb"},
			},
		},
	}

	for _, tc := range refusals {
		t.Run(tc.name, func(t *testing.T) {
			r, err := Import(context.Background(), tc.opts)
			if !errors.Is(err, ErrUsage) || r.Status != ListFailed {
				t.Fatalf("got r=%+v err=%v, want ErrUsage", r, err)
			}
			var ie *ImportError
			if !errors.As(err, &ie) {
				t.Fatalf("err %T is not *ImportError", err)
			}
			if tc.opts.Output != "" {
				if _, statErr := os.Stat(tc.opts.Output); !os.IsNotExist(statErr) {
					t.Errorf("refused import touched output %s (%v)", tc.opts.Output, statErr)
				}
			}
		})
	}
}

func TestImportCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	out := filepath.Join(t.TempDir(), "canceled")
	res, err := Import(ctx, ImportOptions{
		Format:     reader.OriginListing,
		Source:     "/nonexistent/listing.parquet",
		Output:     out,
		AllowLocal: true,
		Options:    map[string]string{"source_uri": "https://example.org/pub/"},
	})
	if res.Status != ListCanceled || !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled Import: got res=%+v err=%v, want ListCanceled + context.Canceled", res, err)
	}
	if _, statErr := os.Stat(out); !os.IsNotExist(statErr) {
		t.Errorf("canceled import touched output %s", out)
	}
}
