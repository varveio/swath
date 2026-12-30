// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package command

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"

	"github.com/parquet-go/parquet-go"
	seekparquet "github.com/varveio/seekparquet/go"

	"github.com/varveio/swath/internal/inventory"
	"github.com/varveio/swath/internal/journal"
	"github.com/varveio/swath/reader"
	"github.com/varveio/swath/reader/listing"
	"github.com/varveio/swath/report"
	"github.com/varveio/swath/source"
)

type failingWriter struct{ err error }

func (w failingWriter) Write([]byte) (int, error) { return 0, w.err }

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
	if !errors.Is(err, ErrUsage) || !errors.Is(err, listing.ErrInvalidRequest) || res.Status != ListFailed || res.ExitCode != 2 || res.Committed {
		t.Fatalf("AllowLocal=false: got res=%+v err=%v, want ErrUsage", res, err)
	}
	if _, statErr := os.Stat(blockedOut); !os.IsNotExist(statErr) {
		t.Fatalf("AllowLocal=false touched output path %s (%v)", blockedOut, statErr)
	}

	// Succeeds with AllowLocal: true and writes a valid report JSON + Swath dataset.
	out := filepath.Join(t.TempDir(), "ds")
	work := filepath.Join(t.TempDir(), "work")
	reportPath := filepath.Join(t.TempDir(), "import-report.json")
	res, err = Import(context.Background(), ImportOptions{
		Format:  reader.OriginListing,
		Source:  src,
		Output:  out,
		WorkDir: work,
		Report:  reportPath,
		Workers: 2,
		Policy:  report.ValidationPolicy{AllowLocal: true},
		Options: map[string]string{
			"source_uri": "https://example.org/pub/",
			"listed_at":  "2026-11-30T10:00:00Z",
		},
	})
	if err != nil {
		t.Fatalf("Import(listing): %v", err)
	}
	if res.Status != ListCompleted || !res.Committed || res.Format != reader.OriginListing || res.SchemaID != reader.ExternalV1 || res.Rows != 3 || res.Parts != 1 || !res.Complete {
		t.Fatalf("unexpected ImportResult: %+v", res)
	}

	openAndCountDataset(t, out, reader.ExternalV1, reader.OriginListing, 3)

	// Decode and verify the written JSON report contents.
	rawRep, err := os.ReadFile(reportPath)
	if err != nil {
		t.Fatalf("read report %s: %v", reportPath, err)
	}
	var rep struct {
		Kind     string            `json:"kind"`
		SchemaID string            `json:"schema_id"`
		Outcome  inventory.Outcome `json:"outcome"`
		Counts   struct {
			RowsRead    int64 `json:"rows_read"`
			RowsEmitted int64 `json:"rows_emitted"`
		} `json:"counts"`
	}
	if err := json.Unmarshal(rawRep, &rep); err != nil {
		t.Fatalf("unmarshal report: %v\n%s", err, rawRep)
	}
	if rep.Kind != reader.OriginListing || rep.SchemaID != string(reader.ExternalV1) ||
		rep.Outcome.Status != inventory.StatusCommitted || !rep.Outcome.Complete || rep.Outcome.ExitCode != 0 ||
		rep.Counts.RowsRead != 3 || rep.Counts.RowsEmitted != 3 {
		t.Errorf("unexpected report JSON: %+v", rep)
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
	if !errors.Is(err, ErrUsage) || res.Status != ListFailed || res.Committed {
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
		Policy:     report.ValidationPolicy{AllowLocal: true},
		Options:    map[string]string{"hdfs_nameservice": "analytics"},
	})
	if err != nil {
		t.Fatalf("Import(hdfs-fsimage): %v", err)
	}
	if res.Status != ListCompleted || !res.Committed || res.SchemaID != reader.HDFSEntriesV1 || res.Rows != 813 || !res.Complete {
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
		Format:   reader.OriginS3Inventory,
		Source:   manifest,
		Output:   out,
		Report:   "-",
		WorkDir:  filepath.Join(t.TempDir(), "scratch"),
		Workers:  2,
		PartSize: 1 << 20,
		Policy:   report.ValidationPolicy{AllowLocal: true},
		Stdout:   &stdout,
	})
	if err != nil {
		t.Fatalf("Import(s3-inventory): %v", err)
	}
	if res.Status != ListCompleted || !res.Committed || res.Format != reader.OriginS3Inventory || res.SchemaID != reader.S3ObjectsV1 || res.Rows != 2 || res.Parts != 1 || !res.Complete {
		t.Fatalf("unexpected s3-inventory ImportResult: %+v", res)
	}
	var rep struct {
		Kind     string            `json:"kind"`
		SchemaID string            `json:"schema_id"`
		Outcome  inventory.Outcome `json:"outcome"`
		Counts   struct {
			RowsEmitted int64 `json:"rows_emitted"`
		} `json:"counts"`
	}
	if err := json.Unmarshal(stdout.Bytes(), &rep); err != nil {
		t.Fatalf("report stdout invalid: %v (%s)", err, stdout.String())
	}
	if rep.Kind != reader.OriginS3Inventory || rep.SchemaID != string(reader.S3ObjectsV1) ||
		rep.Outcome.Status != inventory.StatusCommitted || !rep.Outcome.Complete || rep.Counts.RowsEmitted != 2 {
		t.Errorf("unexpected stdout report JSON: %+v", rep)
	}

	openAndCountDataset(t, out, reader.S3ObjectsV1, reader.OriginS3Inventory, 2)

	// Policy refusals fail with ErrUsage BEFORE touching filesystem or cloud client.
	refusals := []struct {
		name    string
		opts    ImportOptions
		wantOpt string
	}{
		{
			name: "ClassLocal duckdb refused when AllowLocal false",
			opts: ImportOptions{
				Format:  reader.OriginS3Inventory,
				Source:  "s3://inv/manifest.json",
				Output:  filepath.Join(t.TempDir(), "o1"),
				Options: map[string]string{"duckdb": "/usr/bin/duckdb"},
			},
			wantOpt: "duckdb",
		},
		{
			name: "ClassLocal seed_from refused when AllowLocal false",
			opts: ImportOptions{
				Format:  reader.OriginS3Inventory,
				Source:  "s3://inv/manifest.json",
				Output:  filepath.Join(t.TempDir(), "o2"),
				Options: map[string]string{"seed_from": out},
			},
			wantOpt: "seed_from",
		},
		{
			name: "AllowAllVersions false refuses all_versions=true",
			opts: ImportOptions{
				Format:  reader.OriginS3Inventory,
				Source:  manifest,
				Output:  filepath.Join(t.TempDir(), "o3"),
				Policy:  report.ValidationPolicy{AllowLocal: true},
				Options: map[string]string{"all_versions": "true"},
			},
			wantOpt: "all_versions",
		},
		{
			name: "AllowEndpointOverride false refuses endpoint_url",
			opts: ImportOptions{
				Format:  reader.OriginS3Inventory,
				Source:  "s3://inv/manifest.json",
				Output:  filepath.Join(t.TempDir(), "o4"),
				Options: map[string]string{"endpoint_url": "https://s3.example.com"},
			},
			wantOpt: "endpoint_url",
		},
		{
			name: "AllowCredentialRef false refuses s3_profile",
			opts: ImportOptions{
				Format:  reader.OriginS3Inventory,
				Source:  "s3://inv/manifest.json",
				Output:  filepath.Join(t.TempDir(), "o5"),
				Options: map[string]string{"s3_profile": "prod"},
			},
			wantOpt: "s3_profile",
		},
		{
			name: "missing Output refused",
			opts: ImportOptions{
				Format: reader.OriginS3Inventory,
				Source: manifest,
				Policy: report.ValidationPolicy{AllowLocal: true},
			},
		},
		{
			name: "DuckDBPath conflicts with caller duckdb option",
			opts: ImportOptions{
				Format:     reader.OriginS3Inventory,
				Source:     manifest,
				Output:     filepath.Join(t.TempDir(), "o6"),
				DuckDBPath: "/usr/bin/duckdb",
				Policy:     report.ValidationPolicy{AllowLocal: true},
				Options:    map[string]string{"duckdb": "/opt/duckdb"},
			},
		},
	}

	for _, tc := range refusals {
		t.Run(tc.name, func(t *testing.T) {
			r, err := Import(context.Background(), tc.opts)
			if !errors.Is(err, ErrUsage) || r.Status != ListFailed || r.Committed {
				t.Fatalf("got r=%+v err=%v, want ErrUsage", r, err)
			}
			var ie *ImportError
			if !errors.As(err, &ie) {
				t.Fatalf("err %T is not *ImportError", err)
			}
			if tc.wantOpt != "" {
				var oe *report.OptionError
				if !errors.Is(err, listing.ErrInvalidRequest) || !errors.As(err, &oe) || oe.Option != tc.wantOpt {
					t.Errorf("err = %v, want listing.ErrInvalidRequest + *report.OptionError(%q)", err, tc.wantOpt)
				}
			}
			if tc.opts.Output != "" {
				if _, statErr := os.Stat(tc.opts.Output); !os.IsNotExist(statErr) {
					t.Errorf("refused import touched output %s (%v)", tc.opts.Output, statErr)
				}
			}
		})
	}
}

func TestImportSecretRedactionBoundary(t *testing.T) {
	manifest := writeS3InventoryFixture(t, `"my-bucket","a.txt","10","2026-11-30T10:00:00.000Z"`)

	// Output URLs carrying signed query params, Azure SAS tokens, userinfo, or fragments
	// must NEVER leak secrets through the error, stderr, or ImportResult.
	outputCases := []struct {
		name   string
		output string
		secret string
	}{
		{"s3 signed URL query", "s3://out-bkt/prefix?X-Amz-Signature=S3SECRETQUERY", "S3SECRETQUERY"},
		{"gcs URL fragment", "gs://out-bkt/prefix#GCSSECRETFRAG", "GCSSECRETFRAG"},
		{"azure SAS query", "az://acct/cont/prefix?sv=2022-11-02&sig=AZSECRETSAS", "AZSECRETSAS"},
		{"s3 URL userinfo", "s3://akid:USERINFOSECRET@out-bkt/prefix", "USERINFOSECRET"},
		{"https URL userinfo", "https://user:HTTPSECRET@example.org/out", "HTTPSECRET"},
	}
	for _, tc := range outputCases {
		t.Run("output/"+tc.name, func(t *testing.T) {
			var stderr bytes.Buffer
			res, err := Import(context.Background(), ImportOptions{
				Format: reader.OriginS3Inventory,
				Source: manifest,
				Output: tc.output,
				Policy: report.ValidationPolicy{AllowLocal: true},
				Stderr: &stderr,
			})
			if !errors.Is(err, ErrUsage) || res.Status != ListFailed {
				t.Fatalf("got res=%+v err=%v, want ErrUsage", res, err)
			}
			for where, text := range map[string]string{
				"error":         err.Error(),
				"stderr":        stderr.String(),
				"Result.Output": res.Output,
			} {
				if strings.Contains(text, tc.secret) {
					t.Errorf("%s leaked secret %q: %q", where, tc.secret, text)
				}
			}
		})
	}

	// Untrusted format name, unknown option key, and structured plain option values
	// must fail with ErrUsage + listing.ErrInvalidRequest (+ *report.OptionError) and zero leaks.
	inputCases := []struct {
		name      string
		opts      ImportOptions
		wantOpt   string
		wantIsOpt bool
		secret    string
	}{
		{
			name: "token-shaped unknown format name",
			opts: ImportOptions{
				Format: "ghp_SECRET123",
				Source: "s3://b/manifest.json",
				Output: filepath.Join(t.TempDir(), "o"),
			},
			secret: "ghp_SECRET123",
		},
		{
			name: "credential-bearing format name",
			opts: ImportOptions{
				Format: "https://user:FMTSECRET@example.org",
				Source: "s3://b/manifest.json",
				Output: filepath.Join(t.TempDir(), "o"),
			},
			secret: "FMTSECRET",
		},
		{
			name: "token-shaped unknown option key",
			opts: ImportOptions{
				Format:  reader.OriginS3Inventory,
				Source:  "s3://b/manifest.json",
				Output:  filepath.Join(t.TempDir(), "o"),
				Options: map[string]string{"ghp_SECRET123": "x"},
			},
			wantIsOpt: true,
			secret:    "ghp_SECRET123",
		},
		{
			name: "credential-bearing option key",
			opts: ImportOptions{
				Format:  reader.OriginS3Inventory,
				Source:  "s3://b/manifest.json",
				Output:  filepath.Join(t.TempDir(), "o"),
				Options: map[string]string{"https://user:OPTKEYSECRET@example.org": "x"},
			},
			wantIsOpt: true,
			secret:    "OPTKEYSECRET",
		},
		{
			name: "credential-bearing snapshot",
			opts: ImportOptions{
				Format:  reader.OriginS3Metadata,
				Source:  "s3://logs",
				Output:  filepath.Join(t.TempDir(), "o"),
				Options: map[string]string{"snapshot": "https://user:SNAPSECRET@example.org"},
			},
			wantOpt:   "snapshot",
			wantIsOpt: true,
			secret:    "SNAPSECRET",
		},
		{
			name: "credential-bearing bigquery_billing_project",
			opts: ImportOptions{
				Format:  reader.OriginGCSInsights,
				Source:  "bq://my-project.my_ds",
				Output:  filepath.Join(t.TempDir(), "o"),
				Options: map[string]string{"bucket": "logs", "bigquery_billing_project": "https://user:BILLSECRET@example.org"},
			},
			wantOpt:   "bigquery_billing_project",
			wantIsOpt: true,
			secret:    "BILLSECRET",
		},
		{
			name: "credential-bearing location",
			opts: ImportOptions{
				Format:  reader.OriginGCSInsights,
				Source:  "bq://my-project.my_ds",
				Output:  filepath.Join(t.TempDir(), "o"),
				Options: map[string]string{"bucket": "logs", "location": "https://user:LOCSECRET@example.org"},
			},
			wantOpt:   "location",
			wantIsOpt: true,
			secret:    "LOCSECRET",
		},
	}
	for _, tc := range inputCases {
		t.Run("input/"+tc.name, func(t *testing.T) {
			var stderr bytes.Buffer
			tc.opts.Stderr = &stderr
			res, err := Import(context.Background(), tc.opts)
			if !errors.Is(err, ErrUsage) || !errors.Is(err, listing.ErrInvalidRequest) || res.Status != ListFailed {
				t.Fatalf("got res=%+v err=%v, want ErrUsage + listing.ErrInvalidRequest", res, err)
			}
			if tc.wantIsOpt {
				var oe *report.OptionError
				if !errors.As(err, &oe) || oe.Option != tc.wantOpt {
					t.Errorf("err = %v, want *report.OptionError(%q)", err, tc.wantOpt)
				}
			}
			for where, text := range map[string]string{
				"error":         err.Error(),
				"stderr":        stderr.String(),
				"Result.Format": res.Format,
				"Result.Output": res.Output,
			} {
				if strings.Contains(text, tc.secret) {
					t.Errorf("%s leaked secret %q: %q", where, tc.secret, text)
				}
			}
		})
	}
}

func TestImportErrorReasons(t *testing.T) {
	src := writeListingFixture(t, filepath.Join(t.TempDir(), "listing.parquet"))

	// Locked output reports ErrOutputInUse.
	t.Run("locked output", func(t *testing.T) {
		out := filepath.Join(t.TempDir(), "locked-ds")
		lock, err := journal.TakeLock(out)
		if err != nil {
			t.Fatalf("TakeLock: %v", err)
		}
		defer lock.Release()

		res, err := Import(context.Background(), ImportOptions{
			Format:  reader.OriginListing,
			Source:  src,
			Output:  out,
			Policy:  report.ValidationPolicy{AllowLocal: true},
			Options: map[string]string{"source_uri": "https://example.org/pub/"},
		})
		if !errors.Is(err, ErrOutputInUse) || res.Status != ListFailed || res.Committed {
			t.Fatalf("locked output: got res=%+v err=%v, want ErrOutputInUse", res, err)
		}
	})

	// Missing local source reports ErrSourceNotFound.
	t.Run("missing source", func(t *testing.T) {
		res, err := Import(context.Background(), ImportOptions{
			Format:  reader.OriginListing,
			Source:  filepath.Join(t.TempDir(), "missing.parquet"),
			Output:  filepath.Join(t.TempDir(), "ds"),
			Policy:  report.ValidationPolicy{AllowLocal: true},
			Options: map[string]string{"source_uri": "https://example.org/pub/"},
		})
		if !errors.Is(err, ErrSourceNotFound) || res.Status != ListFailed || res.Committed {
			t.Fatalf("missing source: got res=%+v err=%v, want ErrSourceNotFound", res, err)
		}
	})

	// Unreadable local listing directory reports ErrSourceDenied.
	t.Run("unreadable listing directory", func(t *testing.T) {
		if runtime.GOOS == "windows" || os.Geteuid() == 0 {
			t.Skip("chmod 0 permission test requires non-root Unix")
		}
		dir := filepath.Join(t.TempDir(), "no-read")
		if err := os.Mkdir(dir, 0o755); err != nil {
			t.Fatal(err)
		}
		writeListingFixture(t, filepath.Join(dir, "part.parquet"))
		if err := os.Chmod(dir, 0); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = os.Chmod(dir, 0o755) })

		res, err := Import(context.Background(), ImportOptions{
			Format:  reader.OriginListing,
			Source:  dir,
			Output:  filepath.Join(t.TempDir(), "ds"),
			Policy:  report.ValidationPolicy{AllowLocal: true},
			Options: map[string]string{"source_uri": "https://example.org/pub/"},
		})
		if !errors.Is(err, ErrSourceDenied) || res.Status != ListFailed || res.Committed {
			t.Fatalf("unreadable listing dir: got res=%+v err=%v, want ErrSourceDenied", res, err)
		}
	})

	// Missing destination parent (file blocking directory) must NOT be misclassified as ErrSourceNotFound.
	t.Run("destination error not misclassified as source missing", func(t *testing.T) {
		blocker := filepath.Join(t.TempDir(), "not-a-dir")
		if err := os.WriteFile(blocker, []byte("x"), 0o644); err != nil {
			t.Fatal(err)
		}
		res, err := Import(context.Background(), ImportOptions{
			Format:  reader.OriginListing,
			Source:  src,
			Output:  filepath.Join(blocker, "child", "ds"),
			Policy:  report.ValidationPolicy{AllowLocal: true},
			Options: map[string]string{"source_uri": "https://example.org/pub/"},
		})
		if err == nil || res.Status != ListFailed || res.Committed {
			t.Fatalf("expected failure on blocked destination, got res=%+v err=%v", res, err)
		}
		if errors.Is(err, ErrSourceNotFound) {
			t.Errorf("destination error was misclassified as ErrSourceNotFound: %v", err)
		}
	})

	// S3 Inventory HTTP 403 AccessDenied maps to ErrSourceDenied, HTTP 404 maps to ErrSourceNotFound.
	t.Run("s3-inventory HTTP 403 and 404", func(t *testing.T) {
		for _, tc := range []struct {
			name   string
			status int
			code   string
			want   error
		}{
			{"403 AccessDenied", http.StatusForbidden, "AccessDenied", ErrSourceDenied},
			{"404 NoSuchBucket", http.StatusNotFound, "NoSuchBucket", ErrSourceNotFound},
		} {
			t.Run(tc.name, func(t *testing.T) {
				srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
					w.Header().Set("Content-Type", "application/xml")
					w.WriteHeader(tc.status)
					_, _ = w.Write([]byte(`<Error><Code>` + tc.code + `</Code><Message>denied</Message></Error>`))
				}))
				defer srv.Close()

				res, err := Import(context.Background(), ImportOptions{
					Format: reader.OriginS3Inventory,
					Source: "s3://inv-bkt/manifest.json",
					Output: filepath.Join(t.TempDir(), "ds"),
					Policy: report.ValidationPolicy{AllowEndpointOverride: true},
					Options: map[string]string{
						"anonymous":    "true",
						"s3_region":    "us-east-1",
						"endpoint_url": srv.URL,
					},
				})
				if !errors.Is(err, tc.want) || res.Status != ListFailed || res.Committed {
					t.Fatalf("s3-inventory %s: got res=%+v err=%v, want %v", tc.name, res, err, tc.want)
				}
			})
		}
	})

	// S3 Metadata HTTP 403 AccessDenied maps to ErrSourceDenied, HTTP 404 NoSuchBucket maps to ErrSourceNotFound.
	t.Run("s3-metadata HTTP 403 and 404 NoSuchBucket", func(t *testing.T) {
		for _, tc := range []struct {
			name   string
			status int
			code   string
			want   error
		}{
			{"403 AccessDenied", http.StatusForbidden, "AccessDenied", ErrSourceDenied},
			{"404 NoSuchBucket", http.StatusNotFound, "NoSuchBucket", ErrSourceNotFound},
		} {
			t.Run(tc.name, func(t *testing.T) {
				srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
					w.Header().Set("Content-Type", "application/xml")
					w.WriteHeader(tc.status)
					_, _ = w.Write([]byte(`<Error><Code>` + tc.code + `</Code><Message>msg</Message></Error>`))
				}))
				defer srv.Close()

				t.Setenv("AWS_ENDPOINT_URL_S3", srv.URL)
				t.Setenv("AWS_ACCESS_KEY_ID", "test")
				t.Setenv("AWS_SECRET_ACCESS_KEY", "test")
				t.Setenv("AWS_EC2_METADATA_DISABLED", "true")
				res, err := Import(context.Background(), ImportOptions{
					Format:  reader.OriginS3Metadata,
					Source:  "s3://logs",
					Output:  filepath.Join(t.TempDir(), "ds"),
					Options: map[string]string{"s3_region": "us-east-1"},
				})
				if !errors.Is(err, tc.want) || res.Status != ListFailed || res.Committed {
					t.Fatalf("s3-metadata %s: got res=%+v err=%v, want %v", tc.name, res, err, tc.want)
				}
			})
		}
	})

	// Missing AWS_CA_BUNDLE or missing gcs_credentials_file must NOT misclassify as ErrSourceNotFound.
	t.Run("missing AWS_CA_BUNDLE not misclassified as source missing", func(t *testing.T) {
		t.Setenv("AWS_CA_BUNDLE", filepath.Join(t.TempDir(), "no-such-ca.pem"))
		res, err := Import(context.Background(), ImportOptions{
			Format:  reader.OriginS3Inventory,
			Source:  "s3://inv-bkt/manifest.json",
			Output:  filepath.Join(t.TempDir(), "ds"),
			Options: map[string]string{"anonymous": "true", "s3_region": "us-east-1"},
		})
		if err == nil || res.Status != ListFailed || errors.Is(err, ErrSourceNotFound) {
			t.Fatalf("missing AWS_CA_BUNDLE: got res=%+v err=%v, want non-ErrSourceNotFound error", res, err)
		}
	})

	t.Run("missing gcs_credentials_file not misclassified as source missing", func(t *testing.T) {
		res, err := Import(context.Background(), ImportOptions{
			Format:  reader.OriginGCSInventory,
			Source:  "gs://inv-bkt/report_manifest.json",
			Output:  filepath.Join(t.TempDir(), "ds"),
			Policy:  report.ValidationPolicy{AllowLocal: true},
			Options: map[string]string{"gcs_credentials_file": filepath.Join(t.TempDir(), "no-such-creds.json")},
		})
		if err == nil || res.Status != ListFailed || errors.Is(err, ErrSourceNotFound) {
			t.Fatalf("missing gcs_credentials_file: got res=%+v err=%v, want non-ErrSourceNotFound error", res, err)
		}
	})
}

func TestImportPreservesCommittedDatasetWhenReportWriteFails(t *testing.T) {
	src := writeListingFixture(t, filepath.Join(t.TempDir(), "listing.parquet"))
	out := filepath.Join(t.TempDir(), "ds")
	writeBoom := errors.New("stdout broken pipe")

	res, err := Import(context.Background(), ImportOptions{
		Format:  reader.OriginListing,
		Source:  src,
		Output:  out,
		Report:  "-",
		Policy:  report.ValidationPolicy{AllowLocal: true},
		Options: map[string]string{"source_uri": "https://example.org/pub/", "partial": "true"},
		Stdout:  failingWriter{err: writeBoom},
	})
	if err == nil || !errors.Is(err, writeBoom) {
		t.Fatalf("expected report write error %v, got %v", writeBoom, err)
	}
	if res.Status != ListFailed {
		t.Errorf("Status = %v, want ListFailed", res.Status)
	}
	if !res.Committed {
		t.Fatalf("Committed = false, want true when dataset committed before report write failed")
	}
	if res.SchemaID != reader.ExternalV1 || res.Rows != 3 || res.Parts != 1 || res.ParquetBytes <= 0 || res.Complete || res.StopReason != "source_partial" {
		t.Errorf("committed metadata lost on report write failure: %+v", res)
	}
	var ie *ImportError
	if !errors.As(err, &ie) || !ie.Result.Committed || ie.Result.Rows != 3 || ie.Result.ParquetBytes <= 0 || ie.Result.StopReason != "source_partial" {
		t.Errorf("ImportError.Result missing committed fields: %+v", ie)
	}

	if !errors.Is(err, ErrIncomplete) || res.Class != "incomplete" || res.ExitCode != 3 {
		t.Errorf("a partial import whose report failed: %+v, %v, want ErrIncomplete too", res, err)
	}

	// Verify the dataset on disk is genuinely committed and readable.
	openAndCountDataset(t, out, reader.ExternalV1, reader.OriginListing, 3)
}

// TestImportStoreOptionsOfLocalSource: report.Validate, Import and the command
// line hold a local source to one rule on every yes-or-no option of a store:
// false asks nothing of one and is taken, true is refused.
func TestImportStoreOptionsOfLocalSource(t *testing.T) {
	src := t.TempDir() // no report: an import whose options pass fails on it
	policy := report.ValidationPolicy{AllowLocal: true, AllowEndpointOverride: true, AllowCredentialRef: true}
	checked := 0
	for _, name := range []string{reader.OriginS3Inventory, reader.OriginS3Metadata, reader.OriginGCSInventory} {
		f, ok := report.Lookup(name)
		if !ok {
			t.Fatalf("no format %s", name)
		}
		for _, o := range f.Options {
			if o.Type != source.OptionBool || !strings.HasPrefix(o.Name, "s3_") && o.Name != "anonymous" && o.Name != "no_verify_ssl" {
				continue
			}
			for _, value := range []string{"false", "true"} {
				checked++
				options := map[string]string{o.Name: value}
				_, invalid := report.Validate(name, src, options, policy)
				r, err := Import(t.Context(), ImportOptions{Format: name, Source: src, Options: options, Policy: policy, Output: filepath.Join(t.TempDir(), "ds")})
				code := Main(t.Context(), "swath", []string{"import", name, "--" + o.Flag() + "=" + value, "-o", filepath.Join(t.TempDir(), "ds"), src}, io.Discard, io.Discard)
				if refused := value == "true"; (invalid != nil) != refused || (r.Class == "usage") != refused || (code == 2) != refused {
					t.Errorf("%s %s=%s: Validate %v; Import %s, %v; the command exits %d", name, o.Name, value, invalid, r.Class, err, code)
				}
			}
		}
	}
	if checked < 10 {
		t.Errorf("%d cases", checked)
	}
}

// TestImportIncomplete: the errors a committed import may have are told apart
// as ImportResult.Committed's documentation says: none, ErrIncomplete for a
// dataset that lacks entries, and another for a report not written beside a
// complete one. An import that failed matches none of it.
func TestImportIncomplete(t *testing.T) {
	src := writeListingFixture(t, filepath.Join(t.TempDir(), "listing.parquet"))
	boom := errors.New("stdout broken pipe")
	for _, c := range []struct {
		name                         string
		partial, noReport, noSource  bool
		committed, complete, lacking bool
	}{
		{name: "complete", committed: true, complete: true},
		{name: "partial", partial: true, committed: true, lacking: true},
		{name: "report not written", noReport: true, committed: true, complete: true},
		{name: "failed", partial: true, noSource: true},
	} {
		out := filepath.Join(t.TempDir(), "ds")
		opts := ImportOptions{Format: reader.OriginListing, Source: src, Output: out, Policy: report.ValidationPolicy{AllowLocal: true},
			Options: map[string]string{"source_uri": "https://example.org/pub/"}}
		if c.partial {
			opts.Options["partial"] = "true"
		}
		if c.noReport {
			opts.Report, opts.Stdout = "-", failingWriter{err: boom}
		}
		if c.noSource {
			opts.Source += ".missing"
		}
		res, err := Import(context.Background(), opts)
		if res.Committed != c.committed || res.Complete != c.complete || errors.Is(err, ErrIncomplete) != c.lacking || (err == nil) != (c.name == "complete") || errors.Is(err, boom) != c.noReport {
			t.Errorf("%s: %+v, %v", c.name, res, err)
		}
		if c.committed {
			openAndCountDataset(t, out, reader.ExternalV1, reader.OriginListing, 3)
		}
	}
}

func TestImportCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	out := filepath.Join(t.TempDir(), "canceled")
	res, err := Import(ctx, ImportOptions{
		Format:  reader.OriginListing,
		Source:  "/nonexistent/listing.parquet",
		Output:  out,
		Policy:  report.ValidationPolicy{AllowLocal: true},
		Options: map[string]string{"source_uri": "https://example.org/pub/"},
	})
	if res.Status != ListCanceled || !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled Import: got res=%+v err=%v, want ListCanceled + context.Canceled", res, err)
	}
	if _, statErr := os.Stat(out); !os.IsNotExist(statErr) {
		t.Errorf("canceled import touched output %s", out)
	}
}
