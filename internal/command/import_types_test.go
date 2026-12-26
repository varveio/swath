// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package command

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/parquet-go/parquet-go"

	"github.com/varveio/swath/internal/dataset"
	"github.com/varveio/swath/internal/importer/gcsinventory/inventorytest"
	"github.com/varveio/swath/internal/importer/importertest"
)

// TestImportColumnTypes: a Parquet report with a column of a type the kind
// does not read is refused, whichever way its rows are put in order and
// whether or not any is left to import, with the report's file named.
func TestImportColumnTypes(t *testing.T) {
	captureStderr(t)
	bin := importertest.DuckDB(t)
	// rows is a file of rows with key and other, of type typ and value v.
	rows := func(t *testing.T, schema any, key, column string, typ parquet.Node, v any, more map[string]any) []byte {
		t.Helper()
		g := parquet.Group{}
		if schema != nil {
			for _, f := range parquet.SchemaOf(schema).Fields() {
				g[f.Name()] = f
			}
		}
		g[key], g[column] = parquet.String(), typ
		var b bytes.Buffer
		w := parquet.NewWriter(&b, parquet.NewSchema("report", g))
		for _, k := range []string{"a", "z"} {
			row := map[string]any{key: k, column: v}
			for name, v := range more {
				row[name] = v
			}
			if err := w.Write(row); err != nil {
				t.Fatal(err)
			}
		}
		if err := w.Close(); err != nil {
			t.Fatal(err)
		}
		return b.Bytes()
	}
	write := func(t *testing.T, path string, b []byte) {
		t.Helper()
		if err := os.WriteFile(path, b, 0o644); err != nil {
			t.Fatal(err)
		}
	}
	for _, kind := range []struct {
		name   string
		args   []string
		seed   func(t *testing.T) string // a source of the same place, with the keys a and z; nil: the kind takes no --seed-from
		source func(t *testing.T, files int) string
		want   string
	}{
		{"s3-inventory", nil, func(t *testing.T) string {
			return csvInventory(t, `"bkt","a","1","2026-11-30T10:00:00.000Z"`, `"bkt","z","1","2026-11-30T10:00:00.000Z"`)
		}, func(t *testing.T, files int) string {
			type entry struct {
				Bucket string `parquet:"bucket"`
			}
			dir := t.TempDir()
			var list []map[string]any
			for i := range files {
				b := rows(t, entry{}, "key", "is_latest", parquet.Int(64), int64(0), map[string]any{"bucket": "bkt"})
				name := fmt.Sprintf("f%03d.parquet", i)
				write(t, filepath.Join(dir, name), b)
				list = append(list, map[string]any{"key": "inv/data/" + name, "size": len(b)})
			}
			m, err := json.Marshal(map[string]any{"sourceBucket": "bkt", "fileFormat": "Parquet", "files": list,
				"fileSchema": "message s3.inventory { required binary bucket (STRING); required binary key (STRING); optional boolean is_latest; }"})
			if err != nil {
				t.Fatal(err)
			}
			write(t, filepath.Join(dir, "manifest.json"), m)
			return dir
		}, "column is_latest: type INT(64,true) is not a boolean"},
		{"gcs-inventory", []string{"--prefix", "none/"}, func(t *testing.T) string {
			return inventorytest.Local(t, gcsInventory(t, "a", "z"))
		}, func(t *testing.T, files int) string {
			shards := make([][]inventorytest.Row, files)
			for i := range shards {
				shards[i] = []inventorytest.Row{inventorytest.Object("a", 1), inventorytest.Object("z", 2)}
			}
			report := inventorytest.Report(t, nil, shards...)
			for name := range report {
				if strings.HasSuffix(name, ".parquet") {
					report[name] = rows(t, inventorytest.Row{}, "name", "timeDeleted", parquet.Int(64), int64(1),
						map[string]any{"bucket": "logs", "generation": int64(1), "size": uint64(1), "updated": time.Unix(0, 0)})
				}
			}
			return inventorytest.Local(t, report)
		}, "column timeDeleted: type INT(64,true) is not a timestamp"},
		{"listing", []string{"--source-uri", "https://example.org/", "--prefix", "none/"}, nil, func(t *testing.T, files int) string {
			dir := t.TempDir()
			for i := range files {
				write(t, filepath.Join(dir, fmt.Sprintf("f%03d.parquet", i)), rows(t, nil, "key", "size", parquet.String(), "1", nil))
			}
			return dir
		}, "column size: type STRING is not an integer"},
	} {
		t.Run(kind.name, func(t *testing.T) {
			run := func(source string, args ...string) (string, error) {
				out := filepath.Join(t.TempDir(), "ds")
				return out, dispatch(context.Background(), slices.Concat([]string{"import", kind.name, source, "-o", out, "-q", "--duckdb", bin}, args), &bytes.Buffer{})
			}
			type route struct {
				name  string
				files int
				args  []string
			}
			routes := []route{
				{"stream", 1, []string{"--mode", "stream"}},
				{"range", 1, []string{"--mode", "range"}},
				{"fallback", 103, nil}, // more files overlap than are merged
			}
			if kind.seed != nil {
				seed, err := run(kind.seed(t))
				if err != nil {
					t.Fatal(err)
				}
				write(t, filepath.Join(seed, dataset.CutsName), []byte("a\t1\nz\t1\n")) // too few keys for a cut between them
				routes = append(routes, route{"range seeded", 1, []string{"--mode", "range", "--seed-from", seed}},
					route{"fallback seeded", 103, []string{"--seed-from", seed}})
			}
			for _, route := range routes {
				t.Run(route.name, func(t *testing.T) {
					out, err := run(kind.source(t, route.files), slices.Concat(kind.args, route.args)...)
					if err == nil || !strings.Contains(err.Error(), ".parquet: "+kind.want) || strings.Contains(err.Error(), "sorted-") {
						t.Errorf("%v, want a file of the report refused: %s", err, kind.want)
					}
					if m, ok := committedManifest(out); ok {
						t.Errorf("committed a dataset of %d parts", len(m.Parts))
					}
				})
			}
		})
	}
}
