// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package s3inventory

import (
	"bufio"
	"bytes"
	"context"
	"crypto/md5"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/parquet-go/parquet-go"
	"github.com/parquet-go/parquet-go/encoding/thrift"
	"github.com/parquet-go/parquet-go/format"
	seekparquet "github.com/varveio/seekparquet/go"

	"github.com/varveio/swath/internal/dataset"
	"github.com/varveio/swath/internal/importer"
	"github.com/varveio/swath/internal/importer/importertest"
	"github.com/varveio/swath/internal/importer/sorted"
)

// The fields of a versionsCols line, by index.
const (
	vBucket = iota
	vKey
	vID
	vLatest
	vMarker
	vSize
	vTime
	_ // ETag
	_ // StorageClass
	vMultipart
	_ // ReplicationStatus
	vRetain
)

// verFields is a valid versionsCols entry's fields: key's version v1, not
// latest, not a delete marker.
func verFields(key string) []string {
	return []string{testBucket, key, "v1", "false", "false", "1", "2026-11-30T10:00:00.000Z", "etag", "STANDARD", "false", "", ""}
}

// sortModes are the modes the entry checks must agree in: the Go reader's
// and the duckdb SELECTs (range: a sample, routing and the sorts).
var sortModes = []string{sorted.ModeStream, sorted.ModeRange}

// duckdbFor is the duckdb command line a mode's subtest runs: none for
// the stream mode, which reads CSV and Parquet natively; any other skips
// without one (importertest.DuckDB).
func duckdbFor(t *testing.T, mode string) string {
	t.Helper()
	if mode == sorted.ModeStream {
		return ""
	}
	return importertest.DuckDB(t)
}

// TestEntriesChecked: a current-objects import refuses a malformed entry
// in every mode, also one it would leave out (not latest, or a delete
// marker, or outside --prefix), which the duckdb modes drop in SQL before
// the Go side sees it; a CSV value is read as the Go reader reads it (no
// 1.5 for 2, no t for true, no time without its offset). With the prefix
// p/, every bad entry is outside it.
func TestEntriesChecked(t *testing.T) {
	set := func(i int, v string) func([]string) { return func(f []string) { f[i] = v } }
	for _, c := range []struct {
		name   string
		bad    []func([]string) // applied to a dropped entry (not latest)
		marker bool             // the bad entry is a latest delete marker instead
	}{
		{name: "another bucket", bad: []func([]string){set(vBucket, "other")}},
		{name: "empty key", bad: []func([]string){set(vKey, "")}},
		{name: "1025-byte key", bad: []func([]string){set(vKey, strings.Repeat("k", MaxKeyBytes+1))}},
		{name: "malformed escape", bad: []func([]string){set(vKey, "a%GG")}},
		{name: "key not UTF-8", bad: []func([]string){set(vKey, "a%FF")}},
		{name: "null is_latest", bad: []func([]string){set(vLatest, "")}},
		{name: "null is_delete_marker", bad: []func([]string){set(vMarker, "")}},
		{name: "null is_delete_marker of a latest entry", bad: []func([]string){set(vLatest, "true"), set(vMarker, "")}},
		{name: "is_latest t", bad: []func([]string){set(vLatest, "t")}},
		{name: "is_latest t of a kept entry", bad: []func([]string){set(vKey, "z"), set(vLatest, "t")}},
		{name: "is_latest with a long s", bad: []func([]string){set(vLatest, "falſe")}},
		{name: "is_delete_marker 0", bad: []func([]string){set(vMarker, "0")}},
		{name: "multipart yes", bad: []func([]string){set(vMultipart, "yes")}},
		{name: "size not a number", bad: []func([]string){set(vSize, "notanumber")}},
		{name: "size 1.5", bad: []func([]string){set(vSize, "1.5")}},
		{name: "size 1.5 of a kept entry", bad: []func([]string){set(vKey, "z"), set(vLatest, "true"), set(vSize, "1.5")}},
		{name: "size past int64", bad: []func([]string){set(vSize, "9223372036854775808")}},
		{name: "size -1", bad: []func([]string){set(vSize, "-1")}},
		{name: "size -1 of a kept entry", bad: []func([]string){set(vKey, "z"), set(vLatest, "true"), set(vSize, "-1")}},
		{name: "time not a time", bad: []func([]string){set(vTime, "notadate")}},
		{name: "time without its offset", bad: []func([]string){set(vTime, "2026-11-30T10:00:00")}},
		{name: "time of February 30th", bad: []func([]string){set(vTime, "2026-02-30T10:00:00Z")}},
		{name: "time with a decimal comma", bad: []func([]string){set(vTime, "2026-11-30T10:00:00,5Z")}},
		{name: "time offset +99:00", bad: []func([]string){set(vTime, "2026-11-30T10:00:00+99:00")}},
		{name: "time offset +24:00", bad: []func([]string){set(vTime, "2026-11-30T10:00:00+24:00")}},
		{name: "time offset +01:60", bad: []func([]string){set(vTime, "2026-11-30T10:00:00+01:60")}},
		{name: "time offset +99:00 of a kept entry", bad: []func([]string){set(vKey, "z"), set(vLatest, "true"), set(vTime, "2026-11-30T10:00:00+99:00")}},
		{name: "retain-until not a time", bad: []func([]string){set(vRetain, "x")}},
		{name: "size not a number of a delete marker", marker: true, bad: []func([]string){set(vSize, "x")}},
	} {
		for _, prefix := range []string{"", "p/"} {
			t.Run(c.name+"/prefix="+prefix, func(t *testing.T) {
				good := verFields(prefix + "a")
				good[vLatest] = "true"
				bad := verFields("b")
				if c.marker {
					bad[vLatest], bad[vMarker] = "true", "true"
				}
				for _, f := range c.bad {
					f(bad)
				}
				src := writeInventory(t, t.TempDir(), versionsCols, []string{csvLine(good...), csvLine(bad...)})
				for _, mode := range sortModes {
					t.Run(mode, func(t *testing.T) {
						out, _, err := importInto(t, src, Options{Mode: mode, DuckDB: duckdbFor(t, mode), Common: importer.Common{Prefix: prefix}})
						if !errors.Is(err, importer.ErrMalformed) {
							t.Errorf("%v; want importer.ErrMalformed", err)
						}
						if dataset.Committed(out) {
							t.Error("a failed import committed a dataset")
						}
					})
				}
			})
		}
	}
	// The entries left out that are well formed are left out, in every
	// mode alike: an old version, a deleted key's delete marker and its
	// old version. A time's offset, from -23:59 to +23:59, is taken in an
	// entry kept or left out.
	var lines []string
	for _, f := range [][]string{{"a", "v2", "true", "false"}, {"a", "v1", "false", "false", "2026-11-30T10:00:00-23:59"}, {"b", "dm", "true", "true"},
		{"b", "v0", "false", "false", "2026-11-30T10:00:00+23:59"}, {"c", "null", "true", "false", "2026-11-30T11:00:00+01:00"}} {
		e := verFields(f[0])
		e[vID], e[vLatest], e[vMarker] = f[1], f[2], f[3]
		if len(f) > 4 {
			e[vTime] = f[4]
		}
		lines = append(lines, csvLine(e...))
	}
	src := writeInventory(t, t.TempDir(), versionsCols, lines)
	for _, mode := range sortModes {
		t.Run("left out/"+mode, func(t *testing.T) {
			out, rep, err := importInto(t, src, Options{Mode: mode, DuckDB: duckdbFor(t, mode)})
			if err != nil {
				t.Fatal(err)
			}
			rows := scan(t, out, "last_modified")
			if got := keysOf(rows); !slices.Equal(got, []string{"a", "c"}) || rep.Rows != 2 {
				t.Fatalf("keys %q, %d rows", got, rep.Rows)
			}
			if got, want := rows[1].values["last_modified"].Int64(), time.Date(2026, 11, 30, 10, 0, 0, 0, time.UTC).UnixMicro(); got != want {
				t.Fatalf("c's last_modified %d, want %d (11:00+01:00)", got, want)
			}
		})
	}
}

// TestKeptValueChecked: a value that has a number's or a time's shape but
// is none (past int64, February 30th) is refused as malformed in an entry
// an import keeps, current objects and every version, in every mode.
func TestKeptValueChecked(t *testing.T) {
	set := func(i int, v string) func([]string) { return func(f []string) { f[i] = v } }
	for name, bad := range map[string]func([]string){
		"size past int64":       set(vSize, "99999999999999999999"),
		"size -1":               set(vSize, "-1"),
		"time of February 30th": set(vTime, "2023-02-30T00:00:00Z"),
		"time offset +99:00":    set(vTime, "2023-02-01T00:00:00+99:00"),
	} {
		e := verFields("b")
		e[vLatest] = "true"
		bad(e)
		src := writeInventory(t, t.TempDir(), versionsCols, []string{ver("a", "v1", true, false, 1, 1), csvLine(e...)})
		for _, versions := range []bool{false, true} {
			for _, mode := range sortModes {
				t.Run(fmt.Sprintf("%s/versions=%v/%s", name, versions, mode), func(t *testing.T) {
					out, _, err := importInto(t, src, Options{Mode: mode, DuckDB: duckdbFor(t, mode), AllVersions: versions})
					if !errors.Is(err, importer.ErrMalformed) || errors.Is(err, importer.ErrDuckDB) || dataset.Committed(out) {
						t.Errorf("%v (committed %v); want importer.ErrMalformed", err, dataset.Committed(out))
					}
				})
			}
		}
	}
}

// TestRepeatedKey: a key listed twice in a current-objects inventory, CSV
// or Parquet, is the input's defect in every mode: an
// importer.OrderError that it repeats, not a broken invariant.
func TestRepeatedKey(t *testing.T) {
	csvSrc := writeInventory(t, t.TempDir(), currentCols, []string{cur("a", 1), cur("b", 1), cur("b", 2), cur("c", 1)})
	pqSrc := writeParquetInventory(t, t.TempDir(), []string{"a", "b", "b", "c"})
	for name, src := range map[string]string{"CSV": csvSrc, "Parquet": pqSrc} {
		for _, mode := range sorted.Modes {
			t.Run(name+"/"+mode, func(t *testing.T) {
				out, _, err := importInto(t, src, Options{Mode: mode, DuckDB: duckdbFor(t, mode)})
				var oe *importer.OrderError
				var ie *dataset.InvariantError
				if !errors.As(err, &oe) || !oe.Repeat || oe.Key != "b" || errors.As(err, &ie) || dataset.Committed(out) {
					t.Errorf("%v (committed %v); want an importer.OrderError that b repeats", err, dataset.Committed(out))
				}
			})
		}
	}
}

// pqVersion is a Parquet inventory's row of every version, as S3
// Inventory names and types its columns, its flags nullable.
type pqVersion struct {
	Bucket       string `parquet:"bucket"`
	Key          string `parquet:"key"`
	VersionID    string `parquet:"version_id"`
	IsLatest     *bool  `parquet:"is_latest,optional"`
	IsMarker     *bool  `parquet:"is_delete_marker,optional"`
	Size         *int64 `parquet:"size,optional"`
	LastModified *int64 `parquet:"last_modified_date,optional,timestamp(millisecond)"`
	TieringDate  *int64 `parquet:"intelligent_tiering_reference_date,optional,timestamp(millisecond)"`
}

const pqVersionSchema = "message s3.inventory { required binary bucket (STRING); required binary key (STRING); required binary version_id (STRING); " +
	"optional boolean is_latest; optional boolean is_delete_marker; optional int64 size; optional int64 last_modified_date (TIMESTAMP(MILLIS,true)); " +
	"optional int64 intelligent_tiering_reference_date (TIMESTAMP(MILLIS,true)); }"

func ptr[T any](v T) *T { return &v }

// pqVer is a well-formed Parquet version: not latest, not a delete marker.
func pqVer(key string) pqVersion {
	return pqVersion{Bucket: testBucket, Key: key, VersionID: "v1", IsLatest: ptr(false), IsMarker: ptr(false), Size: ptr(int64(1)), LastModified: ptr(int64(1764496800123))}
}

// writeParquetVersions writes a one-file Parquet inventory of rows (of
// pqVersion, or of a struct that lacks some of its columns), its manifest
// pqVersionSchema's.
func writeParquetVersions[T any](t *testing.T, rows ...T) string {
	t.Helper()
	dir := t.TempDir()
	if err := os.MkdirAll(filepath.Join(dir, "data"), 0o755); err != nil {
		t.Fatal(err)
	}
	var b bytes.Buffer
	w := parquet.NewGenericWriter[T](&b)
	if _, err := w.Write(rows); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "data", "f.parquet"), b.Bytes(), 0o644); err != nil {
		t.Fatal(err)
	}
	m, _ := json.Marshal(map[string]any{"sourceBucket": testBucket, "fileFormat": "Parquet", "fileSchema": pqVersionSchema,
		"files": []map[string]any{{"key": "inv/data/f.parquet", "size": b.Len()}}})
	if err := os.WriteFile(filepath.Join(dir, "manifest.json"), m, 0o644); err != nil {
		t.Fatal(err)
	}
	return dir
}

// TestParquetColumnsChecked: a file's own columns are read: one of another
// type than the first file's as it is, or, in the range mode, which reads the
// files together, refused, never cast; one that is no integer refused. A
// column the manifest does not have, or a NAME=VALUE directory on the path,
// is not read.
func TestParquetColumnsChecked(t *testing.T) {
	for _, mode := range sorted.Modes {
		dir := filepath.Join(t.TempDir(), "bucket=other")
		src := writeParquetInventory(t, dir, []string{"a"}, []string{"b"})
		o := Options{Mode: mode, DuckDB: duckdbFor(t, mode)}
		out, _, err := importInto(t, src, o)
		if err != nil {
			t.Fatalf("%s: %v", mode, err)
		}
		if got := keysOf(scan(t, out)); !slices.Equal(got, []string{"a", "b"}) {
			t.Errorf("%s: keys %q", mode, got)
		}
		write := func(name string, size parquet.Node, row map[string]any) {
			t.Helper()
			g := parquet.Group{"replication_status": parquet.Optional(parquet.Int(32))}
			for _, f := range parquet.SchemaOf(pqEntry{}).Fields() {
				g[f.Name()] = f
			}
			g["size"] = parquet.Optional(size)
			var b bytes.Buffer
			w := parquet.NewWriter(&b, parquet.NewSchema("inventory", g))
			if err := errors.Join(w.Write(row), w.Close()); err != nil {
				t.Fatal(err)
			}
			replaceData(t, dir, name, b.Bytes())
		}
		write("f001.parquet", parquet.Int(64), map[string]any{"bucket": testBucket, "key": "b", "size": int64(3_000_000_000), "replication_status": int32(5)})
		if out, _, err = importInto(t, src, o); err != nil { // f001 alone has the column
			t.Fatalf("%s: %v", mode, err)
		}
		if got := keysOf(scan(t, out)); !slices.Equal(got, []string{"a", "b"}) {
			t.Errorf("%s: keys %q", mode, got)
		}
		write("f000.parquet", parquet.Int(32), map[string]any{"bucket": testBucket, "key": "a", "size": int32(1), "replication_status": int32(5)})
		want := "column size: type DECIMAL(10,2) is not an integer"
		if out, _, err = importInto(t, src, o); mode == sorted.ModeRange {
			if mixed := "f001.parquet: column size is "; err == nil || !strings.Contains(err.Error(), mixed) {
				t.Errorf("%v, want %q", err, mixed)
			}
		} else if err != nil {
			t.Fatalf("%s: %v", mode, err)
		} else if rows := scan(t, out, "size"); len(rows) != 2 || rows[0].values["size"].Int64() != 1 || rows[1].values["size"].Int64() != 3_000_000_000 {
			t.Errorf("%s: %v", mode, rows)
		}
		write("f001.parquet", parquet.Decimal(2, 10, parquet.Int64Type), map[string]any{"bucket": testBucket, "key": "b", "size": int64(150)})
		if out, _, err = importInto(t, src, o); err == nil || !strings.Contains(err.Error(), want) || dataset.Committed(out) {
			t.Errorf("%s: %v, want the second file's size refused", mode, err)
		}
	}
}

// TestParquetEntriesChecked: a Parquet inventory's null flags, and an
// entry left out that is another bucket's or has an empty key, fail a
// current-objects import in every mode.
func TestParquetEntriesChecked(t *testing.T) {
	good := pqVer("a")
	good.IsLatest = ptr(true)
	for name, bad := range map[string]func(*pqVersion){
		"null is_latest":                          func(e *pqVersion) { e.IsLatest = nil },
		"null is_latest of a kept entry":          func(e *pqVersion) { e.IsLatest, e.IsMarker = nil, ptr(false) },
		"null is_delete_marker":                   func(e *pqVersion) { e.IsMarker = nil },
		"null is_delete_marker of a latest entry": func(e *pqVersion) { e.IsLatest, e.IsMarker = ptr(true), nil },
		"another bucket":                          func(e *pqVersion) { e.Bucket = "other" },
		"empty key":                               func(e *pqVersion) { e.Key = "" },
	} {
		t.Run(name, func(t *testing.T) {
			e := pqVer("b")
			bad(&e)
			src := writeParquetVersions(t, good, e)
			for _, mode := range sortModes {
				t.Run(mode, func(t *testing.T) {
					out, _, err := importInto(t, src, Options{Mode: mode, DuckDB: duckdbFor(t, mode)})
					if !errors.Is(err, importer.ErrMalformed) || dataset.Committed(out) {
						t.Errorf("%v (committed %v); want importer.ErrMalformed", err, dataset.Committed(out))
					}
				})
			}
		})
	}
}

// TestNoEntryKept: an inventory whose every entry is left out (old
// versions and delete markers) publishes an empty dataset, valid in full,
// in every mode: streamed, sorted whole (a sample of no rows gives no
// splitter), and routed by a prior dataset's cuts, where no range receives
// a row.
func TestNoEntryKept(t *testing.T) {
	seedSrc, _ := interleaved(t, 1, 3000)
	seed, rep, err := importInto(t, seedSrc, Options{Mode: sorted.ModeStream, Common: importer.Common{PartSize: 4 << 10}})
	if err != nil || rep.Cuts != "written" {
		t.Fatalf("seed: %v, cuts %s", err, rep.Cuts)
	}
	var lines []string
	for _, f := range [][]string{{"key-00010", "false", "false"}, {"key-01000", "true", "true"}, {"key-02000", "false", "false"}} {
		e := verFields(f[0])
		e[vLatest], e[vMarker] = f[1], f[2]
		lines = append(lines, csvLine(e...))
	}
	src := writeInventory(t, t.TempDir(), versionsCols, lines)
	for _, c := range []struct {
		name string
		opt  Options
	}{
		{"stream", Options{Mode: sorted.ModeStream}},
		{"range", Options{Mode: sorted.ModeRange}},
		{"range seeded", Options{Mode: sorted.ModeRange, SeedFrom: seed}},
	} {
		t.Run(c.name, func(t *testing.T) {
			c.opt.DuckDB = duckdbFor(t, c.opt.Mode)
			out, rep, err := importInto(t, src, c.opt)
			if err != nil {
				t.Fatal(err)
			}
			if rep.Rows != 0 || rep.Parts != 0 || rep.Files != 1 || rep.Cuts != "not written: no rows" {
				t.Fatalf("report %+v", rep)
			}
			if c.opt.SeedFrom != "" && (rep.Range.Splitters == 0 || rep.Range.RowsRouted != 0) {
				t.Fatalf("range %+v: the seed did not route", rep.Range)
			}
			if c.opt.Mode == sorted.ModeRange && c.opt.SeedFrom == "" && (rep.Range.Splitters != 0 || rep.Range.Ranges != 1) {
				t.Fatalf("range %+v: want the inventory sorted whole", rep.Range)
			}
			vr, err := seekparquet.ValidateDir(context.Background(), out, seekparquet.ValidateOptions{Level: seekparquet.LevelFull})
			if err != nil {
				t.Fatal(err)
			}
			if r := vr.Result(); r != seekparquet.ResultComplete {
				t.Fatalf("validation %s: %+v", r, vr.Levels)
			}
			if rows := scan(t, out); len(rows) != 0 {
				t.Fatalf("%d rows", len(rows))
			}
			noScratch(t, out)
		})
	}
}

// TestTieringReferenceDate: IntelligentTieringReferenceDate is an extra
// column of microseconds, from CSV and Parquet, streamed and sorted.
func TestTieringReferenceDate(t *testing.T) {
	when := time.Date(2026, 10, 1, 12, 30, 0, 250_000_000, time.UTC)
	csvSrc := writeInventory(t, t.TempDir(), currentCols+", IntelligentTieringReferenceDate", []string{
		csvLine(testBucket, "a", "1", "2026-11-30T10:00:00.000Z", "e", "INTELLIGENT_TIERING", "2026-10-01T12:30:00.250Z"),
		csvLine(testBucket, "b", "2", "2026-11-30T10:00:00.000Z", "e", "STANDARD", ""),
	})
	pa := pqVer("a")
	pa.IsLatest, pa.TieringDate = ptr(true), ptr(when.UnixMilli())
	pb := pqVer("b")
	pb.IsLatest = ptr(true)
	pqSrc := writeParquetVersions(t, pa, pb)
	for name, src := range map[string]string{"CSV": csvSrc, "Parquet": pqSrc} {
		for _, mode := range []string{sorted.ModeStream, sorted.ModeRange} {
			t.Run(name+"/"+mode, func(t *testing.T) {
				out, rep, err := importInto(t, src, Options{Mode: mode, DuckDB: duckdbFor(t, mode)})
				if err != nil {
					t.Fatal(err)
				}
				if !slices.Contains(rep.ExtraColumns, "intelligent_tiering_reference_date") {
					t.Fatalf("extra columns %q", rep.ExtraColumns)
				}
				rows := scan(t, out, "intelligent_tiering_reference_date")
				if len(rows) != 2 || rows[0].values["intelligent_tiering_reference_date"].Int64() != when.UnixMicro() ||
					!rows[1].values["intelligent_tiering_reference_date"].IsNull() {
					t.Fatalf("%v", rows)
				}
			})
		}
	}
}

// csvOf is a csvReader of text, as read from a file named f.csv.
func csvOf(r io.Reader) *csvReader {
	return &csvReader{name: "f.csv", br: bufio.NewReader(r)}
}

// failAfter reads its bytes, then fails with err.
type failAfter struct {
	r   io.Reader
	err error
}

func (f *failAfter) Read(p []byte) (int, error) {
	n, err := f.r.Read(p)
	if err == io.EOF {
		return n, f.err
	}
	return n, err
}

// TestCSVQuoting: a doubled quote in a quoted field is one quote, also in
// a field over several lines; a quote in a field that is not quoted is
// refused; a quoted field the file ends in is malformed, while a read that
// fails inside one is that failure.
func TestCSVQuoting(t *testing.T) {
	c := csvOf(strings.NewReader(`"bucket","ab""cd",1` + "\n"))
	if err := c.record(); err != nil || len(c.fields) != 3 || string(c.fields[1]) != `ab"cd` || string(c.fields[2]) != "1" {
		t.Fatalf("%q, %v", c.fields, err)
	}
	// Over lines: the search for the closing quote resumes on each.
	c = csvOf(strings.NewReader("\"bucket\",\"a\nb\"\"c\n\nd\",1\n"))
	if err := c.record(); err != nil || len(c.fields) != 3 || string(c.fields[1]) != "a\nb\"c\n\nd" || string(c.fields[2]) != "1" {
		t.Fatalf("%q, %v", c.fields, err)
	}
	// A quoted line ending is the field's as the file has it, \r\n too (as duckdb reads it).
	c = csvOf(strings.NewReader("\"bucket\",\"a\r\nb\",1\r\n"))
	if err := c.record(); err != nil || len(c.fields) != 3 || string(c.fields[1]) != "a\r\nb" || string(c.fields[2]) != "1" {
		t.Fatalf("%q, %v", c.fields, err)
	}
	for _, line := range []string{`bucket,ab"cd,1`, `bucket,1,ab"cd`, `"bucket",x"`} {
		if err := csvOf(strings.NewReader(line + "\n")).record(); !errors.Is(err, importer.ErrMalformed) {
			t.Errorf("%s: %v; want importer.ErrMalformed", line, err)
		}
	}
	if err := csvOf(strings.NewReader("\"bucket\",\"a\nb")).record(); !errors.Is(err, importer.ErrMalformed) {
		t.Errorf("a quoted field the file ends in: %v; want importer.ErrMalformed", err)
	}
	broken := errors.New("the disk is gone")
	err := csvOf(&failAfter{strings.NewReader("\"bucket\",\"a\nb"), broken}).record()
	if !errors.Is(err, broken) || errors.Is(err, importer.ErrMalformed) || !strings.Contains(err.Error(), "f.csv: line 1") {
		t.Fatalf("a read failing in a quoted field: %v; want it, not importer.ErrMalformed", err)
	}
}

// TestLongRecord: a CSV record over maxRecordBytes fails the import in
// every mode, whole on one line or quoted over many, and the Go reader
// holds no more of it than that.
func TestLongRecord(t *testing.T) {
	for name, class := range map[string]string{"one line": strings.Repeat("S", maxRecordBytes), "quoted lines": strings.Repeat("S\n", maxRecordBytes/2)} {
		src := writeInventory(t, t.TempDir(), currentCols, []string{cur("a", 1), csvLine(testBucket, "b", "1", "2026-11-30T10:00:00.000Z", "e", class)})
		for _, mode := range sortModes {
			t.Run(name+"/"+mode, func(t *testing.T) {
				out, _, err := importInto(t, src, Options{Mode: mode, DuckDB: duckdbFor(t, mode)})
				if err == nil || dataset.Committed(out) || mode == sorted.ModeStream && !errors.Is(err, importer.ErrMalformed) {
					t.Errorf("%v (committed %v); want the record refused (importer.ErrMalformed, when read natively)", err, dataset.Committed(out))
				}
			})
		}
	}
	c := csvOf(strings.NewReader(`"bucket","` + strings.Repeat("S", 4*maxRecordBytes)))
	if err := c.record(); !errors.Is(err, importer.ErrMalformed) || cap(c.buf) > 2*maxRecordBytes {
		t.Fatalf("%v, %d bytes held; want importer.ErrMalformed, the record not read whole", err, cap(c.buf))
	}
}

// TestDuplicateVersionApart: a version ID twice among a key's rows fails,
// wherever the order of its rows puts the two (their times differ), in a
// key of few rows or of many.
func TestDuplicateVersionApart(t *testing.T) {
	v := func(id string, mtime int64) Row {
		return Row{Key: "k", Data: Object{VersionID: id, Mtime: mtime, HasMtime: true}}
	}
	few := []Row{v("v1", 5), v("v2", 3), v("v1", 1)}
	many := []Row{v("v1", 50)}
	for i := range 10 {
		many = append(many, v(fmt.Sprintf("x%d", i), int64(40-i)))
	}
	many = append(many, v("v1", 1))
	for name, rows := range map[string][]Row{"few": few, "many": many} {
		o := orderer{emit: func([]Row) error { return nil }}
		err := o.add(rows)
		if err == nil {
			err = o.flush()
		}
		if !errors.Is(err, importer.ErrDuplicateVersion) || !strings.Contains(err.Error(), `"v1"`) {
			t.Errorf("%s: %v; want importer.ErrDuplicateVersion of v1", name, err)
		}
	}
	// The same rows in a CSV inventory fail the import.
	var lines []string
	for _, r := range few {
		lines = append(lines, ver(r.Key, r.Data.VersionID, false, false, 1, int(r.Data.Mtime)))
	}
	src := writeInventory(t, t.TempDir(), versionsCols, lines)
	if _, _, err := importInto(t, src, Options{Mode: sorted.ModeStream, AllVersions: true}); !errors.Is(err, importer.ErrDuplicateVersion) {
		t.Fatalf("import: %v; want importer.ErrDuplicateVersion", err)
	}
}

// TestParquetTimeRange: a Parquet inventory's time past int64 microseconds
// fails the import (sorted.Int64s), and one before 1970 is read as it is.
func TestParquetTimeRange(t *testing.T) {
	for _, ms := range []int64{9223372036854776, -9223372036854776} {
		e := pqVer("a")
		e.IsLatest, e.LastModified = ptr(true), ptr(ms)
		if _, _, err := importInto(t, writeParquetVersions(t, e), Options{Mode: sorted.ModeStream}); !errors.Is(err, importer.ErrMalformed) {
			t.Errorf("%d ms: %v; want importer.ErrMalformed", ms, err)
		}
	}
	e := pqVer("a")
	e.IsLatest, e.LastModified = ptr(true), ptr(int64(-1500))
	out, _, err := importInto(t, writeParquetVersions(t, e), Options{Mode: sorted.ModeStream})
	if err != nil {
		t.Fatal(err)
	}
	if rows := scan(t, out, "last_modified"); len(rows) != 1 || rows[0].values["last_modified"].Int64() != -1_500_000 {
		t.Fatalf("a time before 1970: %v", rows)
	}
}

// TestORCSession: an ORC file's transcode takes its share of the workers
// and of sorted.DuckBudget, by the files read at once, and never less than
// importer.MinMemory.
func TestORCSession(t *testing.T) {
	for _, c := range []struct {
		workers, files, threads int
		memory                  int64
	}{
		{18, 1, 18, sorted.DuckBudget},
		{18, 100, 1, sorted.DuckBudget / 18},
		{4, 2, 2, sorted.DuckBudget / 2},
		{8, 3, 2, sorted.DuckBudget / 3},
		{128, 1000, 1, importer.MinMemory},
	} {
		im := &job{opt: Options{Common: importer.Common{Workers: c.workers}}, inv: &Inventory{Files: make([]File, c.files)}}
		s := im.orcSession()
		if s.Threads != c.threads || s.Memory != c.memory {
			t.Errorf("%d workers, %d files: %d threads, %d bytes; want %d, %d", c.workers, c.files, s.Threads, s.Memory, c.threads, c.memory)
		}
		par := int64(min(c.workers, c.files))
		if s.Memory > importer.MinMemory && s.Memory*par > sorted.DuckBudget || int64(s.Threads)*par > int64(c.workers) {
			t.Errorf("%d workers, %d files: %d at once over the budget: %+v", c.workers, c.files, par, s)
		}
	}
}

// TestORCTranscodeKeepsEveryEntry: an ORC file is transcoded whole, every
// entry for the Go side to check and filter, in the session orcSession
// gives, spilling to a directory of its own (the stream workers transcode
// at once, and duckdb before 2.0 corrupts the spill files of another
// process in its directory). A fake duckdb records the SQL it is given.
func TestORCTranscodeKeepsEveryEntry(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("the fake duckdb is a shell script")
	}
	dir, scratch := t.TempDir(), t.TempDir()
	stdin := filepath.Join(dir, "stdin")
	bin := filepath.Join(dir, "duckdb")
	script := "#!/bin/sh\nif [ \"$1\" = --version ]; then echo v1.5.0; exit 0; fi\ncat >> '" + stdin + "'\necho filename,count,file_size_bytes\n"
	if err := os.WriteFile(bin, []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}
	m := `{"sourceBucket": "` + testBucket + `", "fileFormat": "ORC", "files": [{"key": "a.orc"}, {"key": "b.orc"}],
		"fileSchema": "struct<bucket:string,key:string,version_id:string,is_latest:boolean,is_delete_marker:boolean,size:bigint>"}`
	inv, err := parseManifest([]byte(m), "manifest.json")
	if err != nil {
		t.Fatal(err)
	}
	inv.Files[0].Path, inv.Files[1].Path = filepath.Join(dir, "a.orc"), filepath.Join(dir, "b.orc")
	im := &job{opt: Options{DuckDB: bin, Common: importer.Common{Workers: 6}}, inv: inv, rules: rules{bucket: testBucket}, scratch: scratch, rep: &Report{}}
	for i := range inv.Files {
		if _, err := im.openInput(context.Background(), i, &im.rules); err == nil {
			t.Fatal("the fake duckdb wrote no file, yet it was opened")
		}
	}
	b, err := os.ReadFile(stdin)
	if err != nil {
		t.Fatal(err)
	}
	sql := string(b)
	i := strings.Index(sql, "COPY")
	if i < 0 {
		t.Fatalf("no transcode: %s", sql)
	}
	copySQL := sql[i:]
	if !strings.Contains(copySQL, "read_orc") || strings.Contains(copySQL, "WHERE") {
		t.Fatalf("the transcode drops entries in SQL: %s", copySQL)
	}
	s := im.orcSession()
	if want := fmt.Sprintf("SET threads=%d;\nSET memory_limit='%dMB';", s.Threads, s.Memory>>20); !strings.Contains(sql[strings.LastIndex(sql[:i], "SET threads"):], want) {
		t.Fatalf("the transcode's session is not %q: %s", want, sql)
	}
	var spill []string
	for _, session := range strings.Split(sql, "SET threads=")[1:] {
		if strings.Contains(session, "COPY") {
			_, d, _ := strings.Cut(session, "SET temp_directory=")
			d, _, _ = strings.Cut(d, ";")
			spill = append(spill, d)
		}
	}
	if len(spill) != 2 || spill[0] == spill[1] {
		t.Fatalf("the transcodes spill to %q; want a directory each", spill)
	}
}

// TestPrefixFilters: --prefix restricts the dataset to the keys under it
// and records it as the scope, in every mode, from CSV and Parquet, for
// current objects and every version: an entry outside it is left out
// (after the checks every entry gets: TestEntriesChecked). p and pa sort
// around p/ and are outside it; the files are split so that the stream
// mode's runs hold keys outside it too.
func TestPrefixFilters(t *testing.T) {
	keys := []string{"a", "p", "p/", "p/a", "p/b/c", "pa", "q/x"}
	want := []string{"p/", "p/a", "p/b/c"}
	var curLines, verLines []string
	var pqVers []pqVersion
	for _, k := range keys {
		curLines = append(curLines, cur(k, 1))
		verLines = append(verLines, ver(k, "v2", true, false, 1, 1), ver(k, "v1", false, false, 1, 0))
		latest := pqVer(k)
		latest.VersionID, latest.IsLatest = "v2", ptr(true)
		pqVers = append(pqVers, latest, pqVer(k))
	}
	for _, c := range []struct {
		name     string
		src      string
		versions bool // a report of every version
	}{
		{"CSV", writeInventory(t, t.TempDir(), currentCols, curLines[:3], curLines[3:]), false},
		{"CSV versions", writeInventory(t, t.TempDir(), versionsCols, verLines[:5], verLines[5:]), true},
		{"Parquet", writeParquetInventory(t, t.TempDir(), keys[:3], keys[3:]), false},
		{"Parquet versions", writeParquetVersions(t, pqVers...), true},
	} {
		for _, all := range []bool{false, true} {
			if all && !c.versions {
				continue
			}
			for _, mode := range sortModes {
				t.Run(fmt.Sprintf("%s/all-versions=%v/%s", c.name, all, mode), func(t *testing.T) {
					out, rep, err := importInto(t, c.src, Options{Mode: mode, DuckDB: duckdbFor(t, mode), AllVersions: all, Common: importer.Common{Prefix: "p/"}})
					if err != nil {
						t.Fatal(err)
					}
					rows, wantRows := keysOf(scan(t, out)), int64(len(want))
					if all {
						wantRows *= 2
					}
					if got := slices.Compact(slices.Clone(rows)); !slices.Equal(got, want) || rep.Rows != wantRows || int64(len(rows)) != wantRows {
						t.Fatalf("keys %q, %d rows reported; want %q, %d rows", rows, rep.Rows, want, wantRows)
					}
					x := readManifest(t, out)["extensions"].(map[string]any)["swath"].(map[string]any)
					if scope := x["scope"].(map[string]any); scope["kind"] != "prefix" || scope["prefix"] != "p/" {
						t.Errorf("scope %v", scope)
					}
					if uri := x["source"].(map[string]any)["uri"]; uri != "s3://"+testBucket+"/p/" {
						t.Errorf("source %v", uri)
					}
				})
			}
		}
	}
}

// TestReadBounded: a Read takes at most sorted.BatchRows entries, kept or not,
// so the cancellation check between Reads (drain) runs also while
// --prefix leaves every entry out: CSV and Parquet alike.
func TestReadBounded(t *testing.T) {
	keys := make([]string, 2*sorted.BatchRows+1)
	lines := make([]string, len(keys))
	for i := range keys {
		keys[i] = fmt.Sprintf("z/%06d", i)
		lines[i] = cur(keys[i], 1)
	}
	r := &rules{bucket: testBucket, prefix: "p/"}
	for _, src := range []string{writeInventory(t, t.TempDir(), currentCols, lines), writeParquetInventory(t, t.TempDir(), keys)} {
		inv, err := load(context.Background(), src, "", nil)
		if err != nil {
			t.Fatal(err)
		}
		im := &job{inv: inv, rules: *r}
		rd, err := im.openInput(context.Background(), 0, &im.rules)
		if err != nil {
			t.Fatal(err)
		}
		reads := 0
		for {
			rows, err := rd.Read()
			if errors.Is(err, io.EOF) {
				break
			}
			if err != nil || len(rows) != 0 {
				t.Fatalf("%s: %d rows, %v", inv.Format, len(rows), err)
			}
			reads++
		}
		_ = rd.Close()
		if reads != 2 { // two of sorted.BatchRows entries; the third finds the last and the end
			t.Errorf("%s: %d entries in %d Reads before the end, want 2 (at most %d entries each)", inv.Format, len(keys), reads, sorted.BatchRows)
		}
	}
}

// TestParquetFlagsDeclared: a Parquet file without a version flag its
// manifest declares fails the import in every mode, also where its rows
// would pass as current objects (a latest version, no marker column to
// say it is a delete marker). A report without the flags is read without
// them (TestImportParquet).
func TestParquetFlagsDeclared(t *testing.T) {
	type noMarker struct {
		Bucket    string `parquet:"bucket"`
		Key       string `parquet:"key"`
		VersionID string `parquet:"version_id"`
		IsLatest  *bool  `parquet:"is_latest,optional"`
	}
	src := writeParquetVersions(t, noMarker{testBucket, "a", "v1", ptr(true)})
	for _, mode := range sortModes {
		t.Run(mode, func(t *testing.T) {
			out, _, err := importInto(t, src, Options{Mode: mode, DuckDB: duckdbFor(t, mode)})
			if err == nil || dataset.Committed(out) {
				t.Errorf("%v (committed %v); want the missing is_delete_marker refused", err, dataset.Committed(out))
			}
		})
	}
}

// TestParquetTypesChecked: a Parquet column of another type than its
// field's (a size of DOUBLE, a flag of VARCHAR or INT32) fails the import
// in every mode, as the Go reader refuses it: it is never cast.
func TestParquetTypesChecked(t *testing.T) {
	type doubleSize struct {
		Bucket   string  `parquet:"bucket"`
		Key      string  `parquet:"key"`
		IsLatest bool    `parquet:"is_latest"`
		IsMarker bool    `parquet:"is_delete_marker"`
		Size     float64 `parquet:"size"`
	}
	type textFlag struct {
		Bucket   string `parquet:"bucket"`
		Key      string `parquet:"key"`
		IsLatest string `parquet:"is_latest"`
		IsMarker bool   `parquet:"is_delete_marker"`
	}
	type intFlag struct {
		Bucket   string `parquet:"bucket"`
		Key      string `parquet:"key"`
		IsLatest int32  `parquet:"is_latest"`
		IsMarker bool   `parquet:"is_delete_marker"`
	}
	const flags = "message s3.inventory { required binary bucket (STRING); required binary key (STRING); required boolean is_latest; required boolean is_delete_marker; "
	for _, c := range []struct {
		name, schema, src string
	}{
		{"size 1.5", flags + "required int64 size; }", writeParquetVersions(t, doubleSize{testBucket, "a", true, false, 1.5})},
		{"is_latest true", flags + "}", writeParquetVersions(t, textFlag{testBucket, "a", "true", false})},
		{"is_latest 1", flags + "}", writeParquetVersions(t, intFlag{testBucket, "a", 1, false})},
	} {
		setFileSchema(t, c.src, c.schema)
		for _, mode := range sortModes {
			t.Run(c.name+"/"+mode, func(t *testing.T) {
				out, rep, err := importInto(t, c.src, Options{Mode: mode, DuckDB: duckdbFor(t, mode)})
				if err == nil || dataset.Committed(out) {
					t.Errorf("%v (committed %v, %d rows); want the column's type refused", err, dataset.Committed(out), rep.Rows)
				}
			})
		}
	}
}

// setFileSchema replaces the fileSchema of the manifest in dir.
func setFileSchema(t *testing.T, dir, schema string) {
	t.Helper()
	editManifest(t, dir, func(man map[string]any) { man["fileSchema"] = schema })
}

// replaceData writes b in place of the data file name of the report in dir,
// and its size and MD5 to the manifest.
func replaceData(t *testing.T, dir, name string, b []byte) {
	t.Helper()
	if err := os.WriteFile(filepath.Join(dir, "data", name), b, 0o644); err != nil {
		t.Fatal(err)
	}
	editManifest(t, dir, func(man map[string]any) {
		for _, f := range man["files"].([]any) {
			if f := f.(map[string]any); strings.HasSuffix(f["key"].(string), "/"+name) {
				sum := md5.Sum(b)
				f["size"], f["MD5checksum"] = len(b), hex.EncodeToString(sum[:])
			}
		}
	})
}

// editManifest edits the manifest in dir.
func editManifest(t *testing.T, dir string, edit func(man map[string]any)) {
	t.Helper()
	m := filepath.Join(dir, "manifest.json")
	var man map[string]any
	if raw, err := os.ReadFile(m); err != nil || json.Unmarshal(raw, &man) != nil {
		t.Fatalf("%s: %v", m, err)
	}
	edit(man)
	raw, err := json.Marshal(man)
	if err == nil {
		err = os.WriteFile(m, raw, 0o644)
	}
	if err != nil {
		t.Fatal(err)
	}
}

// TestParquetUndeclaredColumn: a Parquet file's column that its manifest
// does not name is not read, in every mode, as the SQL path reads only the
// manifest's: here is_latest, so no entry is left out as an old version,
// and last_modified_date, so no time is read.
func TestParquetUndeclaredColumn(t *testing.T) {
	a, b := pqVer("a"), pqVer("b")
	a.IsLatest = ptr(true)
	src := writeParquetVersions(t, a, b)
	setFileSchema(t, src, "message s3.inventory { required binary bucket (STRING); required binary key (STRING); optional int64 size; }")
	for _, mode := range sortModes {
		t.Run(mode, func(t *testing.T) {
			out, _, err := importInto(t, src, Options{Mode: mode, DuckDB: duckdbFor(t, mode)})
			if err != nil {
				t.Fatal(err)
			}
			rows := scan(t, out, "size", "last_modified")
			if got := keysOf(rows); !slices.Equal(got, []string{"a", "b"}) {
				t.Fatalf("keys %q; want a and b", got)
			}
			if b := rows[1].values; b["size"].Int64() != 1 || !b["last_modified"].IsNull() {
				t.Fatalf("b: %v; want its size 1 and no time", b)
			}
		})
	}
}

// TestParquetColumnNames: of a file's columns that could be one field, the one
// the manifest names is read, in every mode.
func TestParquetColumnNames(t *testing.T) {
	type twoETags struct {
		Bucket string `parquet:"bucket"`
		Key    string `parquet:"key"`
		Other  int64  `parquet:"etag"`
		ETag   string `parquet:"e_tag"`
	}
	src := writeParquetVersions(t, twoETags{testBucket, "a", 7, "x"})
	setFileSchema(t, src, "message s3.inventory { required binary bucket (STRING); required binary key (STRING); optional binary e_tag (STRING); }")
	for _, mode := range sortModes {
		t.Run(mode, func(t *testing.T) {
			out, _, err := importInto(t, src, Options{Mode: mode, DuckDB: duckdbFor(t, mode)})
			if err != nil {
				t.Fatal(err)
			}
			if rows := scan(t, out, "etag"); len(rows) != 1 || rows[0].values["etag"].String() != "x" {
				t.Errorf("%v, want the ETag x", rows)
			}
		})
	}
}

// TestParquetShortFile: a Parquet file whose pages hold fewer rows than
// its footer says fails the import in every mode (duckdb refuses it too):
// its last row is not taken for its end. The file's one row group of one row
// is declared to hold two.
func TestParquetShortFile(t *testing.T) {
	src := writeParquetInventory(t, t.TempDir(), []string{"a"})
	path := filepath.Join(src, "data", "f000.parquet")
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	n := len(b) - 8 - int(binary.LittleEndian.Uint32(b[len(b)-8:]))
	var md format.FileMetaData
	if err := thrift.Unmarshal(new(thrift.CompactProtocol), b[n:len(b)-8], &md); err != nil {
		t.Fatal(err)
	}
	md.NumRows, md.RowGroups[0].NumRows = 2, 2
	footer, err := thrift.Marshal(new(thrift.CompactProtocol), &md)
	if err != nil {
		t.Fatal(err)
	}
	b = append(append(b[:n:n], footer...), binary.LittleEndian.AppendUint32(nil, uint32(len(footer)))...)
	if err := os.WriteFile(path, append(b, "PAR1"...), 0o644); err != nil {
		t.Fatal(err)
	}
	for _, mode := range sortModes {
		t.Run(mode, func(t *testing.T) {
			out, rep, err := importInto(t, src, Options{Mode: mode, DuckDB: duckdbFor(t, mode)})
			if err == nil || dataset.Committed(out) || mode == sorted.ModeStream && !strings.Contains(err.Error(), "f000.parquet") {
				t.Errorf("%v (committed %v, %d rows); want the short file refused (named, when read natively)", err, dataset.Committed(out), rep.Rows)
			}
		})
	}
}

// TestLocalFileChecked: a local report's data file is checked as a remote
// one's: of another size than its manifest gives it is refused before the
// output is made, and of another MD5 before its rows are in a dataset, in each
// mode.
func TestLocalFileChecked(t *testing.T) {
	const cols = "Bucket, Key, Size, LastModifiedDate"
	line := func(key string) string {
		return `"` + testBucket + `","` + key + `","1","2026-11-30T10:00:00.000Z"` + "\n"
	}
	whole := line("a") + line("b") + line("c")
	sum := md5.Sum([]byte(whole))
	report := func(t *testing.T, data string, file map[string]any) string {
		dir := t.TempDir()
		file["key"] = "inv/data/1.csv"
		m, err := json.Marshal(map[string]any{"sourceBucket": testBucket, "fileFormat": "CSV", "fileSchema": cols, "files": []any{file}})
		if err = errors.Join(err, os.WriteFile(filepath.Join(dir, "manifest.json"), m, 0o644), os.WriteFile(filepath.Join(dir, "1.csv"), []byte(data), 0o644)); err != nil {
			t.Fatal(err)
		}
		return dir
	}
	size, hash := len(whole), hex.EncodeToString(sum[:])
	for _, mode := range sortModes {
		t.Run(mode, func(t *testing.T) {
			o := Options{Mode: mode, DuckDB: duckdbFor(t, mode)}
			short := line("a")
			out, _, err := importInto(t, report(t, short, map[string]any{"size": size, "MD5checksum": hash}), o)
			if want := fmt.Sprintf("1.csv: %d bytes, the manifest says %d", len(short), size); err == nil || !strings.HasSuffix(err.Error(), want) {
				t.Errorf("a short file: %v, want %q", err, want)
			}
			if _, err := os.Stat(out); !errors.Is(err, os.ErrNotExist) {
				t.Errorf("a short file: the output is made (%v)", err)
			}

			other := line("a") + line("b") + line("d")
			out, _, err = importInto(t, report(t, other, map[string]any{"size": size, "MD5checksum": strings.ToUpper(hash)}), o)
			if err == nil || !strings.Contains(err.Error(), "1.csv: MD5 ") || !strings.HasSuffix(err.Error(), ", the manifest says "+hash) {
				t.Errorf("another file of its size: %v, want its MD5 refused", err)
			}
			if dataset.Committed(out) {
				t.Error("another file of its size was imported")
			}

			// What the manifest does not give is not checked, and the report has
			// the size found.
			_, rep, err := importInto(t, report(t, whole, map[string]any{}), o)
			if err != nil || rep.Rows != 3 || rep.InputBytes != int64(size) {
				t.Errorf("a manifest without sizes: %v, %+v", err, rep)
			}
		})
	}
}
