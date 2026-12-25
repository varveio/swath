// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package listingfile

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/parquet-go/parquet-go"

	"github.com/varveio/swath/internal/dataset"
	"github.com/varveio/swath/internal/external"
	"github.com/varveio/swath/internal/importer"
	"github.com/varveio/swath/internal/importer/importertest"
	"github.com/varveio/swath/internal/importer/sorted"
	"github.com/varveio/swath/internal/inventory"
	"github.com/varveio/swath/internal/schema"
	"github.com/varveio/swath/objfile/s3/s3fake"
	"github.com/varveio/swath/reader"
)

const uri = "https://example.org/pub/"

// entry is a listing's row, with every column of the schema, an extra one
// of each type and three a dataset does not hold.
type entry struct {
	Owner  *string    `parquet:"owner"`
	Key    string     `parquet:"key"`
	Size   *int64     `parquet:"size"`
	Mtime  *time.Time `parquet:"last_modified,timestamp(millisecond)"`
	Kind   *string    `parquet:"kind"`
	Link   *string    `parquet:"link_target"`
	Digest []byte     `parquet:"digest,optional"`
	Layer  *uint32    `parquet:"layer"`
	Seen   *time.Time `parquet:"first_seen,timestamp(microsecond)"`
	Signed *bool      `parquet:"signed"`
	Built  *int32     `parquet:"built,date"`
	Score  *float64   `parquet:"score"`
	Tags   []string   `parquet:"tags,list"`
	Names  []string   `parquet:"names"`
}

// Two names whose UTF-8 order is not the order of their UTF-16 units.
const (
	privateUse = "a\uE000"
	emoji      = "a\U0001F600"
)

func entries() []entry {
	at := time.Date(2026, 12, 1, 2, 3, 4, 5_000_000, time.UTC)
	return []entry{
		{Key: "d/", Size: new(int64(4096))}, // a directory by its key
		{Key: "d/hard", Kind: new("hardlink"), Size: new(int64(7)), Link: new("d/f")},
		{Key: "d/f", Kind: new("file"), Size: new(int64(7)), Mtime: &at, Owner: new("pkg"), Digest: []byte("\xff\x01"), Layer: new(uint32(1<<32 - 1)),
			Seen: &at, Signed: new(false), Built: new(int32(20788)), Score: new(1.5), Tags: []string{"x"}, Names: []string{"y"}},
		{Key: emoji},
		{Key: "d/link", Kind: new("symlink"), Link: new("../elsewhere")},
		{Key: privateUse, Kind: new("other"), Owner: new("")},
	}
}

// write writes rows as a Parquet file.
func write[T any](t *testing.T, path string, rows ...T) string {
	t.Helper()
	if err := parquet.WriteFile(path, rows); err != nil {
		t.Fatal(err)
	}
	return path
}

// run imports source, with o's options, into a fresh directory, with duckdb
// only to sort by range.
func run(t *testing.T, source string, o Options) (string, *Report, error) {
	t.Helper()
	o.Source, o.DuckDB, o.URI = source, "no-duckdb", cmp.Or(o.URI, uri)
	if o.Mode == sorted.ModeRange {
		o.DuckDB = importertest.DuckDB(t)
	}
	o.Out = filepath.Join(t.TempDir(), "out")
	rep, err := Run(context.Background(), o)
	return o.Out, rep, err
}

func eachMode(t *testing.T, test func(t *testing.T, mode string)) {
	for _, mode := range []string{sorted.ModeStream, sorted.ModeRange} {
		t.Run(mode, func(t *testing.T) { test(t, mode) })
	}
}

// TestImport: rows in no order become the dataset's, sorted by the bytes of
// their keys, with the kinds a listing leaves out, a hard link's size its
// target's, and each extra column as it was; and the report and the manifest
// say what was made of the listing.
func TestImport(t *testing.T) {
	eachMode(t, func(t *testing.T, mode string) {
		out, rep, err := run(t, write(t, filepath.Join(t.TempDir(), "l.parquet"), entries()...), Options{Mode: mode, ListedAt: "2026-12-02T01:00:00+01:00"})
		if err != nil {
			t.Fatal(err)
		}
		extra := []schema.Spec{{Name: "owner", Type: schema.String}, {Name: "digest", Type: schema.Binary}, {Name: "layer", Type: schema.Int64},
			{Name: "first_seen", Type: schema.TimestampMicros}, {Name: "signed", Type: schema.Bool}, {Name: "built", Type: schema.TimestampMicros}}
		cols := external.NewSchema(extra).Specs()[1:]
		for i := range cols {
			if cols[i].Type == schema.Binary {
				cols[i].Type = schema.String // to print
			}
		}
		importertest.SameRows(t, importertest.Scan(t, out, cols), []string{
			privateUse + " kind=other owner=",
			emoji + " kind=file",
			"d/ size=4096 kind=dir",
			"d/f size=7 last_modified=2026-12-01T02:03:04.005Z kind=file owner=pkg digest=\xff\x01 layer=4294967295 first_seen=2026-12-01T02:03:04.005Z signed=false built=2026-12-01T00:00:00Z",
			"d/hard size=0 kind=hardlink link_target=d/f",
			"d/link kind=symlink link_target=../elsewhere",
		})
		if want := []string{"owner", "digest", "layer", "first_seen", "signed", "built"}; !slices.Equal(rep.ExtraColumns, want) {
			t.Errorf("extra columns %q, want %q", rep.ExtraColumns, want)
		}
		if want := []string{"score", "tags", "names"}; !slices.Equal(rep.Dropped, want) {
			t.Errorf("dropped columns %q, want %q", rep.Dropped, want)
		}
		if want := (Counts{RowsRead: 6, RowsEmitted: 6, Symlinks: 1, Hardlinks: 1}); rep.Counts != want || rep.Rows != 6 || rep.InputBytes == 0 || rep.ModeUsed != mode {
			t.Errorf("report %+v", rep)
		}
		m := manifest(t, out)
		if m.SchemaID != string(reader.ExternalV1) || m.Source.Kind != "external" || m.Source.URI != uri || m.Source.Container != "" || !m.Coverage.Complete ||
			m.Coverage.Consistency != reader.ConsistencyEventual || !m.Coverage.ListingStartedAt.IsZero() {
			t.Errorf("manifest %+v", m)
		}
		if s := m.SourceTime; s == nil || s.Basis != reader.SourceTimeStated || !s.At.Equal(time.Date(2026, 12, 2, 0, 0, 0, 0, time.UTC)) {
			t.Errorf("source time %+v", s)
		}
		var origin any
		if err := json.Unmarshal(m.Origin, &origin); err != nil {
			t.Fatal(err)
		}
		got, _ := json.Marshal(origin)
		if want := `{"extra_columns":[{"name":"owner","type":"string"},{"name":"digest","type":"binary"},{"name":"layer","type":"int64"},` +
			`{"name":"first_seen","type":"timestamp"},{"name":"signed","type":"bool"},{"name":"built","type":"timestamp"}],"kind":"listing","source_files":1}`; string(got) != want {
			t.Errorf("origin %s\nwant   %s", got, want)
		}
	})
}

func manifest(t *testing.T, dir string) *dataset.Manifest {
	t.Helper()
	b, err := os.ReadFile(filepath.Join(dir, dataset.ManifestName))
	if err != nil {
		t.Fatal(err)
	}
	m := new(dataset.Manifest)
	if err := json.Unmarshal(b, m); err != nil {
		t.Fatal(err)
	}
	return m
}

type keyed struct {
	Key string `parquet:"key"`
}

// TestKeysAlone: a key is all a listing needs. Without a time or a word on
// what it lacks, the manifest states neither.
func TestKeysAlone(t *testing.T) {
	out, _, err := run(t, write(t, filepath.Join(t.TempDir(), "l.parquet"), keyed{"a"}, keyed{"b/"}), Options{Partial: true})
	if err != nil {
		t.Fatal(err)
	}
	importertest.SameRows(t, importertest.Scan(t, out, external.Schema.Specs()[1:]), []string{"a kind=file", "b/ kind=dir"})
	m := manifest(t, out)
	if m.SourceTime != nil || m.Coverage.Complete || m.Coverage.StopReason != StopPartial {
		t.Errorf("source time %+v, coverage %+v", m.SourceTime, m.Coverage)
	}
	if b := m.Totals().CommittedObjectBytes; b != nil {
		t.Errorf("%d object bytes of sizes not known", *b)
	}
}

// TestDirectory: the .parquet files of a directory are one listing, and
// --prefix keeps the paths under it.
func TestDirectory(t *testing.T) {
	eachMode(t, func(t *testing.T, mode string) {
		dir := t.TempDir()
		write(t, filepath.Join(dir, "1.parquet"), keyed{"a/2"}, keyed{"b"})
		write(t, filepath.Join(dir, "2.parquet"), keyed{"a/1"}, keyed{"a/3"})
		if err := os.WriteFile(filepath.Join(dir, "README"), []byte("not a listing"), 0o644); err != nil {
			t.Fatal(err)
		}
		out, rep, err := run(t, dir, Options{Mode: mode, Common: importer.Common{Prefix: "a/"}})
		if err != nil {
			t.Fatal(err)
		}
		importertest.SameRows(t, importertest.Scan(t, out, nil), []string{"a/1", "a/2", "a/3"})
		if m := manifest(t, out); rep.Files != 2 || rep.Counts != (Counts{RowsRead: 4, RowsEmitted: 3}) || m.Source.URI != uri+"a/" || m.Scope.Prefix != "a/" {
			t.Errorf("report %+v, source %+v, scope %+v", rep, m.Source, m.Scope)
		}
	})
}

// TestToBucket: a listing is imported into a bucket, whose manifest names
// the parts uploaded.
func TestToBucket(t *testing.T) {
	t.Setenv("AWS_ACCESS_KEY_ID", "test")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "test")
	t.Setenv("AWS_CONFIG_FILE", filepath.Join(t.TempDir(), "none"))
	t.Setenv("AWS_SHARED_CREDENTIALS_FILE", filepath.Join(t.TempDir(), "none"))
	dst := s3fake.New("out")
	srv := httptest.NewServer(dst)
	defer srv.Close()
	rep, err := Run(t.Context(), Options{Source: write(t, filepath.Join(t.TempDir(), "l.parquet"), entries()...), URI: uri, Common: importer.Common{
		Destination: importer.Destination{Out: "s3://out/ds", Remote: &inventory.RemoteOutput{Location: "s3://out/ds", Endpoint: srv.URL, Region: "us-east-1"}}}})
	if err != nil {
		t.Fatal(err)
	}
	o, ok := dst.Get("ds/" + dataset.ManifestName)
	if !ok {
		t.Fatalf("no manifest among %q", dst.Names())
	}
	m := new(dataset.Manifest)
	if err := json.Unmarshal(o.Data, m); err != nil {
		t.Fatal(err)
	}
	for _, p := range m.Parts {
		if _, ok := dst.Get("ds/" + p.Path); !ok {
			t.Errorf("no part %s among %q", p.Path, dst.Names())
		}
	}
	if m.SchemaID != string(reader.ExternalV1) || m.Totals().Rows != 6 || rep.Rows != 6 || rep.Output != "s3://out/ds" {
		t.Errorf("manifest %+v, report %+v", m, rep)
	}
}

// TestRowsRefused: a row that is no entry of a tree fails the import, which
// leaves no dataset.
func TestRowsRefused(t *testing.T) {
	for name, c := range map[string]struct {
		rows []entry
		want string
	}{
		"empty key":           {[]entry{{Key: ""}}, "empty"},
		"rooted key":          {[]entry{{Key: "/a"}}, `a name in it is ""`},
		"empty name":          {[]entry{{Key: "a//b"}}, `a name in it is ""`},
		"dot":                 {[]entry{{Key: "a/./b"}}, `a name in it is "."`},
		"dot dot":             {[]entry{{Key: "../a"}}, `a name in it is ".."`},
		"NUL":                 {[]entry{{Key: "a\x00b"}}, "NUL"},
		"not UTF-8":           {[]entry{{Key: "a\xff"}}, "not UTF-8"},
		"unknown kind":        {[]entry{{Key: "a", Kind: new("door")}}, `kind "door"`},
		"file with a slash":   {[]entry{{Key: "a/", Kind: new("file")}}, "a directory's key, and no other, ends in /"},
		"directory without":   {[]entry{{Key: "a", Kind: new("dir")}}, "a directory's key, and no other, ends in /"},
		"negative size":       {[]entry{{Key: "a", Size: new(int64(-1))}}, "size -1"},
		"link without target": {[]entry{{Key: "a", Kind: new("symlink")}}, "no link_target"},
		"file with target":    {[]entry{{Key: "a", Link: new("b")}}, "has a link_target"},
		"key twice":           {[]entry{{Key: "b"}, {Key: "a"}, {Key: "a"}}, `key "a" repeats`},
		"extra not UTF-8":     {[]entry{{Key: "a", Owner: new("\xff")}}, "column owner is not UTF-8"},
	} {
		t.Run(name, func(t *testing.T) {
			eachMode(t, func(t *testing.T, mode string) {
				if mode == sorted.ModeRange && strings.Contains(name, "UTF-8") {
					t.Skip("duckdb refuses the file itself")
				}
				out, _, err := run(t, write(t, filepath.Join(t.TempDir(), "l.parquet"), c.rows...), Options{Mode: mode})
				if err == nil || !strings.Contains(err.Error(), c.want) || !errors.Is(err, importer.ErrMalformed) {
					t.Errorf("error %v, want %q", err, c.want)
				}
				if dataset.Committed(out) {
					t.Error("a dataset was committed")
				}
			})
		})
	}
}

// TestNullKey: a row without a key is refused in either mode: SQL does not
// drop it.
func TestNullKey(t *testing.T) {
	type nullable struct {
		Key *string `parquet:"key"`
	}
	source := write(t, filepath.Join(t.TempDir(), "l.parquet"), nullable{new("a/b")}, nullable{})
	eachMode(t, func(t *testing.T, mode string) {
		if _, _, err := run(t, source, Options{Mode: mode, Common: importer.Common{Prefix: "a/"}}); !errors.Is(err, importer.ErrMalformed) || !strings.Contains(err.Error(), "empty") {
			t.Errorf("error %v, want an empty key refused", err)
		}
	})
}

// TestColumnsRefused: a file whose columns cannot be a listing's is refused
// before any row is read.
func TestColumnsRefused(t *testing.T) {
	type noKey struct {
		Path string `parquet:"path"`
	}
	type cased struct {
		Key  string `parquet:"key"`
		Size int64  `parquet:"Size"`
	}
	type typed struct {
		Key  string `parquet:"key"`
		Size string `parquet:"size"`
	}
	dir := t.TempDir()
	mixed := t.TempDir()
	write(t, filepath.Join(mixed, "1.parquet"), keyed{"a"})
	write(t, filepath.Join(mixed, "2.parquet"), typed{"b", "1"})
	for path, want := range map[string]string{
		write(t, filepath.Join(dir, "nokey.parquet"), noKey{"a"}):      "no key column",
		write(t, filepath.Join(dir, "cased.parquet"), cased{"a", 1}):   "column Size differs only in case from size",
		write(t, filepath.Join(dir, "typed.parquet"), typed{"a", "1"}): "column size: type STRING is not an integer",
		mixed:       "column size is STRING, and missing in ",
		t.TempDir(): "no .parquet file",
	} {
		if _, _, err := run(t, path, Options{}); err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("%s: %v, want %q", filepath.Base(path), err, want)
		}
	}
}
