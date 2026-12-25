// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package gcsinventory

import (
	"bytes"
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
	"github.com/varveio/swath/internal/importer"
	"github.com/varveio/swath/internal/importer/gcsinventory/inventorytest"
	"github.com/varveio/swath/internal/importer/gcsobject"
	"github.com/varveio/swath/internal/importer/importertest"
	"github.com/varveio/swath/internal/importer/sorted"
	"github.com/varveio/swath/internal/jsontime"
	"github.com/varveio/swath/internal/schema"
	"github.com/varveio/swath/objfile/gcs/gcsfake"
	"github.com/varveio/swath/reader"
)

// Two names whose UTF-8 order is not the order of their UTF-16 units.
const (
	privateUse = "a\uE000"
	emoji      = "a\U0001F600"
)

// shards are the two shards of a report on five live objects and a
// noncurrent generation, each shard with names of the whole bucket.
func shards() [][]inventorytest.Row {
	full := inventorytest.Object("logs/hello", 61)
	full.Size = new(uint64(6))
	full.MD5Hash, full.CRC32C = new("XUFAKrxLKna5cZ2REBfFkg=="), new("mnG7TA==")
	full.ContentType, full.ContentEncoding, full.Metageneration = new("text/plain"), new("gzip"), new(int64(7))
	full.RetentionExpirationTime = new(time.Date(2027, 1, 1, 0, 0, 0, 0, time.UTC))
	old := inventorytest.Object("logs/hello", 60)
	old.TimeDeleted = new(time.Date(2026, 11, 20, 0, 0, 0, 0, time.UTC))
	old.Size = new(uint64(1 << 63)) // left out, whatever it holds
	bare := inventorytest.Row{Bucket: new("logs"), Name: new("b"), Size: new(uint64(0)), Generation: new(int64(30)), Updated: new(time.UnixMicro(1))}
	return [][]inventorytest.Row{
		{inventorytest.Object("a", 10), inventorytest.Object(emoji, 40), full},
		{inventorytest.Object(privateUse, 20), bare, old},
	}
}

// run imports source, with o's options, into a fresh directory, with duckdb
// only to sort by range.
func run(t *testing.T, source string, o Options) (string, *Report, error) {
	t.Helper()
	o.Source, o.DuckDB = source, "no-duckdb"
	if o.Mode == sorted.ModeRange {
		o.DuckDB = importertest.DuckDB(t)
	}
	o.Out = cmp.Or(o.Out, filepath.Join(t.TempDir(), "out"))
	o.Common = importertest.Completed(t, o.Common)
	rep, err := Run(context.Background(), o)
	return o.Out, rep, err
}

// TestImport: every column of the live objects of all the shards, in the
// order of their names' bytes, whatever the report's directory is called;
// the noncurrent generation counted and left out; and what the report file
// and the manifest say of the source.
func TestImport(t *testing.T) { eachMode(t, testImport) }

// eachMode runs f in the two ways a report's rows are put in order.
func eachMode(t *testing.T, f func(t *testing.T, mode string)) {
	for _, mode := range []string{sorted.ModeAuto, sorted.ModeRange} {
		t.Run(mode, func(t *testing.T) { f(t, mode) })
	}
}

func testImport(t *testing.T, mode string) {
	manifest := inventorytest.Local(t, inventorytest.Report(t, nil, shards()...))
	dir, rep, err := run(t, manifest, Options{Mode: mode})
	if err != nil {
		t.Fatal(err)
	}
	const (
		plain   = " size=5 last_modified=2026-11-06T01:02:03.456Z"
		created = " created_at=2026-11-05T01:02:03.004Z"
		changed = " storage_class_changed_at=2026-11-05T01:02:03.004Z"
	)
	s, extra := gcsobject.NewSchema(false, gcsobject.Fields)
	importertest.SameRows(t, importertest.Scan(t, dir, slices.DeleteFunc(s.Specs()[1:], func(c schema.Spec) bool {
		return slices.Contains(extra, c.Name) && !slices.Contains(rep.ExtraColumns, c.Name)
	})), []string{
		"a" + plain + " etag=e10 generation=10 metageneration=1 storage_class=STANDARD" + created + changed,
		privateUse + plain + " etag=e20 generation=20 metageneration=1 storage_class=STANDARD" + created + changed,
		emoji + plain + " etag=e40 generation=40 metageneration=1 storage_class=STANDARD" + created + changed,
		"b size=0 last_modified=1970-01-01T00:00:00.000001Z generation=30",
		"logs/hello size=6 last_modified=2026-11-06T01:02:03.456Z etag=e61 generation=61 metageneration=7 storage_class=STANDARD md5=XUFAKrxLKna5cZ2REBfFkg== crc32c=mnG7TA==" +
			" content_type=text/plain" + created + " content_encoding=gzip" + changed + " retention_expiration_time=2027-01-01T00:00:00Z",
	})
	if want := (Counts{RowsRead: 6, NoncurrentSkipped: 1, RowsEmitted: 5}); rep.Counts != want || rep.Rows != 5 || rep.Files != 2 || rep.InputBytes == 0 {
		t.Errorf("report %+v", rep)
	}
	if want := []string{"content_encoding", "storage_class_changed_at", "retention_expiration_time"}; !slices.Equal(rep.ExtraColumns, want) {
		t.Errorf("extra columns %q", rep.ExtraColumns)
	}
	if want := []string{"project", "location"}; !slices.Equal(rep.Dropped, want) {
		t.Errorf("dropped columns %q", rep.Dropped)
	}
	m := readManifest(t, dir)
	origin, _ := json.Marshal(map[string]any{"kind": Name, "manifest": manifest, "snapshot_time": "2026-12-01T01:51:50Z", "source_files": 2})
	var got any
	if err := json.Unmarshal(m.Origin, &got); err != nil {
		t.Fatal(err)
	}
	if b, _ := json.Marshal(got); string(b) != string(origin) {
		t.Errorf("origin %s, want %s", b, origin)
	}
	if m.Source.URI != "gs://logs" || m.Scope.Kind != "whole" || !m.Coverage.Complete || m.Coverage.Consistency != reader.ConsistencyEventual {
		t.Errorf("source %+v, scope %+v, coverage %+v", m.Source, m.Scope, m.Coverage)
	}
	if st := m.SourceTime; st == nil || st.Basis != reader.SourceTimeReport || st.At != jsontime.Of(inventorytest.Snapshot) {
		t.Errorf("source_time %+v", st)
	}
}

// readManifest is the manifest of the dataset in dir.
func readManifest(t *testing.T, dir string) (m dataset.Manifest) {
	t.Helper()
	b, err := os.ReadFile(filepath.Join(dir, dataset.ManifestName))
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(b, &m); err != nil {
		t.Fatal(err)
	}
	return m
}

// TestImportPrefix: --prefix keeps the names that start with its bytes, is
// the manifest's scope, and leaves the check of the report's rows whole.
func TestImportPrefix(t *testing.T) { eachMode(t, testImportPrefix) }

func testImportPrefix(t *testing.T, mode string) {
	report := shards()
	other := inventorytest.Object("zz", 70) // no prefix's, so not looked at
	other.Bucket = new("other")
	other.Size = new(uint64(1 << 63))
	report[1] = append(report[1], other)
	manifest := inventorytest.Local(t, inventorytest.Report(t, nil, report...))
	for prefix, want := range map[string][]string{"logs/": {"logs/hello"}, "a": {"a", privateUse, emoji}, "none": nil} {
		dir, rep, err := run(t, manifest, Options{Common: importer.Common{Prefix: prefix}, Mode: mode})
		if err != nil {
			t.Fatal(err)
		}
		importertest.SameRows(t, importertest.Scan(t, dir, nil), want)
		if m := readManifest(t, dir); m.Scope != (dataset.Scope{Kind: "prefix", Prefix: prefix}) || m.Source.URI != "gs://logs/"+prefix {
			t.Errorf("%s: source %+v, scope %+v", prefix, m.Source, m.Scope)
		}
		noncurrent := int64(0)
		if prefix == "logs/" {
			noncurrent = 1
		}
		if c := (Counts{RowsRead: 7, NoncurrentSkipped: noncurrent, RowsEmitted: int64(len(want))}); rep.Counts != c {
			t.Errorf("%s: %+v, want %+v", prefix, rep.Counts, c)
		}
	}
}

// TestImportRemote: a manifest in a bucket, its shards copied from there
// and removed after, all of them before duckdb sorts them; one whose shards are in another bucket is refused, as
// is one whose shard is gone.
func TestImportRemote(t *testing.T) {
	serve := func(t *testing.T, files map[string][]byte) {
		s := gcsfake.New(inventorytest.Dest)
		for key, b := range files {
			s.Put(key, b)
		}
		srv := httptest.NewServer(s)
		t.Cleanup(srv.Close)
		t.Setenv("STORAGE_EMULATOR_HOST", srv.URL)
	}
	const source = "gs://" + inventorytest.Dest + "/" + inventorytest.Manifest
	serve(t, inventorytest.Report(t, nil, shards()...))
	for _, mode := range []string{sorted.ModeStream, sorted.ModeRange} {
		t.Run(mode, func(t *testing.T) {
			scratch := t.TempDir()
			dir, rep, err := run(t, source, Options{Common: importer.Common{Destination: importer.Destination{Scratch: scratch}}, Mode: mode})
			if err != nil {
				t.Fatal(err)
			}
			importertest.SameRows(t, importertest.Scan(t, dir, nil), []string{"a", privateUse, emoji, "b", "logs/hello"})
			if left, err := os.ReadDir(scratch); err != nil || len(left) != 0 || rep.InputBytes == 0 {
				t.Errorf("left in scratch %v (%v), %d input bytes", left, err, rep.InputBytes)
			}
		})
	}

	files := inventorytest.Report(t, nil, shards()...)
	files[inventorytest.Manifest] = []byte(strings.ReplaceAll(string(files[inventorytest.Manifest]), "gs://"+inventorytest.Dest+"/", "gs://user:secret@elsewhere/"))
	serve(t, files)
	if _, _, err := run(t, source, Options{}); err == nil || !strings.Contains(err.Error(), "is in another bucket") || strings.Contains(err.Error(), "secret") {
		t.Errorf("shards of another bucket: %v", err)
	}

	files = inventorytest.Report(t, nil, shards()...)
	delete(files, inventorytest.Dir+"6b1f_2026-12-01T01:51_1.parquet")
	serve(t, files)
	if _, _, err := run(t, source, Options{}); err == nil || !strings.Contains(err.Error(), "_1.parquet") {
		t.Errorf("a missing shard: %v", err)
	}
}

// TestCorruptFooter: a local report with a shard that is no Parquet file is
// refused, its report still saying the bytes of all the shards.
func TestCorruptFooter(t *testing.T) {
	files, want := inventorytest.Report(t, nil, shards()...), int64(0)
	for name, b := range files {
		if !strings.HasSuffix(name, ".parquet") {
			continue
		}
		want += int64(len(b))
		if strings.HasSuffix(name, "_1.parquet") {
			copy(b[len(b)-4:], "none")
		}
	}
	if _, rep, err := run(t, inventorytest.Local(t, files), Options{}); err == nil || !strings.Contains(err.Error(), "_1.parquet") || rep.InputBytes != want {
		t.Errorf("%v, %d input bytes, want %d", err, rep.InputBytes, want)
	}
}

// TestImportRefused: rows no dataset of the bucket can hold, and a report
// without the rows its manifest says, publish nothing.
func TestImportRefused(t *testing.T) { eachMode(t, testImportRefused) }

func testImportRefused(t *testing.T, mode string) {
	object := inventorytest.Object
	with := func(set func(r *inventorytest.Row)) []inventorytest.Row {
		r := object("bad", 9)
		set(&r)
		return []inventorytest.Row{object("a", 1), r}
	}
	for name, c := range map[string]struct {
		rows []inventorytest.Row
		edit func(m, config map[string]any)
		want string
	}{
		"two live rows":     {rows: []inventorytest.Row{object("a", 1), object("a", 2)}, want: `object "a" has two live generations`},
		"another bucket":    {rows: with(func(r *inventorytest.Row) { r.Bucket = new("other") }), want: `object "bad": of bucket "other"`},
		"no bucket":         {rows: with(func(r *inventorytest.Row) { r.Bucket = nil }), want: `object "bad": of bucket ""`},
		"no name":           {rows: with(func(r *inventorytest.Row) { r.Name = nil }), want: "malformed inventory entry: empty key"},
		"a long name":       {rows: with(func(r *inventorytest.Row) { r.Name = new(strings.Repeat("k", 1025)) }), want: "malformed inventory entry: key of 1025 bytes"},
		"no size":           {rows: with(func(r *inventorytest.Row) { r.Size = nil }), want: `object "bad": no size`},
		"no generation":     {rows: with(func(r *inventorytest.Row) { r.Generation = nil }), want: `object "bad": no generation`},
		"no updated":        {rows: with(func(r *inventorytest.Row) { r.Updated = nil }), want: `object "bad": no updated`},
		"a size over int64": {rows: with(func(r *inventorytest.Row) { r.Size = new(uint64(1 << 63)) }), want: "9223372036854775808 is past int64"},
		"fewer rows": {rows: []inventorytest.Row{object("a", 1)}, edit: func(m, _ map[string]any) { m["recordsProcessed"] = "2" },
			want: "recordsProcessed is 2, the report's files have 1 rows"},
	} {
		t.Run(name, func(t *testing.T) {
			dir, rep, err := run(t, inventorytest.Local(t, inventorytest.Report(t, c.edit, c.rows[:1], c.rows[1:])), Options{Mode: mode})
			if name == "two live rows" && rep.Counts.RowsEmitted != 2 {
				t.Errorf("counts %+v, want the rows read until it failed", rep.Counts)
			}
			if err == nil || !strings.Contains(err.Error(), c.want) {
				t.Errorf("%v, want %q", err, c.want)
			}
			if dataset.Committed(dir) {
				t.Error("a dataset was published")
			}
		})
	}
}

// TestManifestRefused: a manifest this version does not read, or whose
// report the import cannot use, is refused by what it lacks.
func TestManifestRefused(t *testing.T) {
	without := func(field string) func(m, config map[string]any) {
		return func(_, config map[string]any) {
			config["metadataFields"] = slices.DeleteFunc(config["metadataFields"].([]string), func(f string) bool { return f == field })
		}
	}
	cases := map[string]struct {
		edit func(m, config map[string]any)
		want string
	}{
		"snake_case": {func(m, _ map[string]any) {
			clear(m)
			m["records_processed"], m["report_shards_file_names"] = "6", []string{"gs://reports/x.parquet"}
		}, "not one this version reads"},
		"no bucket": {func(_, config map[string]any) { delete(config, "storageFilters") }, "storageFilters.bucket"},
		"CSV": {func(m, _ map[string]any) {
			c := m["reportConfig"].(map[string]any)
			delete(c, "parquetOptions")
			c["csvOptions"] = map[string]any{"headerRequired": true}
		}, "not in Parquet"},
		"shard count": {func(m, _ map[string]any) { m["shardsCount"] = "3" }, "shardsCount is 3, reportNames has 2"},
	}
	for _, f := range needed {
		cases["no "+f] = struct {
			edit func(m, config map[string]any)
			want string
		}{without(f), "the report has no " + f + " field"}
	}
	for name, c := range cases {
		t.Run(name, func(t *testing.T) {
			b := inventorytest.Report(t, c.edit, shards()...)[inventorytest.Manifest]
			if _, err := parseManifest(b, "m"); err == nil || !strings.Contains(err.Error(), c.want) {
				t.Errorf("%v, want %q", err, c.want)
			}
		})
	}
	t.Run("shard named twice", func(t *testing.T) {
		for _, dir := range []string{"", "elsewhere/"} { // shards are found beside the manifest by their last element
			files := inventorytest.Report(t, func(m, _ map[string]any) {
				names := m["reportNames"].([]string)
				names[0] = strings.Replace(names[1], "logs/", dir+"logs/", 1)
			}, shards()[1][:1], shards()[1][1:2])
			if _, err := load(context.Background(), inventorytest.Local(t, files), "", nil); err == nil || !strings.Contains(err.Error(), "it names the shard ") {
				t.Errorf("%q: %v", dir, err)
			}
		}
	})
	t.Run("missing shard", func(t *testing.T) {
		files := inventorytest.Report(t, nil, shards()...)
		delete(files, inventorytest.Dir+"6b1f_2026-12-01T01:51_1.parquet")
		if _, err := load(context.Background(), inventorytest.Local(t, files), "", nil); !errors.Is(err, os.ErrNotExist) || !strings.Contains(err.Error(), "a shard is not beside it") {
			t.Errorf("%v", err)
		}
	})
}

// TestShardNotRegular: a local shard that is a link, or no file at all, is
// refused before it is opened.
func TestShardNotRegular(t *testing.T) {
	manifest := inventorytest.Local(t, inventorytest.Report(t, nil, shards()...))
	found, err := filepath.Glob(filepath.Join(filepath.Dir(manifest), "*_1.parquet"))
	if err != nil || len(found) != 1 {
		t.Fatal(found, err)
	}
	if err := errors.Join(os.Remove(found[0]), os.Mkdir(found[0], 0o755)); err != nil {
		t.Fatal(err)
	}
	if _, err := load(context.Background(), manifest, "", nil); err == nil || !strings.Contains(err.Error(), "_1.parquet is not a regular file") {
		t.Errorf("%v", err)
	}
}

// TestLocalNames: errors and progress name a local report's shards by their
// files, not by the manifest's URIs, which may hold user information.
func TestLocalNames(t *testing.T) {
	secret := func(m, _ map[string]any) {
		names := m["reportNames"].([]string)
		for i := range names {
			names[i] = strings.Replace(names[i], "gs://", "gs://user:secret@", 1)
		}
	}
	unsorted := shards()
	slices.Reverse(unsorted[1])
	var log strings.Builder
	if _, _, err := run(t, inventorytest.Local(t, inventorytest.Report(t, secret, unsorted...)),
		Options{Common: importer.Common{Log: func(s string) { log.WriteString(s + "\n") }}}); err != nil {
		t.Fatal(err)
	}
	bad := shards()
	bad[1][0].Bucket = new("other")
	_, _, err := run(t, inventorytest.Local(t, inventorytest.Report(t, secret, bad...)), Options{})
	if err == nil {
		t.Fatal("a row of another bucket was imported")
	}
	for what, got := range map[string]string{"progress": log.String(), "error": err.Error()} {
		if !strings.Contains(got, ".parquet") || strings.Contains(got, "secret") {
			t.Errorf("%s: %s", what, got)
		}
	}
}

// TestUpdatedAtEpoch: an updated of the epoch itself is a time, not a
// missing one.
func TestUpdatedAtEpoch(t *testing.T) { eachMode(t, testUpdatedAtEpoch) }

func testUpdatedAtEpoch(t *testing.T, mode string) {
	o := inventorytest.Object("a", 1)
	o.Updated = new(time.Unix(0, 0).UTC())
	dir, _, err := run(t, inventorytest.Local(t, inventorytest.Report(t, nil, []inventorytest.Row{o})), Options{Mode: mode})
	if err != nil {
		t.Fatal(err)
	}
	s, _ := gcsobject.NewSchema(false, nil)
	importertest.SameRows(t, importertest.Scan(t, dir, s.Specs()[1:3]), []string{"a size=5 last_modified=1970-01-01T00:00:00Z"})
}

// TestUnsortedShard: shards that are not sorted are read again and put in
// order, their rows counted once.
func TestUnsortedShard(t *testing.T) {
	s := shards()
	slices.Reverse(s[1])
	dir, rep, err := run(t, inventorytest.Local(t, inventorytest.Report(t, nil, s...)), Options{})
	if err != nil {
		t.Fatal(err)
	}
	importertest.SameRows(t, importertest.Scan(t, dir, nil), []string{"a", privateUse, emoji, "b", "logs/hello"})
	if want := (Counts{RowsRead: 6, NoncurrentSkipped: 1, RowsEmitted: 5}); rep.Counts != want || rep.Stream.SortedInMemory != 2 {
		t.Errorf("%+v, stream %+v", rep.Counts, rep.Stream)
	}
}

// TestKeyColumn: a shard's own column named key, as the files duckdb sorts
// have the names in, is not the name.
func TestKeyColumn(t *testing.T) { eachMode(t, testKeyColumn) }

func testKeyColumn(t *testing.T, mode string) {
	type keyed struct {
		inventorytest.Row
		Key string `parquet:"key"`
	}
	files := inventorytest.Report(t, nil, []inventorytest.Row{inventorytest.Object("a", 1)})
	var b bytes.Buffer
	if err := parquet.Write(&b, []keyed{{inventorytest.Object("a", 1), "z"}}); err != nil {
		t.Fatal(err)
	}
	files[inventorytest.Dir+"6b1f_2026-12-01T01:51_0.parquet"] = b.Bytes()
	dir, _, err := run(t, inventorytest.Local(t, files), Options{Mode: mode})
	if err != nil {
		t.Fatal(err)
	}
	importertest.SameRows(t, importertest.Scan(t, dir, nil), []string{"a"})
}

// TestSeedFrom: a dataset of the bucket gives the range path its key ranges;
// one of another bucket is refused.
func TestSeedFrom(t *testing.T) {
	manifest := inventorytest.Local(t, inventorytest.Report(t, nil, shards()...))
	prior, first, err := run(t, manifest, Options{})
	if err != nil {
		t.Fatal(err)
	}
	dir, rep, err := run(t, manifest, Options{Mode: sorted.ModeRange, SeedFrom: prior})
	if err != nil {
		t.Fatal(err)
	}
	importertest.SameRows(t, importertest.Scan(t, dir, nil), []string{"a", privateUse, emoji, "b", "logs/hello"})
	if rep.Range.SplitterSource != sorted.SplitterSeed || rep.ModeRequested != sorted.ModeRange || rep.Fallback != "" || first.ModeRequested != sorted.ModeAuto {
		t.Errorf("%+v, %+v; the first: %+v", rep.Conversion, rep.Range, first)
	}
	files := inventorytest.Report(t, func(_, config map[string]any) { config["storageFilters"] = map[string]any{"bucket": "media"} }, nil)
	if _, _, err := run(t, inventorytest.Local(t, files), Options{SeedFrom: prior}); err == nil || !strings.Contains(err.Error(), "--seed-from "+prior+": the dataset lists") {
		t.Errorf("another bucket's: %v", err)
	}
}

// TestColumnsRefused: a shard without a column the manifest declares, or with
// one of another type than the first shard's, is refused, also one of no
// rows: without timeDeleted a noncurrent generation would pass as live.
func TestColumnsRefused(t *testing.T) { eachMode(t, testColumnsRefused) }

func testColumnsRefused(t *testing.T, mode string) {
	for field, c := range map[string]struct {
		node parquet.Node // nil: no such column
		want string
	}{
		gcsobject.TimeDeleted: {want: "no timeDeleted column"},
		"bucket":              {want: "no bucket column"},
		"etag":                {want: "no etag column"},
		"size":                {parquet.Optional(parquet.Decimal(2, 10, parquet.Int64Type)), "column size: type DECIMAL(10,2) is not an integer"},
	} {
		g := parquet.Group{}
		for _, f := range parquet.SchemaOf(inventorytest.Row{}).Fields() {
			g[f.Name()] = f
		}
		if delete(g, field); c.node != nil {
			g[field] = c.node
		}
		var b bytes.Buffer
		if err := parquet.NewWriter(&b, parquet.NewSchema("report", g)).Close(); err != nil {
			t.Fatal(err)
		}
		files := inventorytest.Report(t, nil, nil, shards()[1]) // which lists the last first
		files[inventorytest.Dir+"6b1f_2026-12-01T01:51_0.parquet"] = b.Bytes()
		dir, _, err := run(t, inventorytest.Local(t, files), Options{Mode: mode})
		if mode == sorted.ModeRange { // which reads the shards together
			c.want = "_0.parquet: column " + field + " is "
		}
		if err == nil || !strings.Contains(err.Error(), c.want) || dataset.Committed(dir) {
			t.Errorf("%s: %v, want %q", field, err, c.want)
		}
	}
}

// TestNegativeSize: no report's own type has one; a signed column can.
func TestNegativeSize(t *testing.T) { eachMode(t, testNegativeSize) }

func testNegativeSize(t *testing.T, mode string) {
	g := parquet.Group{}
	for _, f := range parquet.SchemaOf(inventorytest.Row{}).Fields() {
		g[f.Name()] = f
	}
	g["size"] = parquet.Optional(parquet.Int(64))
	var b bytes.Buffer
	w := parquet.NewWriter(&b, parquet.NewSchema("report", g))
	at := time.Date(2026, 11, 20, 0, 0, 0, 0, time.UTC)
	if err := errors.Join(w.Write(map[string]any{"bucket": "logs", "name": "bad", "size": int64(-1), "generation": int64(1), "updated": at}), w.Close()); err != nil {
		t.Fatal(err)
	}
	files := inventorytest.Report(t, nil, shards()[1][:1])
	files[inventorytest.Dir+"6b1f_2026-12-01T01:51_0.parquet"] = b.Bytes()
	dir, _, err := run(t, inventorytest.Local(t, files), Options{Mode: mode})
	if err == nil || !strings.Contains(err.Error(), `object "bad": size -1`) || dataset.Committed(dir) {
		t.Error(err)
	}
}

// TestOptionalFields: a report without the fields the dataset can lack has
// their columns null, and no extra column.
func TestOptionalFields(t *testing.T) {
	manifest := inventorytest.Local(t, inventorytest.Report(t, func(_, config map[string]any) { config["metadataFields"] = needed }, shards()...))
	dir, rep, err := run(t, manifest, Options{})
	if err != nil {
		t.Fatal(err)
	}
	s, _ := gcsobject.NewSchema(false, nil)
	rows := importertest.Scan(t, dir, s.Specs()[1:])
	if want := "a size=5 last_modified=2026-11-06T01:02:03.456Z generation=10"; rows[0] != want || len(rep.ExtraColumns) != 0 {
		t.Errorf("row %q, want %q; extra columns %q", rows[0], want, rep.ExtraColumns)
	}
}

// TestPreflightFirst: an OUT that cannot be written is refused before the
// source is read.
func TestPreflightFirst(t *testing.T) {
	out := t.TempDir()
	if err := os.WriteFile(filepath.Join(out, "mine"), nil, 0o644); err != nil {
		t.Fatal(err)
	}
	_, _, err := run(t, filepath.Join(out, "no_manifest.json"), Options{Common: importer.Common{Destination: importer.Destination{Out: out}}})
	if err == nil || errors.Is(err, os.ErrNotExist) || !strings.Contains(err.Error(), out) {
		t.Fatalf("%v, want OUT refused", err)
	}
}
