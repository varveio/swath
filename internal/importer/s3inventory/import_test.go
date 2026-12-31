// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package s3inventory

import (
	"bytes"
	"compress/gzip"
	"context"
	"crypto/md5"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"net/http/httptest"
	"os"
	"path"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/parquet-go/parquet-go"
	seekparquet "github.com/varveio/seekparquet/go"

	"github.com/varveio/swath/internal/cli"
	"github.com/varveio/swath/internal/dataset"
	"github.com/varveio/swath/internal/faults"
	"github.com/varveio/swath/internal/importer"
	"github.com/varveio/swath/internal/importer/importertest"
	"github.com/varveio/swath/internal/importer/sorted"
	"github.com/varveio/swath/internal/inventory"
	"github.com/varveio/swath/internal/schema"
	"github.com/varveio/swath/internal/source"
	"github.com/varveio/swath/internal/source/s3/client"
	"github.com/varveio/swath/internal/source/s3/s3test"
	"github.com/varveio/swath/objfile/s3/s3fake"
	"github.com/varveio/swath/reader"
	"github.com/varveio/swath/reader/listing"
	"github.com/varveio/swath/reader/view"
)

// The CSV inventories' columns: current objects, and every version with
// the extra fields.
const (
	currentCols  = "Bucket, Key, Size, LastModifiedDate, ETag, StorageClass"
	versionsCols = "Bucket, Key, VersionId, IsLatest, IsDeleteMarker, Size, LastModifiedDate, ETag, StorageClass, IsMultipartUploaded, ReplicationStatus, ObjectLockRetainUntilDate"
)

const testBucket = "src-bucket"

// csvLine is one CSV inventory line, every field quoted as S3 writes it.
func csvLine(fields ...string) string {
	q := make([]string, len(fields))
	for i, f := range fields {
		q[i] = `"` + strings.ReplaceAll(f, `"`, `""`) + `"`
	}
	return strings.Join(q, ",")
}

// cur is a current-objects line for key (raw: as the CSV holds it,
// percent-encoded).
func cur(key string, size int) string {
	return csvLine(testBucket, key, fmt.Sprint(size), "2026-11-30T10:00:00.000Z", `"etag-`+key+`"`, "STANDARD")
}

// ver is a versions line.
func ver(key, vid string, latest, marker bool, size, minute int) string {
	sz := fmt.Sprint(size)
	return csvLine(testBucket, key, vid, fmt.Sprint(latest), fmt.Sprint(marker), sz, fmt.Sprintf("2026-11-30T10:%02d:00.000Z", minute), "etag", "STANDARD", "false", "", "")
}

// writeInventory writes a CSV inventory: a manifest.json in dir and one
// .csv.gz in dir/data per file, its lines as given. It returns dir.
func writeInventory(t *testing.T, dir, cols string, files ...[]string) string {
	t.Helper()
	if err := os.MkdirAll(filepath.Join(dir, "data"), 0o755); err != nil {
		t.Fatal(err)
	}
	type file struct {
		Key  string `json:"key"`
		Size int    `json:"size"`
		MD5  string `json:"MD5checksum"`
	}
	list := []file{} // "files": [] for no files: an empty bucket's report
	for i, lines := range files {
		var b bytes.Buffer
		zw := gzip.NewWriter(&b)
		for _, l := range lines {
			fmt.Fprintln(zw, l)
		}
		if err := zw.Close(); err != nil {
			t.Fatal(err)
		}
		name := fmt.Sprintf("f%03d.csv.gz", i)
		if err := os.WriteFile(filepath.Join(dir, "data", name), b.Bytes(), 0o644); err != nil {
			t.Fatal(err)
		}
		sum := md5.Sum(b.Bytes())
		list = append(list, file{"inv/" + testBucket + "/cfg/data/" + name, b.Len(), hex.EncodeToString(sum[:])})
	}
	m, err := json.Marshal(map[string]any{"sourceBucket": testBucket, "destinationBucket": "arn:aws:s3:::inv", "fileFormat": "CSV",
		"fileSchema": cols, "creationTimestamp": "1764496800000", "files": list})
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "manifest.json"), m, 0o644); err != nil {
		t.Fatal(err)
	}
	return dir
}

// importInto runs an import of src into a fresh directory with o's options.
func importInto(t *testing.T, src string, o Options) (string, *Report, error) {
	t.Helper()
	o.Source = src
	if o.Out == "" {
		o.Out = filepath.Join(t.TempDir(), "out")
	}
	if o.Workers == 0 {
		o.Workers = 4
	}
	o.Common = importertest.Completed(t, o.Common)
	rep, err := Run(context.Background(), o)
	return o.Out, rep, err
}

// row is a dataset row as the public reader decodes it.
type row struct {
	key    string
	values map[string]seekparquet.Value
}

// scan reads the dataset in dir with the public reader, its schema
// checked: every row's key and the named columns.
func scan(t *testing.T, dir string, cols ...string) []row {
	t.Helper()
	ctx := context.Background()
	d, err := reader.OpenDir(ctx, dir, seekparquet.OpenOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	if err := d.CheckSchema(ctx); err != nil {
		t.Fatalf("CheckSchema: %v", err)
	}
	var out []row
	err = d.SeekParquet().Scan(ctx, seekparquet.Query{Columns: cols}, nil, func(b *seekparquet.Batch) error {
		for i := range b.Len() {
			r := b.Row(i)
			v := map[string]seekparquet.Value{}
			for j, c := range r.Columns {
				v[c] = r.Values[j].Clone()
			}
			out = append(out, row{string(r.Key), v})
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	return out
}

func keysOf(rows []row) []string {
	var k []string
	for _, r := range rows {
		k = append(k, r.key)
	}
	return k
}

// noScratch fails when the import left a file in its workspace other than
// the lock a listing leaves too: a run, a spool, a staged file.
func noScratch(t *testing.T, out string) {
	t.Helper()
	err := filepath.WalkDir(filepath.Join(out, dataset.Workspace), func(p string, d os.DirEntry, err error) error {
		if err == nil && !d.IsDir() && d.Name() != "lock" {
			return fmt.Errorf("left in the workspace: %s", p)
		}
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
}

func readManifest(t *testing.T, dir string) map[string]any {
	t.Helper()
	b, err := os.ReadFile(filepath.Join(dir, dataset.ManifestName))
	if err != nil {
		t.Fatal(err)
	}
	var m map[string]any
	if err := json.Unmarshal(b, &m); err != nil {
		t.Fatal(err)
	}
	return m
}

func TestPercentDecode(t *testing.T) {
	for _, c := range []struct {
		in, want string
		bad      bool
	}{
		{in: "plain/key", want: "plain/key"},
		{in: "a+b", want: "a+b"},   // a literal '+' is a '+', not a space
		{in: "a%2Bb", want: "a+b"}, // %2B is '+'
		{in: "a%2bb", want: "a+b"}, // lower-case hex
		{in: "%C3%A9t%C3%A9", want: "été"},
		{in: "%00x", want: "\x00x"},
		{in: "%FF", want: "\xff"}, // decodes; checkKey refuses the invalid UTF-8
		{in: "%GG", bad: true},
		{in: "a%2", bad: true},
		{in: "a%", bad: true},
		{in: "%%41", bad: true},
	} {
		got, err := percentDecode(nil, []byte(c.in))
		switch {
		case c.bad && !errors.Is(err, importer.ErrMalformed):
			t.Errorf("%q: %q, %v; want importer.ErrMalformed", c.in, got, err)
		case !c.bad && (err != nil || string(got) != c.want):
			t.Errorf("%q: %q, %v; want %q", c.in, got, err, c.want)
		}
	}
}

// TestCSVKeys: keys are decoded exactly once, end to end; two spellings
// of one key are one key (a duplicate); a malformed escape, a key that is
// not UTF-8, an empty key or one over 1,024 bytes fails the import.
func TestCSVKeys(t *testing.T) {
	src := writeInventory(t, t.TempDir(), currentCols, []string{cur("a+b", 1), cur("a%20b", 2), cur("a%252F", 3), cur("%C3%A9", 5)})
	out, _, err := importInto(t, src, Options{})
	if err != nil {
		t.Fatal(err)
	}
	if got, want := keysOf(scan(t, out)), []string{"a b", "a%2F", "a+b", "é"}; !slices.Equal(got, want) {
		t.Fatalf("keys %q, want %q", got, want)
	}
	for name, c := range map[string]struct {
		lines []string
		want  error
	}{
		"same key twice": {[]string{cur("a+b", 1), cur("a%2Bb", 2)}, &importer.OrderError{}},
		"malformed":      {[]string{cur("a%GG", 1)}, importer.ErrMalformed},
		"invalid UTF-8":  {[]string{cur("a%FF", 1)}, importer.ErrMalformed},
		"empty key":      {[]string{cur("", 1)}, importer.ErrMalformed},
		"1025-byte key":  {[]string{cur(strings.Repeat("k", MaxKeyBytes+1), 1)}, importer.ErrMalformed},
		"another bucket": {[]string{csvLine("other", "k", "1", "2026-11-30T10:00:00Z", "e", "STANDARD")}, importer.ErrMalformed},
		"field count":    {[]string{csvLine(testBucket, "k", "1")}, importer.ErrMalformed},
		"bad size":       {[]string{csvLine(testBucket, "k", "x", "2026-11-30T10:00:00Z", "e", "STANDARD")}, importer.ErrMalformed},
		"bad time":       {[]string{csvLine(testBucket, "k", "1", "yesterday", "e", "STANDARD")}, importer.ErrMalformed},
	} {
		t.Run(name, func(t *testing.T) {
			src := writeInventory(t, t.TempDir(), currentCols, c.lines)
			out, _, err := importInto(t, src, Options{Mode: sorted.ModeStream})
			var oe *importer.OrderError
			if _, isOrder := c.want.(*importer.OrderError); isOrder && !errors.As(err, &oe) || !isOrder && !errors.Is(err, c.want) {
				t.Fatalf("err %v, want %v", err, c.want)
			}
			if dataset.Committed(out) {
				t.Fatal("a failed import committed a dataset")
			}
		})
	}
	if len(strings.Repeat("k", MaxKeyBytes)) != 1024 {
		t.Fatal("MaxKeyBytes")
	}
}

// TestOrderer: current objects take strictly ascending keys; versions take
// a key's rows together in any order, and put them in S3's order.
func TestOrderer(t *testing.T) {
	collect := func(versions bool, rows ...Row) ([]Row, error) {
		var got []Row
		im := &job{schema: &schema.Schema[Object]{Info: schema.Info{Groups: versions}}}
		o := im.newOrder(func(r []Row) error { got = append(got, r...); return nil })
		for _, r := range rows {
			if err := o.Add([]Row{r}); err != nil {
				return got, err
			}
		}
		return got, o.Flush()
	}
	k := func(key string) Row { return Row{Key: key} }
	v := func(key, id string, latest bool, mtime int64) Row {
		return Row{Key: key, Data: Object{VersionID: id, IsLatest: latest, Mtime: mtime, HasMtime: true}}
	}
	var oe *importer.OrderError
	if _, err := collect(false, k("a"), k("b"), k("b")); !errors.As(err, &oe) || !oe.Repeat || !errors.Is(err, importer.ErrMalformed) {
		t.Fatalf("current, a repeated key: %v", err)
	}
	if _, err := collect(false, k("b"), k("a")); !errors.As(err, &oe) || oe.Repeat {
		t.Fatalf("current, a descent: %v", err)
	}
	if _, err := collect(false, k("a\xff"), k("ab")); !errors.As(err, &oe) {
		t.Fatalf("current, keys compare as unsigned bytes: %v", err)
	}
	if _, err := collect(true, v("b", "1", true, 1), v("a", "2", true, 1)); !errors.As(err, &oe) {
		t.Fatalf("versions, a descent: %v", err)
	}
	if _, err := collect(true, v("a", "x", false, 1), v("a", "x", true, 2)); !errors.Is(err, importer.ErrDuplicateVersion) {
		t.Fatalf("versions, one ID twice: %v", err)
	}
	got, err := collect(true, v("a", "old", false, 1), v("a", "null", false, 5), v("a", "new", true, 9), v("b", "1", true, 1))
	if err != nil {
		t.Fatal(err)
	}
	var ids []string
	for _, r := range got {
		ids = append(ids, r.Key+"/"+r.Data.VersionID)
	}
	if want := []string{"a/new", "a/null", "a/old", "b/1"}; !slices.Equal(ids, want) {
		t.Fatalf("versions %q, want %q", ids, want)
	}
}

// TestImportCurrent: a current-objects import of an inventory of every
// version keeps each key's latest version that is not a delete marker,
// with the schema's columns typed (the null owner and checksum type
// included), the ETag's quotes stripped (an empty one null), times in
// microseconds, the extra columns the inventory has, and a manifest that
// records the report it came from and no listing time.
func TestImportCurrent(t *testing.T) {
	cols := versionsCols + ", EncryptionStatus"
	line := func(key, vid string, latest, marker bool, size, etag, retain string) string {
		return csvLine(testBucket, key, vid, fmt.Sprint(latest), fmt.Sprint(marker), size, "2026-11-30T10:00:00.123456Z", etag, "STANDARD", "true", "COMPLETED", retain, "SSE-S3")
	}
	src := writeInventory(t, t.TempDir(), cols, []string{
		line("a", "v2", true, false, "10", `"abc"`, "2027-01-01T00:00:00Z"),
		line("a", "v1", false, false, "9", `"old"`, ""),
		line("b", "m", true, true, "", "", ""), // deleted: its latest is a delete marker
		line("b", "v0", false, false, "3", `"b"`, ""),
		line("c", "null", true, false, "0", "", ""), // an empty ETag is null
	})
	out, rep, err := importInto(t, src, Options{})
	if err != nil {
		t.Fatal(err)
	}
	rows := scan(t, out, "size", "last_modified", "etag", "storage_class", "owner_id", "owner_display_name", "checksum_algorithm", "checksum_type",
		"is_multipart_uploaded", "replication_status", "encryption_status", "object_lock_retain_until_date")
	if got := keysOf(rows); !slices.Equal(got, []string{"a", "c"}) {
		t.Fatalf("keys %q", got)
	}
	a, c := rows[0].values, rows[1].values
	mtime := time.Date(2026, 11, 30, 10, 0, 0, 123456000, time.UTC).UnixMicro()
	retain := time.Date(2027, 1, 1, 0, 0, 0, 0, time.UTC).UnixMicro()
	switch {
	case a["size"].Int64() != 10, a["last_modified"].Int64() != mtime, a["etag"].String() != "abc", a["storage_class"].String() != "STANDARD":
		t.Fatalf("a: %v", a)
	case !a["owner_id"].IsNull(), !a["owner_display_name"].IsNull(), !a["checksum_algorithm"].IsNull(), !a["checksum_type"].IsNull():
		t.Fatalf("a: the columns an inventory has no field for are not null: %v", a)
	case !a["is_multipart_uploaded"].Boolean(), a["replication_status"].String() != "COMPLETED", a["encryption_status"].String() != "SSE-S3",
		a["object_lock_retain_until_date"].Int64() != retain:
		t.Fatalf("a's extra columns: %v", a)
	case !c["etag"].IsNull(), c["size"].Int64() != 0, !c["object_lock_retain_until_date"].IsNull():
		t.Fatalf("c: %v", c)
	}
	if want := []string{"is_multipart_uploaded", "replication_status", "encryption_status", "object_lock_retain_until_date"}; !slices.Equal(rep.ExtraColumns, want) {
		t.Fatalf("extra columns %q, want %q", rep.ExtraColumns, want)
	}
	if rep.SchemaID != string(reader.S3ObjectsV1) || rep.Rows != 2 || rep.ModeUsed != sorted.ModeStream || rep.Cuts != "written" {
		t.Fatalf("report %+v", rep)
	}
	m := readManifest(t, out)
	x := m["extensions"].(map[string]any)["swath"].(map[string]any)
	cov := x["coverage"].(map[string]any)
	origin := x["origin"].(map[string]any)
	stated, _ := x["source_time"].(map[string]any)
	switch {
	case cov["complete"] != true, cov["stop_reason"] != "end_of_scope", cov["listing_started_at"] != nil, cov["listing_finished_at"] != nil:
		t.Fatalf("coverage %v", cov)
	case origin["kind"] != "s3-inventory", origin["format"] != "CSV", origin["source_files"] != float64(1), origin["creation_timestamp"] != "2025-11-30T10:00:00Z":
		t.Fatalf("origin %v", origin)
	case !maps.Equal(stated, map[string]any{"basis": "report", "at": "2025-11-30T10:00:00.000000Z"}), cov["consistency"] != "eventual":
		t.Fatalf("source_time %v, consistency %v", x["source_time"], cov["consistency"])
	case x["source"].(map[string]any)["uri"] != "s3://"+testBucket, x["committed_object_bytes"] != float64(10):
		t.Fatalf("manifest %v", x)
	}
	if _, err := os.Stat(filepath.Join(out, dataset.CutsName)); err != nil {
		t.Fatalf("cuts.txt: %v", err)
	}
	noScratch(t, out)
}

// TestReportTime: the time a report states is the dataset's source_time,
// read back through the reader; a report that states none leaves it
// unknown, and a value no manifest can hold as a time fails the import.
func TestReportTime(t *testing.T) {
	for _, tc := range []struct {
		name, stated string // the creationTimestamp member, "" for none
		want         time.Time
		refused      bool
	}{
		{"stated", `, "creationTimestamp": "1764496800123"`, time.Date(2025, 11, 30, 10, 0, 0, 123000000, time.UTC), false},
		{"absent", ``, time.Time{}, false},
		{"the last a manifest holds", `, "creationTimestamp": "253402300799999"`, time.Date(9999, 12, 31, 23, 59, 59, 999000000, time.UTC), false},
		{"past year 9999", `, "creationTimestamp": "253402300800000"`, time.Time{}, true},
		{"microseconds", `, "creationTimestamp": "1764496800000000"`, time.Time{}, true},
		{"negative", `, "creationTimestamp": "-1"`, time.Time{}, true},
		{"Go's zero time", `, "creationTimestamp": "-62135596800000"`, time.Time{}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			src := t.TempDir()
			b := `{"sourceBucket": "` + testBucket + `", "fileFormat": "CSV", "fileSchema": "` + currentCols + `", "files": []` + tc.stated + `}`
			if err := os.WriteFile(filepath.Join(src, "manifest.json"), []byte(b), 0o644); err != nil {
				t.Fatal(err)
			}
			out, _, err := importInto(t, src, Options{})
			if tc.refused {
				if err == nil || !strings.Contains(err.Error(), "is not a time in milliseconds") {
					t.Fatalf("%v, want a refused creationTimestamp", err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			ds, err := reader.OpenDir(context.Background(), out, seekparquet.OpenOptions{})
			if err != nil {
				t.Fatal(err)
			}
			defer ds.Close()
			inv, err := view.Open(ds)
			if err != nil {
				t.Fatal(err)
			}
			if r, err := inv.Lookup(context.Background(), []byte("new")); err != nil || r.State != listing.LookupUnknown {
				t.Fatalf("a key the report lacks: %+v, %v; want unknown", r, err)
			}
			m := ds.Metadata()
			if c := m.Coverage.Consistency; c == nil || *c != "eventual" {
				t.Fatalf("consistency %v", c)
			}
			st := m.SourceTime
			if tc.want.IsZero() {
				if st != nil {
					t.Fatalf("source_time %+v, want none", st)
				}
				return
			}
			if st == nil || st.Basis == nil || *st.Basis != "report" || st.At == nil || !st.At.Equal(tc.want) {
				t.Fatalf("source_time %+v, want report at %s", st, tc.want)
			}
		})
	}
}

// TestImportVersions: every version and delete marker, in S3's order
// within a key whatever the inventory's; the version ID "null" kept; a
// delete marker's size, ETag, storage class and checksum algorithm null
// whatever the inventory says; and a key's
// versions never split across parts, however small they are.
func TestImportVersions(t *testing.T) {
	var lines []string
	lines = append(lines, ver("a", "null", false, false, 1, 1), ver("a", "va2", true, false, 2, 3), ver("a", "dm", false, true, 0, 2))
	for i := range 40 { // a key with many versions, to be cut inside it if anything is
		lines = append(lines, ver("m", fmt.Sprintf("v%02d", i), i == 39, false, i+1, i))
	}
	lines = append(lines, ver("z", "dz", true, true, 0, 1))
	for i := range lines {
		lines[i] += `,"CRC64NVME"`
	}
	src := writeInventory(t, t.TempDir(), versionsCols+", ChecksumAlgorithm", lines)
	out, rep, err := importInto(t, src, Options{AllVersions: true, Common: importer.Common{PartSize: 1}})
	if err != nil {
		t.Fatal(err)
	}
	content := []string{"size", "etag", "storage_class", "checksum_algorithm", "checksum_type"}
	rows := scan(t, out, append(content, "version_id", "is_latest", "is_delete_marker")...)
	if len(rows) != 44 {
		t.Fatalf("%d rows", len(rows))
	}
	var a []string
	for _, r := range rows[:3] {
		a = append(a, r.values["version_id"].String())
	}
	if want := []string{"va2", "dm", "null"}; !slices.Equal(a, want) {
		t.Fatalf("a's versions %q, want %q (latest, then newest first)", a, want)
	}
	for _, r := range rows {
		marker := r.values["is_delete_marker"].Boolean()
		if want := r.values["version_id"].String()[0] == 'd'; marker != want {
			t.Errorf("%s: a delete marker %v", r.values["version_id"], marker)
		}
		for _, col := range content {
			// checksum_type is in no inventory.
			if null := r.values[col].IsNull(); null != (marker || col == "checksum_type") {
				t.Errorf("%s of %s %s (a delete marker: %v): %v", col, r.key, r.values["version_id"], marker, r.values[col])
			}
		}
	}
	if rows[3].values["version_id"].String() != "v39" || !rows[3].values["is_latest"].Boolean() {
		t.Fatalf("m's first row %v", rows[3].values)
	}
	if rep.Parts < 3 {
		t.Fatalf("%d parts: the part size did not cut", rep.Parts)
	}
	m := readManifest(t, out)
	parts := m["parts"].([]any)
	key := func(p any, name string) string {
		b, err := base64.StdEncoding.DecodeString(p.(map[string]any)[name+"_base64"].(string))
		if err != nil {
			t.Fatal(err)
		}
		return string(b)
	}
	for i := 1; i < len(parts); i++ {
		prev, next := parts[i-1], parts[i]
		if !(key(prev, "max_key") < key(next, "min_key")) {
			t.Fatalf("parts %d and %d share a key: %v, %v", i-1, i, prev, next)
		}
	}
	if x := m["extensions"].(map[string]any)["swath"].(map[string]any); x["committed_object_bytes"] != float64(3+40*41/2) {
		t.Fatalf("committed_object_bytes %v", x["committed_object_bytes"])
	}
	// Without the version columns there is nothing to import.
	if _, _, err := importInto(t, writeInventory(t, t.TempDir(), currentCols, []string{cur("a", 1)}), Options{AllVersions: true}); !errors.Is(err, errNoVersions) {
		t.Fatalf("--all-versions of current objects: %v", err)
	}
	// A versions import needs both flags.
	bad := csvLine(testBucket, "k", "v", "", "false", "1", "2026-11-30T10:00:00Z", "e", "STANDARD", "false", "", "")
	if _, _, err := importInto(t, writeInventory(t, t.TempDir(), versionsCols, []string{bad}), Options{AllVersions: true}); !errors.Is(err, importer.ErrMalformed) {
		t.Fatalf("a null is_latest: %v", err)
	}
}

// TestStreamRepair: the stream path repairs local disorder: (a) a file out
// of order is sorted in memory; (b) two files overlapping at their seam
// are merged; (c) two files splitting a key's versions are merged; each
// output in order, as the same rows sorted.
func TestStreamRepair(t *testing.T) {
	t.Run("a file out of order", func(t *testing.T) {
		src := writeInventory(t, t.TempDir(), currentCols, []string{cur("a", 1), cur("b", 1)}, []string{cur("d", 1), cur("c", 1), cur("e", 1)})
		out, rep, err := importInto(t, src, Options{Mode: sorted.ModeStream})
		if err != nil {
			t.Fatal(err)
		}
		if got := keysOf(scan(t, out)); !slices.Equal(got, []string{"a", "b", "c", "d", "e"}) {
			t.Fatalf("keys %q", got)
		}
		if rep.Stream.SortedInMemory != 1 || rep.Stream.Clusters != 0 {
			t.Fatalf("stream %+v", rep.Stream)
		}
	})
	t.Run("files overlapping at a seam", func(t *testing.T) {
		src := writeInventory(t, t.TempDir(), currentCols, []string{cur("a", 1), cur("c", 1), cur("e", 1)}, []string{cur("d", 1), cur("f", 1)}, []string{cur("x", 1)})
		out, rep, err := importInto(t, src, Options{Mode: sorted.ModeStream})
		if err != nil {
			t.Fatal(err)
		}
		if got := keysOf(scan(t, out)); !slices.Equal(got, []string{"a", "c", "d", "e", "f", "x"}) {
			t.Fatalf("keys %q", got)
		}
		if rep.Stream.SortedInMemory != 0 || rep.Stream.Clusters != 1 || rep.Stream.MergedRuns != 2 || rep.Stream.Runs != 2 {
			t.Fatalf("stream %+v", rep.Stream)
		}
	})
	t.Run("files splitting a key's versions", func(t *testing.T) {
		src := writeInventory(t, t.TempDir(), versionsCols,
			[]string{ver("a", "1", true, false, 1, 1), ver("k", "old", false, false, 1, 1)},
			[]string{ver("k", "new", true, false, 2, 2), ver("z", "1", true, false, 1, 1)})
		out, rep, err := importInto(t, src, Options{Mode: sorted.ModeStream, AllVersions: true})
		if err != nil {
			t.Fatal(err)
		}
		var got []string
		for _, r := range scan(t, out, "version_id") {
			got = append(got, r.key+"/"+r.values["version_id"].String())
		}
		if want := []string{"a/1", "k/new", "k/old", "z/1"}; !slices.Equal(got, want) {
			t.Fatalf("rows %q, want %q", got, want)
		}
		if rep.Stream.Clusters != 1 || rep.Stream.MergedRuns != 2 {
			t.Fatalf("stream %+v", rep.Stream)
		}
	})
	t.Run("a key in two files, current objects", func(t *testing.T) {
		src := writeInventory(t, t.TempDir(), currentCols, []string{cur("a", 1), cur("k", 1)}, []string{cur("k", 2), cur("z", 1)})
		var oe *importer.OrderError
		if _, _, err := importInto(t, src, Options{Mode: sorted.ModeStream}); !errors.As(err, &oe) || !oe.Repeat {
			t.Fatalf("err %v, want a repeated key", err)
		}
	})
}

// interleaved is an inventory of n files, each holding every n-th key:
// every file overlaps every other.
func interleaved(t *testing.T, n, per int) (string, []string) {
	files := make([][]string, n)
	var keys []string
	for i := range n * per {
		k := fmt.Sprintf("key-%05d", i)
		keys = append(keys, k)
		files[i%n] = append(files[i%n], cur(k, i))
	}
	return writeInventory(t, t.TempDir(), currentCols, files...), keys
}

// TestStreamWidespread: files that all overlap are merged, up to a limit;
// past it the stream mode fails, and auto mode sorts by range.
func TestStreamWidespread(t *testing.T) {
	src, keys := interleaved(t, 10, 30)
	out, rep, err := importInto(t, src, Options{})
	if err != nil {
		t.Fatal(err)
	}
	if got := keysOf(scan(t, out)); rep.ModeUsed != sorted.ModeStream || rep.Stream.MergedRuns != 10 || !slices.Equal(got, keys) {
		t.Fatalf("%s, %+v: %d keys, want %d in order", rep.ModeUsed, rep.Stream, len(got), len(keys))
	}

	src, keys = interleaved(t, 103, 3)
	var fb *importer.FallbackError
	out, _, err = importInto(t, src, Options{Mode: sorted.ModeStream})
	if !errors.As(err, &fb) {
		t.Fatalf("stream: %v, want a importer.FallbackError", err)
	}
	if dataset.Committed(out) {
		t.Fatal("the failed stream committed")
	}
	// The range sort fails: what the stream read is still counted.
	broken := filepath.Join(t.TempDir(), "duckdb")
	if err := os.WriteFile(broken, []byte("#!/bin/sh\nif [ \"$1\" = --version ]; then echo v1.5.0; exit 0; fi\nexit 1\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	if _, rep, err = importInto(t, src, Options{DuckDB: broken}); !errors.Is(err, importer.ErrDuckDB) || rep.Counts.RowsRead == nil || *rep.Counts.RowsRead == 0 {
		t.Errorf("a failed range sort: %v, counts %+v", err, rep.Counts)
	}
	bin := importertest.DuckDB(t)
	out, rep, err = importInto(t, src, Options{DuckDB: bin})
	if err != nil {
		t.Fatal(err)
	}
	if rep.ModeUsed != sorted.ModeRange || rep.Fallback == "" || rep.Range == nil || rep.Range.Splitters == 0 || rep.Range.Ranges != rep.Range.Splitters+1 {
		t.Fatalf("report %+v", rep)
	}
	// The rows the stream read before it gave up are not counted again.
	if n := rep.Counts.RowsRead; n == nil || *n != int64(len(keys)) || rep.Summary().Note != "sorted by duckdb: "+rep.Fallback {
		t.Errorf("%v rows read of %d, note %q", n, len(keys), rep.Summary().Note)
	}
	if got := keysOf(scan(t, out)); !slices.Equal(got, keys) {
		t.Fatalf("%d keys, want %d in order", len(got), len(keys))
	}
}

// TestModes: the range mode gives the auto mode's dataset, row for row,
// for versions too.
func TestModes(t *testing.T) {
	bin := importertest.DuckDB(t)
	var lines []string
	for i := range 200 {
		k := fmt.Sprintf("k%03d/%c", (i*37)%100, 'a'+i%3)
		lines = append(lines, ver(k, fmt.Sprintf("v%d", i), i%2 == 0, i%5 == 0, i, i%60))
	}
	// One key, one latest per key: make the flags consistent per key.
	seen := map[string]bool{}
	for i, l := range lines {
		k := fmt.Sprintf("k%03d/%c", (i*37)%100, 'a'+i%3)
		if !seen[k] {
			seen[k] = true
			continue
		}
		lines[i] = strings.Replace(l, `"true"`, `"false"`, 1)
	}
	src := writeInventory(t, t.TempDir(), versionsCols, lines[:70], lines[70:140], lines[140:])
	read := func(out string) []string {
		var s []string
		for _, r := range scan(t, out, "version_id", "is_latest", "is_delete_marker", "size", "last_modified", "etag") {
			s = append(s, fmt.Sprint(r.key, r.values["version_id"], r.values["is_latest"], r.values["is_delete_marker"], r.values["size"], r.values["last_modified"], r.values["etag"]))
		}
		return s
	}
	for _, versions := range []bool{false, true} {
		var want []string
		for _, mode := range []string{sorted.ModeAuto, sorted.ModeRange} {
			out, rep, err := importInto(t, src, Options{Mode: mode, DuckDB: bin, AllVersions: versions})
			if err != nil {
				t.Fatalf("%s (versions %v): %v", mode, versions, err)
			}
			// duckdb leaves the entries out uncounted, for current objects.
			if n := rep.Counts; n.RowsEmitted != rep.Rows || (n.RowsRead == nil) != (mode == sorted.ModeRange && !versions) || n.RowsRead != nil && *n.RowsRead != 200 {
				t.Errorf("%s (versions %v): counts %+v of %d rows", mode, versions, n, rep.Rows)
			}
			got := read(out)
			if want == nil {
				want = got
				continue
			}
			if !slices.Equal(got, want) {
				t.Fatalf("%s (versions %v): %d rows differ from auto's %d", mode, versions, len(got), len(want))
			}
			if rep.ModeUsed != mode {
				t.Fatalf("mode used %s", rep.ModeUsed)
			}
		}
	}
}

// TestCSVMixedCompression: a report's CSV files may be gzipped or plain, each
// read as it is, whatever its name.
func TestCSVMixedCompression(t *testing.T) {
	bin := importertest.DuckDB(t)
	src := writeInventory(t, t.TempDir(), currentCols, []string{cur("a", 1), cur("d", 4)}, nil, []string{cur("c", 3)})
	replaceData(t, src, "f001.csv.gz", []byte(cur("b", 2)+"\n"))
	for _, mode := range sortModes {
		t.Run(mode, func(t *testing.T) {
			out, _, err := importInto(t, src, Options{Mode: mode, DuckDB: bin})
			if err != nil {
				t.Fatal(err)
			}
			var got []string
			for _, r := range scan(t, out, "size") {
				got = append(got, fmt.Sprint(r.key, r.values["size"]))
			}
			if want := []string{"a1", "b2", "c3", "d4"}; !slices.Equal(got, want) {
				t.Errorf("%q, want %q", got, want)
			}
		})
	}
}

// TestCSVMixedHive: duckdb takes no column from a file's directory, which one
// group of a mixed report's files can have and the other not.
func TestCSVMixedHive(t *testing.T) {
	bin := importertest.DuckDB(t)
	dir := writeInventory(t, t.TempDir(), currentCols, []string{cur("a", 1)}, nil)
	replaceData(t, dir, "f001.csv.gz", []byte(cur("b", 2)+"\n"))
	src := filepath.Join(dir, "day=1")
	if err := errors.Join(os.Mkdir(src, 0o755), os.Rename(filepath.Join(dir, "manifest.json"), filepath.Join(src, "manifest.json")),
		os.Rename(filepath.Join(dir, "data", "f000.csv.gz"), filepath.Join(src, "f000.csv.gz"))); err != nil {
		t.Fatal(err)
	}
	out, _, err := importInto(t, src, Options{Mode: sorted.ModeRange, DuckDB: bin})
	if err != nil {
		t.Fatal(err)
	}
	if got := keysOf(scan(t, out)); !slices.Equal(got, []string{"a", "b"}) {
		t.Errorf("%q, want a and b", got)
	}
}

// TestSeedFrom: a dataset's cuts.txt routes a later range import.
func TestSeedFrom(t *testing.T) {
	bin := importertest.DuckDB(t)
	src, keys := interleaved(t, 3, 2000)
	first, rep, err := importInto(t, src, Options{Mode: sorted.ModeStream, Common: importer.Common{PartSize: 4 << 10}})
	if err != nil {
		t.Fatal(err)
	}
	if rep.Cuts != "written" {
		t.Fatalf("cuts %s", rep.Cuts)
	}
	out, rep, err := importInto(t, src, Options{Mode: sorted.ModeRange, DuckDB: bin, SeedFrom: first})
	if err != nil {
		t.Fatal(err)
	}
	// The seed has 7 cuts, fewer than the ranges an import cuts: each is a
	// splitter but its last, the dataset's last key.
	if rep.Range.SplitterSource != "seed" || rep.Range.SeedCutsFile != "read" || rep.Range.Splitters != 6 {
		t.Fatalf("range %+v", rep.Range)
	}
	if got := keysOf(scan(t, out)); !slices.Equal(got, keys) {
		t.Fatal("the seeded import's keys differ")
	}
}

// TestSortOverlapsEncoding: the range path encodes each sorted range
// while the next one sorts. With one sort job, each sort is held at its
// start until the range before it is encoded: the hold engages only if
// the encoders run beside the sorts, and then no sorted file waits on
// scratch (the peak is the one file being sorted) and the sorted range's
// spool files are gone.
func TestSortOverlapsEncoding(t *testing.T) {
	bin := importertest.DuckDB(t)
	src, keys := interleaved(t, 3, 2000)
	scratch := t.TempDir()
	encoded := make(chan struct{}, sorted.MaxRanges)
	var sorts int // the sorts started, one after another (one sort job)
	var problems []string
	defer faults.Set(func(p string) error {
		switch p {
		case "import-encoded":
			encoded <- struct{}{}
		case "import-sort":
			sorts++
			if sorts == 1 {
				return nil
			}
			select {
			case <-encoded:
			case <-time.After(30 * time.Second):
				problems = append(problems, fmt.Sprintf("sort %d started before range %d was encoded", sorts, sorts-2))
				return nil
			}
			work := filepath.Join(scratch, "swath-import-*")
			if m, _ := filepath.Glob(filepath.Join(work, "sorted-*.parquet")); len(m) > 0 {
				problems = append(problems, fmt.Sprintf("sort %d: sorted files wait on scratch: %q", sorts, m))
			}
			if m, _ := filepath.Glob(filepath.Join(work, "spool", fmt.Sprintf("bucket_id=%d", sorts-2), "*")); len(m) > 0 {
				problems = append(problems, fmt.Sprintf("sort %d: range %d is sorted, its spool files are left: %q", sorts, sorts-2, m))
			}
		}
		return nil
	})()
	out, rep, err := importInto(t, src, Options{Mode: sorted.ModeRange, DuckDB: bin, Common: importer.Common{Destination: importer.Destination{WorkDir: scratch}, Workers: 2}})
	if err != nil {
		t.Fatal(err)
	}
	if rep.Range.Ranges < 2 || rep.Range.SortJobs != 1 || sorts != rep.Range.Ranges {
		t.Fatalf("range %+v, %d sorts; want its ranges sorted by one job, one after another", rep.Range, sorts)
	}
	if len(problems) > 0 {
		t.Fatal(strings.Join(problems, "\n"))
	}
	if got := keysOf(scan(t, out)); !slices.Equal(got, keys) {
		t.Fatal("the keys differ")
	}
}

// pqEntry is a Parquet inventory's row, as S3 Inventory names and types
// its columns.
type pqEntry struct {
	Bucket       string  `parquet:"bucket"`
	Key          string  `parquet:"key"`
	Size         *int64  `parquet:"size,optional"`
	LastModified *int64  `parquet:"last_modified_date,optional,timestamp(millisecond)"`
	ETag         *string `parquet:"e_tag,optional"`
	StorageClass *string `parquet:"storage_class,optional"`
	Intelligent  *string `parquet:"intelligent_tiering_access_tier,optional"`
}

const pqSchema = "message s3.inventory { required binary bucket (STRING); required binary key (STRING); optional int64 size; " +
	"optional int64 last_modified_date (TIMESTAMP(MILLIS,true)); optional binary e_tag (STRING); optional binary storage_class (STRING); " +
	"optional binary intelligent_tiering_access_tier (STRING); }"

// writeParquetInventory writes a Parquet inventory of the files' keys.
func writeParquetInventory(t *testing.T, dir string, files ...[]string) string {
	t.Helper()
	if err := os.MkdirAll(filepath.Join(dir, "data"), 0o755); err != nil {
		t.Fatal(err)
	}
	var list []map[string]any
	for i, keys := range files {
		var b bytes.Buffer
		w := parquet.NewGenericWriter[pqEntry](&b)
		for j, k := range keys {
			size, ms, etag, class := int64(j+1), int64(1764496800123), `"e`+k+`"`, "INTELLIGENT_TIERING"
			tier := "FREQUENT"
			if _, err := w.Write([]pqEntry{{testBucket, k, &size, &ms, &etag, &class, &tier}}); err != nil {
				t.Fatal(err)
			}
		}
		if err := w.Close(); err != nil {
			t.Fatal(err)
		}
		name := fmt.Sprintf("f%03d.parquet", i)
		if err := os.WriteFile(filepath.Join(dir, "data", name), b.Bytes(), 0o644); err != nil {
			t.Fatal(err)
		}
		list = append(list, map[string]any{"key": "inv/data/" + name, "size": b.Len()})
	}
	m, _ := json.Marshal(map[string]any{"sourceBucket": testBucket, "fileFormat": "Parquet", "fileSchema": pqSchema, "files": list})
	if err := os.WriteFile(filepath.Join(dir, "manifest.json"), m, 0o644); err != nil {
		t.Fatal(err)
	}
	return dir
}

// TestImportParquet: a Parquet inventory streams natively, its millisecond
// times as microseconds, its footers' key ranges planned; files whose
// footers show them overlapping are merged.
func TestImportParquet(t *testing.T) {
	src := writeParquetInventory(t, t.TempDir(), []string{"a", "b", "d"}, []string{"c", "e"}, []string{"x", "y"})
	out, rep, err := importInto(t, src, Options{})
	if err != nil {
		t.Fatal(err)
	}
	rows := scan(t, out, "size", "last_modified", "etag", "storage_class", "intelligent_tiering_access_tier")
	if got := keysOf(rows); !slices.Equal(got, []string{"a", "b", "c", "d", "e", "x", "y"}) {
		t.Fatalf("keys %q", got)
	}
	if v := rows[0].values; v["last_modified"].Int64() != 1764496800123000 || v["etag"].String() != "ea" || v["intelligent_tiering_access_tier"].String() != "FREQUENT" {
		t.Fatalf("a: %v", v)
	}
	if rep.Stream.FooterOverlaps != 2 || rep.Stream.Clusters != 1 || rep.Stream.MergedRuns != 2 {
		t.Fatalf("stream %+v", rep.Stream)
	}
}

// needORC is the duckdb to test with, which has the orc extension: an ORC
// inventory is read through it in every mode.
func needORC(t *testing.T) string {
	t.Helper()
	return importertest.DuckDB(t, importer.ORC)
}

// orcSchema is the ORC inventories' fileSchema, as S3 Inventory writes it.
const orcSchema = "struct<bucket:string,key:string,version_id:string,is_latest:boolean,is_delete_marker:boolean,size:bigint," +
	"last_modified_date:timestamp,e_tag:string,storage_class:string>"

// orcInventory is an ORC inventory of testdata/orc's files, as named: a
// manifest in a new directory, the files in its data/.
//
// DuckDB cannot write ORC; the files were written with pyarrow 26.0.1
// (intflag.orc and boolsize.orc with 27.0.0):
//
//	import datetime, pyarrow as pa, pyarrow.orc as orc
//	t = datetime.datetime(2026, 11, 30, 10, 0, 0, 123000)
//	cols = ["bucket", "key", "version_id", "is_latest", "is_delete_marker", "size", "last_modified_date", "e_tag", "storage_class"]
//	def write(name, *rows, drop=()):
//	    rows = [dict(zip(cols, ("src-bucket",) + r + (t,) + e)) for r, e in rows]
//	    orc.write_table(pa.Table.from_pylist(rows).drop_columns(list(drop)), name)
//	write("f000.orc", (("a", "v1", True, False, 1), ('"ea"', "STANDARD")), (("b", "v2", True, False, 2), ('"eb2"', "STANDARD")), (("b", "v1", False, False, 3), ('"eb1"', "GLACIER")))
//	write("f001.orc", (("c", "v1", True, False, 4), ('"ec"', "STANDARD")), (("d", "v2", True, True, None), (None, None)), (("d", "v1", False, False, 5), ('"ed"', "STANDARD")))
//	write("nosize.orc", (("e", "v1", True, False, 6), ('"ee"', "STANDARD")), drop=["size"])
//	write("intflag.orc", (("a", "v1", 0, False, 7), ('"ea"', "STANDARD")))
//	write("boolsize.orc", (("e", "v1", True, False, True), ('"ee"', "STANDARD")))
func orcInventory(t *testing.T, files ...string) string {
	t.Helper()
	dir := t.TempDir()
	if err := os.MkdirAll(filepath.Join(dir, "data"), 0o755); err != nil {
		t.Fatal(err)
	}
	var list []map[string]any
	for _, name := range files {
		b, err := os.ReadFile(filepath.Join("testdata", "orc", name))
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, "data", name), b, 0o644); err != nil {
			t.Fatal(err)
		}
		list = append(list, map[string]any{"key": "inv/data/" + name, "size": len(b)})
	}
	m, _ := json.Marshal(map[string]any{"sourceBucket": testBucket, "fileFormat": "ORC", "fileSchema": orcSchema, "files": list})
	if err := os.WriteFile(filepath.Join(dir, "manifest.json"), m, 0o644); err != nil {
		t.Fatal(err)
	}
	return dir
}

// TestImportORC: an ORC inventory is read through duckdb in every mode,
// its current objects (an old version and a deleted key's entries left
// out) or every version, its times microseconds, its ETags unquoted.
func TestImportORC(t *testing.T) {
	bin := needORC(t)
	src := orcInventory(t, "f000.orc", "f001.orc")
	for _, c := range []struct {
		versions bool
		want     []string
	}{
		{false, []string{"a 1 ea", "b 2 eb2", "c 4 ec"}},
		{true, []string{"a v1 1 ea", "b v2 2 eb2", "b v1 3 eb1", "c v1 4 ec", "d v2 null null", "d v1 5 ed"}},
	} {
		for _, mode := range sortModes {
			t.Run(fmt.Sprintf("%s/versions=%v", mode, c.versions), func(t *testing.T) {
				out, rep, err := importInto(t, src, Options{Mode: mode, DuckDB: bin, AllVersions: c.versions})
				if err != nil {
					t.Fatal(err)
				}
				cols := []string{"size", "last_modified", "etag"}
				if c.versions {
					cols = append(cols, "version_id")
				}
				var got []string
				for _, r := range scan(t, out, cols...) {
					v := r.values
					s := []any{r.key, v["size"], v["etag"]}
					if c.versions {
						s = slices.Insert(s, 1, any(v["version_id"]))
					}
					got = append(got, strings.TrimSpace(fmt.Sprintln(s...)))
					if mt := v["last_modified"].Int64(); mt != time.Date(2026, 11, 30, 10, 0, 0, 123_000_000, time.UTC).UnixMicro() {
						t.Errorf("%s: last_modified %d", r.key, mt)
					}
				}
				if !slices.Equal(got, c.want) || rep.ModeUsed != mode {
					t.Fatalf("rows %q, mode %s; want %q", got, rep.ModeUsed, c.want)
				}
				noScratch(t, out)
			})
		}
	}
}

// TestPatternRefused: files at a path duckdb would read as a pattern are
// refused where duckdb is to read them, never read from the path the pattern
// matches; where Go reads them, they are imported.
func TestPatternRefused(t *testing.T) {
	csv := func(dir, key string) { writeInventory(t, dir, currentCols, []string{cur(key, 1)}) }
	pq := func(dir, key string) { writeParquetInventory(t, dir, []string{key}) }
	orc := func(dir, key string) {
		file := map[string]string{"a": "f000.orc", "other": "f001.orc"}[key]
		if err := os.CopyFS(dir, os.DirFS(orcInventory(t, file))); err != nil {
			t.Fatal(err)
		}
		// The two have one name, as a pattern of their directories needs.
		m, err := os.ReadFile(filepath.Join(dir, "manifest.json"))
		if err == nil {
			err = os.WriteFile(filepath.Join(dir, "manifest.json"), bytes.ReplaceAll(m, []byte(file), []byte("f.orc")), 0o644)
		}
		if err := errors.Join(err, os.Rename(filepath.Join(dir, "data", file), filepath.Join(dir, "data", "f.orc"))); err != nil {
			t.Fatal(err)
		}
	}
	for _, c := range []struct {
		name, mode string
		write      func(dir, key string)
		duckdb     bool
	}{
		{"csv", sorted.ModeStream, csv, false}, {"csv", sorted.ModeRange, csv, true},
		{"parquet", sorted.ModeStream, pq, false}, {"parquet", sorted.ModeRange, pq, true},
		{"orc", sorted.ModeStream, orc, true}, {"orc", sorted.ModeRange, orc, true},
	} {
		t.Run(c.name+"/"+c.mode, func(t *testing.T) {
			bin := ""
			if c.name == "orc" {
				bin = needORC(t)
			} else if c.duckdb {
				bin = importertest.DuckDB(t)
			}
			base := t.TempDir()
			src := filepath.Join(base, "report[1]")
			c.write(src, "a")
			c.write(filepath.Join(base, "report1"), "other")
			out, _, err := importInto(t, src, Options{Mode: c.mode, DuckDB: bin})
			switch {
			case !c.duckdb && err != nil:
				t.Error(err)
			case c.duckdb && err == nil:
				t.Errorf("imported %q, want report[1] refused", keysOf(scan(t, out)))
			case c.duckdb && (!strings.Contains(err.Error(), src) || !strings.Contains(err.Error(), "as a pattern") || dataset.Committed(out)):
				t.Errorf("%v, want the pattern refused", err)
			}
		})
	}
}

// TestORCColumnsDeclared: an ORC file without a column its manifest
// names fails the import in every mode, also when another file has it.
func TestORCColumnsDeclared(t *testing.T) {
	bin := needORC(t)
	src := orcInventory(t, "f000.orc", "nosize.orc")
	for _, mode := range sortModes {
		t.Run(mode, func(t *testing.T) {
			out, rep, err := importInto(t, src, Options{Mode: mode, DuckDB: bin})
			if err == nil || dataset.Committed(out) {
				t.Errorf("%v (committed %v, %d rows); want nosize.orc refused", err, dataset.Committed(out), rep.Rows)
			}
		})
	}
}

// TestORCColumnTypes: an ORC file whose is_latest is no boolean, or whose size
// is one, is refused in every mode, also beside a file with the right type,
// which duckdb would cast it to, and where a prior dataset's cuts route no
// entry of it.
func TestORCColumnTypes(t *testing.T) {
	bin := needORC(t)
	seedSrc, _ := interleaved(t, 1, 3000)
	seed, _, err := importInto(t, seedSrc, Options{Mode: sorted.ModeStream, Common: importer.Common{PartSize: 4 << 10}})
	if err != nil {
		t.Fatal(err)
	}
	for _, c := range []struct {
		files []string
		want  string
	}{
		{[]string{"intflag.orc"}, "column is_latest: type INT(64,true) is not a boolean"},
		{[]string{"f000.orc", "intflag.orc"}, "column is_latest: type INT(64,true) is not a boolean"},
		{[]string{"f000.orc", "boolsize.orc"}, "column size: type BOOLEAN is not an integer"},
	} {
		src := orcInventory(t, c.files...)
		for name, o := range map[string]Options{
			"stream":       {Mode: sorted.ModeStream},
			"range":        {Mode: sorted.ModeRange},
			"range seeded": {Mode: sorted.ModeRange, SeedFrom: seed},
		} {
			t.Run(name+"/"+strings.Join(c.files, " "), func(t *testing.T) {
				o.DuckDB = bin
				out, rep, err := importInto(t, src, o)
				if err == nil || !strings.Contains(err.Error(), c.want) || dataset.Committed(out) {
					t.Errorf("%v (committed %v, %d rows), want %q", err, dataset.Committed(out), rep.Rows, c.want)
				}
				if last := c.files[len(c.files)-1]; o.Mode == sorted.ModeRange && err != nil && !strings.HasPrefix(err.Error(), "inv/data/"+last+": ") {
					t.Errorf("%v, want %s named", err, last)
				}
			})
		}
	}
}

// TestOverwrite: a second import into a dataset is refused without
// --overwrite, and replaces it with.
func TestOverwrite(t *testing.T) {
	out := filepath.Join(t.TempDir(), "out")
	if _, _, err := importInto(t, writeInventory(t, t.TempDir(), currentCols, []string{cur("old", 1)}), Options{Common: importer.Common{Destination: importer.Destination{Out: out}}}); err != nil {
		t.Fatal(err)
	}
	src := writeInventory(t, t.TempDir(), currentCols, []string{cur("new", 1)})
	if _, _, err := importInto(t, src, Options{Common: importer.Common{Destination: importer.Destination{Out: out}}}); err == nil {
		t.Fatal("an import over a dataset without --overwrite")
	}
	if got := keysOf(scan(t, out)); !slices.Equal(got, []string{"old"}) {
		t.Fatalf("the refused import changed the dataset: %q", got)
	}
	_, rep, err := importInto(t, src, Options{Common: importer.Common{Destination: importer.Destination{Out: out, Overwrite: true}}})
	if err != nil {
		t.Fatal(err)
	}
	if got := keysOf(scan(t, out)); !slices.Equal(got, []string{"new"}) || !rep.Replaced {
		t.Fatalf("after --overwrite: %q, replaced %v", got, rep.Replaced)
	}
	noScratch(t, out)
}

// TestOverwriteInterrupted: --overwrite replaces what an interrupted
// import left (no manifest: its data directory, lock and runs), which an
// import without it refuses.
func TestOverwriteInterrupted(t *testing.T) {
	out := filepath.Join(t.TempDir(), "out")
	run := filepath.Join(out, dataset.Workspace, dataset.PartsDir, "import", "r000001")
	for _, d := range []string{filepath.Join(out, dataset.DataDir), run} {
		if err := os.MkdirAll(d, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	for _, f := range []string{filepath.Join(out, dataset.Workspace, "lock"), filepath.Join(run, "part-00000.parquet")} {
		if err := os.WriteFile(f, []byte("x"), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	src := writeInventory(t, t.TempDir(), currentCols, []string{cur("new", 1)})
	if _, _, err := importInto(t, src, Options{Common: importer.Common{Destination: importer.Destination{Out: out}}}); err == nil {
		t.Fatal("an import over an interrupted one without --overwrite")
	}
	if _, _, err := importInto(t, src, Options{Common: importer.Common{Destination: importer.Destination{Out: out, Overwrite: true}}}); err != nil {
		t.Fatal(err)
	}
	if got := keysOf(scan(t, out)); !slices.Equal(got, []string{"new"}) {
		t.Fatalf("keys %q", got)
	}
	noScratch(t, out)
}

// TestS3 reads an inventory of each format from S3 (its files copied, and
// checked against the manifest) and writes the dataset to a bucket, created
// only if absent. A key that duckdb would read as a pattern is no reason to
// refuse it, nor is the copies' directory, but for ORC.
func TestS3(t *testing.T) {
	t.Setenv("AWS_ACCESS_KEY_ID", "test")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "test")
	t.Setenv("AWS_CONFIG_FILE", filepath.Join(t.TempDir(), "none"))
	t.Setenv("AWS_SHARED_CREDENTIALS_FILE", filepath.Join(t.TempDir(), "none"))
	csv := func(t *testing.T) string {
		return writeInventory(t, t.TempDir(), currentCols, []string{cur("a", 1), cur("b", 2)}, []string{cur("c", 3)})
	}
	pq := func(t *testing.T) string {
		return writeParquetInventory(t, t.TempDir(), []string{"a", "b"}, []string{"c"})
	}
	orc := func(t *testing.T) string { return orcInventory(t, "f000.orc", "f001.orc") }
	for _, c := range []struct {
		name, mode string
		local      func(*testing.T) string
		duckdb     func(*testing.T) string
	}{
		{"csv", sorted.ModeStream, csv, nil}, {"csv", sorted.ModeRange, csv, func(t *testing.T) string { return importertest.DuckDB(t) }},
		{"parquet", sorted.ModeStream, pq, nil}, {"parquet", sorted.ModeRange, pq, func(t *testing.T) string { return importertest.DuckDB(t) }},
		{"orc", sorted.ModeStream, orc, needORC}, {"orc", sorted.ModeRange, orc, needORC},
	} {
		t.Run(c.name+"/"+c.mode, func(t *testing.T) {
			bin := ""
			if c.duckdb != nil {
				bin = c.duckdb(t)
			}
			testS3(t, c.local(t), Options{Mode: c.mode, DuckDB: bin})
		})
	}
}

// testS3 imports the inventory at local, of the keys a, b and c, from one
// bucket to another.
func testS3(t *testing.T, local string, o Options) {
	inv := s3fake.New("inv")
	isrv := httptest.NewServer(inv)
	defer isrv.Close()
	var m struct {
		Files []struct{ Key string } `json:"files"`
	}
	mb, err := os.ReadFile(filepath.Join(local, "manifest.json"))
	if err != nil {
		t.Fatal(err)
	}
	mb = bytes.ReplaceAll(mb, []byte("/data/"), []byte("/data[1]/"))
	if err := json.Unmarshal(mb, &m); err != nil {
		t.Fatal(err)
	}
	inv.Put("inv/"+testBucket+"/cfg/2026-12-01T01-00Z/manifest.json", mb)
	for _, f := range m.Files {
		if !strings.Contains(f.Key, "[1]") {
			t.Fatalf("file %s", f.Key)
		}
		b, err := os.ReadFile(filepath.Join(local, "data", path.Base(f.Key)))
		if err != nil {
			t.Fatal(err)
		}
		inv.Put(f.Key, b)
	}
	dst := s3fake.New("out")
	dsrv := httptest.NewServer(dst)
	defer dsrv.Close()
	o.Source = "s3://inv/inv/" + testBucket + "/cfg/2026-12-01T01-00Z/"
	o.Read = cli.S3Access{Store: source.Store{Endpoint: isrv.URL, Anonymous: true}, Region: "us-east-1"}
	o.Common = importertest.Completed(t, importer.Common{Workers: 2, Destination: importer.Destination{Out: "s3://out/ds", WorkDir: filepath.Join(t.TempDir(), "scratch[1]"),
		Remote: &inventory.RemoteOutput{Location: "s3://out/ds", Endpoint: dsrv.URL, Region: "us-east-1"}}})
	if strings.HasSuffix(m.Files[0].Key, ".orc") { // read_orc finds no file there
		if _, err := Run(context.Background(), o); err == nil || !strings.Contains(err.Error(), "as a pattern") || !strings.Contains(err.Error(), "--work-dir DIR") {
			t.Fatalf("copies in %s: %v, want it refused, for another --work-dir", o.WorkDir, err)
		}
		o.WorkDir = t.TempDir()
	}
	rep, err := Run(context.Background(), o)
	if err != nil {
		t.Fatal(err)
	}
	if rep.Rows != 3 || rep.Cuts != "written" || rep.ModeUsed != o.Mode {
		t.Fatalf("report %+v", rep)
	}
	if _, ok := dst.Get("ds/" + dataset.ManifestName); !ok {
		t.Fatalf("no manifest in the bucket: %q", dst.Names())
	}
	if _, ok := dst.Get("ds/" + dataset.CutsName); !ok {
		t.Fatalf("no cuts.txt in the bucket: %q", dst.Names())
	}
	// The destination holds a dataset now: a second import is refused.
	if _, err := Run(context.Background(), o); err == nil || !strings.Contains(err.Error(), "already holds a dataset") {
		t.Fatalf("second import: %v", err)
	}
	// A staged file that is not the manifest's (its MD5 differs) fails.
	inv.Put(m.Files[0].Key, []byte("not the file"))
	o.Remote.Location, o.Out = "s3://out/ds2", "s3://out/ds2"
	if _, err := Run(context.Background(), o); err == nil {
		t.Fatal("a corrupt staged file was imported")
	}
}

// TestS3ColumnType: a file of a report in S3 with a column of the wrong type is
// named as the report names it, not as its copy.
func TestS3ColumnType(t *testing.T) {
	type textSize struct {
		Bucket string `parquet:"bucket"`
		Key    string `parquet:"key"`
		Size   string `parquet:"size"`
	}
	local := writeParquetVersions(t, textSize{testBucket, "a", "1"})
	setFileSchema(t, local, "message s3.inventory { required binary bucket (STRING); required binary key (STRING); optional int64 size; }")
	inv := s3fake.New("inv")
	srv := httptest.NewServer(inv)
	defer srv.Close()
	for key, name := range map[string]string{"m/manifest.json": "manifest.json", "inv/data/f.parquet": "data/f.parquet"} {
		b, err := os.ReadFile(filepath.Join(local, filepath.FromSlash(name)))
		if err != nil {
			t.Fatal(err)
		}
		inv.Put(key, b)
	}
	for _, mode := range sortModes {
		t.Run(mode, func(t *testing.T) {
			_, _, err := importInto(t, "s3://inv/m/", Options{Mode: mode, DuckDB: duckdbFor(t, mode), Read: cli.S3Access{Store: source.Store{Endpoint: srv.URL, Anonymous: true}, Region: "us-east-1"}})
			if err == nil || !strings.HasPrefix(err.Error(), "inv/data/f.parquet: ") || !strings.Contains(err.Error(), "column size: type STRING is not an integer") {
				t.Errorf("%v, want inv/data/f.parquet's size refused", err)
			}
		})
	}
}

// TestS3EmptyORC: an ORC report without files has nothing for duckdb to read,
// so where the copies would go does not matter.
func TestS3EmptyORC(t *testing.T) {
	inv := s3fake.New("inv")
	srv := httptest.NewServer(inv)
	defer srv.Close()
	b, err := os.ReadFile(filepath.Join(orcInventory(t), "manifest.json"))
	if err != nil {
		t.Fatal(err)
	}
	inv.Put("m/manifest.json", bytes.Replace(b, []byte(`"files":null`), []byte(`"files":[]`), 1))
	o := Options{Read: cli.S3Access{Store: source.Store{Endpoint: srv.URL, Anonymous: true}, Region: "us-east-1"}}
	o.WorkDir = filepath.Join(t.TempDir(), "scratch[1]")
	if out, rep, err := importInto(t, "s3://inv/m/", o); err != nil || rep.Rows != 0 || !dataset.Committed(out) {
		t.Errorf("%v, report %+v; want an empty dataset", err, rep)
	}
}

// TestS3Endpoint: an s3:// SOURCE is read where a listing with the same AWS
// settings would list it: at the endpoint variables' endpoint or the
// profile's, path-style, --endpoint-url before them, and neither with
// ignore_configured_endpoint_urls. An endpoint holding a credential is
// refused unquoted, and Amazon's keys are not sent to Tigris.
func TestS3Endpoint(t *testing.T) {
	s3test.NoCredentials(t)
	var asked atomic.Value
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		asked.Store(r.URL.Path)
		w.WriteHeader(http.StatusForbidden)
	}))
	defer srv.Close()
	conf := filepath.Join(t.TempDir(), "config")
	const keys = "aws_access_key_id = AKIAIOSFODNN7EXAMPLE\naws_secret_access_key = test\n"
	if err := os.WriteFile(conf, []byte("[profile at]\n"+keys+"endpoint_url = "+srv.URL+"/profile\n"+
		"[profile secret]\nendpoint_url = https://user:hunter2@store.example\n"+
		"[profile tigris]\n"+keys+"endpoint_url = https://t3.storage.dev\n"+
		"[profile off]\nignore_configured_endpoint_urls = true\nendpoint_url = "+srv.URL+"/profile\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("AWS_CONFIG_FILE", conf)
	t.Setenv("AWS_SHARED_CREDENTIALS_FILE", filepath.Join(t.TempDir(), "none"))
	for _, c := range []struct {
		name string
		env  string // AWS_ENDPOINT_URL
		o    cli.S3Access
		path string // asked of the server
		err  string
	}{
		{name: "the flag", env: srv.URL + "/env", o: cli.S3Access{Store: source.Store{Endpoint: srv.URL + "/flag"}, Profile: "at"}, path: "/flag/inv/m/manifest.json"},
		{name: "the variable", env: srv.URL + "/env", o: cli.S3Access{Profile: "at"}, path: "/env/inv/m/manifest.json"},
		{name: "the profile's", o: cli.S3Access{Profile: "at"}, path: "/profile/inv/m/manifest.json"},
		{name: "a credential in it", o: cli.S3Access{Profile: "secret"}, err: "endpoint"},
		{name: "a credential in the flag's", o: cli.S3Access{Store: source.Store{Endpoint: "https://user:hunter2@store.example"}}, err: "endpoint"},
		{name: "Amazon's keys at Tigris", o: cli.S3Access{Profile: "tigris"}, err: "Amazon's keys, so they were not sent to Tigris"},
	} {
		t.Run(c.name, func(t *testing.T) {
			t.Setenv("AWS_ENDPOINT_URL", c.env)
			asked.Store("")
			bucket, err := openBucket(t.Context(), "inv", c.o)
			if err == nil {
				_, err = load(t.Context(), "s3://inv/m/", "s3://inv", bucket)
			}
			if err == nil || !strings.Contains(err.Error(), c.err) || strings.Contains(err.Error(), "hunter2") {
				t.Fatalf("%v, want %q", err, c.err)
			}
			if got := asked.Load(); got != c.path {
				t.Fatalf("asked for %q, want %q", got, c.path)
			}
		})
	}
	t.Setenv("AWS_ENDPOINT_URL", srv.URL+"/env")
	if e, from, err := client.ConfiguredEndpoint(t.Context(), false, "off", ""); e != "" || err != nil {
		t.Fatalf("ignored: %q from %s, %v", e, from, err)
	}
}

// TestLocalNames: a data file's local name is its key's last element on
// every platform: a key whose last element holds a Windows separator and
// .. (S3 allows both) finds no file outside the manifest's directory
// (TestFetch: nor is one copied outside the copies').
func TestLocalNames(t *testing.T) {
	base := t.TempDir()
	dir := filepath.Join(base, "report")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(base, "outside.csv.gz"), []byte("x"), 0o644); err != nil {
		t.Fatal(err)
	}
	key := `inv/data/x\..\..\..\outside.csv.gz`
	m, _ := json.Marshal(map[string]any{"sourceBucket": testBucket, "fileFormat": "CSV", "fileSchema": currentCols, "files": []map[string]any{{"key": key}}})
	if err := os.WriteFile(filepath.Join(dir, "manifest.json"), m, 0o644); err != nil {
		t.Fatal(err)
	}
	if inv, err := load(context.Background(), dir, "", nil); err == nil {
		t.Fatalf("load read %s for %s", inv.Files[0].Path, key)
	}
}

// TestFileNamedTwice: files are found beside a local manifest by their keys'
// last element: two of one are refused, also where the keys differ, and where
// two names are of one file, as they are where case is not told apart.
func TestFileNamedTwice(t *testing.T) {
	src := writeInventory(t, t.TempDir(), currentCols, []string{cur("a", 1)}, []string{cur("b", 2)})
	p := filepath.Join(src, "manifest.json")
	b, err := os.ReadFile(p)
	if err != nil {
		t.Fatal(err)
	}
	for _, dir := range []string{"cfg/data/", "cfg/2/data/"} {
		m := strings.Replace(string(b), "cfg/data/f001", dir+"f000", 1)
		if err := os.WriteFile(p, []byte(m), 0o644); err != nil {
			t.Fatal(err)
		}
		if _, err := load(context.Background(), src, "", nil); err == nil || !strings.Contains(err.Error(), "it names the data file f000.csv.gz twice") {
			t.Errorf("%s: %v", dir, err)
		}
	}
	if err := os.WriteFile(p, b, 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := load(context.Background(), src, "", nil); err != nil {
		t.Fatalf("two files: %v", err)
	}
	second := filepath.Join(src, "data", "f001.csv.gz")
	if err := errors.Join(os.Remove(second), os.Link(filepath.Join(src, "data", "f000.csv.gz"), second)); err != nil {
		t.Fatal(err)
	}
	if _, err := load(context.Background(), src, "", nil); err == nil || !strings.Contains(err.Error(), "it names the data file f001.csv.gz twice") {
		t.Errorf("one file by two names: %v", err)
	}
}

// TestEmptyInventory: an empty bucket's report ("files": []) publishes an
// empty dataset, valid in full and open to the public reader, in every
// mode and without running duckdb; a manifest without a files list is
// refused.
func TestEmptyInventory(t *testing.T) {
	src := writeInventory(t, t.TempDir(), currentCols)
	for _, mode := range sorted.Modes {
		t.Run(mode, func(t *testing.T) {
			// A duckdb that is not there: the range mode has nothing
			// to sort.
			out, rep, err := importInto(t, src, Options{Mode: mode, DuckDB: filepath.Join(t.TempDir(), "no-duckdb")})
			if err != nil {
				t.Fatal(err)
			}
			want := mode
			if mode == sorted.ModeAuto {
				want = sorted.ModeStream
			}
			if rep.Rows != 0 || rep.Parts != 0 || rep.Files != 0 || rep.ModeUsed != want || rep.DuckDB != nil || rep.Cuts != "not written: no rows" {
				t.Fatalf("report %+v", rep)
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
			if x := readManifest(t, out)["extensions"].(map[string]any)["swath"].(map[string]any); x["origin"].(map[string]any)["source_files"] != float64(0) {
				t.Fatalf("manifest %v", x)
			}
			noScratch(t, out)
		})
	}
	for _, files := range []string{``, `, "files": null`} {
		b := `{"sourceBucket": "` + testBucket + `", "fileFormat": "CSV", "fileSchema": "` + currentCols + `"` + files + `}`
		if _, err := parseManifest([]byte(b), "manifest.json"); err == nil || !strings.Contains(err.Error(), "no files list") {
			t.Errorf("%s: %v, want no files list", b, err)
		}
	}
}

// TestDuckDBOnce: the callers of job.duckdb at once (an ORC inventory's
// stream workers) find duckdb and check its ORC extension once, and share
// the runner. A fake duckdb records each start; the callers are held at a
// barrier and released together, so under -race a call unguarded is a
// data race.
func TestDuckDBOnce(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("the fake duckdb is a shell script")
	}
	dir := t.TempDir()
	calls := filepath.Join(dir, "calls")
	bin := filepath.Join(dir, "duckdb")
	script := "#!/bin/sh\necho \"$1\" >> '" + calls + "'\ncat > /dev/null\necho v1.5.0\n"
	if err := os.WriteFile(bin, []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}
	im := &job{opt: Options{DuckDB: bin}, inv: &Inventory{Format: FormatORC}, scratch: t.TempDir(), rep: &Report{}}
	const callers = 16
	got := make([]*importer.Duck, callers)
	errs := make([]error, callers)
	var ready, done sync.WaitGroup
	release := make(chan struct{})
	for i := range callers {
		ready.Add(1)
		done.Add(1)
		go func() {
			defer done.Done()
			ready.Done()
			<-release
			got[i], errs[i] = im.duckdb(context.Background())
		}()
	}
	ready.Wait()
	close(release)
	done.Wait()
	for i := range callers {
		if errs[i] != nil {
			t.Fatalf("caller %d: %v", i, errs[i])
		}
		if got[i] != got[0] {
			t.Fatalf("caller %d has another runner", i)
		}
	}
	b, err := os.ReadFile(calls)
	if err != nil {
		t.Fatal(err)
	}
	if starts := strings.Fields(string(b)); !slices.Equal(starts, []string{"--version", "-batch"}) {
		t.Fatalf("duckdb started as %q, want one --version and one ORC check", starts)
	}
	if im.rep.DuckDB == nil || im.rep.DuckDB.Path != bin || im.rep.DuckDB.Version != "v1.5.0" {
		t.Fatalf("report %+v", im.rep.DuckDB)
	}
}
