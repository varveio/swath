// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package s3metadata

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"regexp"
	"runtime"
	"slices"
	"strings"
	"testing"
	"time"

	seekparquet "github.com/varveio/seekparquet/go"

	"github.com/varveio/swath/internal/dataset"
	"github.com/varveio/swath/internal/importer"
	"github.com/varveio/swath/internal/importer/importertest"
	"github.com/varveio/swath/internal/inventory"
	"github.com/varveio/swath/reader"
)

// unpackFixture is the directory of a table AWS wrote for a versioned
// bucket (testdata/versioned.tar.gz), unpacked for the test;
// versioned.expected.json is what the bucket's own listings say it holds.
func unpackFixture(t *testing.T) string {
	t.Helper()
	return filepath.Join(importertest.Unpack(t, "testdata/versioned.tar.gz"), "versioned")
}

// The fixture's snapshots: current was made from previous, of the same
// rows; noRows and then oneRow are on a branch AWS staged.
const (
	noRows   = "8103301477220695074"
	oneRow   = "6928403151098047216" // of a version with every field null
	previous = "5593406297509005792"
	current  = "6033001714555662479"
)

// listed is a row as ListObjectVersions or ListObjectsV2 gives it, times to
// the second; nil is null.
type listed struct {
	Key          string  `json:"key"`
	VersionID    *string `json:"version_id"`
	IsLatest     bool    `json:"is_latest"`
	DeleteMarker bool    `json:"is_delete_marker"`
	Size         *int64  `json:"size"`
	ETag         *string `json:"etag"`
	StorageClass *string `json:"storage_class"`
	LastModified string  `json:"last_modified"`
}

func (l listed) String() string {
	b, _ := json.Marshal(l)
	return string(b)
}

type expected struct {
	Bucket      string   `json:"bucket"`
	Versions    []listed `json:"versions"`
	CurrentKeys []string `json:"current_keys"` // ListObjectsV2's
}

func readExpected(t *testing.T) expected {
	t.Helper()
	b, err := os.ReadFile("testdata/versioned.expected.json")
	if err != nil {
		t.Fatal(err)
	}
	var e expected
	if err := json.Unmarshal(b, &e); err != nil {
		t.Fatal(err)
	}
	return e
}

// needIceberg is the duckdb to test with, which has the iceberg extension.
func needIceberg(t *testing.T) string {
	t.Helper()
	return importertest.DuckDB(t, iceberg)
}

// importInto runs an import with o's options into a fresh directory.
func importInto(t *testing.T, o Options, open func(context.Context, Options) (*table, error)) (string, *Report, error) {
	t.Helper()
	if o.Out == "" {
		o.Out = filepath.Join(t.TempDir(), "out")
	}
	if o.Workers == 0 {
		o.Workers = 4
	}
	o.Common = importertest.Completed(t, o.Common)
	rep, err := run(context.Background(), o, open)
	return o.Out, rep, err
}

// scan reads the dataset in dir with the public reader, its schema
// checked, as a listing's rows; the versions' columns with versions. extra
// is the named extra columns of each row.
func scan(t *testing.T, dir string, versions bool, extra ...string) (rows []listed, extras []map[string]seekparquet.Value) {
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
	cols := []string{"size", "last_modified", "etag", "storage_class"}
	if versions {
		cols = append(cols, "version_id", "is_latest", "is_delete_marker")
	}
	err = d.SeekParquet().Scan(ctx, seekparquet.Query{Columns: append(cols, extra...)}, nil, func(b *seekparquet.Batch) error {
		for i := range b.Len() {
			r := b.Row(i)
			l := listed{Key: string(r.Key)}
			x := map[string]seekparquet.Value{}
			for j, c := range r.Columns {
				v := r.Values[j].Clone()
				str := func() *string {
					if v.IsNull() {
						return nil
					}
					s := string(v.Bytes())
					return &s
				}
				switch c {
				case "size":
					if !v.IsNull() {
						n := v.Int64()
						l.Size = &n
					}
				case "last_modified":
					l.LastModified = time.UnixMicro(v.Int64()).UTC().Truncate(time.Second).Format(time.RFC3339)
				case "etag":
					l.ETag = str()
				case "storage_class":
					l.StorageClass = str()
				case "version_id":
					l.VersionID = str()
				case "is_latest":
					l.IsLatest = v.Boolean()
				case "is_delete_marker":
					l.DeleteMarker = v.Boolean()
				default:
					x[c] = v
				}
			}
			rows, extras = append(rows, l), append(extras, x)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	return rows, extras
}

func same(t *testing.T, got, want []listed) {
	t.Helper()
	for i := range max(len(got), len(want)) {
		switch {
		case i >= len(got):
			t.Errorf("row %d: none, want %s", i, want[i])
		case i >= len(want):
			t.Errorf("row %d: %s, want none", i, got[i])
		case got[i].String() != want[i].String():
			t.Errorf("row %d:\n got %s\nwant %s", i, got[i], want[i])
		}
	}
}

// origin is the manifest's origin, and its scope's kind and source URI.
func manifest(t *testing.T, dir string) (origin map[string]any, m map[string]any) {
	t.Helper()
	b, err := os.ReadFile(filepath.Join(dir, dataset.ManifestName))
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(b, &m); err != nil {
		t.Fatal(err)
	}
	ext, _ := m["extensions"].(map[string]any)
	sw, _ := ext["swath"].(map[string]any)
	origin, _ = sw["origin"].(map[string]any)
	return origin, sw
}

// clean fails when an import that failed left a dataset, or any left a
// file in its workspace other than the lock.
func clean(t *testing.T, out string) {
	t.Helper()
	_ = filepath.WalkDir(filepath.Join(out, dataset.Workspace), func(p string, d fs.DirEntry, err error) error {
		if err == nil && !d.IsDir() && d.Name() != "lock" {
			t.Errorf("left in the workspace: %s", p)
		}
		return nil
	})
}

// TestVersions: every version and delete marker of the fixture, exactly as
// ListObjectVersions gave them, in its order: overwrites, delete markers
// (null size, ETag and storage class), a key restored, "null" versions,
// five versions of one second. The report accounts for the rows and names
// what was read and what was dropped.
func TestVersions(t *testing.T) {
	bin := needIceberg(t)
	want := readExpected(t)
	out, rep, err := importInto(t, Options{Source: unpackFixture(t), AllVersions: true, DuckDB: bin}, openSource)
	if err != nil {
		t.Fatal(err)
	}
	got, extras := scan(t, out, true, "sequence_number", "encryption_status", "is_multipart_uploaded", "is_bucket_key_enabled", "kms_key_arn")
	same(t, got, want.Versions)
	for i, x := range extras {
		if string(x["encryption_status"].Bytes()) != "SSE-S3" && !got[i].DeleteMarker || x["sequence_number"].IsNull() || !x["kms_key_arn"].IsNull() {
			t.Errorf("row %d: extra columns %v", i, x)
		}
	}
	clean(t, out)
	n := int64(len(want.Versions))
	markers := int64(0)
	for _, v := range want.Versions {
		if v.IsLatest && v.DeleteMarker {
			markers++
		}
	}
	if c := (Counts{RowsRead: n, LatestDeleteMarkers: markers, RowsEmitted: n}); rep.Counts != c || rep.Rows != n || rep.Bucket != want.Bucket {
		t.Errorf("report %+v, want counts %+v", rep, c)
	}
	if x := []string{"is_multipart_uploaded", "encryption_status", "is_bucket_key_enabled", "kms_key_arn", "sequence_number"}; !slices.Equal(rep.ExtraColumns, x) {
		t.Errorf("extra columns %q, want %q", rep.ExtraColumns, x)
	}
	if x := []string{"object_tags", "user_metadata", "object_join_key"}; !slices.Equal(rep.Dropped, x) {
		t.Errorf("dropped columns %q, want %q", rep.Dropped, x)
	}
	if rep.Range == nil || rep.Range.RowsRouted != n || rep.Range.RowsRead != n {
		t.Errorf("range %+v", rep.Range)
	}
}

// currentOf is the current objects of a bucket's versions.
func currentOf(vs []listed) []listed {
	var out []listed
	for _, v := range vs {
		if v.IsLatest && !v.DeleteMarker {
			v.VersionID, v.IsLatest = nil, false
			out = append(out, v)
		}
	}
	return out
}

// TestCurrent: the fixture's current objects are the bucket's own listing:
// a key whose latest is a delete marker is absent (its older version never
// stands in for it), a key restored after a delete is there. The manifest
// names the bucket, the table and the snapshot, its ID whole, and when it
// was committed, not as a listing time.
func TestCurrent(t *testing.T) {
	bin := needIceberg(t)
	want := readExpected(t)
	dir := unpackFixture(t)
	out, rep, err := importInto(t, Options{Source: dir, DuckDB: bin}, openSource)
	if err != nil {
		t.Fatal(err)
	}
	got, _ := scan(t, out, false)
	same(t, got, currentOf(want.Versions))
	var keys []string
	for _, r := range got {
		keys = append(keys, r.Key)
	}
	if !slices.Equal(keys, want.CurrentKeys) {
		t.Errorf("keys %q, want ListObjectsV2's %q", keys, want.CurrentKeys)
	}
	clean(t, out)
	c := rep.Counts
	if c.RowsEmitted != 11 || c.LatestDeleteMarkers != 1 || c.NoncurrentSuppressed != 10 || c.RowsRead != 22 {
		t.Errorf("counts %+v", c)
	}
	origin, sw := manifest(t, out)
	if o := map[string]any{"kind": "s3-metadata", "table_arn": rep.Table.ARN, "table_uuid": "ece9f8af-a314-493c-bec7-c732cbfb8faa",
		"snapshot_id": current, "snapshot_committed_at": rep.Snapshot.CommittedAt, "location": dir}; fmt.Sprint(origin) != fmt.Sprint(o) {
		t.Errorf("origin %v, want %v", origin, o)
	}
	if _, err := time.Parse(time.RFC3339, rep.Snapshot.CommittedAt); err != nil || !strings.HasSuffix(rep.Snapshot.CommittedAt, "Z") || !strings.HasPrefix(rep.Table.ARN, "arn:aws:s3tables:") {
		t.Errorf("snapshot %+v, table %+v", rep.Snapshot, rep.Table)
	}
	if want := map[string]any{"basis": "report", "at": "2026-12-23T14:39:20.846000Z"}; fmt.Sprint(sw["source_time"]) != fmt.Sprint(want) {
		t.Errorf("source_time %v, want %v, when the snapshot was committed", sw["source_time"], want)
	}
	cov := sw["coverage"].(map[string]any)
	if cov["listing_started_at"] != nil || cov["listing_finished_at"] != nil || cov["consistency"] != "eventual" {
		t.Errorf("coverage %v, want no listing time and eventual", cov)
	}
	if s := fmt.Sprint(sw["source"], sw["scope"]); !strings.Contains(s, "s3://"+want.Bucket) || !strings.Contains(s, "whole") {
		t.Errorf("source and scope %s", s)
	}
}

func mustJSON(t *testing.T, v any) []byte {
	t.Helper()
	b, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

// TestSnapshot: --snapshot reads that state of the table: one of no rows,
// one of a single row, which AWS committed without its fields (refused:
// whether it is a delete marker is not known), the one before the current;
// an ID the table does not have fails, naming those it has, and never
// falls back to the current one. The fixture's main branch holds one state
// only, so the table is edited to have the others on it.
func TestSnapshot(t *testing.T) {
	bin, all := needIceberg(t), readExpected(t).Versions
	fixture := edited(t, "", replace(`"snapshot-id":`+previous+`,"timestamp-ms"`, `"parent-snapshot-id":`+oneRow+`,$0`))
	for id, want := range map[string][]listed{noRows: nil, previous: all, current: all} {
		out, rep, err := importInto(t, Options{Source: fixture, AllVersions: true, Snapshot: id, DuckDB: bin}, openSource)
		if err != nil {
			t.Fatalf("snapshot %s: %v", id, err)
		}
		got, _ := scan(t, out, true)
		same(t, got, want)
		if origin, _ := manifest(t, out); rep.Rows != int64(len(want)) || origin["snapshot_id"] != id {
			t.Errorf("snapshot %s: %d rows, origin %v; want %d rows", id, rep.Rows, origin, len(want))
		}
	}
	out, rep, err := importInto(t, Options{Source: fixture, AllVersions: true, Snapshot: oneRow, DuckDB: bin}, openSource)
	if !errors.Is(err, importer.ErrMalformed) || !strings.Contains(err.Error(), `"a/old-version-removed.txt"`) || rep.Range.RowsRouted+rep.Range.RowsSorted > 1 || dataset.Committed(out) {
		t.Fatalf("the snapshot of one row without its fields: %v, range %+v", err, rep.Range)
	}
	out, _, err = importInto(t, Options{Source: fixture, Snapshot: "42", DuckDB: bin}, openSource)
	if err == nil || !strings.Contains(err.Error(), "no snapshot 42") || !strings.Contains(err.Error(), current) || dataset.Committed(out) {
		t.Fatalf("an unknown snapshot: %v", err)
	}
}

// TestSnapshotOffMain: a snapshot that is not the main branch's current one
// or an ancestor of it is refused, the branch AWS staged and its root alike,
// before duckdb reads it.
func TestSnapshotOffMain(t *testing.T) {
	bin, fixture := needIceberg(t), unpackFixture(t)
	for _, id := range []string{noRows, oneRow} {
		out, rep, err := importInto(t, Options{Source: fixture, AllVersions: true, Snapshot: id, DuckDB: bin}, openSource)
		if want := "snapshot " + id + " is not on the table's main branch"; err == nil || !strings.Contains(err.Error(), want) ||
			!strings.Contains(err.Error(), "has 2: "+current+", "+previous) || rep.Snapshot != nil || dataset.Committed(out) {
			t.Errorf("%v; want %s", err, want)
		}
	}
	// Parents that loop end the walk.
	loop := &table{current: 1, snapshots: []snapshot{{id: 1, parent: 2}, {id: 2, parent: 1}, {id: 3}}}
	if _, err := loop.pin(context.Background(), nil, 3); err == nil || !strings.Contains(err.Error(), "not on the table's main branch") {
		t.Errorf("a loop: %v", err)
	}
}

// TestHistory: the snapshots duckdb lists, as the live table's are read,
// are those the table's metadata file has: IDs, parents, times, sizes, and
// the main branch's the current one, though the table has another branch.
func TestHistory(t *testing.T) {
	bin := needIceberg(t)
	local, err := openLocal(unpackFixture(t))
	if err != nil {
		t.Fatal(err)
	}
	d, err := importer.FindDuckDB(context.Background(), bin)
	if err != nil {
		t.Fatal(err)
	}
	if err := d.Require(context.Background(), "the test", iceberg); err != nil {
		t.Fatal(err)
	}
	listed := &table{catalog: importer.Quote(local.location) + ", version='00006-bbbb54fc-bc37-4ca9-827e-ed5834723f95'"}
	if err := listed.readHistory(context.Background(), d); err != nil {
		t.Fatal(err)
	}
	if len(local.snapshots) != 4 || !slices.Equal(listed.snapshots, local.snapshots) || listed.current != local.current || local.snapshots[3].bytes == 0 {
		t.Fatalf("listed %+v, current %d; want %+v, current %d", listed.snapshots, listed.current, local.snapshots, local.current)
	}
}

// TestNoCurrentSnapshot: a table with snapshots and no current one is not
// taken for an empty table.
func TestNoCurrentSnapshot(t *testing.T) {
	bin := needIceberg(t)
	dir := edited(t, "", replace(`"current-snapshot-id"\s*:\s*[0-9]+`, `"current-snapshot-id": -1`))
	out, _, err := importInto(t, Options{Source: dir, DuckDB: bin}, openSource)
	if err == nil || !strings.Contains(err.Error(), "no current one") || dataset.Committed(out) {
		t.Fatalf("%v", err)
	}
}

// TestCommitTimeRefused: a snapshot whose commit time no manifest can hold
// fails the import, which publishes nothing.
func TestCommitTimeRefused(t *testing.T) {
	bin := needIceberg(t)
	for name, ms := range map[string]string{"year 10000": "253402300800000", "negative": "-1"} {
		dir := edited(t, "", replace(`"timestamp-ms"\s*:\s*[0-9]+`, `"timestamp-ms": `+ms))
		out, _, err := importInto(t, Options{Source: dir, DuckDB: bin}, openSource)
		if err == nil || !strings.Contains(err.Error(), "snapshot "+current+" was committed at ") || dataset.Committed(out) {
			_, sw := manifest(t, out)
			t.Errorf("%s: %v, source_time %v; want the commit time refused", name, err, sw["source_time"])
		}
	}
}

// TestMissingExtension: without the iceberg extension the import fails
// before it writes anything, naming the command that installs it, and does
// not have duckdb download it.
func TestMissingExtension(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("duckdb's extension directory is not under HOME")
	}
	bin, dir, home := importertest.DuckDB(t), unpackFixture(t), t.TempDir()
	t.Setenv("HOME", home)
	out, _, err := importInto(t, Options{Source: dir, DuckDB: bin}, openSource)
	if err == nil || !strings.Contains(err.Error(), `-c "INSTALL iceberg; INSTALL avro"`) {
		t.Errorf("%v; want the command that installs iceberg", err)
	}
	if _, err := os.Stat(out); !os.IsNotExist(err) {
		t.Errorf("left %s", out)
	}
	if e, _ := filepath.Glob(filepath.Join(home, ".duckdb", "extensions", "*", "*", "*")); len(e) != 0 {
		t.Errorf("downloaded %q", e)
	}
}

// TestPrefix: --prefix keeps whole keys, their versions ranked as without
// it, and is the dataset's scope.
func TestPrefix(t *testing.T) {
	bin := needIceberg(t)
	want := slices.DeleteFunc(readExpected(t).Versions, func(l listed) bool { return !strings.HasPrefix(l.Key, "a/") })
	if len(want) == 0 {
		t.Fatal("the fixture has no key under a/")
	}
	out, _, err := importInto(t, Options{Source: unpackFixture(t), AllVersions: true, DuckDB: bin, Common: importer.Common{Prefix: "a/"}}, openSource)
	if err != nil {
		t.Fatal(err)
	}
	got, _ := scan(t, out, true)
	same(t, got, want)
	_, sw := manifest(t, out)
	if s := fmt.Sprint(sw["source"], sw["scope"]); !strings.Contains(s, "/a/") || !strings.Contains(s, "prefix") {
		t.Errorf("source and scope %s", s)
	}
}

// edited is a copy of the fixture with its metadata file's text changed by
// edit, and its file named name when given.
func edited(t *testing.T, name string, edit func(string) string) string {
	t.Helper()
	dir := unpackFixture(t)
	file, err := newestMetadata(dir)
	if err != nil {
		t.Fatal(err)
	}
	p := filepath.Join(dir, "metadata", file)
	b, err := os.ReadFile(p)
	if err != nil {
		t.Fatal(err)
	}
	s := edit(string(b))
	if s == string(b) {
		t.Fatal("the edit changed nothing")
	}
	if name != "" {
		p = filepath.Join(dir, "metadata", name)
	}
	if err := os.WriteFile(p, []byte(s), 0o644); err != nil {
		t.Fatal(err)
	}
	return dir
}

// replace is an edit of every match of re.
func replace(re, with string) func(string) string {
	return func(s string) string { return regexp.MustCompile(re).ReplaceAllString(s, with) }
}

// TestEmptyTable: a table with no snapshot is an empty dataset, its extra
// columns the table's, its origin without a snapshot and its time unknown;
// a snapshot asked for is not there.
func TestEmptyTable(t *testing.T) {
	bin := needIceberg(t)
	dir := edited(t, "", func(s string) string {
		var m map[string]any
		if err := json.Unmarshal([]byte(s), &m); err != nil {
			t.Fatal(err)
		}
		m["snapshots"], m["refs"], m["current-snapshot-id"] = []any{}, map[string]any{}, -1
		m["snapshot-log"] = []any{}
		return string(mustJSON(t, m))
	})
	out, rep, err := importInto(t, Options{Source: dir, DuckDB: bin}, openSource)
	if err != nil {
		t.Fatal(err)
	}
	origin, sw := manifest(t, out)
	if sw["source_time"] != nil {
		t.Errorf("source_time %v, want none", sw["source_time"])
	}
	if _, ok := origin["snapshot_id"]; ok || rep.Rows != 0 || rep.Snapshot != nil || len(rep.ExtraColumns) != 5 || origin["kind"] != Name {
		t.Fatalf("report %+v, origin %v", rep, origin)
	}
	if rows, _ := scan(t, out, false); len(rows) != 0 {
		t.Fatalf("rows %v", rows)
	}
	if _, _, err := importInto(t, Options{Source: dir, Snapshot: current, DuckDB: bin}, openSource); err == nil || !strings.Contains(err.Error(), "no snapshot "+current) {
		t.Fatalf("%v", err)
	}
}

// TestDestinationFirst: a destination the import cannot publish to is
// refused before its source is opened, and left as it was; one with an
// installation --overwrite finishes is not.
func TestDestinationFirst(t *testing.T) {
	opened := errors.New("the source was opened")
	open := func(context.Context, Options) (*table, error) { return nil, opened }
	at := func(d importer.Destination) Options {
		return Options{Source: "ignored", Common: importer.Common{Destination: d}}
	}
	dir := t.TempDir()
	file := filepath.Join(dir, "file")
	if err := os.WriteFile(file, nil, 0o644); err != nil {
		t.Fatal(err)
	}
	if _, _, err := importInto(t, at(importer.Destination{Out: dir}), open); !errors.Is(err, dataset.ErrNotEmpty) {
		t.Errorf("a directory that is not empty: %v", err)
	}
	over := at(importer.Destination{Out: dir, Overwrite: true})
	if _, _, err := importInto(t, over, open); !errors.Is(err, dataset.ErrNotDataset) {
		t.Errorf("--overwrite of what is no dataset: %v", err)
	}
	if left, _ := os.ReadDir(dir); len(left) != 1 {
		t.Errorf("the directory holds %v", left)
	}
	pending := filepath.Join(dataset.NextDir(dir), dataset.ManifestName)
	if err := os.MkdirAll(filepath.Dir(pending), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(pending, nil, 0o644); err != nil {
		t.Fatal(err)
	}
	if _, _, err := importInto(t, over, open); !errors.Is(err, opened) {
		t.Errorf("an installation pending: %v", err)
	}

	for body, want := range map[string]string{"{}": "already holds a dataset", "": opened.Error()} {
		var got []string
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			got = append(got, r.Method+" "+r.URL.Path)
			w.Header().Set("ETag", `"m"`)
			if body == "" {
				w.WriteHeader(http.StatusNotFound)
			}
			fmt.Fprint(w, body)
		}))
		t.Cleanup(srv.Close)
		t.Setenv("AWS_ACCESS_KEY_ID", "test")
		t.Setenv("AWS_SECRET_ACCESS_KEY", "test")
		_, _, err := importInto(t, at(importer.Destination{Out: "s3://out/ds", Remote: &inventory.RemoteOutput{Location: "s3://out/ds", Endpoint: srv.URL, Region: "us-east-1"}}), open)
		if err == nil || !strings.Contains(err.Error(), want) || slices.ContainsFunc(got, func(r string) bool { return r != "GET /out/ds/manifest.json" }) {
			t.Errorf("a bucket whose manifest is %q: %v, requests %q; want %s", body, err, got, want)
		}
	}
}

// TestLocalTable: a local copy must say it is a complete inventory table
// of a bucket; the newest metadata file decides, by its number, not its
// name's order or a directory's.
func TestLocalTable(t *testing.T) {
	for name, c := range map[string]struct {
		re, with, want string
	}{
		"no bucket":        {`"aws\.s3metadata\.source-bucket"`, `"other"`, "does not name the bucket"},
		"a journal":        {`"INVENTORY"`, `"JOURNAL"`, "type is JOURNAL, not INVENTORY"},
		"backfill not run": {`"BACKFILL_COMPLETE"`, `"BACKFILL_IN_PROGRESS"`, "backfill is BACKFILL_IN_PROGRESS"},
		"not JSON":         {`^\{`, `[`, "metadata.json"},
	} {
		if _, err := openLocal(edited(t, "", replace(c.re, c.with))); err == nil || !strings.Contains(err.Error(), c.want) {
			t.Errorf("%s: %v, want %q", name, err, c.want)
		}
	}
	if _, err := openLocal(t.TempDir()); err == nil || !strings.Contains(err.Error(), "not an Iceberg table's directory") {
		t.Errorf("an empty directory: %v", err)
	}
	dir := edited(t, "100000-x.metadata.json", replace(`"current-snapshot-id"\s*:\s*[0-9]+`, `"current-snapshot-id": `+oneRow))
	tb, err := openLocal(dir)
	if err != nil {
		t.Fatal(err)
	}
	if fmt.Sprint(tb.current) != oneRow || !strings.Contains(tb.at(5), "version='100000-x'") || !strings.Contains(tb.at(5), "snapshot_from_id=5") {
		t.Errorf("current %d, reads %s; want 100000-x's", tb.current, tb.at(5))
	}
	if err := os.WriteFile(filepath.Join(dir, "metadata", "0100000-y.metadata.json"), []byte("{}"), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := openLocal(dir); err == nil || !strings.Contains(err.Error(), "one sequence") {
		t.Errorf("two newest files: %v", err)
	}
}

// TestPinnedReadFails: a table whose data cannot be read at the pinned
// snapshot fails the import, with nothing published, though an older
// snapshot could be.
func TestPinnedReadFails(t *testing.T) {
	bin := needIceberg(t)
	dir := edited(t, "", func(s string) string { return s + "\n" })
	if err := os.RemoveAll(filepath.Join(dir, "data", "object_join_key_trunc_2=Jd")); err != nil {
		t.Fatal(err)
	}
	out, rep, err := importInto(t, Options{Source: dir, DuckDB: bin}, openSource)
	if !errors.Is(err, importer.ErrDuckDB) || dataset.Committed(out) {
		t.Fatalf("%v, committed %v", err, dataset.Committed(out))
	}
	if rep.Snapshot == nil || rep.Snapshot.ID != current || rep.Rows != 0 {
		t.Fatalf("report %+v", rep)
	}
	clean(t, out)
}

// TestRealTable imports a table AWS wrote that is not in the repository
// (SWATH_TEST_S3_METADATA_TABLE, its directory) and checks it against
// duckdb's own ranking of its rows.
func TestRealTable(t *testing.T) {
	dir := os.Getenv("SWATH_TEST_S3_METADATA_TABLE")
	if dir == "" {
		t.Skip("set SWATH_TEST_S3_METADATA_TABLE to an inventory table's directory")
	}
	bin := needIceberg(t)
	out, rep, err := importInto(t, Options{Source: dir, DuckDB: bin}, openSource)
	if err != nil {
		t.Fatal(err)
	}
	rows, _ := scan(t, out, false)
	tb, err := openLocal(dir)
	if err != nil {
		t.Fatal(err)
	}
	d, err := importer.FindDuckDB(context.Background(), bin)
	if err != nil {
		t.Fatal(err)
	}
	recs, err := query(context.Background(), d, "LOAD iceberg;\nSELECT hex(encode(key)) FROM "+tb.at(tb.current)+
		" QUALIFY row_number() OVER (PARTITION BY key ORDER BY sequence_number DESC) = 1 AND NOT is_delete_marker ORDER BY encode(key);\n")
	if err != nil {
		t.Fatal(err)
	}
	if len(recs)-1 != len(rows) || rep.Rows != int64(len(rows)) {
		t.Fatalf("%d rows, duckdb ranks %d keys current", len(rows), len(recs)-1)
	}
	for i, r := range recs[1:] {
		if r[0] != strings.ToUpper(fmt.Sprintf("%x", rows[i].Key)) {
			t.Fatalf("row %d: key %q, want %s", i, rows[i].Key, r[0])
		}
	}
	t.Logf("%d rows of %d read", rep.Rows, rep.Counts.RowsRead)
}

// TestNewestMetadata: the highest sequence names the table's metadata; two
// files of one sequence are refused only when it is the highest.
func TestNewestMetadata(t *testing.T) {
	for _, c := range []struct {
		files []string
		want  string // "" refused
	}{
		{[]string{"00001-a.metadata.json", "00002-b.metadata.json"}, "00002-b.metadata.json"},
		{[]string{"00001-a.metadata.json", "00001-b.metadata.json", "00002-c.metadata.json"}, "00002-c.metadata.json"},
		{[]string{"00001-a.metadata.json", "00002-b.metadata.json", "00002-c.metadata.json"}, ""},
		{[]string{"notes.txt"}, ""},
	} {
		dir := t.TempDir()
		if err := os.Mkdir(filepath.Join(dir, "metadata"), 0o755); err != nil {
			t.Fatal(err)
		}
		for _, f := range c.files {
			if err := os.WriteFile(filepath.Join(dir, "metadata", f), []byte("{}"), 0o644); err != nil {
				t.Fatal(err)
			}
		}
		got, err := newestMetadata(dir)
		if (err != nil) != (c.want == "") || got != c.want {
			t.Errorf("%v: %q, %v; want %q", c.files, got, err, c.want)
		}
	}
}
