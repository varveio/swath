// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package s3metadata

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"
	"unsafe"

	seekparquet "github.com/varveio/seekparquet/go"

	"github.com/varveio/swath/internal/dataset"
	"github.com/varveio/swath/internal/importer"
	"github.com/varveio/swath/internal/importer/importertest"
	"github.com/varveio/swath/internal/importer/sorted"
	"github.com/varveio/swath/reader"
)

// reduceAll reduces batches, given as the reads of a sorted range give
// them: the rows out, each KEY/VERSION, with ! for a delete marker and *
// for the latest, and the counts.
func reduceAll(versions bool, batches ...[]Row) ([]string, Counts, error) {
	var out []string
	var total tally
	r := &reducer{versions: versions, total: &total, emit: func(rows []Row) error {
		for _, row := range rows {
			s := row.Key + "/" + row.Data.VersionID
			if row.Data.DeleteMarker {
				s += "!"
			}
			if row.Data.IsLatest {
				s += "*"
			}
			out = append(out, s)
		}
		return nil
	}}
	for _, b := range batches {
		if err := r.add(b); err != nil {
			return out, total.n, err
		}
	}
	err := r.flush()
	return out, total.n, err
}

func version(key, id, seq string) Row {
	return Row{Key: key, Data: Object{VersionID: id, Sequence: seq}}
}

func marker(key, id, seq string) Row {
	r := version(key, id, seq)
	r.Data.DeleteMarker = true
	return r
}

// TestReduce: which row is a key's current one, wherever the reads cut its
// rows, also at the input's end; with versions every row, the first of its
// key the latest, also when it is a delete marker.
func TestReduce(t *testing.T) {
	rows := []Row{
		version("a", "3", "f0"), version("a", "2", "e"), marker("a", "1", "d"), // a current version over a marker
		marker("b", "2", "9"), version("b", "1", "10"), // deleted; "9" is past "10" as bytes
		version("c", "1", "1"),
		marker("d", "2", "2"), version("d", "1", "1"), // ends on a deleted key
	}
	all := []string{"a/3*", "a/2", "a/1!", "b/2!*", "b/1", "c/1*", "d/2!*", "d/1"}
	for size := 1; size <= len(rows); size++ {
		batches := slices.Collect(slices.Chunk(slices.Clone(rows), size))
		got, n, err := reduceAll(false, batches...)
		if want := []string{"a/3*", "c/1*"}; err != nil || !slices.Equal(got, want) || n != (Counts{RowsRead: 8, NoncurrentSuppressed: 4, LatestDeleteMarkers: 2, RowsEmitted: 2}) || n.check(false, 8, 2) != nil {
			t.Errorf("reads of %d: current %q, %+v, %v; want %q", size, got, n, err, want)
		}
		batches = slices.Collect(slices.Chunk(slices.Clone(rows), size))
		got, n, err = reduceAll(true, batches...)
		if err != nil || !slices.Equal(got, all) || n != (Counts{RowsRead: 8, LatestDeleteMarkers: 2, RowsEmitted: 8}) || n.check(true, 8, 8) != nil {
			t.Errorf("reads of %d: versions %q, %+v, %v; want %q", size, got, n, err, all)
		}
	}
	if got, _, err := reduceAll(false, []Row{marker("a", "1", "1")}); err != nil || len(got) != 0 {
		t.Errorf("a marker alone: %q, %v", got, err)
	}
	for name, c := range map[string]struct {
		n             Counts
		read, written int64
	}{
		"a row lost in the reducer": {Counts{RowsRead: 3, RowsEmitted: 1, NoncurrentSuppressed: 1}, 3, 1},
		"a row lost before it":      {Counts{RowsRead: 2, RowsEmitted: 1, NoncurrentSuppressed: 1}, 3, 1},
		"a row lost after it":       {Counts{RowsRead: 2, RowsEmitted: 1, NoncurrentSuppressed: 1}, 2, 0},
	} {
		if err := c.n.check(false, c.read, c.written); !errors.As(err, new(*dataset.InvariantError)) {
			t.Errorf("%s: %v", name, err)
		}
	}
}

// TestReduceRefuses: two rows of a key with one sequence number are
// refused, also among the versions current objects leave out and across
// reads; rows out of the order duckdb was asked for are an invariant
// broken.
func TestReduceRefuses(t *testing.T) {
	for _, versions := range []bool{false, true} {
		for name, batches := range map[string][][]Row{
			"the first two":       {{version("a", "2", "5"), version("a", "1", "5")}},
			"across reads":        {{version("a", "2", "5")}, {version("a", "1", "5")}},
			"noncurrent versions": {{version("a", "3", "6"), version("a", "2", "5"), marker("a", "1", "5")}},
		} {
			if got, _, err := reduceAll(versions, batches...); !errors.Is(err, importer.ErrMalformed) {
				t.Errorf("versions %v, %s: %q, %v; want ErrMalformed", versions, name, got, err)
			}
		}
		if _, _, err := reduceAll(versions, []Row{version("a", "1", "5"), version("a", "2", "6")}); !errors.As(err, new(*dataset.InvariantError)) {
			t.Errorf("versions %v, an older row first: %v", versions, err)
		}
		if _, _, err := reduceAll(versions, []Row{version("b", "1", "5"), version("a", "1", "5")}); !errors.As(err, new(*importer.OrderError)) {
			t.Errorf("versions %v, keys descending: %v", versions, err)
		}
		// One sequence number under two keys is no tie.
		if got, _, err := reduceAll(versions, []Row{version("a", "1", "5"), version("b", "1", "5")}); err != nil || len(got) != 2 {
			t.Errorf("versions %v, two keys: %q, %v", versions, got, err)
		}
	}
}

// TestCheck: the rows no import can hold are refused, and a row kept is
// put as a listing gives it: a null version ID is "null", a delete marker
// has no size, ETag, storage class or checksum.
func TestCheck(t *testing.T) {
	row := func(edit func(*entry)) *entry {
		e := &entry{bucket: []byte("b"), hasMarker: true, row: Row{Key: "k", Data: Object{Sequence: "1", VersionID: "v", Size: 3, HasSize: true, ETag: "e", StorageClass: "STANDARD", ChecksumAlgorithm: "CRC32"}}}
		edit(e)
		return e
	}
	for name, edit := range map[string]func(*entry){
		"another bucket":     func(e *entry) { e.bucket = []byte("bb") },
		"a null bucket":      func(e *entry) { e.bucket = nil },
		"no sequence number": func(e *entry) { e.row.Data.Sequence = "" },
		"an unknown marker":  func(e *entry) { e.hasMarker = false },
		"an empty key":       func(e *entry) { e.row.Key = "" },
		"a long key":         func(e *entry) { e.row.Key = strings.Repeat("k", importer.MaxKeyBytes+1) },
		"a negative size":    func(e *entry) { e.row.Data.Size = -1 },
	} {
		if err := row(edit).check("b"); !errors.Is(err, importer.ErrMalformed) {
			t.Errorf("%s: %v; want ErrMalformed", name, err)
		}
	}
	if err := row(func(e *entry) { e.hasMarker = false }).check("b"); err == nil || !strings.HasSuffix(err.Error(), `version "v": is_delete_marker is null, so whether it is an object or a delete marker is not known`) {
		t.Errorf("an unknown marker: %v; want only that the row's kind is not known", err)
	}
	e := row(func(e *entry) { e.row.Data.VersionID = "" })
	if err := e.check("b"); err != nil || e.row.Data.VersionID != "null" || !e.row.Data.HasSize || e.row.Data.ETag != "e" {
		t.Errorf("a null version ID: %+v, %v", e.row.Data, err)
	}
	e = row(func(e *entry) { e.row.Data.DeleteMarker = true })
	if err := e.check("b"); err != nil || e.row.Data != (Object{Sequence: "1", VersionID: "v", DeleteMarker: true}) {
		t.Errorf("a delete marker: %+v, %v", e.row.Data, err)
	}
}

// valuesTable is a table of rows given as SQL VALUES (key, sequence
// number, version ID, delete marker), read as the live table is but
// without the iceberg extension: bucket b, one snapshot, 7.
func valuesTable(rows string) func(context.Context, Options) (*table, error) {
	return func(context.Context, Options) (*table, error) {
		return &table{bucket: "b", current: 7, snapshots: []snapshot{{id: 7, committed: time.Unix(0, 0).UTC()}}, at: func(int64) string {
			return `(SELECT 'b' AS bucket, key, seq AS sequence_number, vid AS version_id, dm AS is_delete_marker, 1::BIGINT AS size,
				TIMESTAMP '2026-01-02 03:04:05.678901' AS last_modified_date, 'e' AS e_tag, 'STANDARD' AS storage_class FROM (` + rows + `) v(key, seq, vid, dm))`
		}}, nil
	}
}

// TestHotKeyRange: with a splitter equal to a key of many versions, the
// key's rows stay in one range (and one part), so one row of it is
// current. Two thirds of the rows are one key's: every sample's quantile
// in the middle is that key.
func TestHotKeyRange(t *testing.T) {
	bin := importertest.DuckDB(t)
	const versions, others = 6000, 3000
	rows := fmt.Sprintf(`SELECT 'hot', printf('%%08x', i), 'v' || i, false FROM range(1, %d) t(i)
		UNION ALL SELECT printf('%%s%%06d', CASE WHEN i %% 2 = 0 THEN 'a' ELSE 'z' END, i), '1', 'v', false FROM range(%d) t(i)`, versions+1, others)
	for _, all := range []bool{false, true} {
		out, rep, err := importInto(t, Options{Source: "ignored", AllVersions: all, DuckDB: bin, Common: importer.Common{PartSize: 16 << 10}}, valuesTable(rows))
		if err != nil {
			t.Fatal(err)
		}
		if rep.Range.Splitters < 2 || rep.Range.RowsRouted != versions+others {
			t.Fatalf("range %+v", rep.Range)
		}
		got, _ := scan(t, out, all)
		hot := slices.DeleteFunc(slices.Clone(got), func(l listed) bool { return l.Key != "hot" })
		if !all {
			if len(got) != others+1 || len(hot) != 1 || rep.Counts.NoncurrentSuppressed != versions-1 {
				t.Fatalf("%d rows, %d of the hot key, %+v", len(got), len(hot), rep.Counts)
			}
			continue
		}
		if len(hot) != versions {
			t.Fatalf("%d versions of the hot key, want %d", len(hot), versions)
		}
		for i, l := range hot {
			if want := fmt.Sprintf("v%d", versions-i); *l.VersionID != want || l.IsLatest != (i == 0) {
				t.Fatalf("version %d is %s, want %s", i, l, want)
			}
		}
	}
}

// TestRowsRefused: a malformed row fails the import, wherever it is among
// its key's rows, and nothing is published.
func TestRowsRefused(t *testing.T) {
	bin := importertest.DuckDB(t)
	for name, c := range map[string]struct{ rows, want string }{
		"tied sequence numbers": {`VALUES ('a', '3', 'v3', false), ('a', '2', 'v2', false), ('a', '2', 'v1', true)`, "two rows of sequence_number 2"},
		"no sequence number":    {`VALUES ('a', '3', 'v3', false), ('a', NULL, 'v2', false)`, "no sequence_number"},
		"no key":                {`VALUES ('a', '3', 'v3', false), (NULL, '1', 'v2', false)`, "empty key"},
	} {
		for _, prefix := range []string{"", "a"} {
			out, _, err := importInto(t, Options{Source: "ignored", DuckDB: bin, Common: importer.Common{Prefix: prefix}}, valuesTable(c.rows))
			if !errors.Is(err, importer.ErrMalformed) || !strings.Contains(err.Error(), c.want) || dataset.Committed(out) {
				t.Errorf("%s, prefix %q: %v; want ErrMalformed: %s", name, prefix, err, c.want)
			}
			clean(t, out)
		}
	}
}

// TestRepeatedVersion: with versions, a version ID two of a key's rows have
// fails the import, wherever they are among its rows, a null one being
// "null"; for current objects the noncurrent rows are left out.
func TestRepeatedVersion(t *testing.T) {
	bin := importertest.DuckDB(t)
	for rows, want := range map[string]string{
		`VALUES ('a', '3', 'v1', false), ('a', '2', 'v2', false), ('a', '1', 'v1', false), ('b', '1', 'v2', false)`: "key a: v1 is listed twice",
		`VALUES ('a', '3', NULL, false), ('a', '2', 'v2', false), ('a', '1', 'null', true)`:                         "key a: null is listed twice",
	} {
		out, _, err := importInto(t, Options{Source: "ignored", AllVersions: true, DuckDB: bin}, valuesTable(rows))
		if !errors.Is(err, importer.ErrMalformed) || !strings.Contains(err.Error(), want) || dataset.Committed(out) {
			t.Errorf("%v; want ErrMalformed: %s", err, want)
		}
		clean(t, out)
		if _, _, err := importInto(t, Options{Source: "ignored", DuckDB: bin}, valuesTable(rows)); err != nil {
			t.Errorf("current objects: %v", err)
		}
	}
}

// TestSequenceBytes: a key's rows rank by their sequence numbers' bytes,
// of whatever length and case, not as numbers or in a collation; times
// keep their microseconds, read as UTC.
func TestSequenceBytes(t *testing.T) {
	bin := importertest.DuckDB(t)
	out, _, err := importInto(t, Options{Source: "ignored", AllVersions: true, DuckDB: bin},
		valuesTable(`VALUES ('k', '10', 'v10', false), ('k', '9', 'v9', false), ('k', 'B', 'vB', false), ('k', 'a', NULL, false), ('k', '100', 'v100', true)`))
	if err != nil {
		t.Fatal(err)
	}
	rows, _ := scan(t, out, true)
	var ids []string
	for _, r := range rows {
		ids = append(ids, *r.VersionID)
	}
	if want := []string{"null", "vB", "v9", "v100", "v10"}; !slices.Equal(ids, want) {
		t.Fatalf("versions %q, want %q", ids, want)
	}
	if rows[0].LastModified != "2026-01-02T03:04:05Z" {
		t.Fatalf("time %s", rows[0].LastModified)
	}
	// scan truncates to the second; the microseconds are read from the part.
	if got := lastModifiedMicros(t, out); got != 678901 {
		t.Fatalf("last_modified holds %d microseconds past the second, want 678901", got)
	}
}

// TestMatch: a table is read by its columns' names: one it needs missing,
// or of another type, is refused; those it does not know are dropped and
// named.
func TestMatch(t *testing.T) {
	var have []tableColumn
	for _, c := range columns {
		have = append(have, tableColumn{c.name, c.typ})
	}
	read, dropped, err := match(append([]tableColumn{{"annotation", "VARCHAR"}}, have...))
	if err != nil || len(read) != len(columns) || !slices.Equal(dropped, []string{"annotation"}) {
		t.Fatalf("%d columns, dropped %q, %v", len(read), dropped, err)
	}
	without := func(name string) []tableColumn {
		return slices.DeleteFunc(slices.Clone(have), func(c tableColumn) bool { return c.name == name })
	}
	if _, _, err := match(without("sequence_number")); err == nil || !strings.Contains(err.Error(), "no sequence_number column") {
		t.Errorf("no sequence_number: %v", err)
	}
	read, _, err = match(without("kms_key_arn"))
	if err != nil {
		t.Fatal(err)
	}
	if _, extra := newSchema(false, read); slices.Contains(extra, "kms_key_arn") || !slices.Contains(extra, "sequence_number") {
		t.Errorf("extra columns %q of a table without kms_key_arn", extra)
	}
	if _, _, err := match(append(without("size"), tableColumn{"size", "VARCHAR"})); err == nil || !strings.Contains(err.Error(), "size column is VARCHAR") {
		t.Errorf("a size of text: %v", err)
	}
}

// TestSeedFrom: a previous import's cuts are the splitters, one of them a
// key of many versions, and the rows are the unseeded import's; a dataset
// of another bucket seeds nothing and fails the import.
func TestSeedFrom(t *testing.T) {
	bin := importertest.DuckDB(t)
	const rows = `SELECT printf('k%05d', i // 3), printf('%04x', i % 3), 'v' || (i % 3), i % 3 = 2 AND i % 2 = 0 FROM range(30000) t(i)`
	o := Options{Source: "ignored", AllVersions: true, DuckDB: bin, Common: importer.Common{PartSize: 16 << 10}}
	seed, _, err := importInto(t, o, valuesTable(rows))
	if err != nil {
		t.Fatal(err)
	}
	want, _ := scan(t, seed, true)
	o.SeedFrom = seed
	out, rep, err := importInto(t, o, valuesTable(rows))
	if err != nil {
		t.Fatal(err)
	}
	if rep.Range.SplitterSource != sorted.SplitterSeed || rep.Range.SeedCutsFile != "read" || rep.Range.Splitters == 0 {
		t.Fatalf("range %+v", rep.Range)
	}
	got, _ := scan(t, out, true)
	if len(got) != 30000 {
		t.Fatalf("%d rows", len(got))
	}
	same(t, got, want)

	other := func(ctx context.Context, o Options) (*table, error) {
		tb, err := valuesTable(rows)(ctx, o)
		tb.bucket = "other"
		return tb, err
	}
	if out, _, err := importInto(t, o, other); err == nil || errors.Is(err, importer.ErrMalformed) || dataset.Committed(out) {
		t.Fatalf("a seed of another bucket: %v", err)
	}
}

// lastModifiedMicros is the microseconds past the second of the first row's
// last_modified in dir's dataset.
func lastModifiedMicros(t *testing.T, dir string) int64 {
	t.Helper()
	ctx := context.Background()
	d, err := reader.OpenDir(ctx, dir, seekparquet.OpenOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	micros := int64(-1)
	err = d.SeekParquet().Scan(ctx, seekparquet.Query{Columns: []string{"last_modified"}}, nil, func(b *seekparquet.Batch) error {
		if micros < 0 && b.Len() > 0 {
			micros = b.Row(0).Values[0].Int64() % 1_000_000
		}
		return nil
	})
	if err != nil || micros < 0 {
		t.Fatalf("no rows: %v", err)
	}
	return micros
}

// TestKeptRowsOwnTheirStrings: for current objects a kept row does not view
// the batch it was read in, which its key's suppressed versions fill.
func TestKeptRowsOwnTheirStrings(t *testing.T) {
	in := []Row{
		{Key: "k", Data: Object{Sequence: "2", VersionID: "v2", ETag: "e", StorageClass: "STANDARD", HasSize: true}},
		{Key: "k", Data: Object{Sequence: "1", VersionID: "v1", ETag: "e", StorageClass: "STANDARD", HasSize: true}},
	}
	for _, versions := range []bool{false, true} {
		var got []Row
		var total tally
		r := &reducer{versions: versions, total: &total, emit: func(rows []Row) error {
			got = append(got, rows...)
			return nil
		}}
		if err := errors.Join(r.add(slices.Clone(in)), r.flush()); err != nil {
			t.Fatal(err)
		}
		views := unsafe.StringData(got[0].Key) == unsafe.StringData(in[0].Key) ||
			unsafe.StringData(got[0].Data.VersionID) == unsafe.StringData(in[0].Data.VersionID)
		if got[0].Key != "k" || got[0].Data.VersionID != "v2" || got[0].Data.ETag != "e" {
			t.Fatalf("versions=%v: row %+v", versions, got[0])
		}
		if views != versions { // with versions every row is kept: the batch is all theirs
			t.Errorf("versions=%v: the kept row views its read batch: %v", versions, views)
		}
	}
}
