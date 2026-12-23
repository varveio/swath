// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package gcsinsights

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	seekparquet "github.com/varveio/seekparquet/go"

	"github.com/varveio/swath/internal/dataset"
	"github.com/varveio/swath/internal/importer"
	"github.com/varveio/swath/internal/importer/gcsinsights/bigquerytest"
	"github.com/varveio/swath/internal/inventory"
	"github.com/varveio/swath/internal/schema"
	"github.com/varveio/swath/internal/source"
	"github.com/varveio/swath/internal/source/objhttp"
	"github.com/varveio/swath/reader"
)

var snapshot = time.Date(2026, 12, 1, 2, 3, 4, 567891000, time.UTC)

func at(s string) time.Time {
	t, err := time.Parse(time.RFC3339Nano, s)
	if err != nil {
		panic(err)
	}
	return t
}

// object is a live object's row of the view, with more's columns.
func object(name string, generation int64, more bigquerytest.Row) bigquerytest.Row {
	r := bigquerytest.Row{"snapshotTime": snapshot, "bucket": "logs", "name": name, "generation": generation, "metageneration": int64(1),
		"size": int64(5), "etag": fmt.Sprintf("e%d", generation), "storageClass": "STANDARD",
		"timeCreated": at("2026-11-05T01:02:03.004Z"), "updated": at("2026-11-06T01:02:03.456Z"), "timeStorageClassUpdated": at("2026-11-05T01:02:03.004Z"),
		"mediaLink": "https://example.invalid/" + name}
	maps.Copy(r, more)
	return r
}

// The names whose UTF-8 order is not the order of their UTF-16 units: the
// last sorts first in UTF-16.
const (
	privateUse = "a\uE000"
	lastBMP    = "a\uFFFF"
	emoji      = "a\U0001F600"
)

// fixture is a dataset of two buckets, in no order: logs holds five live
// objects, three noncurrent generations (one of a name with no live one)
// and two soft-deleted ones.
func fixture() []bigquerytest.Row {
	deleted := at("2026-11-20T00:00:00.001Z")
	return []bigquerytest.Row{
		object(emoji, 40, nil),
		object("empty", 50, bigquerytest.Row{"size": int64(0), "md5Hash": "d41d8cd98f00b204e9800998ecf8427e", "crc32c": int64(0), "storageClass": "NEARLINE",
			"componentCount": int64(0), "eventBasedHold": false, "customTime": time.UnixMicro(0).UTC()}),
		object(lastBMP, 30, bigquerytest.Row{"componentCount": int64(3), "crc32c": int64(1), "encryptionType": "CUSTOMER_MANAGED"}), // composed: no MD5
		object("logs/hello", 61, bigquerytest.Row{"md5Hash": "5d41402abc4b2a76b9719d911017c592", "crc32c": int64(2591144780), "metageneration": int64(7),
			"contentType": "text/plain", "contentEncoding": "gzip", "encryptionType": "GOOGLE_MANAGED", "customTime": at("1969-12-31T23:59:59.999999Z"),
			"eventBasedHold": true, "temporaryHold": false, "retentionExpirationTime": at("2027-01-01T00:00:00Z")}),
		object("logs/hello", 60, bigquerytest.Row{"timeDeleted": deleted}),
		object("logs/hello", 59, bigquerytest.Row{"timeDeleted": deleted, "size": int64(4)}),
		object("logs/hello", 58, bigquerytest.Row{"timeDeleted": deleted, "softDeleteTime": deleted, "hardDeleteTime": at("2026-12-20T00:00:00Z")}),
		object("logs/gone", 70, bigquerytest.Row{"timeDeleted": deleted}),
		object("soft", 80, bigquerytest.Row{"softDeleteTime": deleted, "hardDeleteTime": at("2026-12-20T00:00:00Z")}),
		object(privateUse, 20, nil),
		object("other", 90, bigquerytest.Row{"bucket": "media"}),
		object("other-soft", 91, bigquerytest.Row{"bucket": "media", "softDeleteTime": deleted}),
	}
}

// serve is a server of the fixture whose answers come in pages of two rows.
func serve(t *testing.T, set func(*bigquerytest.Server)) *bigquerytest.Server {
	t.Helper()
	s := &bigquerytest.Server{Objects: fixture(), PageRows: 2, Bills: 10 << 20}
	for _, b := range []string{"logs", "media", "nothing"} {
		s.Buckets = append(s.Buckets, bigquerytest.Row{"snapshotTime": snapshot, "name": b})
	}
	if set != nil {
		set(s)
	}
	return bigquerytest.New(t, s)
}

// importFrom imports bucket logs of s, with o's options, into a fresh
// directory.
func importFrom(t *testing.T, s *bigquerytest.Server, o Options) (string, *Report, error) {
	t.Helper()
	o.Source, o.Bucket, o.Endpoint, o.CredentialsFile = bigquerytest.Source, cmp.Or(o.Bucket, "logs"), s.Endpoint(), s.CredentialsFile()
	o.Out = cmp.Or(o.Out, filepath.Join(t.TempDir(), "out"))
	o.retry = objhttp.Retry{MaxAttempts: 3, BaseBackoff: time.Millisecond, MaxBackoff: time.Millisecond}
	rep, err := Run(context.Background(), o)
	return o.Out, rep, err
}

// scan is the dataset in dir read with the public reader, its schema
// checked: each row as KEY then COLUMN=VALUE for every column of cols that
// is not null, a time in RFC 3339.
func scan(t *testing.T, dir string, cols []schema.Column[Object]) []string {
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
	var names []string
	types := map[string]schema.Type{}
	for _, c := range cols {
		names = append(names, c.Name)
		types[c.Name] = c.Type
	}
	var out []string
	err = d.SeekParquet().Scan(ctx, seekparquet.Query{Columns: names}, nil, func(b *seekparquet.Batch) error {
		for i := range b.Len() {
			r := b.Row(i)
			f := []string{string(r.Key)}
			for j, c := range r.Columns {
				v := r.Values[j]
				if v.IsNull() {
					continue
				}
				s := ""
				switch types[c] {
				case schema.String:
					s = string(v.Bytes())
				case schema.Bool:
					s = fmt.Sprint(v.Boolean())
				case schema.TimestampMicros:
					s = time.UnixMicro(v.Int64()).UTC().Format(time.RFC3339Nano)
				default:
					s = fmt.Sprint(v.Int64())
				}
				f = append(f, c+"="+s)
			}
			out = append(out, strings.Join(f, " "))
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	return out
}

func sameRows(t *testing.T, got, want []string) {
	t.Helper()
	for i := range max(len(got), len(want)) {
		g, w := "(none)", "(none)"
		if i < len(got) {
			g = got[i]
		}
		if i < len(want) {
			w = want[i]
		}
		if g != w {
			t.Errorf("row %d:\n got %q\nwant %q", i, g, w)
		}
	}
}

// plain is the columns of an object that only object's defaults set, after
// its size.
const plainTimes = " created_at=2026-11-05T01:02:03.004Z"

// TestImport: every column of the live objects, in the order of their
// names' bytes, from a result of several pages; and what the report and the
// manifest say of it.
func TestImport(t *testing.T) {
	s := serve(t, func(s *bigquerytest.Server) { s.Polls = 2 })
	dir, rep, err := importFrom(t, s, Options{})
	if err != nil {
		t.Fatal(err)
	}
	const updated, changed = " last_modified=2026-11-06T01:02:03.456Z", " storage_class_changed_at=2026-11-05T01:02:03.004Z"
	sameRows(t, scan(t, dir, objectsSchema.Columns), []string{
		privateUse + " size=5" + updated + " etag=e20 generation=20 metageneration=1 storage_class=STANDARD" + plainTimes + changed,
		lastBMP + " size=5" + updated + " etag=e30 generation=30 metageneration=1 storage_class=STANDARD crc32c=AAAAAQ==" + plainTimes +
			" component_count=3 encryption_type=CUSTOMER_MANAGED" + changed,
		emoji + " size=5" + updated + " etag=e40 generation=40 metageneration=1 storage_class=STANDARD" + plainTimes + changed,
		"empty size=0" + updated + " etag=e50 generation=50 metageneration=1 storage_class=NEARLINE md5=1B2M2Y8AsgTpgAmY7PhCfg== crc32c=AAAAAA==" + plainTimes +
			" component_count=0" + changed + " custom_time=1970-01-01T00:00:00Z event_based_hold=false",
		"logs/hello size=5" + updated + " etag=e61 generation=61 metageneration=7 storage_class=STANDARD md5=XUFAKrxLKna5cZ2REBfFkg== crc32c=mnG7TA== content_type=text/plain" + plainTimes +
			" content_encoding=gzip encryption_type=GOOGLE_MANAGED" + changed + " custom_time=1969-12-31T23:59:59.999999Z event_based_hold=true temporary_hold=false retention_expiration_time=2027-01-01T00:00:00Z",
	})

	if want := (Counts{BucketRows: 10, RowsRead: 5, NoncurrentSkipped: 3, SoftDeletedSkipped: 2, RowsEmitted: 5}); rep.Counts != want {
		t.Errorf("counts %+v, want %+v", rep.Counts, want)
	}
	if rep.SchemaID != string(reader.GCSObjectsV1) || rep.SnapshotTime != "2026-12-01T02:03:04.567891Z" || rep.Rows != 5 || rep.Parts != 1 || rep.Cuts != "written" ||
		rep.JobID != "job_1" || rep.BytesBilled != 20<<20 || rep.BytesProcessed != 20<<20 || rep.BillingProject != bigquerytest.Project || rep.Retries != 0 {
		t.Errorf("report %+v", rep)
	}
	if len(rep.Queries) != 2 {
		t.Fatalf("%d queries", len(rep.Queries))
	}
	q := *rep.Queries[1]
	q.QueryMs = 0
	if want := (QueryReport{Name: "objects", JobID: "job_1", Location: "US", BytesProcessed: 10 << 20, BytesBilled: 10 << 20, Polls: 2, PagesRead: 3, RowsRead: 5}); q != want {
		t.Errorf("the objects query %+v, want %+v", q, want)
	}
	if rep.Attempts != 2+4+2+2 { // two queries, two polls and the first page of each, their jobs, two more pages
		t.Errorf("%d requests", rep.Attempts)
	}
	if want := []string{"content_encoding", "component_count", "encryption_type", "storage_class_changed_at", "custom_time", "event_based_hold", "temporary_hold", "retention_expiration_time"}; !slices.Equal(rep.ExtraColumns, want) {
		t.Errorf("extra columns %q", rep.ExtraColumns)
	}
	if !slices.Contains(rep.Dropped, "metadata") || slices.Contains(rep.Dropped, "name") {
		t.Errorf("dropped columns %q", rep.Dropped)
	}

	m := manifest(t, dir)
	for member, want := range map[string]string{
		"source":                 `{"kind":"gcs","uri":"gs://logs","container":"logs"}`,
		"scope":                  `{"kind":"whole"}`,
		"coverage":               `{"complete":true,"stop_reason":"end_of_scope","unreadable":0,"exclusions":[],"filters":[]}`,
		"committed_object_bytes": "20",
		"origin":                 `{"kind":"gcs-insights","project":"my-project","dataset":"my_insights","view":"object_attributes_latest_snapshot_view","snapshot_time":"2026-12-01T02:03:04.567891Z","job_id":"job_1","bytes_billed":20971520}`,
	} {
		if got := compact(t, m[member]); got != want {
			t.Errorf("%s %s\nwant %s", member, got, want)
		}
	}
	// A listing of the bucket can be seeded from it.
	if cuts, file, err := inventory.DatasetCuts(dir, source.Locator{Kind: "gcs", Root: "gs://logs", Container: "logs"}); err != nil || file != "read" || len(cuts) == 0 {
		t.Errorf("cuts %v, %s, %v", cuts, file, err)
	}
}

// manifest is what dir's manifest says under extensions.swath, by member.
func manifest(t *testing.T, dir string) map[string]json.RawMessage {
	t.Helper()
	b, err := os.ReadFile(filepath.Join(dir, dataset.ManifestName))
	if err != nil {
		t.Fatal(err)
	}
	var m struct {
		Extensions struct {
			Swath map[string]json.RawMessage `json:"swath"`
		} `json:"extensions"`
	}
	if err := json.Unmarshal(b, &m); err != nil {
		t.Fatal(err)
	}
	return m.Extensions.Swath
}

func compact(t *testing.T, raw json.RawMessage) string {
	t.Helper()
	b, err := json.Marshal(raw)
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

// TestImportVersions: with AllVersions a name's generations, live and
// noncurrent, ascending as a generations listing has them; the soft-deleted
// ones are left out.
func TestImportVersions(t *testing.T) {
	dir, rep, err := importFrom(t, serve(t, nil), Options{AllVersions: true})
	if err != nil {
		t.Fatal(err)
	}
	var cols []schema.Column[Object]
	for _, c := range generationsSchema.Columns {
		if slices.Contains([]string{"size", "generation", "is_latest", "deleted_at"}, c.Name) {
			cols = append(cols, c)
		}
	}
	const deleted = " is_latest=false deleted_at=2026-11-20T00:00:00.001Z"
	sameRows(t, scan(t, dir, cols), []string{
		privateUse + " size=5 generation=20 is_latest=true",
		lastBMP + " size=5 generation=30 is_latest=true",
		emoji + " size=5 generation=40 is_latest=true",
		"empty size=0 generation=50 is_latest=true",
		"logs/gone size=5 generation=70" + deleted,
		"logs/hello size=4 generation=59" + deleted,
		"logs/hello size=5 generation=60" + deleted,
		"logs/hello size=5 generation=61 is_latest=true",
	})
	if want := (Counts{BucketRows: 10, RowsRead: 8, SoftDeletedSkipped: 2, RowsEmitted: 8}); rep.Counts != want || rep.SchemaID != string(reader.GCSGenerationsV1) {
		t.Errorf("counts %+v, want %+v; schema %s", rep.Counts, want, rep.SchemaID)
	}
}

// TestImportPrefix: the names under a prefix, compared as bytes, and the
// scope recorded; the counts are of those names.
func TestImportPrefix(t *testing.T) {
	for prefix, want := range map[string][]string{
		"logs/":   {"logs/hello"},
		"a\uFFFF": {lastBMP},
		"LOGS/":   nil,
	} {
		dir, rep, err := importFrom(t, serve(t, nil), Options{Common: importer.Common{Prefix: prefix}})
		if err != nil {
			t.Fatal(err)
		}
		sameRows(t, scan(t, dir, nil), want)
		m := manifest(t, dir)
		if src, scope := compact(t, m["source"]), compact(t, m["scope"]); src != `{"kind":"gcs","uri":"gs://logs/`+prefix+`","container":"logs"}` || scope != `{"kind":"prefix","prefix":"`+prefix+`"}` {
			t.Errorf("%q: source %s, scope %s", prefix, src, scope)
		}
		if n := rep.Counts; prefix == "logs/" && (n.BucketRows != 10 || n.NoncurrentSkipped != 3 || n.SoftDeletedSkipped != 1) {
			t.Errorf("counts %+v", n)
		}
	}
}

// TestImportEmpty: a bucket the dataset covers and has no object of, and
// one whose objects are all of kinds left out, are empty datasets of the
// snapshot; the rows are not asked for.
func TestImportEmpty(t *testing.T) {
	for bucket, queries := range map[string]int{"nothing": 2, "gone": 1} {
		s := serve(t, func(s *bigquerytest.Server) {
			s.Objects = append(s.Objects, object("x", 1, bigquerytest.Row{"bucket": "gone", "timeDeleted": snapshot}))
		})
		dir, rep, err := importFrom(t, s, Options{Bucket: bucket})
		if err != nil {
			t.Fatalf("%s: %v", bucket, err)
		}
		if rows := scan(t, dir, nil); len(rows) != 0 || rep.SnapshotTime != "2026-12-01T02:03:04.567891Z" || rep.JobID != "" || len(s.Queries()) != queries {
			t.Errorf("%s: rows %q, %d queries, report %+v", bucket, rows, len(s.Queries()), rep)
		}
	}
}

// TestRefused: what fails an import, saying why; nothing is published, and
// no work is left. What is refused before the first page of the rows is
// converted (early) leaves no output directory, so the import can be run
// again as it was.
func TestRefused(t *testing.T) {
	rowsOf := func(change func(rows [][]any) [][]any) func(*bigquerytest.Server) {
		return func(s *bigquerytest.Server) {
			s.Rows = func(sql string, rows [][]any) [][]any {
				if strings.Contains(sql, "@snapshot") {
					return change(rows)
				}
				return rows
			}
		}
	}
	refuse := func(method string, page int, r *bigquerytest.Refusal) func(*bigquerytest.Server) {
		return func(s *bigquerytest.Server) {
			s.Refuse = func(c bigquerytest.Call) *bigquerytest.Refusal {
				if c.Method == method && c.Page == page && strings.Contains(c.SQL, "@snapshot") {
					return r
				}
				return nil
			}
		}
	}
	with := func(rows ...bigquerytest.Row) func(*bigquerytest.Server) {
		return func(s *bigquerytest.Server) { s.Objects = append(s.Objects, rows...) }
	}
	swap := func(rows [][]any) [][]any { rows[2], rows[3] = rows[3], rows[2]; return rows }
	survey := func(r *bigquerytest.Refusal) func(*bigquerytest.Server) {
		return func(s *bigquerytest.Server) { s.Refuse = func(bigquerytest.Call) *bigquerytest.Refusal { return r } }
	}
	versions := Options{AllVersions: true}
	for name, c := range map[string]struct {
		set   func(*bigquerytest.Server)
		opt   Options
		is    error
		want  string
		early bool
	}{
		"no right to query at all": {set: survey(bigquerytest.AccessDenied), want: "the survey query: BigQuery 403 accessDenied", early: true},
		"BigQuery not serving":     {set: survey(bigquerytest.Unavailable), want: "the survey query: after 3 attempts: BigQuery 503", early: true},
		"bucket not covered":       {opt: Options{Bucket: "absent"}, want: "bucket absent is not in dataset my-project.my_insights", early: true},
		"two snapshots":            {set: with(object("z", 1, bigquerytest.Row{"snapshotTime": snapshot.Add(time.Hour)})), is: importer.ErrMalformed, want: "2 snapshot times", early: true},
		"no snapshot time": {set: func(s *bigquerytest.Server) {
			s.Objects = []bigquerytest.Row{object("z", 1, bigquerytest.Row{"snapshotTime": nil})}
		}, is: importer.ErrMalformed, want: "snapshotTime", early: true},
		"no name":                 {set: with(object("", 1, bigquerytest.Row{"name": nil})), is: importer.ErrMalformed, want: "no name"},
		"no name, under a prefix": {set: with(object("", 1, bigquerytest.Row{"name": nil})), opt: Options{Common: importer.Common{Prefix: "logs/"}}, is: importer.ErrMalformed, want: "no name"},
		"no generation":           {set: with(object("z", 1, bigquerytest.Row{"generation": nil})), is: importer.ErrMalformed, want: `object "z": no generation`},
		"no size":                 {set: with(object("z", 1, bigquerytest.Row{"size": nil})), is: importer.ErrMalformed, want: `object "z": no size`},
		"MD5 not hexadecimal":     {set: with(object("z", 1, bigquerytest.Row{"md5Hash": "XUFAKrxLKna5cZ2REBfFkg=="})), is: importer.ErrMalformed, want: "md5Hash"},
		"MD5 too short":           {set: with(object("z", 1, bigquerytest.Row{"md5Hash": "5d41"})), is: importer.ErrMalformed, want: "md5Hash"},
		"CRC32C of 33 bits":       {set: with(object("z", 1, bigquerytest.Row{"crc32c": int64(1 << 32)})), is: importer.ErrMalformed, want: "crc32c"},
		"name too long":           {set: with(object(strings.Repeat("z", 1025), 1, nil)), is: importer.ErrMalformed, want: "1025 bytes"},
		"two live generations":    {set: with(object("empty", 51, nil)), is: importer.ErrMalformed, want: `object "empty" has two live generations, 50 and 51`},
		"two live, versions":      {set: with(object("empty", 51, nil)), opt: versions, is: importer.ErrMalformed, want: "two live generations"},
		"live not newest":         {set: with(object("empty", 51, bigquerytest.Row{"timeDeleted": snapshot})), opt: versions, is: importer.ErrMalformed, want: "newer than the live one, 50"},
		"generation twice":        {set: with(object("logs/gone", 70, bigquerytest.Row{"timeDeleted": snapshot})), opt: versions, is: importer.ErrMalformed, want: "generation 70 after 70"},
		"names out of order":      {set: rowsOf(swap), is: importer.ErrMalformed, want: "sorts before the previous key"},
		"generations out of order": {set: rowsOf(func(rows [][]any) [][]any { rows[5], rows[6] = rows[6], rows[5]; return rows }), opt: versions,
			is: importer.ErrMalformed, want: "generation 59 after 60"},
		"another bucket's row": {set: rowsOf(func(rows [][]any) [][]any { rows[4][0] = "media"; return rows }), is: importer.ErrMalformed, want: `of bucket "media", not "logs"`},
		"dataset refreshed":    {set: rowsOf(func([][]any) [][]any { return nil }), want: "the dataset changed under the import", early: true},
		"resources exceeded": {set: refuse("getQueryResults", 0, bigquerytest.ResourcesExceeded), is: errTooLarge,
			want: "too large for the ordered read of this experimental version", early: true},
		"result too large":  {set: refuse("query", 0, &bigquerytest.Refusal{Status: 403, Reason: "responseTooLarge", Message: "Response too large to return."}), is: errTooLarge, want: "too large", early: true},
		"no right to query": {set: refuse("query", 0, bigquerytest.AccessDenied), want: "--billing-project", early: true},
		"a page refused":    {set: refuse("getQueryResults", 2, bigquerytest.AccessDenied), want: "page 3 of job job_1: BigQuery 403 accessDenied"},
		"a page not served": {set: refuse("getQueryResults", 1, bigquerytest.Unavailable), want: "page 2 of job job_1: after 3 attempts: BigQuery 503 backendError"},
		"too few bytes":     {opt: Options{MaxBytesBilled: 5 << 20}, is: errBytesBilled, want: "--max-bytes-billed", early: true},
		"bytes for one query": {opt: Options{MaxBytesBilled: 15 << 20}, is: errBytesBilled,
			want: "the objects query: the import would bill more than --max-bytes-billed allows; raise it to import the bucket (15.0 MiB, 10.0 MiB billed so far)", early: true},
		"no bytes left": {opt: Options{MaxBytesBilled: 10 << 20}, is: errBytesBilled, want: "all of it billed so far", early: true},
	} {
		t.Run(name, func(t *testing.T) {
			s := serve(t, func(s *bigquerytest.Server) {
				if c.set != nil {
					c.set(s)
				}
				if name == "resources exceeded" {
					s.Polls = 1
				}
			})
			dir, rep, err := importFrom(t, s, c.opt)
			if err == nil || !strings.Contains(err.Error(), c.want) || (c.is != nil && !errors.Is(err, c.is)) {
				t.Fatalf("%v, want %q (%v)", err, c.want, c.is)
			}
			if _, err := os.Lstat(dir); c.early && !errors.Is(err, os.ErrNotExist) {
				t.Errorf("the refusal left %s (%v)", dir, err)
			}
			if dataset.Committed(dir) {
				t.Error("a dataset was committed")
			}
			var left []string
			_ = filepath.WalkDir(dir, func(p string, d os.DirEntry, _ error) error {
				if strings.HasSuffix(p, ".parquet") {
					left = append(left, p)
				}
				return nil
			})
			if len(left) > 0 {
				t.Errorf("left %q", left)
			}
			if rep.Rows != 0 || rep.Bucket != cmp.Or(c.opt.Bucket, "logs") {
				t.Errorf("report %+v", rep)
			}
		})
	}
}

// TestRetried: a refusal that passes is retried, and a query sent again is
// the same request, which BigQuery runs, and bills, once.
func TestRetried(t *testing.T) {
	s := serve(t, func(s *bigquerytest.Server) {
		s.Refuse = func(c bigquerytest.Call) *bigquerytest.Refusal {
			if c.N == 0 && strings.Contains(c.SQL, "@snapshot") {
				return bigquerytest.Unavailable
			}
			return nil
		}
	})
	dir, rep, err := importFrom(t, s, Options{})
	if err != nil {
		t.Fatal(err)
	}
	if n := len(scan(t, dir, nil)); n != 5 || len(s.Queries()) != 2 || rep.Retries != 4 || rep.BytesBilled != 20<<20 {
		t.Errorf("%d rows, %d queries run, %d retries, %d billed", n, len(s.Queries()), rep.Retries, rep.BytesBilled)
	}
}

// TestBytesCap: the cap is of the import, so each query is given what those
// before it left; what the cache answers bills nothing.
func TestBytesCap(t *testing.T) {
	for _, cached := range []bool{false, true} {
		s := serve(t, func(s *bigquerytest.Server) { s.CacheHits = cached })
		_, rep, err := importFrom(t, s, Options{})
		if err != nil {
			t.Fatal(err)
		}
		var caps []string
		for _, q := range s.Queries() {
			caps = append(caps, q.MaximumBytesBilled)
		}
		want := []string{"21474836480", "21464350720"}
		if cached {
			want[1] = want[0]
		}
		if !slices.Equal(caps, want) || rep.Queries[1].CacheHit != cached {
			t.Errorf("cached %v: caps %q, want %q", cached, caps, want)
		}
	}
}

// TestBillingProject: the jobs run in it, at the location given.
func TestBillingProject(t *testing.T) {
	s := serve(t, nil)
	_, rep, err := importFrom(t, s, Options{BillingProject: "pays-for-it", Location: "US"})
	if err != nil { // the server finds a job only in its project
		t.Fatal(err)
	}
	if rep.BillingProject != "pays-for-it" || rep.Dataset.Project != bigquerytest.Project || s.Queries()[0].Location != "US" {
		t.Errorf("report %+v, query %+v", rep, s.Queries()[0])
	}
}

// TestDestinationFirst: a destination that cannot be written is refused
// before a query is billed.
func TestDestinationFirst(t *testing.T) {
	s := serve(t, nil)
	dir, _, err := importFrom(t, s, Options{})
	if err != nil {
		t.Fatal(err)
	}
	n := len(s.Queries())
	if _, _, err := importFrom(t, s, Options{Common: importer.Common{Destination: importer.Destination{Out: dir}}}); err == nil || len(s.Queries()) != n {
		t.Fatalf("%v, after %d queries more", err, len(s.Queries())-n)
	}
}

// TestDestinationBucketFirst: so is a bucket prefix that holds a dataset.
func TestDestinationBucketFirst(t *testing.T) {
	bucket := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet || r.URL.Path != "/out/ds/"+dataset.ManifestName {
			t.Errorf("the destination was asked %s %s", r.Method, r.URL)
		}
		w.Header().Set("ETag", `"e"`)
		_, _ = io.WriteString(w, "{}")
	}))
	defer bucket.Close()
	t.Setenv("AWS_ACCESS_KEY_ID", "test")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "test")
	s := serve(t, nil)
	const out = "s3://out/ds"
	_, _, err := importFrom(t, s, Options{Common: importer.Common{Destination: importer.Destination{Out: out, Remote: &inventory.RemoteOutput{Location: out, Endpoint: bucket.URL, Region: "us-east-1"}}}})
	if err == nil || !strings.Contains(err.Error(), "already holds a dataset") || len(s.Queries()) != 0 {
		t.Fatalf("%v, after %d queries", err, len(s.Queries()))
	}
}

// TestRefusedUntouched: a refusal before the rows are read changes
// nothing of an output that is there, one to replace included.
func TestRefusedUntouched(t *testing.T) {
	entries := func(dir string) (out []string) {
		if err := filepath.WalkDir(dir, func(p string, _ os.DirEntry, err error) error { out = append(out, p); return err }); err != nil {
			t.Fatal(err)
		}
		return out
	}
	empty := t.TempDir()
	full, _, err := importFrom(t, serve(t, nil), Options{})
	if err != nil {
		t.Fatal(err)
	}
	for dir, overwrite := range map[string]bool{empty: false, full: true} {
		before := entries(dir)
		_, _, err := importFrom(t, serve(t, nil), Options{Bucket: "absent", Common: importer.Common{Destination: importer.Destination{Out: dir, Overwrite: overwrite}}})
		if err == nil || !strings.Contains(err.Error(), "is not in dataset") {
			t.Fatal(err)
		}
		if after := entries(dir); !slices.Equal(after, before) {
			t.Errorf("overwrite %v: %q, was %q", overwrite, after, before)
		}
	}
}

// TestPendingInstall: an output whose replacement a crash left uninstalled,
// so that it holds no dataset of its own, can be replaced.
func TestPendingInstall(t *testing.T) {
	next, _, err := importFrom(t, serve(t, nil), Options{})
	if err != nil {
		t.Fatal(err)
	}
	dir := filepath.Join(t.TempDir(), "out")
	if err := os.MkdirAll(filepath.Dir(dataset.NextDir(dir)), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(next, dataset.NextDir(dir)); err != nil {
		t.Fatal(err)
	}
	_, rep, err := importFrom(t, serve(t, nil), Options{Common: importer.Common{Destination: importer.Destination{Out: dir, Overwrite: true}}})
	if err != nil || !rep.Replaced || len(scan(t, dir, nil)) != 5 {
		t.Fatalf("%v, report %+v", err, rep)
	}
}

// TestCancelledAsking: a cancellation while BigQuery runs the query of the
// rows leaves nothing either.
func TestCancelledAsking(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	s := serve(t, func(s *bigquerytest.Server) {
		s.Polls = 1
		s.Refuse = func(c bigquerytest.Call) *bigquerytest.Refusal {
			if c.Method == "getQueryResults" && strings.Contains(c.SQL, "@snapshot") {
				cancel()
				return bigquerytest.Unavailable // not the retry's to pass: the caller is gone
			}
			return nil
		}
	})
	out := filepath.Join(t.TempDir(), "out")
	_, err := Run(ctx, Options{Source: bigquerytest.Source, Bucket: "logs", Endpoint: s.Endpoint(), CredentialsFile: s.CredentialsFile(),
		Common: importer.Common{Destination: importer.Destination{Out: out}}})
	if !errors.Is(err, context.Canceled) || len(s.Queries()) != 2 {
		t.Fatalf("%v after %d queries", err, len(s.Queries()))
	}
	if _, err := os.Lstat(out); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("the cancelled import left %s (%v)", out, err)
	}
}

// TestParts: a dataset of several parts holds every row (importer.Publish
// refuses a name in two parts).
func TestParts(t *testing.T) {
	s := serve(t, func(s *bigquerytest.Server) {
		s.Objects, s.PageRows = nil, 5000 // more than a Reader's batch
		for i := range int64(12000) {
			r := object(fmt.Sprintf("k%05d", i/3), i, bigquerytest.Row{"md5Hash": fmt.Sprintf("%032x", i*7919)})
			if i%3 != 2 {
				r["timeDeleted"] = snapshot
			}
			s.Objects = append(s.Objects, r)
		}
	})
	dir, rep, err := importFrom(t, s, Options{AllVersions: true, Common: importer.Common{PartSize: 32 << 10}})
	if err != nil {
		t.Fatal(err)
	}
	if rep.Parts < 2 || rep.Counts.RowsRead != 12000 || rep.Queries[1].PagesRead != 3 {
		t.Fatalf("report %+v", rep)
	}
	if rows := scan(t, dir, generationsSchema.Columns[3:4]); len(rows) != 12000 || rows[1] != "k00000 generation=1" || rows[11999] != "k03999 generation=11999" {
		t.Fatalf("%d rows, %q .. %q", len(rows), rows[0], rows[len(rows)-1])
	}
}

// TestUsage: the command lines refused before anything is read.
func TestUsage(t *testing.T) {
	ok := Options{Source: "bq://my-project.my_insights", Bucket: "logs"}
	if id, err := ok.check(); err != nil || id != (DatasetID{"my-project", "my_insights", "object_attributes_latest_snapshot_view"}) {
		t.Fatalf("%+v, %v", id, err)
	}
	if id, err := parseSource("bq://example.com:my-project.d1"); err != nil || id.Project != "example.com:my-project" || id.Dataset != "d1" {
		t.Errorf("a domain-scoped project: %+v, %v", id, err)
	}
	for _, src := range []string{"", "my-project.d", "bq://", "bq://my-project", "bq://my-project.d.view", "bq://my-project/d", "bq://my-project.d`", "bq://p`.d", "bq://my-project.d/", "gs://my-project.d", "bq://.d", "bq://my-project."} {
		if _, err := parseSource(src); err == nil {
			t.Errorf("SOURCE %q is taken", src)
		}
	}
	for want, set := range map[string]func(*Options){
		"--bucket NAME is required":    func(o *Options) { o.Bucket = "" },
		"want a bucket's name alone":   func(o *Options) { o.Bucket = "gs://logs" },
		"--billing-project":            func(o *Options) { o.BillingProject = "a/b" },
		"--location":                   func(o *Options) { o.Location = "US&x=1" },
		"--prefix: not UTF-8":          func(o *Options) { o.Prefix = "\xff" },
		"--endpoint-url":               func(o *Options) { o.Endpoint = "https://user:pw@host/" },
		"cannot be negative":           func(o *Options) { o.MaxBytesBilled = -1 },
		"SOURCE gs://logs: want bq://": func(o *Options) { o.Source = "gs://logs" },
	} {
		o := ok
		set(&o)
		o.Out = filepath.Join(t.TempDir(), "out")
		_, err := Run(context.Background(), o)
		var ue importer.UsageError
		if !errors.As(err, &ue) || !strings.Contains(err.Error(), want) {
			t.Errorf("%v, want a usage error saying %q", err, want)
		}
	}
}

// TestCredentials: credentials that do not load fail the import as a
// listing's do.
func TestCredentials(t *testing.T) {
	_, err := Run(context.Background(), Options{Source: bigquerytest.Source, Bucket: "logs", CredentialsFile: filepath.Join(t.TempDir(), "absent.json"),
		Common: importer.Common{Destination: importer.Destination{Out: filepath.Join(t.TempDir(), "out")}}})
	var ce *objhttp.CredentialError
	if !errors.As(err, &ce) || !ce.CredentialRefused() {
		t.Fatalf("%v, want a credential error", err)
	}
}
