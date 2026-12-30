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
	"sync/atomic"
	"testing"
	"time"

	"github.com/varveio/swath/internal/dataset"
	"github.com/varveio/swath/internal/importer"
	"github.com/varveio/swath/internal/importer/gcsinsights/bigquerytest"
	"github.com/varveio/swath/internal/importer/gcsobject"
	"github.com/varveio/swath/internal/importer/importertest"
	"github.com/varveio/swath/internal/inventory"
	"github.com/varveio/swath/internal/schema"
	"github.com/varveio/swath/internal/source"
	"github.com/varveio/swath/internal/source/objhttp"
	"github.com/varveio/swath/objfile/s3/s3fake"
	"github.com/varveio/swath/reader"
)

var snapshot = time.Date(2026, 12, 1, 2, 3, 4, 567891000, time.UTC)

// snapshotSourceTime is the manifest's source_time of its rows.
const snapshotSourceTime = `{"basis":"report","at":"2026-12-01T02:03:04.567891Z"}`

func at(s string) time.Time {
	t, err := time.Parse(time.RFC3339Nano, s)
	if err != nil {
		panic(err)
	}
	return t
}

// object is a live object's row of the view, with more's columns.
func object(name string, generation int64, more bigquerytest.Row) bigquerytest.Row {
	r := bigquerytest.Row{"bucket": "logs", "name": name, "generation": generation, "metageneration": int64(1),
		"size": int64(5), "etag": fmt.Sprintf("e%d", generation), "storageClass": "STANDARD",
		"timeCreated": at("2026-11-05T01:02:03.004Z"), "updated": at("2026-11-06T01:02:03.456Z"), "timeStorageClassUpdated": at("2026-11-05T01:02:03.004Z")}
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

// liveObjects are bucket logs' live objects, as the query of the rows gives
// them.
func liveObjects() []bigquerytest.Row {
	return []bigquerytest.Row{
		object(privateUse, 20, nil),
		object(lastBMP, 30, bigquerytest.Row{"componentCount": int64(3), "crc32c": "AAAAAQ==", "encryptionType": "CUSTOMER_MANAGED"}), // composed: no MD5
		object(emoji, 40, nil),
		object("empty", 50, bigquerytest.Row{"size": int64(0), "md5Hash": "1B2M2Y8AsgTpgAmY7PhCfg==", "crc32c": "AAAAAA==", "storageClass": "NEARLINE",
			"componentCount": int64(0), "eventBasedHold": false, "customTime": time.UnixMicro(0).UTC()}),
		object("logs/hello", 61, bigquerytest.Row{"md5Hash": "XUFAKrxLKna5cZ2REBfFkg==", "crc32c": "mnG7TA==", "metageneration": int64(7),
			"contentType": "text/plain", "contentEncoding": "gzip", "encryptionType": "GOOGLE_MANAGED", "customTime": at("1969-12-31T23:59:59.999999Z"),
			"eventBasedHold": true, "temporaryHold": false, "retentionExpirationTime": at("2027-01-01T00:00:00Z")}),
	}
}

// generations are liveObjects with the bucket's three noncurrent
// generations, one of a name with no live one.
func generations() []bigquerytest.Row {
	deleted := at("2026-11-20T00:00:00.001Z")
	return slices.Insert(liveObjects(), 4,
		object("logs/gone", 70, bigquerytest.Row{"timeDeleted": deleted}),
		object("logs/hello", 59, bigquerytest.Row{"timeDeleted": deleted, "size": int64(4)}),
		object("logs/hello", 60, bigquerytest.Row{"timeDeleted": deleted}))
}

// serve is a server of bucket logs, which has two soft-deleted objects
// besides.
func serve(t *testing.T, set func(*bigquerytest.Server)) *bigquerytest.Server {
	t.Helper()
	s := &bigquerytest.Server{Bills: 10 << 20, Results: map[string]bigquerytest.Result{
		"survey":  bigquerytest.Survey(snapshot, 10, 5, 3, 2),
		"objects": bigquerytest.Objects(t, false, liveObjects()...),
	}}
	if set != nil {
		set(s)
	}
	return bigquerytest.New(t, s)
}

// versions gives s the rows of an import of every generation.
func versions(t *testing.T, s *bigquerytest.Server) {
	s.Results["objects"] = bigquerytest.Objects(t, true, generations()...)
}

// absent makes s's bucket one the dataset does not cover.
func absent(s *bigquerytest.Server) {
	s.Results["survey"] = bigquerytest.None(s.Results["survey"])
	s.Results["bucket"] = bigquerytest.None(bigquerytest.Bucket(snapshot, 0))
}

// importFrom imports bucket logs of s, with o's options, into a fresh
// directory, two rows a page and three attempts unless o says otherwise.
func importFrom(t *testing.T, s *bigquerytest.Server, o Options) (string, *Report, error) {
	t.Helper()
	o.Source, o.Bucket, o.Endpoint, o.CredentialsFile = bigquerytest.Source, "logs", s.Endpoint(), s.CredentialsFile()
	o.Out = cmp.Or(o.Out, filepath.Join(t.TempDir(), "out"))
	o.pageRows = cmp.Or(o.pageRows, 2)
	o.retry = objhttp.Retry{MaxAttempts: cmp.Or(o.retry.MaxAttempts, 3), BaseBackoff: time.Millisecond, MaxBackoff: time.Millisecond}
	o.Common = importertest.Completed(t, o.Common)
	rep, err := Run(context.Background(), o)
	return o.Out, rep, err
}

// columnsOf are the columns of a dataset of live objects, or of every
// generation.
func columnsOf(versions bool) []schema.Spec {
	s, _ := gcsobject.NewSchema(versions, columns)
	return s.Specs()[1:] // without the key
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
	importertest.SameRows(t, importertest.Scan(t, dir, columnsOf(false)), []string{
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
		"coverage":               `{"complete":true,"stop_reason":"end_of_scope","unreadable":0,"exclusions":[],"filters":[],"consistency":"eventual"}`,
		"source_time":            snapshotSourceTime,
		"committed_object_bytes": "20",
		"origin":                 `{"kind":"gcs-insights","project":"my-project","dataset":"my_insights","view":"object_attributes_latest_snapshot_view","snapshot_time":"2026-12-01T02:03:04.567891Z","job_id":"job_1"}`,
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
// ones are counted.
func TestImportVersions(t *testing.T) {
	dir, rep, err := importFrom(t, serve(t, func(s *bigquerytest.Server) { versions(t, s) }), Options{AllVersions: true})
	if err != nil {
		t.Fatal(err)
	}
	var cols []schema.Spec
	for _, c := range columnsOf(true) {
		if slices.Contains([]string{"size", "generation", "is_latest", "deleted_at"}, c.Name) {
			cols = append(cols, c)
		}
	}
	const deleted = " is_latest=false deleted_at=2026-11-20T00:00:00.001Z"
	importertest.SameRows(t, importertest.Scan(t, dir, cols), []string{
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

// TestImportPrefix: the scope recorded, and the counts, are of the names
// under the prefix.
func TestImportPrefix(t *testing.T) {
	dir, rep, err := importFrom(t, serve(t, func(s *bigquerytest.Server) {
		s.Results["survey"] = bigquerytest.Survey(snapshot, 10, 1, 3, 1)
		s.Results["objects"] = bigquerytest.Objects(t, false, liveObjects()[4])
	}), Options{Common: importer.Common{Prefix: "logs/"}})
	if err != nil {
		t.Fatal(err)
	}
	importertest.SameRows(t, importertest.Scan(t, dir, nil), []string{"logs/hello"})
	m := manifest(t, dir)
	if src, scope := compact(t, m["source"]), compact(t, m["scope"]); src != `{"kind":"gcs","uri":"gs://logs/logs/","container":"logs"}` || scope != `{"kind":"prefix","prefix":"logs/"}` {
		t.Errorf("source %s, scope %s", src, scope)
	}
	if want := (Counts{BucketRows: 10, RowsRead: 1, NoncurrentSkipped: 3, SoftDeletedSkipped: 1, RowsEmitted: 1}); rep.Counts != want {
		t.Errorf("counts %+v, want %+v", rep.Counts, want)
	}
}

// TestQueries: what each query of an import says, and its parameters: the
// columns named, the conditions, the order, and no value in the text.
func TestQueries(t *testing.T) {
	const (
		objects = "`my-project.my_insights.object_attributes_latest_snapshot_view`"
		buckets = "`my-project.my_insights.bucket_attributes_latest_snapshot_view`"
		first   = "bucket, name, generation, metageneration, size, etag, TO_BASE64(FROM_HEX(md5Hash)) AS md5Hash, TO_BASE64(FROM_HEX(FORMAT('%08x', crc32c))) AS crc32c, storageClass, contentType, timeCreated, updated, "
		rest    = "contentEncoding, componentCount, encryptionType, timeStorageClassUpdated, customTime, eventBasedHold, temporaryHold, retentionExpirationTime"
		prefix  = " AND (name IS NULL OR STARTS_WITH(name, @prefix))"
		bucket  = "@bucket STRING logs"
		taken   = "@snapshot TIMESTAMP 2026-12-01 02:03:04.567891+00:00"
	)
	survey := func(under string) string {
		return "SELECT snapshotTime, COUNT(*) AS bucket_rows, COUNTIF(softDeleteTime IS NULL AND timeDeleted IS NULL" + under + ") AS live_rows, " +
			"COUNTIF(softDeleteTime IS NULL AND timeDeleted IS NOT NULL" + under + ") AS noncurrent_rows, COUNTIF(softDeleteTime IS NOT NULL" + under + ") AS soft_deleted_rows " +
			"FROM " + objects + " WHERE bucket = @bucket GROUP BY snapshotTime ORDER BY snapshotTime"
	}
	for name, c := range map[string]struct {
		opt  Options
		set  func(*bigquerytest.Server)
		want []string // each query, then its parameters
	}{
		"live": {want: []string{survey(""), bucket,
			"SELECT " + first + rest + " FROM " + objects + " WHERE bucket = @bucket AND snapshotTime = @snapshot AND softDeleteTime IS NULL AND timeDeleted IS NULL ORDER BY name, generation", bucket + ", " + taken}},
		"every generation under a prefix": {opt: Options{AllVersions: true, Common: importer.Common{Prefix: "it's/"}}, set: func(s *bigquerytest.Server) { versions(t, s) }, want: []string{
			survey(prefix), bucket + ", @prefix STRING it's/",
			"SELECT " + first + "timeDeleted, " + rest + " FROM " + objects + " WHERE bucket = @bucket AND snapshotTime = @snapshot AND softDeleteTime IS NULL" + prefix + " ORDER BY name, generation",
			bucket + ", " + taken + ", @prefix STRING it's/"}},
		"no object": {set: func(s *bigquerytest.Server) { absent(s); s.Results["bucket"] = bigquerytest.Bucket(snapshot, 0) }, want: []string{survey(""), bucket,
			"SELECT snapshotTime, (SELECT COUNT(*) FROM " + objects + " WHERE bucket = @bucket) AS bucket_rows FROM " + buckets + " WHERE name = @bucket", bucket}},
	} {
		s := serve(t, c.set)
		if _, _, err := importFrom(t, s, c.opt); err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		var got []string
		for _, q := range s.Queries() {
			var params []string
			for _, p := range q.Parameters {
				params = append(params, "@"+p.Name+" "+p.Type.Type+" "+p.Value.Value)
			}
			got = append(got, strings.Join(strings.Fields(q.SQL), " "), strings.Join(params, ", "))
		}
		if !slices.Equal(got, c.want) {
			t.Errorf("%s: queries\n%s\nwant\n%s", name, strings.Join(got, "\n"), strings.Join(c.want, "\n"))
		}
	}
}

// TestImportEmpty: a bucket the dataset covers and has no object of, and
// one whose objects are all of kinds left out, are empty datasets of the
// snapshot; the rows are not asked for.
func TestImportEmpty(t *testing.T) {
	for name, set := range map[string]func(*bigquerytest.Server){
		"survey bucket": func(s *bigquerytest.Server) { absent(s); s.Results["bucket"] = bigquerytest.Bucket(snapshot, 0) },
		"survey":        func(s *bigquerytest.Server) { s.Results["survey"] = bigquerytest.Survey(snapshot, 1, 0, 1, 0) },
	} {
		s := serve(t, set)
		dir, rep, err := importFrom(t, s, Options{})
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		var asked []string
		for _, q := range s.Queries() {
			asked = append(asked, q.Name())
		}
		if rows := importertest.Scan(t, dir, nil); len(rows) != 0 || rep.SnapshotTime != "2026-12-01T02:03:04.567891Z" || rep.JobID != "" || strings.Join(asked, " ") != name {
			t.Errorf("%s: rows %q, queries %q, report %+v", name, rows, asked, rep)
		}
		if st := compact(t, manifest(t, dir)["source_time"]); st != snapshotSourceTime {
			t.Errorf("%s: source_time %s, want %s", name, st, snapshotSourceTime)
		}
	}
}

// TestRefused: what fails an import, saying why; nothing is published, and
// no work is left. What is refused before the first page of the rows is
// converted (early) leaves no output directory, so the import can be run
// again as it was.
func TestRefused(t *testing.T) {
	refuse := func(method, query string, row int, r *bigquerytest.Refusal) func(*bigquerytest.Server) {
		return func(s *bigquerytest.Server) {
			s.Refuse = func(c bigquerytest.Call) *bigquerytest.Refusal {
				if c.Method == method && c.Query == query && c.Row == row {
					return r
				}
				return nil
			}
		}
	}
	// rows and every serve what the query of the rows gives, counted by the
	// survey as live or not.
	rows := func(rows ...bigquerytest.Row) func(*bigquerytest.Server) {
		return func(s *bigquerytest.Server) {
			n := int64(len(rows))
			s.Results["survey"], s.Results["objects"] = bigquerytest.Survey(snapshot, n, n, 0, 0), bigquerytest.Objects(t, false, rows...)
		}
	}
	every := func(rows ...bigquerytest.Row) func(*bigquerytest.Server) {
		return func(s *bigquerytest.Server) {
			n := int64(len(rows))
			s.Results["survey"], s.Results["objects"] = bigquerytest.Survey(snapshot, n, 0, n, 0), bigquerytest.Objects(t, true, rows...)
		}
	}
	result := func(query string, r bigquerytest.Result) func(*bigquerytest.Server) {
		return func(s *bigquerytest.Server) { s.Results[query] = r }
	}
	billed := func(v string) func(*bigquerytest.Server) { return func(s *bigquerytest.Server) { s.Billed = &v } }
	deleted := bigquerytest.Row{"timeDeleted": snapshot}
	survey := bigquerytest.Survey(snapshot, 10, 5, 3, 2)
	all := Options{AllVersions: true}
	for name, c := range map[string]struct {
		set     func(*bigquerytest.Server)
		opt     Options
		is      error
		want    string
		early   bool
		emitted int64 // counted, of the pages before the failure
		read    []int // pages and rows, the refused row's page included
	}{
		"no right to query at all": {set: refuse("query", "survey", 0, bigquerytest.AccessDenied), want: "the survey query: BigQuery 403 accessDenied", early: true},
		"BigQuery not serving":     {set: refuse("query", "survey", 0, bigquerytest.Unavailable), want: "the survey query: after 3 attempts: BigQuery 503", early: true},
		"bucket not covered":       {set: absent, want: "bucket logs is not in dataset my-project.my_insights", early: true},
		// The survey was of a snapshot without the bucket, and the bucket
		// query is of a newer one with it.
		"snapshot replaced after the survey": {set: func(s *bigquerytest.Server) {
			absent(s)
			s.Results["bucket"] = bigquerytest.Bucket(snapshot.Add(24*time.Hour), 3)
		}, is: errChanged, want: "bucket logs had no object, and has 3 a moment later", early: true},
		"snapshot replaced after the count": {set: func(s *bigquerytest.Server) { s.Results["objects"] = bigquerytest.None(s.Results["objects"]) }, is: errChanged,
			want: "has 0 rows of bucket logs to read, and had 5 a moment before", early: true},
		"two snapshots": {set: func(s *bigquerytest.Server) {
			s.Results["survey"], s.MaxRows = bigquerytest.Result{Columns: survey.Columns, Rows: append(survey.Rows, survey.Rows...)}, 1
		}, is: importer.ErrMalformed, want: "2 snapshot times", early: true},
		"no snapshot time":       {set: result("survey", bigquerytest.Result{Columns: survey.Columns, Rows: [][]any{{nil, 1, 1, 0, 0}}}), is: importer.ErrMalformed, want: "snapshotTime", early: true},
		"snapshot in year 10000": {set: result("survey", bigquerytest.Survey(time.Date(10000, 1, 1, 0, 0, 0, 0, time.UTC), 10, 5, 3, 2)), want: "snapshotTime 10000-01-01", early: true},
		"snapshot before 1970":   {set: result("survey", bigquerytest.Survey(time.UnixMicro(-1), 10, 5, 3, 2)), want: "snapshotTime 1969-12-31", early: true},
		"other columns":          {set: result("survey", bigquerytest.Result{Columns: []string{"snapshotTime", "bucket_rows", "noncurrent_rows", "live_rows", "soft_deleted_rows"}, Rows: survey.Rows}), want: "BigQuery answered with columns", early: true},
		"bill not said":          {set: billed(""), want: "job job_0: BigQuery does not say what it billed", early: true},
		"bill below nothing":     {set: billed("-1"), want: "job job_0: BigQuery does not say what it billed", early: true},
		"no name":                {set: rows(object("", 1, bigquerytest.Row{"name": nil})), is: importer.ErrMalformed, want: "no name"},
		"no generation":          {set: rows(object("z", 1, bigquerytest.Row{"generation": nil})), is: importer.ErrMalformed, want: `object "z": no generation`},
		"no size":                {set: rows(object("z", 1, bigquerytest.Row{"size": nil})), is: importer.ErrMalformed, want: `object "z": no size`},
		"size below nothing":     {set: rows(object("z", 1, bigquerytest.Row{"size": int64(-1)})), is: importer.ErrMalformed, want: `object "z": size -1`},
		"later in a page":        {set: rows(object("a", 1, nil), object("b", 2, nil), object("c", 3, nil), object("z", 4, bigquerytest.Row{"size": nil})), is: importer.ErrMalformed, want: `object "z": no size`, emitted: 2, read: []int{2, 4}},
		"MD5 not base64":         {set: rows(object("z", 1, bigquerytest.Row{"md5Hash": "!"})), is: importer.ErrMalformed, want: `object "z": md5Hash "!"`},
		"MD5 too short":          {set: rows(object("z", 1, bigquerytest.Row{"md5Hash": "XUE="})), is: importer.ErrMalformed, want: `object "z": md5Hash "XUE=": 2 bytes, not 16`},      // 5d41
		"CRC32C of 33 bits":      {set: rows(object("z", 1, bigquerytest.Row{"crc32c": "AQAAAAA="})), is: importer.ErrMalformed, want: `object "z": crc32c "AQAAAAA=": 5 bytes, not 4`}, // 1 << 32
		"name too long":          {set: rows(object(strings.Repeat("z", 1025), 1, nil)), is: importer.ErrMalformed, want: "1025 bytes"},
		"another bucket's row":   {set: rows(object("z", 1, bigquerytest.Row{"bucket": "media"})), is: importer.ErrMalformed, want: `of bucket "media", not "logs"`},
		"names out of order":     {set: rows(object("b", 1, nil), object("c", 2, nil), object("a", 3, nil)), is: importer.ErrMalformed, want: "sorts before the previous key"}, // over a page's end
		"two live generations":   {set: rows(object("a", 50, nil), object("a", 51, nil)), is: importer.ErrMalformed, want: `object "a" has two live generations, 50 and 51`},
		"two live, versions":     {set: every(object("a", 50, nil), object("a", 51, nil)), opt: all, is: importer.ErrMalformed, want: "two live generations"},
		"live not newest":        {set: every(object("a", 50, nil), object("a", 51, deleted)), opt: all, is: importer.ErrMalformed, want: "newer than the live one, 50"},
		"generation twice":       {set: every(object("a", 70, deleted), object("a", 70, deleted)), opt: all, is: importer.ErrMalformed, want: "generation 70 after 70"},
		"generations unordered":  {set: every(object("a", 1, deleted), object("a", 60, deleted), object("a", 59, deleted)), opt: all, is: importer.ErrMalformed, want: "generation 59 after 60"},
		"resources exceeded": {set: func(s *bigquerytest.Server) {
			refuse("getQueryResults", "objects", 0, bigquerytest.ResourcesExceeded)(s)
			s.Polls = 1
		}, is: errResources, want: "BigQuery could not sort", early: true},
		"result too large":  {set: refuse("query", "objects", 0, &bigquerytest.Refusal{Status: 403, Reason: "responseTooLarge", Message: "Response too large to return."}), is: errTooLarge, want: "with --staging gs://BUCKET/PREFIX", early: true},
		"no right to query": {set: refuse("query", "objects", 0, bigquerytest.AccessDenied), want: "--bigquery-billing-project", early: true},
		"a page refused":    {set: refuse("getQueryResults", "objects", 4, bigquerytest.AccessDenied), want: "the rows from 4 on of job job_1: BigQuery 403 accessDenied", emitted: 4},
		"a page not served": {set: refuse("getQueryResults", "objects", 2, bigquerytest.Unavailable), want: "the rows from 2 on of job job_1: after 3 attempts: BigQuery 503 backendError"},
		"too few bytes":     {opt: Options{MaxBytesBilled: 5 << 20}, is: errBytesBilled, want: "--max-bytes-billed", early: true},
		"bytes for one query": {opt: Options{MaxBytesBilled: 15 << 20}, is: errBytesBilled,
			want: "the objects query: the import would bill more than --max-bytes-billed allows; raise it to import the bucket (15.0 MiB, 10.0 MiB billed so far)", early: true},
		"no bytes left": {opt: Options{MaxBytesBilled: 10 << 20}, is: errBytesBilled, want: "all of it billed so far", early: true},
	} {
		t.Run(name, func(t *testing.T) {
			dir, rep, err := importFrom(t, serve(t, c.set), c.opt)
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
			if rep.Rows != 0 || rep.Bucket != "logs" {
				t.Errorf("report %+v", rep)
			}
			if q := rep.Queries[len(rep.Queries)-1]; c.read != nil && (q.PagesRead != c.read[0] || q.RowsRead != int64(c.read[1]) || rep.Counts.RowsRead != q.RowsRead) {
				t.Errorf("%d pages and %d rows read (%d in all), want %d", q.PagesRead, q.RowsRead, rep.Counts.RowsRead, c.read)
			}
			if c.emitted > 0 && rep.Counts.RowsEmitted != c.emitted {
				t.Errorf("%d rows emitted, want %d", rep.Counts.RowsEmitted, c.emitted)
			}
		})
	}
}

// TestRetried: a refusal that passes is retried, and a query sent again is
// the same request, which BigQuery runs, and bills, once.
func TestRetried(t *testing.T) {
	s := serve(t, func(s *bigquerytest.Server) {
		s.Refuse = func(c bigquerytest.Call) *bigquerytest.Refusal {
			switch {
			case c.N > 0 || c.Query != "objects":
				return nil
			case c.Method == "getQueryResults":
				return bigquerytest.RateLimited
			}
			return bigquerytest.Unavailable
		}
	})
	dir, rep, err := importFrom(t, s, Options{})
	if err != nil {
		t.Fatal(err)
	}
	if n := len(importertest.Scan(t, dir, nil)); n != 5 || len(s.Queries()) != 2 || rep.Retries != 4 || rep.BytesBilled != 20<<20 {
		t.Errorf("%d rows, %d queries run, %d retries, %d billed", n, len(s.Queries()), rep.Retries, rep.BytesBilled)
	}
}

// TestQuotaThrottles: the report tells a refusal for the project's quota on
// reading results from the others. It is not retried here, which would wait
// for quotaWait.
func TestQuotaThrottles(t *testing.T) {
	for want, refusal := range []*bigquerytest.Refusal{bigquerytest.RateLimited, bigquerytest.ReadQuota} {
		s := serve(t, func(s *bigquerytest.Server) {
			s.Refuse = func(c bigquerytest.Call) *bigquerytest.Refusal {
				if c.Method == "getQueryResults" && c.Row == 4 {
					return refusal
				}
				return nil
			}
		})
		_, rep, err := importFrom(t, s, Options{retry: objhttp.Retry{MaxAttempts: 1}})
		if err == nil || !strings.Contains(err.Error(), refusal.Reason) || rep.QuotaThrottles != int64(want) {
			t.Errorf("%s: %d quota throttles, want %d (%v)", refusal.Reason, rep.QuotaThrottles, want, err)
		}
	}
}

// TestShortAnswers: BigQuery can answer fewer rows than it is asked for, and
// the rest is asked for again.
func TestShortAnswers(t *testing.T) {
	dir, rep, err := importFrom(t, serve(t, func(s *bigquerytest.Server) { s.MaxRows = 2 }), Options{pageRows: 3})
	if err != nil {
		t.Fatal(err)
	}
	if q := rep.Queries[1]; q.PagesRead != 3 || q.RowsRead != 5 { // 2 and 1, 2
		t.Errorf("%+v", q)
	}
	importertest.SameRows(t, importertest.Scan(t, dir, nil), []string{privateUse, lastBMP, emoji, "empty", "logs/hello"})
}

// many gives s a bucket of n objects, and returns their names.
func many(t *testing.T, s *bigquerytest.Server, n int) []string {
	var rows []bigquerytest.Row
	var names []string
	for i := range n {
		names = append(names, fmt.Sprintf("k%05d", i))
		rows = append(rows, object(names[i], int64(i+1), nil))
	}
	s.Results["survey"], s.Results["objects"] = bigquerytest.Survey(snapshot, int64(n), int64(n), 0, 0), bigquerytest.Objects(t, false, rows...)
	return names
}

// TestReadAhead: the pages are asked for at once.
func TestReadAhead(t *testing.T) {
	var names []string
	var asked atomic.Int64
	all := make(chan struct{})
	s := serve(t, func(s *bigquerytest.Server) {
		names = many(t, s, 3*readAhead)
		s.Hold = func(*http.Request, int) {
			if asked.Add(1) == readAhead-1 { // the first page came with the query
				close(all)
			}
			if !within(all) {
				t.Errorf("%d pages asked for at once, want %d", asked.Load(), readAhead-1)
			}
		}
	})
	dir, _, err := importFrom(t, s, Options{pageRows: 1})
	if err != nil {
		t.Fatal(err)
	}
	importertest.SameRows(t, importertest.Scan(t, dir, nil), names)
}

// within reports whether c is closed soon.
func within(c <-chan struct{}) bool {
	select {
	case <-c:
		return true
	case <-time.After(10 * time.Second):
		return false
	}
}

// TestFailureStopsReading: an import that fails ends the requests BigQuery
// has not answered.
func TestFailureStopsReading(t *testing.T) {
	asked, ended := make(chan struct{}), make(chan struct{})
	s := serve(t, func(s *bigquerytest.Server) {
		many(t, s, 3)
		rows := s.Results["objects"].Rows
		rows[0], rows[1] = rows[1], rows[0]
		s.Hold = func(r *http.Request, row int) {
			if row == 1 {
				if !within(asked) {
					t.Error("the last row was not asked for while the one before it was unanswered")
				}
				return
			}
			close(asked)
			if within(r.Context().Done()) {
				close(ended)
			}
		}
	})
	if _, _, err := importFrom(t, s, Options{pageRows: 1}); !errors.Is(err, importer.ErrMalformed) {
		t.Errorf("%v", err)
	}
	if !within(ended) {
		t.Error("the last row was still asked for")
	}
}

// TestUploadFailureStopsReading: an upload that fails while BigQuery has yet
// to answer with the next rows ends that request, and is why the import
// failed.
func TestUploadFailureStopsReading(t *testing.T) {
	asked, ended := make(chan struct{}), make(chan struct{})
	s := serve(t, func(s *bigquerytest.Server) {
		many(t, s, 4) // the second part is sent once the third row is written
		s.Hold = func(r *http.Request, row int) {
			if row == 3 {
				close(asked)
				if within(r.Context().Done()) {
					close(ended)
				}
			}
		}
		s.Refuse = func(c bigquerytest.Call) *bigquerytest.Refusal {
			if c.Row == 3 {
				return bigquerytest.AccessDenied
			}
			return nil
		}
	})
	dst := s3fake.New("out")
	var parts atomic.Int32
	bucket := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPut && strings.HasPrefix(r.URL.Path, "/out/ds/"+dataset.DataDir+"/") && parts.Add(1) == 2 {
			if !within(asked) {
				t.Error("the last row was not asked for")
			}
			w.WriteHeader(http.StatusForbidden)
			return
		}
		dst.ServeHTTP(w, r)
	}))
	defer bucket.Close()
	t.Setenv("AWS_ACCESS_KEY_ID", "test")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "test")
	const out = "s3://out/ds"
	_, _, err := importFrom(t, s, Options{pageRows: 1, Common: importer.Common{PartSize: 1,
		Destination: importer.Destination{Out: out, Remote: &inventory.RemoteOutput{Location: out, Endpoint: bucket.URL, Region: "us-east-1"}}}})
	if err == nil || !strings.Contains(err.Error(), "StatusCode: 403") {
		t.Errorf("%v; want the upload's 403", err)
	}
	if !within(ended) {
		t.Error("the last row was still asked for")
	}
}

// TestBytesCap: the cap is of the import, so each query is given what those
// before it left; what the cache answers bills nothing.
func TestBytesCap(t *testing.T) {
	for _, cached := range []bool{false, true} {
		s := serve(t, func(s *bigquerytest.Server) {
			if cached {
				zero := "0"
				s.Billed = &zero
			}
		})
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
	if rep.BillingProject != "pays-for-it" || rep.Dataset.Project != bigquerytest.Project || len(s.Queries()) != 2 {
		t.Errorf("report %+v, %d queries", rep, len(s.Queries()))
	}
	for _, q := range s.Queries() {
		if q.Project != "pays-for-it" || q.Location != "US" {
			t.Errorf("the %s query was sent to project %s, location %s", q.Name(), q.Project, q.Location)
		}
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
		_, _, err := importFrom(t, serve(t, absent), Options{Common: importer.Common{Destination: importer.Destination{Out: dir, Overwrite: overwrite}}})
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
	if err != nil || !rep.Replaced || len(importertest.Scan(t, dir, nil)) != 5 {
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
			if c.Method == "getQueryResults" && c.Query == "objects" {
				cancel()
				return bigquerytest.Unavailable // not the retry's to pass: the caller is gone
			}
			return nil
		}
	})
	out := filepath.Join(t.TempDir(), "out")
	_, err := Run(ctx, Options{Source: bigquerytest.Source, Bucket: "logs", Endpoint: s.Endpoint(), CredentialsFile: s.CredentialsFile(),
		Common: importertest.Completed(t, importer.Common{Destination: importer.Destination{Out: out}})})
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
	const rows = 12000
	var objects []bigquerytest.Row
	var want []string
	for i := range int64(rows) {
		k := fmt.Sprintf("k%05d", i/3)
		r := object(k, i+1, bigquerytest.Row{"md5Hash": fmt.Sprintf("%022d==", i*7919)})
		if i%3 != 2 {
			r["timeDeleted"] = snapshot
		}
		objects = append(objects, r)
		want = append(want, fmt.Sprintf("%s generation=%d", k, i+1))
	}
	s := serve(t, func(s *bigquerytest.Server) {
		s.Results["survey"], s.Results["objects"] = bigquerytest.Survey(snapshot, rows, rows/3, rows-rows/3, 0), bigquerytest.Objects(t, true, objects...)
	})
	dir, rep, err := importFrom(t, s, Options{AllVersions: true, Common: importer.Common{PartSize: 32 << 10}, pageRows: 5000}) // more than a Reader's batch
	if err != nil {
		t.Fatal(err)
	}
	if rep.Parts < 2 || rep.Counts.RowsRead != rows || rep.Queries[1].PagesRead != 3 {
		t.Fatalf("report %+v", rep)
	}
	generation := slices.DeleteFunc(columnsOf(true), func(c schema.Spec) bool { return c.Name != "generation" })
	importertest.SameRows(t, importertest.Scan(t, dir, generation), want)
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
		"--bigquery-billing-project":   func(o *Options) { o.BillingProject = "a/b" },
		"--location":                   func(o *Options) { o.Location = "US&x=1" },
		"--bigquery-endpoint-url":      func(o *Options) { o.Endpoint = "https://user:pw@host/" },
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
		Common: importertest.Completed(t, importer.Common{Destination: importer.Destination{Out: filepath.Join(t.TempDir(), "out")}})})
	var ce *objhttp.CredentialError
	if !errors.As(err, &ce) || !ce.CredentialRefused() {
		t.Fatalf("%v, want a credential error", err)
	}
}
