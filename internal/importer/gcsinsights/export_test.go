// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package gcsinsights

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/varveio/swath/internal/dataset"
	"github.com/varveio/swath/internal/importer"
	"github.com/varveio/swath/internal/importer/gcsinsights/bigquerytest"
	"github.com/varveio/swath/internal/importer/importertest"
	"github.com/varveio/swath/internal/importer/sorted"
	"github.com/varveio/swath/objfile/gcs/gcsfake"
)

// neighbor is an object of the staging bucket under the prefix given that is
// not the import's.
const neighbor = "tmp/swath-import-0/part-0.parquet"

// stage gives s bucket stage to export to, each file of at most two rows,
// and returns it with o's options to import through it.
func stage(t *testing.T, s *bigquerytest.Server, o Options) (*gcsfake.Server, Options) {
	t.Helper()
	b := gcsfake.New("stage")
	b.Page = 2
	b.Put(neighbor, []byte("another's"))
	srv := httptest.NewServer(b)
	t.Cleanup(srv.Close)
	s.Export = func(uri string, r bigquerytest.Result) {
		name, ok := strings.CutPrefix(uri, "gs://stage/tmp/swath-import-")
		if !ok || strings.Count(name, "*") != 1 {
			t.Errorf("exported to %s", uri)
		}
		i := 0
		for rows := range slices.Chunk(r.Rows, 2) {
			b.Put(strings.Replace(strings.TrimPrefix(uri, "gs://stage/"), "*", fmt.Sprintf("%012d", i), 1),
				bigquerytest.Result{Columns: r.Columns, Rows: rows}.Parquet(t))
			i++
		}
	}
	o.Staging, o.storage, o.Workers = "gs://stage/tmp", srv.URL, 4
	return b, o
}

// TestExport: through files, an import is what it is from the query's
// result, whatever its rows and wherever one file ends and the next starts;
// and nothing of it is left in the bucket.
func TestExport(t *testing.T) {
	for name, c := range map[string]struct {
		opt     Options
		set     func(*bigquerytest.Server)
		overlap int // files that have a name of the next
		ranged  bool
	}{
		"live": {},
		"versions, a name's alone in many files": {opt: Options{AllVersions: true}, set: func(s *bigquerytest.Server) {
			rows := []bigquerytest.Row{object("a", 1, nil)}
			for i := range int64(60) {
				rows = append(rows, object("b", 10+i, bigquerytest.Row{"timeDeleted": at("2026-11-20T00:00:00.001Z")}))
			}
			rows = append(rows, object("c", 100, nil))
			s.Results["survey"], s.Results["objects"] = bigquerytest.Survey(snapshot, 62, 2, 60, 0), bigquerytest.Objects(t, true, rows...)
		}, overlap: 31},
		"versions, a name's alone in too many files": {opt: Options{AllVersions: true}, set: func(s *bigquerytest.Server) {
			rows := []bigquerytest.Row{object("a", 1, nil)}
			for i := range int64(300) { // of 9 to 308, whose text has another order
				rows = append(rows, object("b", 9+i, bigquerytest.Row{"timeDeleted": at("2026-11-20T00:00:00.001Z")}))
			}
			rows = append(rows, object("c", 400, nil))
			s.Results["survey"], s.Results["objects"] = bigquerytest.Survey(snapshot, 302, 2, 300, 0), bigquerytest.Objects(t, true, rows...)
		}, ranged: true},
		"versions, a name's in two files": {opt: Options{AllVersions: true}, set: func(s *bigquerytest.Server) { versions(t, s) }, overlap: 2},
		"under a prefix": {opt: Options{Common: importer.Common{Prefix: "logs/"}}, set: func(s *bigquerytest.Server) {
			s.Results["survey"] = bigquerytest.Survey(snapshot, 10, 1, 3, 1)
			s.Results["objects"] = bigquerytest.Objects(t, false, liveObjects()[4])
		}},
	} {
		t.Run(name, func(t *testing.T) {
			paged, want, err := importFrom(t, serve(t, c.set), c.opt)
			if err != nil {
				t.Fatal(err)
			}
			s := serve(t, c.set)
			s.Polls = 2
			b, opt := stage(t, s, c.opt)
			opt.DuckDB = "no-duckdb"
			if c.ranged {
				opt.DuckDB = importertest.DuckDB(t)
			}
			dir, rep, err := importFrom(t, s, opt)
			if err != nil {
				t.Fatal(err)
			}
			cols := columnsOf(c.opt.AllVersions)
			importertest.SameRows(t, importertest.Scan(t, dir, cols), importertest.Scan(t, paged, cols))
			if got := b.Names(); !slices.Equal(got, []string{neighbor}) {
				t.Errorf("the bucket holds %q", got)
			}
			if rep.Counts != want.Counts || !strings.HasPrefix(rep.JobID, "swath-import-") || rep.BytesBilled != want.BytesBilled || rep.StagingLeft || !strings.HasPrefix(rep.Staging, "gs://stage/tmp/swath-import-") {
				t.Errorf("report %+v", rep)
			}
			if rep.Conversion == nil || rep.Stream == nil || rep.Stream.MergedRuns != c.overlap || int64(rep.Stream.Files) != (rep.Rows+1)/2 {
				t.Errorf("conversion %+v", rep.Conversion)
			}
			if c.ranged != (rep.ModeUsed == sorted.ModeRange) || c.ranged != strings.Contains(rep.Fallback, "at most 102 are merged") {
				t.Errorf("conversion %+v", rep.Conversion)
			}
			if q := rep.Queries[1]; q.PagesRead != 0 || rep.Files != rep.Stream.Files || rep.InputBytes == 0 || want.Files != 0 {
				t.Errorf("%d pages read, %d files of %d bytes", q.PagesRead, rep.Files, rep.InputBytes)
			}
			if s.Stopped() != 0 {
				t.Errorf("%d jobs stopped", s.Stopped())
			}
			if m, w := compact(t, manifest(t, dir)["origin"]), strings.Replace(compact(t, manifest(t, paged)["origin"]), "job_1", rep.JobID, 1); m != w {
				t.Errorf("origin %s, want %s", m, w)
			}
			if st := compact(t, manifest(t, dir)["source_time"]); st != snapshotSourceTime {
				t.Errorf("source_time %s, want %s", st, snapshotSourceTime)
			}
		})
	}
}

// TestExportSizes: a size that the bucket's listing leaves out is in the
// report's bytes.
func TestExportSizes(t *testing.T) {
	s := serve(t, nil)
	b, opt := stage(t, s, Options{})
	sizes, unsized := map[string]int64{}, 0
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet || !r.URL.Query().Has("prefix") {
			b.ServeHTTP(w, r)
			return
		}
		rec := httptest.NewRecorder()
		b.ServeHTTP(rec, r)
		var page map[string]any
		if err := json.Unmarshal(rec.Body.Bytes(), &page); err != nil {
			t.Errorf("a listing of %d: %v", rec.Code, err)
		}
		items, _ := page["items"].([]any)
		for _, it := range items {
			o := it.(map[string]any)
			name := o["name"].(string)
			sizes[name], _ = strconv.ParseInt(o["size"].(string), 10, 64)
			if strings.HasSuffix(name, "/part-000000000001.parquet") {
				delete(o, "size")
				unsized++
			}
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(page)
	}))
	t.Cleanup(srv.Close)
	opt.storage = srv.URL
	_, rep, err := importFrom(t, s, opt)
	if err != nil {
		t.Fatal(err)
	}
	var want int64
	for _, n := range sizes {
		want += n
	}
	if unsized == 0 || rep.Files != len(sizes) || rep.InputBytes != want {
		t.Errorf("%d files of %d bytes, want %d of %d; %d listed without a size", rep.Files, rep.InputBytes, len(sizes), want, unsized)
	}
}

// TestExportSQL: the statement is the query of the rows, exported.
func TestExportSQL(t *testing.T) {
	s := serve(t, nil)
	_, opt := stage(t, s, Options{})
	_, rep, err := importFrom(t, s, opt)
	if err != nil {
		t.Fatal(err)
	}
	plain := objectsSQL(rep.Dataset, "logs", "", snapshot, false, selected(false))
	q := s.Queries()[1]
	if want := "EXPORT DATA OPTIONS (uri = @staging, format = 'PARQUET', compression = 'ZSTD') AS\n" + plain.sql; q.SQL != want {
		t.Errorf("query\n%s\nwant\n%s", q.SQL, want)
	}
	if p := q.Parameters; len(p) != 3 || p[2].Name != "staging" || p[2].Value.Value != rep.Staging+"part-*.parquet" {
		t.Errorf("parameters %+v", p)
	}
}

// TestExportFails: a failure leaves neither a dataset nor, in the bucket,
// a file of the import's.
func TestExportFails(t *testing.T) {
	rows := func(objects ...bigquerytest.Row) func(*bigquerytest.Server, *gcsfake.Server) {
		return func(s *bigquerytest.Server, _ *gcsfake.Server) {
			s.Results["survey"] = bigquerytest.Survey(snapshot, 10, 4, 3, 2)
			s.Results["objects"] = bigquerytest.Objects(t, false, objects...)
		}
	}
	refuse := func(r *bigquerytest.Refusal) func(*bigquerytest.Server, *gcsfake.Server) {
		return func(s *bigquerytest.Server, _ *gcsfake.Server) {
			s.Polls = 1
			s.Refuse = func(c bigquerytest.Call) *bigquerytest.Refusal {
				if c.Method == "getQueryResults" && c.Query == "objects" && c.N < 3 { // the import's attempts, not those of the stop
					return r
				}
				return nil
			}
		}
	}
	insert := func(r ...*bigquerytest.Refusal) func(*bigquerytest.Server, *gcsfake.Server) {
		return func(s *bigquerytest.Server, _ *gcsfake.Server) {
			s.Polls = 1
			s.Refuse = func(c bigquerytest.Call) *bigquerytest.Refusal {
				if c.Method == "insert" {
					return r[min(c.N, len(r)-1)]
				}
				return nil
			}
		}
	}
	for name, c := range map[string]struct {
		set     func(*bigquerytest.Server, *gcsfake.Server)
		is      error
		want    string
		prefix  string
		queries int
		stopped int
		read    int64 // rows counted as read
	}{
		"no bucket": {set: func(_ *bigquerytest.Server, b *gcsfake.Server) {
			b.SetFault(func(op, _ string, after bool) int {
				if op == gcsfake.OpList && !after {
					return http.StatusNotFound
				}
				return 0
			})
		}, want: "--staging: "},
		"export fails":                 {set: refuse(bigquerytest.ResourcesExceeded), is: errResources, want: "BigQuery could not sort", queries: 2, stopped: 1},
		"BigQuery is gone":             {set: refuse(bigquerytest.Unavailable), want: "503", queries: 2, stopped: 1},
		"other rows":                   {set: rows(object("a", 1, nil)), is: errChanged, want: "has 1 rows of bucket logs to read, and had 4", queries: 2},
		"its start refused":            {set: insert(bigquerytest.AccessDenied), want: "403", queries: 1},
		"its start's answer lost":      {set: insert(bigquerytest.Unavailable), want: "503", queries: 2, stopped: 1},
		"refused after an answer lost": {set: insert(bigquerytest.Unavailable, bigquerytest.AccessDenied), want: "403", queries: 2, stopped: 1},
		"refused after a throttle":     {set: insert(bigquerytest.RateLimited, bigquerytest.AccessDenied), want: "403", queries: 1},
		"MD5 too short": {set: func(s *bigquerytest.Server, _ *gcsfake.Server) {
			s.Results["survey"], s.Results["objects"] = bigquerytest.Survey(snapshot, 10, 1, 3, 2), bigquerytest.Objects(t, false, object("z", 1, bigquerytest.Row{"md5Hash": "XUE="}))
		}, is: importer.ErrMalformed, want: `md5Hash "XUE=": 2 bytes, not 16`, queries: 2},
		"CRC32C of 33 bits": {set: func(s *bigquerytest.Server, _ *gcsfake.Server) {
			s.Results["survey"], s.Results["objects"] = bigquerytest.Survey(snapshot, 10, 1, 3, 2), bigquerytest.Objects(t, false, object("z", 1, bigquerytest.Row{"crc32c": "AQAAAAA="}))
		}, is: importer.ErrMalformed, want: `crc32c "AQAAAAA=": 5 bytes, not 4`, queries: 2},
		"a file's second row": {set: func(s *bigquerytest.Server, _ *gcsfake.Server) {
			s.Results["survey"], s.Results["objects"] = bigquerytest.Survey(snapshot, 10, 2, 3, 2), bigquerytest.Objects(t, false, object("a", 1, nil), object("b", 2, bigquerytest.Row{"size": nil}))
		}, is: importer.ErrMalformed, want: `object "b": no size`, queries: 2, read: 1},
		"another name's row": {set: func(s *bigquerytest.Server, _ *gcsfake.Server) {
			s.Results["survey"], s.Results["objects"] = bigquerytest.Survey(snapshot, 10, 1, 3, 2), bigquerytest.Objects(t, false, object("a", 1, nil))
		}, prefix: "logs/", want: "1 rows of the snapshot, 0 emitted", queries: 2},
		"a name twice":         {set: rows(object("a", 1, nil), object("b", 2, nil), object("b", 3, nil), object("c", 4, nil)), is: importer.ErrMalformed, want: "two live generations", queries: 2},
		"another bucket's":     {set: rows(object("a", 1, nil), object("b", 2, nil), object("c", 3, bigquerytest.Row{"bucket": "media"}), object("d", 4, nil)), is: importer.ErrMalformed, want: `of bucket "media"`, queries: 2},
		"no size of an object": {set: rows(object("a", 1, nil), object("b", 2, nil), object("c", 3, bigquerytest.Row{"size": nil}), object("d", 4, nil)), is: importer.ErrMalformed, want: "no size", queries: 2},
	} {
		t.Run(name, func(t *testing.T) {
			s := serve(t, nil)
			b, opt := stage(t, s, Options{Common: importer.Common{Prefix: c.prefix}})
			c.set(s, b)
			dir, rep, err := importFrom(t, s, opt)
			if err == nil || !strings.Contains(err.Error(), c.want) || c.is != nil && !errors.Is(err, c.is) {
				t.Fatalf("%v, want %q (%v)", err, c.want, c.is)
			}
			if got := b.Names(); dataset.Committed(dir) || !slices.Equal(got, []string{neighbor}) {
				t.Errorf("committed %t, the bucket holds %q", dataset.Committed(dir), got)
			}
			if q := len(s.Queries()); q != c.queries || s.Stopped() != c.stopped || rep.StagingLeft {
				t.Errorf("%d queries, %d stopped, left %t: %v", q, s.Stopped(), rep.StagingLeft, err)
			}
			if c.read > 0 && rep.Counts.RowsRead != c.read {
				t.Errorf("%d rows read, want %d", rep.Counts.RowsRead, c.read)
			}
		})
	}
}

// TestExportRetried: a start whose answer was lost is of one job.
func TestExportRetried(t *testing.T) {
	s := serve(t, func(s *bigquerytest.Server) {
		s.Refuse = func(c bigquerytest.Call) *bigquerytest.Refusal {
			if c.Method == "insert" && c.N == 0 {
				return bigquerytest.Unavailable
			}
			return nil
		}
	})
	_, opt := stage(t, s, Options{})
	if _, rep, err := importFrom(t, s, opt); err != nil || rep.Rows != 5 || len(s.Queries()) != 2 || s.Stopped() != 0 {
		t.Errorf("%v, %d rows, %d queries, %d stopped", err, rep.Rows, len(s.Queries()), s.Stopped())
	}
	if ids := s.Inserts(); len(ids) != 2 || ids[0] != ids[1] {
		t.Errorf("jobs started: %q, want one twice", ids)
	}
}

// TestExportNotStopped: a job that cannot be stopped is waited for, and its
// files deleted; one whose end is not known is said to be running, and where
// it may write.
func TestExportNotStopped(t *testing.T) {
	for _, unknown := range []bool{false, true} {
		s := serve(t, func(s *bigquerytest.Server) {
			s.Polls = 1
			s.Refuse = func(c bigquerytest.Call) *bigquerytest.Refusal {
				switch {
				case c.Query != "objects":
				case c.Method == "getQueryResults":
					return bigquerytest.ResourcesExceeded // what is said of it keeps what is said of the job
				case c.Method == "get" && unknown:
					return bigquerytest.Unavailable
				case c.Method == "cancel":
					return bigquerytest.AccessDenied
				}
				return nil
			}
		})
		b, opt := stage(t, s, Options{})
		_, rep, err := importFrom(t, s, opt)
		if said := strings.Contains(fmt.Sprint(err), "delete what it wrote under "+rep.Staging); err == nil || errors.Is(err, errStillRunning) != unknown || said != unknown || rep.StagingLeft != unknown {
			t.Errorf("unknown %t: %v, left %t", unknown, err, rep.StagingLeft)
		}
		// The files are there once the job has ended, not before.
		if got := b.Names(); !slices.Equal(got, []string{neighbor}) || b.Count(gcsfake.OpDelete) > 0 == unknown {
			t.Errorf("unknown %t: the bucket holds %q after %d deletes", unknown, got, b.Count(gcsfake.OpDelete))
		}
	}
}

// TestExportStartUnknown: a start's answer lost, and the job not there yet,
// is no proof that it will not run: where it may write is said.
func TestExportStartUnknown(t *testing.T) {
	s := serve(t, func(s *bigquerytest.Server) {
		s.Refuse = func(c bigquerytest.Call) *bigquerytest.Refusal {
			if c.Method == "insert" {
				panic(http.ErrAbortHandler) // cuts the connection, before there is a job
			}
			return nil
		}
	})
	_, opt := stage(t, s, Options{})
	_, rep, err := importFrom(t, s, opt)
	if !errors.Is(err, errStillRunning) || !rep.StagingLeft || !strings.Contains(err.Error(), "delete what it wrote under "+rep.Staging) || len(s.Queries()) != 1 {
		t.Errorf("%v, left %t, %d queries", err, rep.StagingLeft, len(s.Queries()))
	}
}

// TestExportCancelled: an interrupted import stops the export, and deletes
// what it had written, once it writes no more.
func TestExportCancelled(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	s := serve(t, func(s *bigquerytest.Server) {
		s.Polls = 1000
		s.Refuse = func(c bigquerytest.Call) *bigquerytest.Refusal {
			if c.Method == "getQueryResults" && c.Query == "objects" {
				cancel()
			}
			return nil
		}
	})
	b, opt := stage(t, s, Options{Common: importer.Common{Destination: importer.Destination{Out: filepath.Join(t.TempDir(), "out")}},
		Source: bigquerytest.Source, Bucket: "logs", Endpoint: s.Endpoint(), CredentialsFile: s.CredentialsFile()})
	var log []string
	opt.Log = func(m string) { log = append(log, m) }
	opt.Common = importertest.Completed(t, opt.Common)
	_, err := Run(ctx, opt)
	if !errors.Is(err, context.Canceled) || s.Stopped() != 1 || !strings.HasPrefix(log[len(log)-1], "stopping job swath-import-") {
		t.Fatalf("%v, %d jobs stopped, said %q", err, s.Stopped(), log)
	}
	if got := b.Names(); !slices.Equal(got, []string{neighbor}) || b.Count(gcsfake.OpDelete) == 0 {
		t.Errorf("the bucket holds %q", got)
	}
}

// TestExportLeft: files that cannot be deleted are said to be there, and do
// not fail the import.
func TestExportLeft(t *testing.T) {
	for _, fails := range []bool{false, true} {
		s := serve(t, func(s *bigquerytest.Server) {
			if fails {
				s.Results["survey"] = bigquerytest.Survey(snapshot, 10, 6, 3, 2)
			}
		})
		b, opt := stage(t, s, Options{})
		b.SetFault(func(op, name string, after bool) int {
			if op == gcsfake.OpDelete && !after && strings.HasSuffix(name, "1.parquet") {
				return http.StatusForbidden
			}
			return 0
		})
		_, rep, err := importFrom(t, s, opt)
		said := rep.Summary().Note
		if fails {
			said = fmt.Sprint(err)
		}
		if fails != errors.Is(err, errChanged) || !fails && err != nil || !rep.StagingLeft || !strings.Contains(said, "delete what is under "+rep.Staging) || len(b.Names()) != 2 {
			t.Errorf("%v, left %t, said %q, the bucket holds %q", err, rep.StagingLeft, said, b.Names())
		}
	}
}

// TestExportLate: a file that is written while the files are deleted is
// deleted too; when there is always another, that is said, and the import
// stands.
func TestExportLate(t *testing.T) {
	for _, late := range []int64{1, 1000} {
		s := serve(t, nil)
		b, opt := stage(t, s, Options{})
		var written atomic.Int64
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodDelete && written.Add(1) <= late {
				_, name, _ := strings.Cut(r.URL.Path, "/o/")
				defer b.Put(name+"-late", nil) // the listing it is deleted by had it not
			}
			b.ServeHTTP(w, r)
		}))
		t.Cleanup(srv.Close)
		opt.storage = srv.URL
		dir, rep, err := importFrom(t, s, opt)
		if err != nil || !dataset.Committed(dir) {
			t.Fatal(err)
		}
		left, deleted := late > 1, int64(3+1)
		if left {
			deleted = 3 * removals
		}
		said := strings.Contains(rep.Summary().Note, "delete what is under "+rep.Staging)
		if written.Load() != deleted || len(b.Names()) > 1 != left || rep.StagingLeft != left || said != left {
			t.Errorf("%d late: %d deleted, left %t, said %t, the bucket holds %q", late, written.Load(), rep.StagingLeft, said, b.Names())
		}
	}
}

// TestStagingUsage: the places nothing can be exported to.
func TestStagingUsage(t *testing.T) {
	for _, at := range []string{"s3://stage/tmp", "stage/tmp", "gs://", "gs://stage/a*", "gs://stage/a//b", "gs://stage/a?b"} {
		o := Options{Source: bigquerytest.Source, Bucket: "logs", Staging: at}
		if _, err := o.check(); err == nil || !strings.HasPrefix(err.Error(), "--staging: ") {
			t.Errorf("%s: %v", at, err)
		}
	}
}
