// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

// Package bigquerytest serves results a test gives through the parts of the
// BigQuery API swath import gcs-insights calls: jobs.query,
// jobs.getQueryResults, and jobs.insert, get and cancel, and the token endpoint of the
// credentials it gives (test support; nothing in the tool imports it).
//
// It does not run SQL: a query is told by what it reads (Name) and answered
// with that query's Result, whatever its conditions. What the queries say is
// for the test to compare.
package bigquerytest

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/parquet-go/parquet-go"
)

// The dataset served, which is no real one.
const (
	Project = "my-project"
	Dataset = "my_insights"
	Source  = "bq://" + Project + "." + Dataset
)

// Result is a query's: its columns, and rows of string, int64, bool,
// time.Time and nil.
type Result struct {
	Columns []string
	Rows    [][]any
}

// Row is an object's row by column name, a column left out being null.
type Row map[string]any

// Survey is the survey query's one row.
func Survey(at time.Time, rows, live, noncurrent, softDeleted int64) Result {
	return Result{[]string{"snapshotTime", "bucket_rows", "live_rows", "noncurrent_rows", "soft_deleted_rows"}, [][]any{{at, rows, live, noncurrent, softDeleted}}}
}

// Bucket is the bucket query's one row.
func Bucket(at time.Time, rows int64) Result {
	return Result{[]string{"snapshotTime", "bucket_rows"}, [][]any{{at, rows}}}
}

// None is r without its rows.
func None(r Result) Result { return Result{Columns: r.Columns} }

// Objects is the result of the query of rows, served in their order, with
// timeDeleted when they are to have it.
func Objects(t testing.TB, versions bool, rows ...Row) Result {
	t.Helper()
	cols := []string{"bucket", "name", "generation", "metageneration", "size", "etag", "md5Hash", "crc32c", "storageClass", "contentType", "timeCreated", "updated", "timeDeleted",
		"contentEncoding", "componentCount", "encryptionType", "timeStorageClassUpdated", "customTime", "eventBasedHold", "temporaryHold", "retentionExpirationTime"}
	if !versions {
		cols = slices.DeleteFunc(cols, func(c string) bool { return c == "timeDeleted" })
	}
	out := Result{Columns: cols}
	for _, r := range rows {
		for c := range r {
			if !slices.Contains(cols, c) {
				t.Fatalf("a row with %s, which is not selected", c)
			}
		}
		vals := make([]any, len(cols))
		for i, c := range cols {
			vals[i] = r[c]
		}
		out.Rows = append(out.Rows, vals)
	}
	return out
}

// Parquet is r as a file BigQuery exports.
func (r Result) Parquet(t testing.TB) []byte {
	t.Helper()
	types := map[string]parquet.Node{"generation": parquet.Int(64), "metageneration": parquet.Int(64), "size": parquet.Int(64), "componentCount": parquet.Int(64),
		"eventBasedHold": parquet.Leaf(parquet.BooleanType), "temporaryHold": parquet.Leaf(parquet.BooleanType)}
	for _, c := range []string{"timeCreated", "updated", "timeDeleted", "timeStorageClassUpdated", "customTime", "retentionExpirationTime"} {
		types[c] = parquet.Timestamp(parquet.Microsecond)
	}
	g := parquet.Group{}
	for _, c := range r.Columns {
		if g[c] = parquet.Optional(parquet.String()); types[c] != nil {
			g[c] = parquet.Optional(types[c])
		}
	}
	var b bytes.Buffer
	schema := parquet.NewSchema("root", g)
	w := parquet.NewWriter(&b, schema, parquet.Compression(&parquet.Zstd))
	for _, vals := range r.Rows {
		row := make(parquet.Row, len(vals))
		for i, c := range r.Columns {
			leaf, _ := schema.Lookup(c)
			v, defined := vals[i], 1
			switch t := v.(type) {
			case nil:
				defined = 0
			case time.Time:
				v = t.UnixMicro()
			}
			row[leaf.ColumnIndex] = parquet.ValueOf(v).Level(0, defined, leaf.ColumnIndex)
		}
		if _, err := w.WriteRows([]parquet.Row{row}); err != nil {
			t.Fatal(err)
		}
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	return b.Bytes()
}

// Refusal is an error BigQuery answers with.
type Refusal struct {
	Status          int
	Reason, Message string
}

// Refusals BigQuery is known to give.
var (
	ResourcesExceeded = &Refusal{400, "resourcesExceeded", "Resources exceeded during query execution: The query could not be executed in the allotted memory. Peak usage: 129% of limit. Top memory consumer(s): ORDER BY operations: 99%"}
	AccessDenied      = &Refusal{403, "accessDenied", "Access Denied: Project my-project: User does not have bigquery.jobs.create permission in project my-project."}
	RateLimited       = &Refusal{403, "apiLimitExceeded", "Quota exceeded: Your user_method exceeded quota for concurrent api requests per user per method."}
	ReadQuota         = &Refusal{403, "quotaExceeded", "Quota exceeded: Your project:1 exceeded quota for tabledata.list bytes per second per project."}
	Unavailable       = &Refusal{503, "backendError", "Error encountered during execution. Retrying may solve the problem."}
)

// Query is a jobs.query request, or the query of a jobs.insert one.
type Query struct {
	Project    string `json:"-"` // of its URL
	JobID      string `json:"-"` // job_INDEX, unless jobs.insert gave one
	SQL        string `json:"query"`
	Parameters []struct {
		Name string `json:"name"`
		Type struct {
			Type string `json:"type"`
		} `json:"parameterType"`
		Value struct {
			Value string `json:"value"`
		} `json:"parameterValue"`
	} `json:"queryParameters"`
	MaximumBytesBilled string `json:"maximumBytesBilled"`
	Location           string `json:"location"`
	RequestID          string `json:"requestId"`
	UseLegacySQL       *bool  `json:"useLegacySql"`
	ParameterMode      string `json:"parameterMode"`
	JobCreationMode    string `json:"jobCreationMode"`
	MaxResults         int    `json:"maxResults"`
	FormatOptions      struct {
		UseInt64Timestamp bool `json:"useInt64Timestamp"`
	} `json:"formatOptions"`
}

// Name is which of an import's queries q is: survey, bucket or objects.
func (q *Query) Name() string {
	switch {
	case strings.Contains(q.SQL, "bucket_attributes_latest_snapshot_view"):
		return "bucket"
	case strings.Contains(q.SQL, "GROUP BY"):
		return "survey"
	}
	return "objects"
}

// staging is the files' name an export writes its rows to; "" for another
// query.
func (q *Query) staging() string {
	for _, p := range q.Parameters {
		if p.Name == "staging" {
			return p.Value.Value
		}
	}
	return ""
}

// Call is one request, for Server.Refuse.
type Call struct {
	Method string // query, insert, getQueryResults, get or cancel, of jobs
	Query  string // the job's (Query.Name)
	Row    int    // getQueryResults: the first row asked for, from 0
	N      int    // how often this very call was made before
}

// Server is a BigQuery with a result for each query. Its fields are set
// before a request.
type Server struct {
	Results map[string]Result // by Query.Name
	MaxRows int               // of an answer, however many were asked for; 0 is no limit
	Polls   int               // answers that say a query still runs before its rows
	Bills   int64             // what each query is estimated at, and bills
	// Billed, when set, is what jobs.get says each query billed: nothing is
	// said for "", and "0" is the cache's answer.
	Billed *string
	// Export writes an export's result to the files uri names, when it is
	// done or stopped.
	Export func(uri string, r Result)
	// Refuse, when it returns one, is the answer to a call.
	Refuse func(Call) *Refusal
	// Hold, when set, is called with each getQueryResults before it is
	// answered, and can block it; others are answered meanwhile.
	Hold func(r *http.Request, row int)

	t                 testing.TB
	url               string
	mu                sync.Mutex
	queries           []Query
	inserts           []string
	polled            map[int]int
	stopped, exported map[int]bool
	calls             map[Call]int
}

// New serves s until the test's end.
func New(t testing.TB, s *Server) *Server {
	t.Helper()
	s.t, s.calls, s.polled, s.stopped, s.exported = t, map[Call]int{}, map[int]int{}, map[int]bool{}, map[int]bool{}
	srv := httptest.NewServer(s)
	t.Cleanup(srv.Close)
	s.url = srv.URL
	return s
}

// Endpoint is the API's base URL.
func (s *Server) Endpoint() string { return s.url + "/bigquery/v2/" }

// CredentialsFile writes authorized-user credentials whose tokens the
// server issues, and takes.
func (s *Server) CredentialsFile() string {
	s.t.Helper()
	f := filepath.Join(s.t.TempDir(), "credentials.json")
	b, _ := json.Marshal(map[string]string{"type": "authorized_user", "client_id": "id", "client_secret": "secret", "refresh_token": "refresh", "token_uri": s.url + "/token"})
	if err := os.WriteFile(f, b, 0o600); err != nil {
		s.t.Fatal(err)
	}
	return f
}

// Queries are the queries received, a repeated request's once.
func (s *Server) Queries() []Query {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.queries)
}

// Inserts are the job IDs of the jobs.insert requests received, a repeated
// or refused one's too.
func (s *Server) Inserts() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.inserts)
}

func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if row, err := strconv.Atoi(r.URL.Query().Get("startIndex")); err == nil && s.Hold != nil {
		s.Hold(r, row)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	w.Header().Set("Content-Type", "application/json")
	if r.URL.Path == "/token" {
		_, _ = w.Write([]byte(`{"access_token":"the-token","token_type":"Bearer","expires_in":3600}`))
		return
	}
	out, refusal := s.answer(r)
	if refusal != nil {
		w.WriteHeader(refusal.Status)
		out = map[string]any{"error": map[string]any{"code": refusal.Status, "message": refusal.Message,
			"errors": []any{map[string]any{"message": refusal.Message, "domain": "global", "reason": refusal.Reason}}}}
	}
	// Written here, where the answer's type is set: an Encoder writes through
	// any io.Writer, which a scanner reads as HTML echoed to a browser.
	b, _ := json.Marshal(out)
	_, _ = w.Write(append(b, '\n'))
}

func (s *Server) answer(r *http.Request) (map[string]any, *Refusal) {
	if r.Header.Get("Authorization") != "Bearer the-token" {
		return nil, &Refusal{401, "authError", "Request had invalid authentication credentials."}
	}
	notFound := &Refusal{404, "notFound", "Not found: " + r.Method + " " + r.URL.String()}
	path, _ := strings.CutPrefix(r.URL.Path, "/bigquery/v2/projects/")
	p := strings.Split(path, "/")
	if r.Method == http.MethodPost && len(p) == 2 && p[1] == "queries" {
		return s.query(r, p[0])
	}
	if r.Method == http.MethodPost && len(p) == 2 && p[1] == "jobs" {
		return s.insert(r, p[0])
	}
	stop := r.Method == http.MethodPost && len(p) == 4 && p[1] == "jobs" && p[3] == "cancel"
	if !stop && (r.Method != http.MethodGet || len(p) != 3) {
		return nil, notFound
	}
	i := slices.IndexFunc(s.queries, func(q Query) bool { return q.Project == p[0] && q.JobID == p[2] })
	if i < 0 || r.URL.Query().Get("location") != "US" {
		return nil, notFound
	}
	if stop {
		if f := s.refused(Call{Method: "cancel", Query: s.queries[i].Name()}); f != nil {
			return nil, f
		}
		s.export(i)
		s.stopped[i] = true
		return map[string]any{}, nil
	}
	switch p[1] {
	case "jobs":
		return s.get(i)
	case "queries":
		return s.results(i, r.URL.Query())
	}
	return nil, notFound
}

// refused is the test's refusal of c, if it has one.
func (s *Server) refused(c Call) *Refusal {
	if s.Refuse == nil {
		return nil
	}
	n := s.calls[c]
	s.calls[c]++
	c.N = n
	return s.Refuse(c)
}

func (s *Server) query(r *http.Request, project string) (map[string]any, *Refusal) {
	q := Query{Project: project}
	if err := json.NewDecoder(r.Body).Decode(&q); err != nil {
		s.t.Errorf("jobs.query: %v", err)
	}
	if q.UseLegacySQL == nil || *q.UseLegacySQL || q.ParameterMode != "NAMED" || q.JobCreationMode != "JOB_CREATION_REQUIRED" || !q.FormatOptions.UseInt64Timestamp || q.RequestID == "" {
		s.t.Errorf("jobs.query: %+v", q)
	}
	// A request BigQuery has had is answered with its job.
	i := slices.IndexFunc(s.queries, func(had Query) bool { return had.RequestID == q.RequestID })
	if i < 0 {
		i = len(s.queries)
		q.JobID = fmt.Sprintf("job_%d", i)
		s.queries = append(s.queries, q)
	}
	if limit, _ := strconv.ParseInt(q.MaximumBytesBilled, 10, 64); s.Bills > limit {
		return nil, &Refusal{400, "bytesBilledLimitExceeded", fmt.Sprintf("Query exceeded limit for bytes billed: %d. %d or higher required.", limit, s.Bills)}
	}
	if f := s.refused(Call{Method: "query", Query: q.Name()}); f != nil {
		return nil, f
	}
	return s.page(i, 0, q.MaxResults), nil
}

// insert starts a job, by the ID it gives, once. A refusal with a 5xx is of
// an answer lost: the job was started.
func (s *Server) insert(r *http.Request, project string) (map[string]any, *Refusal) {
	var in struct {
		JobReference struct {
			ProjectID, JobID, Location string
		}
		Configuration struct{ Query Query }
	}
	if err := json.NewDecoder(r.Body).Decode(&in); err != nil {
		s.t.Errorf("jobs.insert: %v", err)
	}
	q, ref := in.Configuration.Query, in.JobReference
	if q.UseLegacySQL == nil || *q.UseLegacySQL || q.ParameterMode != "NAMED" || ref.ProjectID != project || ref.JobID == "" || ref.Location != "US" {
		s.t.Errorf("jobs.insert: %+v", in)
	}
	q.Project, q.JobID = project, ref.JobID
	s.inserts = append(s.inserts, q.JobID)
	had := slices.ContainsFunc(s.queries, func(had Query) bool { return had.JobID == q.JobID })
	f := s.refused(Call{Method: "insert", Query: q.Name()})
	if !had && (f == nil || f.Status >= 500) {
		s.queries = append(s.queries, q)
	}
	if f != nil {
		return nil, f
	}
	if had {
		return nil, &Refusal{409, "duplicate", "Already Exists: Job " + q.JobID}
	}
	return map[string]any{}, nil
}

func (s *Server) get(i int) (map[string]any, *Refusal) {
	if f := s.refused(Call{Method: "get", Query: s.queries[i].Name()}); f != nil {
		return nil, f
	}
	bytes := strconv.FormatInt(s.Bills, 10)
	st := map[string]any{"totalBytesProcessed": bytes, "totalBytesBilled": bytes}
	if s.Billed != nil {
		st["totalBytesBilled"], st["cacheHit"] = *s.Billed, *s.Billed == "0"
		if *s.Billed == "" {
			delete(st, "totalBytesBilled")
		}
	}
	state := "RUNNING"
	if s.done(i) {
		state = "DONE"
	}
	return map[string]any{"status": map[string]any{"state": state}, "statistics": map[string]any{"query": st}}, nil
}

func (s *Server) results(i int, q url.Values) (map[string]any, *Refusal) {
	row, err := strconv.Atoi(q.Get("startIndex"))
	n, err2 := strconv.Atoi(q.Get("maxResults"))
	if err != nil || err2 != nil {
		return nil, &Refusal{400, "invalid", "Invalid startIndex or maxResults"}
	}
	if q.Get("formatOptions.useInt64Timestamp") != "true" {
		s.t.Error("getQueryResults without useInt64Timestamp")
	}
	if f := s.refused(Call{Method: "getQueryResults", Query: s.queries[i].Name(), Row: row}); f != nil {
		return nil, f
	}
	if s.stopped[i] {
		return nil, &Refusal{499, "stopped", "Job execution was cancelled: User requested cancellation"}
	}
	return s.page(i, row, n), nil
}

// Stopped is how many jobs were cancelled.
func (s *Server) Stopped() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.stopped)
}

// done tells whether job i has ended; one that has not runs on.
func (s *Server) done(i int) bool {
	if !s.stopped[i] && s.polled[i] < s.Polls {
		s.polled[i]++
		return false
	}
	s.export(i)
	return true
}

// export writes job i's files, if it is an export, once.
func (s *Server) export(i int) {
	if uri := s.queries[i].staging(); uri != "" && !s.exported[i] {
		s.exported[i] = true
		s.Export(uri, s.Results["objects"])
	}
}

// page is n rows of job i, or MaxRows, from row from on, or that it still
// runs.
func (s *Server) page(i, from, n int) map[string]any {
	out := map[string]any{"jobReference": map[string]any{"projectId": s.queries[i].Project, "jobId": s.queries[i].JobID, "location": "US"}, "jobComplete": false}
	if !s.done(i) {
		return out
	}
	if s.queries[i].staging() != "" { // it answers with no rows
		out["jobComplete"] = true
		return out
	}
	res := s.Results[s.queries[i].Name()]
	if s.MaxRows > 0 {
		n = min(n, s.MaxRows)
	}
	from = min(from, len(res.Rows))
	to := min(from+n, len(res.Rows))
	fields, rows := []any{}, []any{}
	for _, c := range res.Columns {
		fields = append(fields, map[string]any{"name": c})
	}
	for _, r := range res.Rows[from:to] {
		f := []any{}
		for _, v := range r {
			switch t := v.(type) {
			case nil:
			case time.Time:
				v = strconv.FormatInt(t.UnixMicro(), 10)
			default:
				v = fmt.Sprint(v)
			}
			f = append(f, map[string]any{"v": v})
		}
		rows = append(rows, map[string]any{"f": f})
	}
	out["jobComplete"], out["schema"], out["totalRows"], out["rows"] = true, map[string]any{"fields": fields}, strconv.Itoa(len(res.Rows)), rows
	return out
}
