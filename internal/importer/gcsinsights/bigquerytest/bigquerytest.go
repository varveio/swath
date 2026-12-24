// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

// Package bigquerytest serves results a test gives through the parts of the
// BigQuery API swath import gcs-insights calls: jobs.query,
// jobs.getQueryResults and jobs.get, and the token endpoint of the
// credentials it gives (test support; nothing in the tool imports it).
//
// It does not run SQL: a query is told by what it reads (Name) and answered
// with that query's Result, whatever its conditions. What the queries say is
// for the test to compare.
package bigquerytest

import (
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

// Query is a jobs.query request.
type Query struct {
	Project    string `json:"-"` // of its URL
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

// Call is one request, for Server.Refuse.
type Call struct {
	Method string // query, getQueryResults or get, of jobs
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
	// Refuse, when it returns one, is the answer to a call.
	Refuse func(Call) *Refusal
	// Hold, when set, is called with each getQueryResults before it is
	// answered, and can block it; others are answered meanwhile.
	Hold func(r *http.Request, row int)

	t       testing.TB
	url     string
	mu      sync.Mutex
	queries []Query // a query's job is job_INDEX
	polled  map[int]int
	calls   map[Call]int
}

// New serves s until the test's end.
func New(t testing.TB, s *Server) *Server {
	t.Helper()
	s.t, s.calls, s.polled = t, map[Call]int{}, map[int]int{}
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
	if r.Method != http.MethodGet || len(p) != 3 {
		return nil, notFound
	}
	i, err := strconv.Atoi(strings.TrimPrefix(p[2], "job_"))
	if err != nil || i >= len(s.queries) || s.queries[i].Project != p[0] || r.URL.Query().Get("location") != "US" {
		return nil, notFound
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
	return map[string]any{"statistics": map[string]any{"query": st}}, nil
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
	return s.page(i, row, n), nil
}

// page is n rows of job i, or MaxRows, from row from on, or that it still
// runs.
func (s *Server) page(i, from, n int) map[string]any {
	out := map[string]any{"jobReference": map[string]any{"projectId": s.queries[i].Project, "jobId": fmt.Sprintf("job_%d", i), "location": "US"}, "jobComplete": false}
	if s.polled[i] < s.Polls {
		s.polled[i]++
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
