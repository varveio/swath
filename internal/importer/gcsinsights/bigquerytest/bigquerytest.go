// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

// Package bigquerytest serves a Storage Insights dataset through the parts
// of the BigQuery API swath import gcs-insights calls: jobs.query,
// jobs.getQueryResults and jobs.get, and the token endpoint of the
// credentials it gives (test support; nothing in the tool imports it).
//
// It runs the queries it is sent over rows a test builds, so what a query
// leaves out, or asks for in another order, shows in what is imported. It
// reads only the SQL those queries are made of (conditions), and answers
// anything else as BigQuery answers a query it cannot parse. What a query
// must be to be cheap and safe is checked on every one: the columns named,
// no export, a cap on the bytes billed, values in parameters only.
package bigquerytest

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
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

// Row is a view's row by column name: string, int64, bool or time.Time, a
// column left out being null.
type Row map[string]any

// objectTypes are the objects view's columns and their types.
var objectTypes = map[string]string{
	"snapshotTime": "TIMESTAMP", "bucket": "STRING", "location": "STRING", "componentCount": "INTEGER", "contentDisposition": "STRING",
	"contentEncoding": "STRING", "contentLanguage": "STRING", "contentType": "STRING", "crc32c": "INTEGER", "customTime": "TIMESTAMP",
	"etag": "STRING", "eventBasedHold": "BOOLEAN", "generation": "INTEGER", "md5Hash": "STRING", "mediaLink": "STRING",
	"metageneration": "INTEGER", "name": "STRING", "selfLink": "STRING", "size": "INTEGER", "storageClass": "STRING", "temporaryHold": "BOOLEAN",
	"timeCreated": "TIMESTAMP", "timeDeleted": "TIMESTAMP", "updated": "TIMESTAMP", "timeStorageClassUpdated": "TIMESTAMP",
	"retentionExpirationTime": "TIMESTAMP", "softDeleteTime": "TIMESTAMP", "hardDeleteTime": "TIMESTAMP", "project": "INTEGER",
	"retentionExpirationTimeSource": "STRING", "retainUntilTime": "TIMESTAMP", "retainUntilTimeLockStatus": "STRING", "encryptionType": "STRING",
}

// bucketTypes are the buckets view's columns read.
var bucketTypes = map[string]string{"snapshotTime": "TIMESTAMP", "name": "STRING"}

// Refusal is an error BigQuery answers with.
type Refusal struct {
	Status          int
	Reason, Message string
}

// Refusals BigQuery is known to give.
var (
	ResourcesExceeded = &Refusal{400, "resourcesExceeded", "Resources exceeded during query execution: The query could not be executed in the allotted memory. Peak usage: 129% of limit. Top memory consumer(s): ORDER BY operations: 99%"}
	AccessDenied      = &Refusal{403, "accessDenied", "Access Denied: Project my-project: User does not have bigquery.jobs.create permission in project my-project."}
	Unavailable       = &Refusal{503, "backendError", "Error encountered during execution. Retrying may solve the problem."}
)

// Query is a jobs.query request.
type Query struct {
	SQL           string `json:"query"`
	UseLegacySQL  *bool  `json:"useLegacySql"`
	ParameterMode string `json:"parameterMode"`
	Parameters    []struct {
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
	FormatOptions      struct {
		UseInt64Timestamp bool `json:"useInt64Timestamp"`
	} `json:"formatOptions"`
}

// Call is one request, for Server.Refuse.
type Call struct {
	Method string // query, getQueryResults or get, of jobs
	SQL    string // the job's query
	Page   int    // getQueryResults: the page asked for, from 0
	N      int    // how often this very call was made before
}

// Server is a BigQuery with one Storage Insights dataset. Its fields are
// set before a request.
type Server struct {
	Objects, Buckets []Row
	PageRows         int   // rows in a page; 0: all in one
	Polls            int   // answers that say a query still runs before its rows
	Bills            int64 // what each query bills
	CacheHits        bool  // every answer is from the cache, and bills nothing
	// Refuse, when it returns one, is the answer to a call.
	Refuse func(Call) *Refusal
	// Rows, when set, changes a query's rows before they are served.
	Rows func(sql string, rows [][]any) [][]any

	t       testing.TB
	url     string
	mu      sync.Mutex
	queries []Query
	jobs    []*job
	calls   map[string]int
}

type job struct {
	project, requestID, sql string
	int64Times              bool
	names, types            []string
	rows                    [][]any
	polls                   int
	bills                   int64
}

// New serves s, whose requests fail t when they are not what an import may
// send, until the test's end.
func New(t testing.TB, s *Server) *Server {
	t.Helper()
	s.t, s.calls = t, map[string]int{}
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

const token = "the-token"

func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	s.mu.Lock()
	defer s.mu.Unlock()
	w.Header().Set("Content-Type", "application/json")
	if r.URL.Path == "/token" {
		fmt.Fprintf(w, `{"access_token":%q,"token_type":"Bearer","expires_in":3600}`, token)
		return
	}
	if r.Header.Get("Authorization") != "Bearer "+token {
		refuse(w, &Refusal{401, "authError", "Request had invalid authentication credentials."})
		return
	}
	path, ok := strings.CutPrefix(r.URL.Path, "/bigquery/v2/projects/")
	p := strings.Split(path, "/")
	switch {
	case ok && r.Method == http.MethodPost && len(p) == 2 && p[1] == "queries":
		s.query(w, r, p[0])
	case ok && r.Method == http.MethodGet && len(p) == 3 && (p[1] == "queries" || p[1] == "jobs"):
		i, err := strconv.Atoi(strings.TrimPrefix(p[2], "job_"))
		if err != nil || i >= len(s.jobs) || s.jobs[i].project != p[0] || r.URL.Query().Get("location") != "US" {
			refuse(w, &Refusal{404, "notFound", "Not found: Job " + p[2]})
			return
		}
		if p[1] == "jobs" {
			s.get(w, i)
		} else {
			s.results(w, r.URL.Query(), i)
		}
	default:
		refuse(w, &Refusal{404, "notFound", "no route " + r.Method + " " + r.URL.Path})
	}
}

func refuse(w http.ResponseWriter, f *Refusal) {
	w.WriteHeader(f.Status)
	_ = json.NewEncoder(w).Encode(map[string]any{"error": map[string]any{"code": f.Status, "message": f.Message,
		"errors": []any{map[string]any{"message": f.Message, "domain": "global", "reason": f.Reason}}}})
}

// refused answers c with the test's refusal, if it has one.
func (s *Server) refused(w http.ResponseWriter, c Call) bool {
	if s.Refuse == nil {
		return false
	}
	k := fmt.Sprint(c)
	c.N = s.calls[k]
	s.calls[k]++
	f := s.Refuse(c)
	if f != nil {
		refuse(w, f)
	}
	return f != nil
}

func (s *Server) query(w http.ResponseWriter, r *http.Request, project string) {
	var q Query
	if err := json.NewDecoder(r.Body).Decode(&q); err != nil {
		s.t.Errorf("jobs.query: %v", err)
	}
	// A request BigQuery has had is answered with its job.
	i := slices.IndexFunc(s.jobs, func(j *job) bool { return q.RequestID != "" && j.requestID == q.RequestID })
	if i < 0 {
		s.queries = append(s.queries, q)
		s.check(q)
		limit, _ := strconv.ParseInt(q.MaximumBytesBilled, 10, 64)
		if s.Bills > limit {
			refuse(w, &Refusal{400, "bytesBilledLimitExceeded", fmt.Sprintf("Query exceeded limit for bytes billed: %d. %d or higher required.", limit, s.Bills)})
			return
		}
		j, err := s.run(q)
		if err != nil {
			refuse(w, &Refusal{400, "invalidQuery", err.Error()})
			return
		}
		j.project = project
		i = len(s.jobs)
		s.jobs = append(s.jobs, j)
	}
	if s.refused(w, Call{Method: "query", SQL: q.SQL}) {
		return
	}
	s.answer(w, i, 0, "bigquery#queryResponse")
}

// check holds a query to what an import may send.
func (s *Server) check(q Query) {
	upper := strings.ToUpper(q.SQL)
	for _, bad := range []string{"SELECT *", "EXPORT", "'", `"`, "--", ";"} {
		if strings.Contains(upper, bad) {
			s.t.Errorf("a query with %s:\n%s", bad, q.SQL)
		}
	}
	if !strings.Contains(q.SQL, "= @bucket") {
		s.t.Errorf("a query of every bucket:\n%s", q.SQL)
	}
	if q.UseLegacySQL == nil || *q.UseLegacySQL || q.ParameterMode != "NAMED" {
		s.t.Errorf("not GoogleSQL with named parameters: %+v", q)
	}
	if n, err := strconv.ParseInt(q.MaximumBytesBilled, 10, 64); err != nil || n <= 0 {
		s.t.Errorf("maximumBytesBilled %q", q.MaximumBytesBilled)
	}
	for _, p := range q.Parameters {
		if p.Value.Value == "" || strings.Contains(q.SQL, p.Value.Value) {
			s.t.Errorf("the value of @%s, %q, is missing or in the query's text:\n%s", p.Name, p.Value.Value, q.SQL)
		}
	}
}

func (s *Server) get(w http.ResponseWriter, i int) {
	j := s.jobs[i]
	if s.refused(w, Call{Method: "get", SQL: j.sql}) {
		return
	}
	_ = json.NewEncoder(w).Encode(map[string]any{"kind": "bigquery#job", "jobReference": ref(j, i), "status": map[string]any{"state": "DONE"},
		"statistics": map[string]any{"query": map[string]any{"totalBytesProcessed": strconv.FormatInt(j.bills, 10), "totalBytesBilled": strconv.FormatInt(j.bills, 10), "cacheHit": s.CacheHits}}})
}

func (s *Server) results(w http.ResponseWriter, q url.Values, i int) {
	page := 0
	if t := q.Get("pageToken"); t != "" {
		if _, err := fmt.Sscanf(t, fmt.Sprintf("job%d-page%%d", i), &page); err != nil {
			refuse(w, &Refusal{400, "invalid", "Invalid page token"})
			return
		}
	}
	if s.refused(w, Call{Method: "getQueryResults", SQL: s.jobs[i].sql, Page: page}) {
		return
	}
	s.jobs[i].int64Times = q.Get("formatOptions.useInt64Timestamp") == "true"
	s.answer(w, i, page, "bigquery#getQueryResultsResponse")
}

func ref(j *job, i int) map[string]any {
	return map[string]any{"projectId": j.project, "jobId": fmt.Sprintf("job_%d", i), "location": "US"}
}

// answer sends a page of job i, or that it still runs.
func (s *Server) answer(w http.ResponseWriter, i, page int, kind string) {
	j := s.jobs[i]
	out := map[string]any{"kind": kind, "jobReference": ref(j, i), "jobComplete": j.polls == 0}
	if j.polls > 0 {
		j.polls--
		_ = json.NewEncoder(w).Encode(out)
		return
	}
	size := s.PageRows
	if size == 0 {
		size = max(1, len(j.rows))
	}
	from := min(page*size, len(j.rows))
	to := min(from+size, len(j.rows))
	rows := []any{}
	for _, r := range j.rows[from:to] {
		f := make([]any, len(r))
		for k, v := range r {
			f[k] = map[string]any{"v": wire(v, j.int64Times)}
		}
		rows = append(rows, map[string]any{"f": f})
	}
	fields := make([]any, len(j.names))
	for k := range fields {
		fields[k] = map[string]any{"name": j.names[k], "type": j.types[k], "mode": "NULLABLE"}
	}
	out["schema"], out["totalRows"], out["rows"] = map[string]any{"fields": fields}, strconv.Itoa(len(j.rows)), rows
	if to < len(j.rows) {
		out["pageToken"] = fmt.Sprintf("job%d-page%d", i, page+1)
	}
	_ = json.NewEncoder(w).Encode(out)
}

// wire is a value as the REST API writes it: text, or null.
func wire(v any, int64Times bool) any {
	switch v := v.(type) {
	case nil:
		return nil
	case time.Time:
		if int64Times {
			return strconv.FormatInt(v.UnixMicro(), 10)
		}
		return strconv.FormatFloat(float64(v.UnixMicro())/1e6, 'E', -1, 64)
	}
	return fmt.Sprint(v)
}

var (
	statement = regexp.MustCompile("(?s)^SELECT (.*?)\nFROM `([^`]+)`\nWHERE (.*?)(?:\nGROUP BY (\\w+))?(?:\nORDER BY ([\\w, ]+))?$")
	countIf   = regexp.MustCompile(`^COUNTIF\((.*)\) AS (\w+)$`)
)

// run evaluates q.
func (s *Server) run(q Query) (*job, error) {
	m := statement.FindStringSubmatch(q.SQL)
	if m == nil {
		return nil, fmt.Errorf("Syntax error: %s", q.SQL)
	}
	args := map[string]any{}
	for _, p := range q.Parameters {
		args["@"+p.Name] = p.Value.Value
		if p.Type.Type == "TIMESTAMP" {
			t, err := time.Parse("2006-01-02 15:04:05.999999-07:00", p.Value.Value)
			if err != nil {
				return nil, fmt.Errorf("Invalid TIMESTAMP value %q", p.Value.Value)
			}
			args["@"+p.Name] = t
		}
	}
	var from []Row
	var types map[string]string
	switch m[2] {
	case Project + "." + Dataset + ".object_attributes_latest_snapshot_view":
		from, types = s.Objects, objectTypes
	case Project + "." + Dataset + ".bucket_attributes_latest_snapshot_view":
		from, types = s.Buckets, bucketTypes
	default:
		return nil, fmt.Errorf("Not found: Table %s", m[2])
	}
	var rows []Row
	for _, r := range from {
		ok, err := conditions(m[3], r, args)
		if err != nil {
			return nil, err
		}
		if ok {
			rows = append(rows, r)
		}
	}
	j := &job{requestID: q.RequestID, sql: q.SQL, int64Times: q.FormatOptions.UseInt64Timestamp, polls: s.Polls, bills: s.Bills}
	if s.CacheHits {
		j.bills = 0
	}
	var by []string
	if m[5] != "" {
		by = strings.Split(m[5], ", ")
	}
	groups := [][]Row{}
	if m[4] != "" {
		slices.SortStableFunc(rows, func(a, b Row) int { return compare(a[m[4]], b[m[4]]) })
		for i, r := range rows {
			if i == 0 || compare(rows[i-1][m[4]], r[m[4]]) != 0 {
				groups = append(groups, nil)
			}
			groups[len(groups)-1] = append(groups[len(groups)-1], r)
		}
	} else {
		slices.SortStableFunc(rows, func(a, b Row) int {
			for _, c := range by {
				if n := compare(a[c], b[c]); n != 0 {
					return n
				}
			}
			return 0
		})
		for _, r := range rows {
			groups = append(groups, []Row{r})
		}
	}
	items := regexp.MustCompile(`,\s+`).Split(m[1], -1)
	if m[4] != "" {
		items = strings.Split(m[1], ",\n  ")
	}
	for _, item := range items {
		name, typ := item, types[item]
		if m[4] != "" && item != m[4] {
			typ = "INTEGER"
			if c := countIf.FindStringSubmatch(item); c != nil {
				name = c[2]
			} else {
				name = strings.TrimPrefix(item, "COUNT(*) AS ")
			}
		}
		if typ == "" {
			return nil, fmt.Errorf("Unrecognized name: %s", item)
		}
		j.names, j.types = append(j.names, name), append(j.types, typ)
	}
	for _, g := range groups {
		var out []any
		for _, item := range items {
			c := countIf.FindStringSubmatch(item)
			switch {
			case c != nil:
				n := 0
				for _, r := range g {
					ok, err := conditions(c[1], r, args)
					if err != nil {
						return nil, err
					}
					if ok {
						n++
					}
				}
				out = append(out, n)
			case strings.HasPrefix(item, "COUNT(*) AS "):
				out = append(out, len(g))
			default:
				out = append(out, g[0][item])
			}
		}
		j.rows = append(j.rows, out)
	}
	if s.Rows != nil {
		j.rows = s.Rows(q.SQL, j.rows)
	}
	return j, nil
}

var condition = regexp.MustCompile(`^(\w+) (IS NULL|IS NOT NULL|= (@\w+))$`)

// conditions evaluates the conditions an import writes, joined by AND:
// COLUMN IS [NOT] NULL, COLUMN = @PARAMETER, and the prefix's.
func conditions(sql string, r Row, args map[string]any) (bool, error) {
	all := true
	for _, c := range strings.Split(sql, " AND ") {
		var ok bool
		m := condition.FindStringSubmatch(c)
		switch {
		case c == "(name IS NULL OR STARTS_WITH(name, @prefix))":
			name, set := r["name"].(string)
			ok = !set || strings.HasPrefix(name, args["@prefix"].(string))
		case m == nil:
			return false, fmt.Errorf("Syntax error: %s", c)
		case m[2] == "IS NULL":
			ok = r[m[1]] == nil
		case m[2] == "IS NOT NULL":
			ok = r[m[1]] != nil
		default:
			ok = r[m[1]] != nil && compare(r[m[1]], args[m[3]]) == 0
		}
		all = all && ok
	}
	return all, nil
}

// compare orders two values of a column as BigQuery does: null first, a
// string by its UTF-8 bytes.
func compare(a, b any) int {
	switch {
	case a == nil && b == nil:
		return 0
	case a == nil:
		return -1
	case b == nil:
		return 1
	}
	switch a := a.(type) {
	case string:
		return strings.Compare(a, b.(string))
	case int64:
		return int(max(-1, min(1, a-b.(int64))))
	case time.Time:
		return a.Compare(b.(time.Time))
	}
	panic(fmt.Sprintf("a %T is not compared", a))
}
