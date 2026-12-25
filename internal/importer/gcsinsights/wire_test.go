// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package gcsinsights

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/varveio/swath/internal/buildinfo"
	"github.com/varveio/swath/internal/source/gcs/client"
	"github.com/varveio/swath/internal/source/objhttp"
)

// TestRequests: each call's request, and the answer's members read.
func TestRequests(t *testing.T) {
	type request struct {
		method, path string
		query        url.Values
		contentType  string
		body         map[string]any
	}
	var got []request
	answers := []string{
		`{"jobComplete":false,"jobReference":{"projectId":"example.com:p","jobId":"j","location":"EU"}}`,
		`{"jobComplete":true,"totalRows":"1","schema":{"fields":[{"name":"a","type":"STRING"}]},"rows":[{"f":[{"v":"x"},{"v":null}]}]}`,
		`{"statistics":{"query":{"totalBytesProcessed":"7","totalBytesBilled":"10485760","cacheHit":true}}}`,
	}
	c := testClient(t, func(w http.ResponseWriter, r *http.Request) {
		if ua := r.Header.Get("User-Agent"); ua != buildinfo.UserAgent() {
			t.Errorf("User-Agent %q", ua)
		}
		q := request{r.Method, r.URL.EscapedPath(), r.URL.Query(), r.Header.Get("Content-Type"), nil}
		if r.Method == http.MethodPost {
			if err := json.NewDecoder(r.Body).Decode(&q.body); err != nil {
				t.Error(err)
			}
		}
		got = append(got, q)
		_, _ = io.WriteString(w, answers[len(got)-1])
	})
	ctx := context.Background()

	q, err := c.jobsQuery(ctx, &queryRequest{querySettings: querySettings{Query: "SELECT @a", ParameterMode: "NAMED", QueryParameters: []queryParameter{param("a", "STRING", "é<")}, MaximumBytesBilled: 5},
		Location: "EU", FormatOptions: formatOptions{UseInt64Timestamp: true}, MaxResults: 7, TimeoutMs: 10000, JobCreationMode: "JOB_CREATION_REQUIRED", RequestID: "id"})
	if err != nil || q.JobComplete || q.JobReference != (jobReference{"example.com:p", "j", "EU"}) {
		t.Fatalf("%+v, %v", q, err)
	}
	p, err := c.getQueryResults(ctx, q.JobReference, 5, 7)
	if err != nil || !p.JobComplete || p.TotalRows != 1 || p.Schema.Fields[0].Name != "a" || *p.Rows[0].F[0].V != "x" || p.Rows[0].F[1].V != nil {
		t.Fatalf("%+v, %v", p, err)
	}
	j, err := c.jobsGet(ctx, q.JobReference)
	if err != nil {
		t.Fatal(err)
	}
	if s := j.Statistics.Query; s.TotalBytesProcessed != 7 || s.TotalBytesBilled == nil || *s.TotalBytesBilled != 10485760 || !s.CacheHit {
		t.Fatalf("%+v", j)
	}
	want := []request{
		{"POST", "/bigquery/v2/projects/example.com:p/queries", url.Values{"alt": {"json"}, "prettyPrint": {"false"}}, "application/json", map[string]any{
			"query": "SELECT @a", "useLegacySql": false, "parameterMode": "NAMED", "location": "EU", "requestId": "id", "maxResults": 7.0, "timeoutMs": 10000.0, "jobCreationMode": "JOB_CREATION_REQUIRED",
			"maximumBytesBilled": "5", // a string: an int64 is one in JSON
			"formatOptions":      map[string]any{"useInt64Timestamp": true},
			"queryParameters":    []any{map[string]any{"name": "a", "parameterType": map[string]any{"type": "STRING"}, "parameterValue": map[string]any{"value": "é<"}}},
		}},
		{"GET", "/bigquery/v2/projects/example.com:p/queries/j", url.Values{"alt": {"json"}, "prettyPrint": {"false"}, "location": {"EU"}, "timeoutMs": {"10000"},
			"formatOptions.useInt64Timestamp": {"true"}, "startIndex": {"5"}, "maxResults": {"7"}}, "", nil},
		{"GET", "/bigquery/v2/projects/example.com:p/jobs/j", url.Values{"alt": {"json"}, "prettyPrint": {"false"}, "location": {"EU"}}, "", nil},
	}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("requests\n%+v\nwant\n%+v", got, want)
	}
}

// testClient is a client of h, over a Guard as an import's is.
func testClient(t *testing.T, h http.HandlerFunc) *bq {
	t.Helper()
	ts := httptest.NewServer(h)
	t.Cleanup(ts.Close)
	c := &bq{http: &http.Client{Transport: &objhttp.Guard{Next: http.DefaultTransport}}, endpoint: ts.URL + "/bigquery/v2/", tokens: testTokens(t), project: "example.com:p",
		retry: objhttp.Retry{MaxAttempts: 5, BaseBackoff: time.Millisecond}}
	c.retry.Defaults()
	return c
}

// oneRow is an answer of a row of testPages.
func oneRow(name string) string { return `{"rows":[{"f":[{"v":"logs"},{"v":"` + name + `"}]}]}` }

// testPages are pages of one row, a bucket and a name, of a result of total
// rows; h serves all but the first.
func testPages(t *testing.T, total int64, h http.HandlerFunc) *pages {
	c := testClient(t, h)
	c.pageRows = 1
	var first answer
	if err := json.Unmarshal([]byte(oneRow("k0")), &first); err != nil {
		t.Fatal(err)
	}
	p := newPages(context.Background(), &result{c: c, rep: &QueryReport{}, total: total, first: first.Rows}, columns[:2], "logs")
	t.Cleanup(p.close)
	return p
}

// TestWindow: no page is asked for past readAhead, which bounds the rows in
// memory.
func TestWindow(t *testing.T) {
	p := testPages(t, 3*readAhead, func(w http.ResponseWriter, _ *http.Request) { _, _ = io.WriteString(w, oneRow("k")) })
	for i := range 3 {
		if _, err := p.Read(); err != nil || p.next != int64(readAhead+i) {
			t.Fatalf("read %d: %d rows asked for, %v", i, p.next, err)
		}
	}
}

// TestReadAheadCounted: pages read and never handed on, as when the import
// fails before their turn, are counted as read.
func TestReadAheadCounted(t *testing.T) {
	p := testPages(t, 3, func(w http.ResponseWriter, _ *http.Request) { _, _ = io.WriteString(w, oneRow("k")) })
	if _, err := p.Read(); err != nil {
		t.Fatal(err)
	}
	for _, c := range p.ahead {
		c <- <-c // read
	}
	p.close()
	if r := p.res.rep; r.PagesRead != 2 || r.RowsRead != 3 { // the first page came with the query
		t.Errorf("%d pages and %d rows read, want 2 and 3", r.PagesRead, r.RowsRead)
	}
}

// TestLaterPageFirst: a page answered before the one its rows follow waits
// for it, and so does its failure.
func TestLaterPageFirst(t *testing.T) {
	for name, c := range map[string]struct {
		status int
		want   []string
	}{
		"rows":     {http.StatusOK, []string{"k0", "k1", "k2"}},
		"failures": {http.StatusForbidden, []string{"k0", "the rows from 1 on"}},
	} {
		t.Run(name, func(t *testing.T) {
			later := make(chan struct{})
			p := testPages(t, 3, func(w http.ResponseWriter, r *http.Request) {
				start := r.URL.Query().Get("startIndex")
				if start == "1" {
					select {
					case <-later:
					case <-r.Context().Done():
					}
				}
				w.WriteHeader(c.status)
				_, _ = io.WriteString(w, oneRow("k"+start))
			})
			for i, want := range c.want {
				rows, err := p.Read()
				if err == nil && rows[0].Key != want || err != nil && !strings.Contains(err.Error(), want) {
					t.Fatalf("read %d: %+v, %v, want %s", i, rows, err, want)
				}
				if i == 0 {
					p.ahead[1] <- <-p.ahead[1] // the last page is read
					close(later)
				}
			}
		})
	}
}

// TestNoRows: an answer without the rows asked for would be asked for again
// for ever.
func TestNoRows(t *testing.T) {
	p := testPages(t, 2, func(w http.ResponseWriter, _ *http.Request) { _, _ = io.WriteString(w, `{"jobComplete":true}`) })
	if _, err := p.Read(); err != nil {
		t.Fatal(err)
	}
	if _, err := p.Read(); err == nil || !strings.Contains(err.Error(), "BigQuery answered none") {
		t.Error(err)
	}
}

// TestMoreRows: an answer of more rows than asked for has the next page's too.
func TestMoreRows(t *testing.T) {
	row := strings.TrimSuffix(strings.TrimPrefix(oneRow("k"), `{"rows":[`), `]}`)
	p := testPages(t, 3, func(w http.ResponseWriter, _ *http.Request) { _, _ = io.WriteString(w, `{"rows":[`+row+`,`+row+`]}`) })
	if _, err := p.Read(); err != nil {
		t.Fatal(err)
	}
	if _, err := p.Read(); err == nil || !strings.Contains(err.Error(), "the rows from 1 on") || !strings.Contains(err.Error(), "answered 2, asked for 1") {
		t.Error(err)
	}
}

// TestCount: a count without its rows, or rows without their count, is not a
// bucket without objects, and a count with rows after it not one snapshot;
// whether the query's own answer says so or a later one does.
func TestCount(t *testing.T) {
	for _, body := range []string{`"totalRows":"0","rows":[{"f":[{"v":"1"}]}]`, `"totalRows":"1"`,
		`"totalRows":"1","rows":[{"f":[{"v":"1"}]}],"pageToken":"next"`, `"totalRows":"0","pageToken":"next"`} {
		for _, polled := range []bool{false, true} {
			c := testClient(t, func(w http.ResponseWriter, r *http.Request) {
				switch {
				case strings.Contains(r.URL.Path, "/jobs/"):
					_, _ = io.WriteString(w, `{"statistics":{"query":{"totalBytesProcessed":"1","totalBytesBilled":"1"}}}`)
				case polled && r.Method == http.MethodPost:
					_, _ = io.WriteString(w, `{"jobComplete":false,"jobReference":{"projectId":"p","jobId":"j"}}`)
				default:
					_, _ = io.WriteString(w, `{"jobComplete":true,"schema":{"fields":[{"name":"n"}]},"jobReference":{"projectId":"p","jobId":"j"},`+body+`}`)
				}
			})
			c.limit = 1
			im := &job{bq: c, rep: &Report{}}
			if n, err := im.integers(context.Background(), "survey", statement{}, []string{"n"}); err == nil || !strings.Contains(err.Error(), "the survey query: BigQuery answered") {
				t.Errorf("%s, polled %v: %v, %v", body, polled, n, err)
			}
		}
	}
}

// testTokens are a fake BigQuery's.
func testTokens(t *testing.T) *client.Tokens {
	t.Helper()
	tokens, err := client.FindTokens(context.Background(), serve(t, nil).CredentialsFile(), scope, http.DefaultClient)
	if err != nil {
		t.Fatal(err)
	}
	return tokens
}

// TestTokenRedirectRefused: a redirect from the token endpoint is not
// followed, so the refresh token goes nowhere else.
func TestTokenRedirectRefused(t *testing.T) {
	var followed atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/token" {
			http.Redirect(w, r, "/elsewhere", http.StatusTemporaryRedirect) // which has the body sent again
			return
		}
		followed.Add(1)
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"access_token":"tok","token_type":"Bearer","expires_in":3600}`)
	}))
	t.Cleanup(srv.Close)
	file := filepath.Join(t.TempDir(), "credentials.json")
	if err := os.WriteFile(file, fmt.Appendf(nil, `{"type":"authorized_user","client_id":"id","client_secret":"s","refresh_token":"r","token_uri":%q}`, srv.URL+"/token"), 0o600); err != nil {
		t.Fatal(err)
	}
	c, err := openBQ(t.Context(), &Options{CredentialsFile: file}, "p", func(string, ...any) {})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := c.tokens.Wait(t.Context(), time.Minute); err == nil || followed.Load() != 0 {
		t.Fatalf("%v, the redirect followed %d times", err, followed.Load())
	}
}

// TestRefusal: what is read of an answer that is not a 2xx, its error
// envelope whole, in part or absent.
func TestRefusal(t *testing.T) {
	for body, want := range map[string]apiError{
		`{"error":{"code":400,"message":"m","errors":[{"reason":"resourcesExceeded","message":"n"}]}}`: {400, "resourcesExceeded", "m"},
		`{"error":{"errors":[{"reason":"backendError","message":"n"}]}}`:                               {503, "backendError", "n"},
		`{"error":{"message":"m"}}`: {503, "", "m"},
		`{}`:                        {503, "", ""},
		`<html>`:                    {503, "", ""},
		``:                          {503, "", ""},
	} {
		if got := refusal(503, []byte(body)); *got != want {
			t.Errorf("%s: %+v, want %+v", body, *got, want)
		}
	}
	if s := refusal(502, []byte("<html>")).Error(); s != "BigQuery 502: Bad Gateway" {
		t.Errorf("%q", s)
	}
}

// TestAnswerNotRead: an answer cut short is asked for again, and one that is
// not JSON is not.
func TestAnswerNotRead(t *testing.T) {
	n := 0
	c := testClient(t, func(w http.ResponseWriter, _ *http.Request) {
		n++
		if n == 1 { // cut short
			w.Header().Set("Content-Length", "100")
			_, _ = io.WriteString(w, `{"kind":`)
			return
		}
		_, _ = io.WriteString(w, `not JSON`)
	})
	if _, err := c.jobsGet(context.Background(), jobReference{ProjectID: "p", JobID: "j"}); err == nil || n != 2 {
		t.Errorf("%v after %d requests, want 2", err, n)
	}
}

// TestQuota: the quota on reading results is waited for, one for the day is
// not.
func TestQuota(t *testing.T) {
	read := (&apiError{Status: 403, Reason: "quotaExceeded", Message: "Quota exceeded: Your project:1 exceeded quota for tabledata.list bytes per second per project."}).Failure()
	if !read.Transient || !read.Throttle || read.Wait != 15*time.Second || read.Class != "" {
		t.Errorf("reading results: %+v", read)
	}
	day := (&apiError{Status: 403, Reason: "quotaExceeded", Message: "Custom quota exceeded: Your usage exceeded the custom quota for QueryUsagePerDay."}).Failure()
	if day.Transient || day.Wait != 0 || day.Class != objhttp.ClassAccessDenied {
		t.Errorf("queries of the day: %+v", day)
	}
}
