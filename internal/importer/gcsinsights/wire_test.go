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
		`{"jobComplete":true,"totalRows":"1","pageToken":"t","schema":{"fields":[{"name":"a","type":"STRING"}]},"rows":[{"f":[{"v":"x"},{"v":null}]}]}`,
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

	q, err := c.jobsQuery(ctx, &queryRequest{Query: "SELECT @a", ParameterMode: "NAMED", QueryParameters: []queryParameter{param("a", "STRING", "é<")},
		MaximumBytesBilled: 5, Location: "EU", FormatOptions: formatOptions{UseInt64Timestamp: true}, TimeoutMs: 10000, JobCreationMode: "JOB_CREATION_REQUIRED", RequestID: "id"})
	if err != nil || q.JobComplete || q.JobReference != (jobReference{"example.com:p", "j", "EU"}) {
		t.Fatalf("%+v, %v", q, err)
	}
	p, err := c.getQueryResults(ctx, q.JobReference, "a+b=&")
	if err != nil || !p.JobComplete || p.TotalRows != 1 || p.PageToken != "t" || p.Schema.Fields[0].Name != "a" || p.Rows[0].F[0].V != "x" || p.Rows[0].F[1].V != nil {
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
			"query": "SELECT @a", "useLegacySql": false, "parameterMode": "NAMED", "location": "EU", "requestId": "id", "timeoutMs": 10000.0, "jobCreationMode": "JOB_CREATION_REQUIRED",
			"maximumBytesBilled": "5", // a string: an int64 is one in JSON
			"formatOptions":      map[string]any{"useInt64Timestamp": true},
			"queryParameters":    []any{map[string]any{"name": "a", "parameterType": map[string]any{"type": "STRING"}, "parameterValue": map[string]any{"value": "é<"}}},
		}},
		{"GET", "/bigquery/v2/projects/example.com:p/queries/j", url.Values{"alt": {"json"}, "prettyPrint": {"false"}, "location": {"EU"}, "timeoutMs": {"10000"},
			"formatOptions.useInt64Timestamp": {"true"}, "pageToken": {"a+b=&"}}, "", nil},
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

// TestPagesEnd: a page whose next is itself would be read for ever, and
// pages that end before the result does would be a dataset short of rows.
func TestPagesEnd(t *testing.T) {
	for want, next := range map[string]string{"its own next page": "t", "held 0 rows of 2": ""} {
		c := testClient(t, func(w http.ResponseWriter, _ *http.Request) {
			_, _ = fmt.Fprintf(w, `{"jobComplete":true,"totalRows":"2","pageToken":%q}`, next)
		})
		r := &result{c: c, rep: &QueryReport{}, total: 2, next: "t"}
		var err error
		for range 3 { // the page, and the end
			if _, err = r.page(context.Background()); err != nil {
				break
			}
		}
		if err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("%v, want %q", err, want)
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
	c, err := openBQ(t.Context(), &Options{CredentialsFile: file}, "p")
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
