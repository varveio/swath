// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package gcsinsights

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/varveio/swath/internal/buildinfo"
	"github.com/varveio/swath/internal/source/gcs/client"
	"github.com/varveio/swath/internal/source/objhttp"
)

// TestRequests: each call's request, byte for byte as Google's generated
// client sent it, and the answer's members read.
func TestRequests(t *testing.T) {
	var got []string
	answers := []string{
		`{"kind":"bigquery#queryResponse","jobComplete":false,"jobReference":{"projectId":"example.com:p","jobId":"j","location":"EU"}}`,
		`{"kind":"bigquery#getQueryResultsResponse","jobComplete":true,"totalRows":"1","pageToken":"t","schema":{"fields":[{"name":"a","type":"STRING"}]},"rows":[{"f":[{"v":"x"},{"v":null}]}]}`,
		`{"statistics":{"query":{"totalBytesProcessed":"7","totalBytesBilled":"10485760","cacheHit":true}}}`,
	}
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		if ua := r.Header.Get("User-Agent"); ua != buildinfo.UserAgent() {
			t.Errorf("User-Agent %q", ua)
		}
		got = append(got, fmt.Sprintf("%s %s %s %s", r.Method, r.RequestURI, r.Header.Get("Content-Type"), b))
		_, _ = io.WriteString(w, answers[len(got)-1])
	}))
	defer ts.Close()
	c := &bq{http: ts.Client(), endpoint: ts.URL + "/bigquery/v2/", tokens: testTokens(t), project: "example.com:p"}
	c.retry.Defaults()
	ctx := context.Background()

	q, err := c.jobsQuery(ctx, &queryRequest{Query: "SELECT @a < 1 & 2", ParameterMode: "NAMED", QueryParameters: []queryParameter{param("a", "STRING", "é<\u2028")},
		MaximumBytesBilled: 5, Location: "EU", FormatOptions: formatOptions{UseInt64Timestamp: true}, TimeoutMs: 10000, JobCreationMode: "JOB_CREATION_REQUIRED", RequestID: "id"})
	if err != nil || q.JobComplete || *q.JobReference != (jobReference{"example.com:p", "j", "EU"}) {
		t.Fatalf("%+v, %v", q, err)
	}
	p, err := c.getQueryResults(ctx, q.JobReference, "a+b=&")
	if err != nil || !p.JobComplete || p.TotalRows != 1 || p.PageToken != "t" || p.Schema.Fields[0].Name != "a" || p.Rows[0].F[0].V != "x" || p.Rows[0].F[1].V != nil {
		t.Fatalf("%+v, %v", p, err)
	}
	j, err := c.jobsGet(ctx, q.JobReference)
	if err != nil || *j.Statistics.Query != (queryStatistics{7, 10485760, true}) {
		t.Fatalf("%+v, %v", j, err)
	}
	want := []string{
		`POST /bigquery/v2/projects/example.com:p/queries?alt=json&prettyPrint=false application/json ` +
			`{"formatOptions":{"useInt64Timestamp":true},"jobCreationMode":"JOB_CREATION_REQUIRED","location":"EU","maximumBytesBilled":"5","parameterMode":"NAMED","query":"SELECT @a \u003c 1 \u0026 2",` +
			`"queryParameters":[{"name":"a","parameterType":{"type":"STRING"},"parameterValue":{"value":"é\u003c\u2028"}}],"requestId":"id","timeoutMs":10000,"useLegacySql":false}` + "\n",
		`GET /bigquery/v2/projects/example.com:p/queries/j?alt=json&formatOptions.useInt64Timestamp=true&location=EU&pageToken=a%2Bb%3D%26&prettyPrint=false&timeoutMs=10000  `,
		`GET /bigquery/v2/projects/example.com:p/jobs/j?alt=json&location=EU&prettyPrint=false  `,
	}
	if !slices.Equal(got, want) {
		t.Errorf("requests\n%s\nwant\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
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
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		n++
		if n == 1 { // cut short
			w.Header().Set("Content-Length", "100")
			_, _ = io.WriteString(w, `{"kind":`)
			return
		}
		_, _ = io.WriteString(w, `not JSON`)
	}))
	defer ts.Close()
	hc := &http.Client{Transport: &objhttp.Guard{Next: http.DefaultTransport}}
	c := &bq{http: hc, endpoint: ts.URL + "/", tokens: testTokens(t), project: "p", retry: objhttp.Retry{MaxAttempts: 5, BaseBackoff: time.Millisecond}}
	c.retry.Defaults()
	if _, err := c.jobsGet(context.Background(), &jobReference{ProjectID: "p", JobID: "j"}); err == nil || n != 2 {
		t.Errorf("%v after %d requests, want 2", err, n)
	}
}
