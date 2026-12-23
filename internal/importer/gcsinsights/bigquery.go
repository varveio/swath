// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package gcsinsights

import (
	"cmp"
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"time"

	"github.com/varveio/swath/internal/source/gcs/client"
	"github.com/varveio/swath/internal/source/objhttp"
	"github.com/varveio/swath/internal/textout"
)

// DefaultEndpoint is the BigQuery API's base.
const DefaultEndpoint = "https://bigquery.googleapis.com/bigquery/v2/"

// scope is the narrowest OAuth2 scope jobs.query takes.
const scope = "https://www.googleapis.com/auth/bigquery"

const (
	// pollWait is how long BigQuery holds a request for a query that has
	// not finished.
	pollWait = 10 * time.Second
	// requestTimeout bounds an attempt, a page of rows read included.
	requestTimeout = 2 * time.Minute
	// maxPage bounds an answer's body: BigQuery cuts its pages far below.
	maxPage = 256 << 20
)

// The reasons BigQuery gives for a query it does not run, or not to the end.
const (
	reasonBytesBilled = "bytesBilledLimitExceeded"
	reasonResources   = "resourcesExceeded"
	reasonTooLarge    = "responseTooLarge"
)

var (
	// errBytesBilled is a query refused by the cap on the bytes billed.
	errBytesBilled = errors.New("the import would bill more than --max-bytes-billed allows; raise it to import the bucket")
	// errTooLarge is a result BigQuery cannot sort, or cannot return.
	errTooLarge = errors.New("the bucket is too large for the ordered read of this experimental version")
)

// apiError is a refusal of BigQuery's.
type apiError struct {
	Status          int
	Reason, Message string
}

func (e *apiError) Error() string {
	return strings.TrimSpace(fmt.Sprintf("BigQuery %d %s", e.Status, e.Reason)) + ": " + cmp.Or(e.Message, http.StatusText(e.Status))
}

// Failure implements objhttp.Answer.
func (e *apiError) Failure() objhttp.Failure {
	f := objhttp.Failure{Status: e.Status, Code: e.Reason}
	switch e.Reason {
	case "rateLimitExceeded", "jobRateLimitExceeded":
		f.Throttle = true
	case "backendError", "internalError", "jobBackendError", "jobInternalError":
		f.Transient = true
	}
	f.Throttle = f.Throttle || e.Status == http.StatusTooManyRequests
	f.Timeout = !f.Throttle && e.Status == http.StatusRequestTimeout
	f.Transient = f.Transient || f.Throttle || f.Timeout || e.Status >= 500
	if !f.Transient {
		switch e.Status {
		case http.StatusUnauthorized:
			f.Class = objhttp.ClassAuth
		case http.StatusForbidden:
			f.Class = objhttp.ClassAccessDenied
		case http.StatusNotFound:
			f.Class = objhttp.ClassNotFound
		}
	}
	return f
}

// QueryReport accounts one query.
type QueryReport struct {
	Name           string `json:"name"` // which: survey, bucket or objects
	JobID          string `json:"job_id"`
	Location       string `json:"location"`
	BytesProcessed int64  `json:"bytes_processed"`
	BytesBilled    int64  `json:"bytes_billed"`
	CacheHit       bool   `json:"cache_hit"` // answered from BigQuery's cache, which bills nothing
	Polls          int    `json:"polls"`     // requests that found it still running
	PagesRead      int    `json:"pages_read"`
	RowsRead       int64  `json:"rows_read"`
	QueryMs        int64  `json:"query_ms"` // until its first page
}

// statement is a query and the values of its parameters, which are never
// part of its text.
type statement struct {
	sql    string
	params []queryParameter
}

func param(name, typ, value string) queryParameter {
	return queryParameter{Name: name, Type: parameterType{typ}, Value: parameterValue{value}}
}

// bq runs queries, one at a time, billed to one project, and all together
// at most limit bytes.
type bq struct {
	http              *http.Client
	endpoint          string // ends in a slash
	tokens            *client.Tokens
	retry             objhttp.Retry
	tally             objhttp.Counters
	project, location string
	limit, billed     int64
}

// openBQ loads the credentials and builds the client; it sends no query.
func openBQ(ctx context.Context, opt *Options, project string) (*bq, error) {
	pool := objhttp.Pool(1, nil, nil, nil)[0]
	tokens, err := client.FindTokens(ctx, opt.CredentialsFile, scope, &http.Client{Transport: pool.Transport, Timeout: requestTimeout})
	if err != nil {
		return nil, err
	}
	hc := *pool // keeps the pool's no-redirect policy
	hc.Transport = &objhttp.Guard{Next: pool.Transport, MaxBody: maxPage}
	c := &bq{http: &hc, endpoint: opt.endpoint(), tokens: tokens, retry: opt.retry, project: project, location: opt.Location, limit: opt.MaxBytesBilled}
	c.retry.Defaults()
	return c, nil
}

// result is a finished query's rows, read a page at a time.
type result struct {
	c     *bq
	job   *jobReference
	rep   *QueryReport
	total int64
	rows  []*tableRow // the page read and not yet handed on
	held  bool
	next  string // the page after it; "" is none
}

// query runs st and waits for it; rep accounts it as far as it got. columns
// are the names of the columns st selects, in order.
func (c *bq) query(ctx context.Context, st statement, columns []string, rep *QueryReport) (*result, error) {
	start := time.Now()
	defer func() { rep.QueryMs = time.Since(start).Milliseconds() }()
	left := c.limit - c.billed
	if left <= 0 { // 0 would be no limit to BigQuery
		return nil, fmt.Errorf("%w (%s, all of it billed so far)", errBytesBilled, textout.Size(c.limit))
	}
	req := &queryRequest{
		Query: st.sql, ParameterMode: "NAMED", QueryParameters: st.params,
		MaximumBytesBilled: left,
		Location:           c.location,
		FormatOptions:      formatOptions{UseInt64Timestamp: true},
		TimeoutMs:          pollWait.Milliseconds(),
		JobCreationMode:    "JOB_CREATION_REQUIRED",
		// A retry of a request that arrived finds the first one's job, and
		// is not billed again.
		RequestID: requestID(),
	}
	q, err := c.jobsQuery(ctx, req)
	if err != nil {
		return nil, c.explain(err)
	}
	if q.JobReference == nil || q.JobReference.JobID == "" {
		return nil, errors.New("BigQuery's answer to a query names no job")
	}
	r := &result{c: c, job: q.JobReference, rep: rep, total: int64(q.TotalRows), rows: q.Rows, next: q.PageToken, held: true}
	r.job.Location = cmp.Or(r.job.Location, q.Location, c.location)
	r.job.ProjectID = cmp.Or(r.job.ProjectID, c.project)
	rep.JobID, rep.Location = r.job.JobID, r.job.Location
	schema := q.Schema
	for done := q.JobComplete; !done; {
		rep.Polls++
		p, err := r.fetch(ctx, "")
		if err != nil {
			return nil, c.explain(err)
		}
		done, schema = p.JobComplete, p.Schema
		r.total, r.rows, r.next = int64(p.TotalRows), p.Rows, p.PageToken
	}
	// The job says what was billed, also when jobs.query did not wait for it.
	job, err := c.jobsGet(ctx, r.job)
	if err != nil {
		return nil, fmt.Errorf("job %s: what it billed: %w", r.job.JobID, err)
	}
	if job.Statistics == nil || job.Statistics.Query == nil {
		return nil, fmt.Errorf("job %s: BigQuery does not say what it billed", r.job.JobID)
	}
	s := job.Statistics.Query
	rep.BytesProcessed, rep.BytesBilled, rep.CacheHit = s.TotalBytesProcessed, s.TotalBytesBilled, s.CacheHit
	c.billed += s.TotalBytesBilled
	return r, checkColumns(schema, columns)
}

// checkColumns refuses a result of other columns than were asked for: the
// rows' values have no names.
func checkColumns(s *tableSchema, want []string) error {
	var got []string
	if s != nil {
		for _, f := range s.Fields {
			got = append(got, f.Name)
		}
	}
	if strings.Join(got, ",") != strings.Join(want, ",") {
		return fmt.Errorf("BigQuery answered with columns %q, not %q", got, want)
	}
	return nil
}

// fetch reads the page token names, "" the first; the query may still be
// running.
func (r *result) fetch(ctx context.Context, token string) (*answer, error) {
	p, err := r.c.getQueryResults(ctx, r.job, token)
	if err == nil && p.Kind != "bigquery#getQueryResultsResponse" {
		err = fmt.Errorf("job %s: an answer of kind %q, not a page of rows", r.job.JobID, p.Kind)
	}
	return p, err
}

// page is the next page's rows, which can be none; nil after the last.
func (r *result) page(ctx context.Context) ([]*tableRow, error) {
	if !r.held {
		if r.next == "" {
			if r.rep.RowsRead != r.total {
				return nil, fmt.Errorf("job %s: BigQuery's pages held %d rows of %d", r.job.JobID, r.rep.RowsRead, r.total)
			}
			return nil, nil
		}
		p, err := r.fetch(ctx, r.next)
		switch {
		case err != nil:
			return nil, fmt.Errorf("page %d of job %s: %w", r.rep.PagesRead+1, r.job.JobID, r.c.explain(err))
		case !p.JobComplete:
			return nil, fmt.Errorf("page %d of job %s: the finished query is running again", r.rep.PagesRead+1, r.job.JobID)
		case p.PageToken == r.next:
			return nil, fmt.Errorf("page %d of job %s: it is its own next page", r.rep.PagesRead+1, r.job.JobID)
		}
		r.rows, r.next = p.Rows, p.PageToken
	}
	out := r.rows
	r.rows, r.held = nil, false
	r.rep.PagesRead++
	r.rep.RowsRead += int64(len(out))
	if out == nil {
		out = []*tableRow{}
	}
	return out, nil
}

// all is every row of a small result.
func (r *result) all(ctx context.Context) ([]*tableRow, error) {
	var out []*tableRow
	for {
		p, err := r.page(ctx)
		if err != nil || p == nil {
			return out, err
		}
		out = append(out, p...)
	}
}

// explain says of a refusal the user can act on what to do about it.
func (c *bq) explain(err error) error {
	var e *apiError
	if !errors.As(err, &e) {
		return err
	}
	switch {
	case e.Reason == reasonBytesBilled:
		return fmt.Errorf("%w (%s, %s billed so far): %w", errBytesBilled, textout.Size(c.limit), textout.Size(c.billed), e)
	case e.Reason == reasonResources, e.Reason == reasonTooLarge:
		return fmt.Errorf("%w; list the bucket instead, or import it by --prefix: %w", errTooLarge, e)
	case e.Status == http.StatusForbidden && strings.Contains(e.Message, "bigquery.jobs.create"):
		return fmt.Errorf("%w (--billing-project names another project to run the queries in)", err)
	case e.Status == http.StatusNotFound && c.location == "":
		return fmt.Errorf("%w (--location names the dataset's location, if BigQuery did not find it)", err)
	}
	return err
}

func requestID() string {
	var b [16]byte
	_, _ = rand.Read(b[:])
	return hex.EncodeToString(b[:])
}
