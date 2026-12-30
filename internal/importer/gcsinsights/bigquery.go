// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package gcsinsights

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"sync/atomic"
	"time"

	"github.com/varveio/swath/internal/importer"
	"github.com/varveio/swath/internal/source"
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
	// quotaWait is the least wait after a refusal for the project's quota on
	// reading results, which all its readers share and BigQuery counts by the
	// minute: the attempts of a request then span two.
	quotaWait = 15 * time.Second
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
	// errTooLarge is a sorted result BigQuery does not return.
	errTooLarge = errors.New("the bucket has too many objects for BigQuery to return them sorted")
	// errResources is a result BigQuery cannot sort.
	errResources = errors.New("BigQuery could not sort the bucket's objects")
	// errStillRunning is an export not known to have ended.
	errStillRunning = errors.New("the export may still run, and write files")
)

// apiError is a refusal of BigQuery's.
type apiError struct {
	Status          int
	Reason, Message string
}

func (e *apiError) Error() string {
	return strings.TrimSpace(fmt.Sprintf("BigQuery %d %s", e.Status, e.Reason)) + ": " + cmp.Or(e.Message, http.StatusText(e.Status))
}

// readQuota reports a refusal for the project's quota on reading results
// (quotaWait); others of the reason are for the day.
func (e *apiError) readQuota() bool {
	return e.Reason == "quotaExceeded" && strings.Contains(e.Message, "tabledata.list bytes per second per project")
}

// Failure implements objhttp.Answer.
func (e *apiError) Failure() objhttp.Failure {
	f := objhttp.Failure{Status: e.Status, Code: e.Reason}
	switch e.Reason {
	case "rateLimitExceeded", "jobRateLimitExceeded", "apiLimitExceeded":
		f.Throttle = true
	case "backendError", "internalError", "jobBackendError", "jobInternalError":
		f.Transient = true
	}
	if e.readQuota() {
		f.Throttle, f.Wait = true, quotaWait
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
	export bool // it writes its rows to files, and answers with none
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
	quotaThrottles    atomic.Int64 // attempts refused by apiError.readQuota
	project, location string
	limit, billed     int64
	pageRows          int64
	log               func(format string, a ...any)
}

// openBQ loads the credentials and builds the client; it sends no query.
func openBQ(ctx context.Context, opt *Options, project string, log func(string, ...any)) (*bq, error) {
	trust, err := opt.Trust.Config()
	if err != nil {
		return nil, err
	}
	if opt.Trust.NoVerify && opt.Warn != nil {
		opt.Warn(source.WarnTLSUnverified, source.NoVerifyWarning)
	}
	pool := objhttp.Pool(1, nil, trust, nil)[0]
	tokens, err := client.FindTokens(ctx, opt.CredentialsFile, scope, &http.Client{Transport: pool.Transport, CheckRedirect: pool.CheckRedirect, Timeout: requestTimeout})
	if err != nil {
		return nil, err
	}
	hc := *pool // keeps the pool's no-redirect policy
	hc.Transport = &objhttp.Guard{Next: pool.Transport, MaxBody: maxPage}
	c := &bq{http: &hc, endpoint: opt.endpoint(), tokens: tokens, retry: opt.retry, project: project, location: opt.Location, limit: opt.MaxBytesBilled,
		pageRows: cmp.Or(opt.pageRows, pageRows), log: log}
	c.retry.Defaults()
	return c, nil
}

// result is a finished query's rows.
type result struct {
	c     *bq
	job   jobReference
	rep   *QueryReport
	total int64
	first []tableRow // the first page of them, or its start
	more  bool       // BigQuery says there are rows after first
}

// query runs st and waits for it; rep accounts it as far as it got. columns
// are the names of the columns st answers with, in order. An export that
// fails has ended, and writes no more, unless the error is errStillRunning.
func (c *bq) query(ctx context.Context, st statement, columns []string, rep *QueryReport) (*result, error) {
	start := time.Now()
	defer func() { rep.QueryMs = time.Since(start).Milliseconds() }()
	left := c.limit - c.billed
	if left <= 0 { // 0 would be no limit to BigQuery
		return nil, fmt.Errorf("%w (%s, all of it billed so far)", errBytesBilled, textout.Size(c.limit))
	}
	settings := querySettings{Query: st.sql, ParameterMode: "NAMED", QueryParameters: st.params, MaximumBytesBilled: left}
	var q *answer
	var err error
	if st.export {
		q, err = c.export(ctx, settings)
	} else {
		q, err = c.jobsQuery(ctx, &queryRequest{
			querySettings:   settings,
			Location:        c.location,
			FormatOptions:   formatOptions{UseInt64Timestamp: true},
			MaxResults:      c.pageRows,
			TimeoutMs:       pollWait.Milliseconds(),
			JobCreationMode: "JOB_CREATION_REQUIRED",
			// A retry of a request that arrived finds the first one's job, and
			// is not billed again.
			RequestID: importer.RandomID(),
		})
	}
	if err != nil {
		return nil, c.explain(err)
	}
	r := &result{c: c, job: q.JobReference, rep: rep, total: q.TotalRows, first: q.Rows, more: q.PageToken != ""}
	r.job.Location = cmp.Or(r.job.Location, q.Location, c.location)
	rep.JobID, rep.Location = r.job.JobID, r.job.Location
	c.location = r.job.Location // a later query's too: they read one dataset
	schema := q.Schema
	for done := q.JobComplete; !done; {
		rep.Polls++
		p, err := c.getQueryResults(ctx, r.job, 0, c.pageRows)
		if err != nil && st.export {
			err = errors.Join(err, c.stop(ctx, r.job))
		}
		if err != nil {
			return nil, c.explain(err)
		}
		done, schema = p.JobComplete, p.Schema
		r.total, r.first, r.more = p.TotalRows, p.Rows, p.PageToken != ""
	}
	// The job says what was billed, also when jobs.query did not wait for it.
	job, err := c.jobsGet(ctx, r.job)
	if err != nil {
		return nil, fmt.Errorf("job %s: what it billed: %w", r.job.JobID, err)
	}
	s := job.Statistics.Query
	if s.TotalBytesBilled == nil || *s.TotalBytesBilled < 0 { // the cap on the next query depends on it
		return nil, fmt.Errorf("job %s: BigQuery does not say what it billed", r.job.JobID)
	}
	rep.BytesProcessed, rep.BytesBilled, rep.CacheHit = s.TotalBytesProcessed, *s.TotalBytesBilled, s.CacheHit
	c.billed += *s.TotalBytesBilled
	if !st.export {
		rep.PagesRead = 1
	}
	return r, checkColumns(schema, columns)
}

// export starts q, an export, by a job ID of its own: it can be stopped also
// when the answer to its start is lost.
func (c *bq) export(ctx context.Context, q querySettings) (*answer, error) {
	job := jobReference{ProjectID: c.project, JobID: "swath-import-" + importer.RandomID(), Location: c.location}
	before := c.tally.Load()
	err := c.jobsInsert(ctx, job, q)
	now := c.tally.Load()
	// The requests that were not throttled: any but the last can have
	// started the job, its answer lost.
	sent := now.Attempts - before.Attempts - (now.Throttles - before.Throttles)
	var e *apiError
	switch {
	case err == nil, errors.As(err, &e) && e.Status == http.StatusConflict: // a conflict is a retry's, of a request that arrived
		return &answer{JobReference: job}, nil
	case e != nil && !e.Failure().Transient && sent == 1: // refused: there is no job
		return nil, err
	}
	return nil, errors.Join(err, c.stop(ctx, job))
}

// stop cancels job and waits until it has ended, also when ctx has. A job
// not found is not known to have ended: its start may yet arrive.
func (c *bq) stop(ctx context.Context, job jobReference) error {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), cleanupTimeout)
	defer cancel()
	c.log("stopping job %s", job.JobID)
	cerr := c.jobsCancel(ctx, job) // the job's state says whether it was needed
	for {
		j, err := c.jobsGet(ctx, job)
		if err != nil {
			return fmt.Errorf("job %s: %w: %w", job.JobID, errStillRunning, errors.Join(cerr, err))
		}
		if j.Status.State == "DONE" {
			return nil
		}
		select {
		case <-ctx.Done():
		case <-time.After(time.Second):
		}
	}
}

// checkColumns refuses a result of other columns than were asked for: the
// rows' values have no names.
func checkColumns(s tableSchema, want []string) error {
	var got []string
	for _, f := range s.Fields {
		got = append(got, f.Name)
	}
	if strings.Join(got, ",") != strings.Join(want, ",") {
		return fmt.Errorf("BigQuery answered with columns %q, not %q", got, want)
	}
	return nil
}

// from asks for the n rows from start on; BigQuery can answer fewer, but not
// none.
func (r *result) from(ctx context.Context, start, n int64) ([]tableRow, error) {
	a, err := r.c.getQueryResults(ctx, r.job, start, n)
	if err != nil {
		return nil, fmt.Errorf("the rows from %d on of job %s: %w", start, r.job.JobID, r.c.explain(err))
	}
	if len(a.Rows) == 0 {
		return nil, fmt.Errorf("the rows from %d on of job %s: BigQuery answered none of %d", start, r.job.JobID, r.total)
	}
	return a.Rows, nil
}

// explain says of a refusal the user can act on what to do about it.
func (c *bq) explain(err error) error {
	var e *apiError
	if !errors.As(err, &e) {
		return err
	}
	switch {
	case e.Reason == reasonBytesBilled:
		return fmt.Errorf("%w (%s, %s billed so far): %w", errBytesBilled, textout.Size(c.limit), textout.Size(c.billed), err)
	case e.Reason == reasonTooLarge:
		return fmt.Errorf("%w; import it through files, with --staging gs://BUCKET/PREFIX: %w", errTooLarge, err)
	case e.Reason == reasonResources:
		return fmt.Errorf("%w; list the bucket instead, or import it by --prefix: %w", errResources, err)
	case e.Status == http.StatusForbidden && strings.Contains(e.Message, "bigquery.jobs.create"):
		return fmt.Errorf("%w (--bigquery-billing-project names another project to run the queries in)", err)
	case e.Status == http.StatusNotFound && c.location == "":
		return fmt.Errorf("%w (--location names the dataset's location, if BigQuery did not find it)", err)
	}
	return err
}
