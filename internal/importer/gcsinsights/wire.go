// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package gcsinsights

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/url"
	"strconv"

	"github.com/varveio/swath/internal/buildinfo"
	"github.com/varveio/swath/internal/source/objhttp"
)

// The BigQuery REST API v2 as far as an import uses it: jobs.query,
// jobs.getQueryResults, and jobs.insert, get and cancel, with the members it sends or reads.
// Google's generated package would link gRPC and OpenTelemetry into swath.

// querySettings are what jobs.query and jobs.insert are both given.
type querySettings struct {
	MaximumBytesBilled int64            `json:"maximumBytesBilled,string"`
	ParameterMode      string           `json:"parameterMode"`
	Query              string           `json:"query"`
	QueryParameters    []queryParameter `json:"queryParameters"`
	UseLegacySQL       bool             `json:"useLegacySql"` // sent when false: BigQuery's default is true
}

// queryRequest is jobs.query's body.
type queryRequest struct {
	querySettings
	FormatOptions   formatOptions `json:"formatOptions"`
	JobCreationMode string        `json:"jobCreationMode"`
	Location        string        `json:"location,omitempty"`
	MaxResults      int64         `json:"maxResults"` // rows in the answer
	RequestID       string        `json:"requestId"`
	TimeoutMs       int64         `json:"timeoutMs"`
}

// insertRequest is jobs.insert's body.
type insertRequest struct {
	JobReference  jobReference `json:"jobReference"`
	Configuration struct {
		Query querySettings `json:"query"`
	} `json:"configuration"`
}

type formatOptions struct {
	UseInt64Timestamp bool `json:"useInt64Timestamp"`
}

type queryParameter struct {
	Name  string         `json:"name"`
	Type  parameterType  `json:"parameterType"`
	Value parameterValue `json:"parameterValue"`
}

type parameterType struct {
	Type string `json:"type"`
}

type parameterValue struct {
	Value string `json:"value"`
}

// answer is jobs.query's and jobs.getQueryResults': the first has no page
// of rows until the query is done.
type answer struct {
	JobReference jobReference `json:"jobReference"`
	Location     string       `json:"location"` // jobs.query's alone
	JobComplete  bool         `json:"jobComplete"`
	Schema       tableSchema  `json:"schema"`
	TotalRows    int64        `json:"totalRows,string"`
	Rows         []tableRow   `json:"rows"`
	PageToken    string       `json:"pageToken"` // not "": there are rows after these
}

type jobReference struct {
	ProjectID string `json:"projectId"`
	JobID     string `json:"jobId"`
	Location  string `json:"location"`
}

type tableSchema struct {
	Fields []struct {
		Name string `json:"name"`
	} `json:"fields"`
}

// tableRow is a row's cells, nil a null.
type tableRow struct {
	F []struct {
		V *string `json:"v"`
	} `json:"f"`
}

// jobAnswer is jobs.get's.
type jobAnswer struct {
	Status struct {
		State string `json:"state"` // DONE also of a job that failed, or was stopped
	} `json:"status"`
	Statistics struct {
		Query queryStatistics `json:"query"`
	} `json:"statistics"`
}

type queryStatistics struct {
	TotalBytesProcessed int64  `json:"totalBytesProcessed,string"`
	TotalBytesBilled    *int64 `json:"totalBytesBilled,string"` // nil: not said, which is not 0
	CacheHit            bool   `json:"cacheHit"`
}

// jobsQuery starts the query of req, and waits for it a while.
func (c *bq) jobsQuery(ctx context.Context, req *queryRequest) (*answer, error) {
	return call[answer](ctx, c, http.MethodPost, []string{"projects", c.project, "queries"}, url.Values{}, req)
}

// jobsInsert starts job, a query by an ID of the caller's, and does not wait
// for it.
func (c *bq) jobsInsert(ctx context.Context, job jobReference, q querySettings) error {
	req := &insertRequest{JobReference: job}
	req.Configuration.Query = q
	_, err := call[struct{}](ctx, c, http.MethodPost, []string{"projects", job.ProjectID, "jobs"}, url.Values{}, req)
	return err
}

// getQueryResults is job's rows from start on, at most n of them.
func (c *bq) getQueryResults(ctx context.Context, job jobReference, start, n int64) (*answer, error) {
	q := url.Values{"location": {job.Location}, "formatOptions.useInt64Timestamp": {"true"}, "timeoutMs": {strconv.FormatInt(pollWait.Milliseconds(), 10)},
		"startIndex": {strconv.FormatInt(start, 10)}, "maxResults": {strconv.FormatInt(n, 10)}}
	return call[answer](ctx, c, http.MethodGet, []string{"projects", job.ProjectID, "queries", job.JobID}, q, nil)
}

// jobsGet is job's state.
func (c *bq) jobsGet(ctx context.Context, job jobReference) (*jobAnswer, error) {
	return call[jobAnswer](ctx, c, http.MethodGet, []string{"projects", job.ProjectID, "jobs", job.JobID}, url.Values{"location": {job.Location}}, nil)
}

// jobsCancel asks for job to be stopped, and does not wait for it.
func (c *bq) jobsCancel(ctx context.Context, job jobReference) error {
	_, err := call[struct{}](ctx, c, http.MethodPost, []string{"projects", job.ProjectID, "jobs", job.JobID, "cancel"}, url.Values{"location": {job.Location}}, nil)
	return err
}

// call is one request with its retries, each the same bytes: path's
// segments under the endpoint, with a JSON body unless it is nil. An answer
// that is not a 2xx is an *apiError.
func call[T any](ctx context.Context, c *bq, method string, path []string, q url.Values, body any) (*T, error) {
	target := c.endpoint
	for i, s := range path {
		if i > 0 {
			target += "/"
		}
		target += url.PathEscape(s)
	}
	q.Set("alt", "json")
	q.Set("prettyPrint", "false")
	target += "?" + q.Encode()
	var sent bytes.Buffer
	if body != nil {
		if err := json.NewEncoder(&sent).Encode(body); err != nil {
			return nil, err
		}
	}
	return objhttp.Do(ctx, c.retry, &c.tally, func(ctx context.Context) (*T, error) {
		actx, cancel := context.WithTimeout(ctx, requestTimeout)
		defer cancel()
		var got objhttp.Capture
		req, err := http.NewRequestWithContext(objhttp.WithCapture(actx, &got), method, target, bytes.NewReader(sent.Bytes()))
		if err != nil {
			return nil, err
		}
		if body != nil {
			req.Header.Set("Content-Type", "application/json")
		}
		req.Header.Set("User-Agent", buildinfo.UserAgent())
		tok, err := c.tokens.Wait(actx, requestTimeout)
		if err != nil {
			return nil, err
		}
		req.Header.Set("Authorization", tok.Type()+" "+tok.AccessToken)
		done := c.tally.Attempt()
		resp, err := c.http.Do(req)
		done()
		if err != nil {
			return nil, objhttp.Timeout(actx, ctx, requestTimeout, err)
		}
		defer resp.Body.Close()
		if resp.StatusCode/100 != 2 {
			b, _ := io.ReadAll(resp.Body) // already bounded and buffered by the Guard
			e := refusal(resp.StatusCode, b)
			if e.readQuota() {
				c.quotaThrottles.Add(1)
			}
			return nil, e
		}
		v := new(T)
		return v, json.Unmarshal(got.Body, v) // the Guard's buffer, not a copy: a page can be large
	})
}

// refusal reads the error envelope of an answer that is not a 2xx; one
// without it (a proxy's) is told by its status alone.
func refusal(status int, body []byte) *apiError {
	var w struct {
		Error struct {
			Code    int    `json:"code"`
			Message string `json:"message"`
			Errors  []struct {
				Reason  string `json:"reason"`
				Message string `json:"message"`
			} `json:"errors"`
		} `json:"error"`
	}
	if json.Unmarshal(body, &w) != nil {
		return &apiError{Status: status}
	}
	e := &apiError{Status: cmp.Or(w.Error.Code, status), Message: w.Error.Message}
	if len(w.Error.Errors) > 0 {
		e.Reason, e.Message = w.Error.Errors[0].Reason, cmp.Or(e.Message, w.Error.Errors[0].Message)
	}
	return e
}
