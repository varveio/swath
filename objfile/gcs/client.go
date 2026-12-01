// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package gcs

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"
)

const (
	// DefaultEndpoint is the default GCS JSON API base URL.
	DefaultEndpoint = "https://storage.googleapis.com/storage/v1/"
	// ScopeReadOnly is the OAuth2 scope for reading GCS objects.
	ScopeReadOnly = "https://www.googleapis.com/auth/devstorage.read_only"
	// ScopeReadWrite is the OAuth2 scope for reading and writing GCS objects.
	ScopeReadWrite = "https://www.googleapis.com/auth/devstorage.read_write"
	// DefaultChunkSize is the bytes a resumable upload sends per request, and
	// buffers in memory (one chunk an upload, held for a retry).
	DefaultChunkSize = 8 << 20
	// DefaultMaxAttempts sets the retry allowance: MaxAttempts each for a
	// metadata read or a delete; for an upload, MaxAttempts-1 retries for its
	// first request and as many more for each chunk sent (WriteOptions).
	DefaultMaxAttempts = 5
	// DefaultChunkTransferTimeout bounds one chunk request of a resumable upload.
	DefaultChunkTransferTimeout = 2 * time.Minute
)

// ClientOptions configure a Client for the GCS JSON API.
type ClientOptions struct {
	HTTPClient  *http.Client // nil: client over http.DefaultTransport with redirects disabled
	Endpoint    string       // JSON API base; "" defaults to DefaultEndpoint
	MaxAttempts int          // 0: retry reads until ctx ends; >0: cap attempts for reads
	UserAgent   string       // optional User-Agent header
}

// Client talks directly to the Google Cloud Storage JSON API over HTTP.
type Client struct {
	httpClient  *http.Client
	baseURL     *url.URL
	uploadURL   *url.URL
	maxAttempts int
	userAgent   string
}

// NewClient constructs a GCS JSON API client.
func NewClient(opts ClientOptions) (*Client, error) {
	ep := opts.Endpoint
	if ep == "" {
		ep = DefaultEndpoint
	}
	base, err := url.Parse(ep)
	if err != nil {
		return nil, fmt.Errorf("objfile/gcs: invalid endpoint %q: %w", ep, err)
	}
	if base.Scheme == "" || base.Host == "" {
		return nil, fmt.Errorf("objfile/gcs: invalid endpoint %q: missing scheme or host", ep)
	}
	if base.Path == "" {
		base.Path = "/"
	} else if !strings.HasSuffix(base.Path, "/") {
		base.Path += "/"
		if base.RawPath != "" {
			base.RawPath += "/"
		}
	}
	base.RawQuery = ""
	base.Fragment = ""

	upload := *base
	if strings.HasSuffix(base.Path, "/storage/v1/") {
		upload.Path = strings.TrimSuffix(base.Path, "/storage/v1/") + "/upload/storage/v1/"
		if base.RawPath != "" {
			upload.RawPath = strings.TrimSuffix(base.RawPath, "/storage/v1/") + "/upload/storage/v1/"
		}
	} else {
		upload.Path = "/upload" + base.Path
		if base.RawPath != "" {
			upload.RawPath = "/upload" + base.RawPath
		}
	}

	var hc http.Client
	if opts.HTTPClient != nil {
		hc = *opts.HTTPClient
	} else {
		hc.Transport = http.DefaultTransport
	}
	// Always refuse redirects so bearer tokens can never be forwarded to
	// another host, even if the caller supplied an HTTPClient.
	hc.CheckRedirect = func(*http.Request, []*http.Request) error {
		return http.ErrUseLastResponse
	}

	return &Client{
		httpClient:  &hc,
		baseURL:     base,
		uploadURL:   &upload,
		maxAttempts: max(opts.MaxAttempts, 0),
		userAgent:   opts.UserAgent,
	}, nil
}

// Close releases idle HTTP connections held by the client.
func (c *Client) Close() error {
	c.httpClient.CloseIdleConnections()
	return nil
}

// escapeSegment escapes a single path segment for the GCS JSON API,
// percent-encoding every byte outside RFC 3986 unreserved characters
// (matching GCS path-parameter encoding and internal/source/gcs/client).
func escapeSegment(s string) string {
	return strings.ReplaceAll(url.QueryEscape(s), "+", "%20")
}

// objectURL builds the JSON API URL for bucket/name while keeping u.Path
// ending in "/"+name (required by ranged.Observe) and u.RawPath properly
// segment-escaped for the wire.
func (c *Client) objectURL(bucket, name string, q url.Values) *url.URL {
	u := *c.baseURL
	u.Path = c.baseURL.Path + "b/" + bucket + "/o/" + name
	u.RawPath = c.baseURL.EscapedPath() + "b/" + escapeSegment(bucket) + "/o/" + escapeSegment(name)
	if len(q) > 0 {
		u.RawQuery = q.Encode()
	}
	return &u
}

// uploadObjectURL builds the JSON upload API URL for bucket.
func (c *Client) uploadObjectURL(bucket string, q url.Values) *url.URL {
	u := *c.uploadURL
	u.Path = c.uploadURL.Path + "b/" + bucket + "/o"
	u.RawPath = c.uploadURL.EscapedPath() + "b/" + escapeSegment(bucket) + "/o"
	if len(q) > 0 {
		u.RawQuery = q.Encode()
	}
	return &u
}

// newRequest builds an HTTP request against u, applying UserAgent when set.
func (c *Client) newRequest(ctx context.Context, method string, u *url.URL, body io.Reader) (*http.Request, error) {
	req, err := http.NewRequestWithContext(ctx, method, u.String(), body)
	if err != nil {
		return nil, err
	}
	// Preserve exact Path and RawPath constructed by objectURL / uploadObjectURL.
	req.URL = u
	req.Host = u.Host
	if c.userAgent != "" {
		req.Header.Set("User-Agent", c.userAgent)
	}
	return req, nil
}

// newRawRequest builds an HTTP request against a raw URL string (such as a
// resumable upload session URI).
func (c *Client) newRawRequest(ctx context.Context, method, rawURL string, body io.Reader) (*http.Request, error) {
	req, err := http.NewRequestWithContext(ctx, method, rawURL, body)
	if err != nil {
		return nil, err
	}
	if c.userAgent != "" {
		req.Header.Set("User-Agent", c.userAgent)
	}
	return req, nil
}

// httpError represents a non-2xx HTTP response from the GCS JSON API.
type httpError struct {
	StatusCode int
	Message    string
	Body       string
}

func (e *httpError) Error() string {
	if e.Message != "" {
		return fmt.Sprintf("gcs: HTTP %d: %s", e.StatusCode, e.Message)
	}
	if e.Body != "" {
		return fmt.Sprintf("gcs: HTTP %d: %s", e.StatusCode, e.Body)
	}
	return fmt.Sprintf("gcs: HTTP %d", e.StatusCode)
}

func (e *httpError) HTTPStatusCode() int { return e.StatusCode }

const (
	maxErrorBodyBytes    = 64 << 10
	maxErrorMessageBytes = 512
)

// readHTTPError reads a bounded slice of res.Body and builds an *httpError,
// parsing the standard GCS JSON error envelope when present.
func readHTTPError(res *http.Response) *httpError {
	raw, _ := io.ReadAll(io.LimitReader(res.Body, maxErrorBodyBytes))
	body := strings.TrimSpace(string(raw))
	if len(body) > maxErrorMessageBytes {
		body = body[:maxErrorMessageBytes] + "..."
	}
	e := &httpError{
		StatusCode: res.StatusCode,
		Body:       body,
	}
	var envelope struct {
		Error struct {
			Code    int    `json:"code"`
			Message string `json:"message"`
		} `json:"error"`
	}
	if json.Unmarshal(raw, &envelope) == nil && envelope.Error.Message != "" {
		e.Message = envelope.Error.Message
	}
	return e
}

// status returns the HTTP status code carried by err, or 0 if none.
func status(err error) int {
	var sc interface{ HTTPStatusCode() int }
	if errors.As(err, &sc) {
		return sc.HTTPStatusCode()
	}
	return 0
}

// objectResource holds the fields decoded from a GCS JSON object resource.
type objectResource struct {
	Size       json.RawMessage `json:"size"`
	Generation json.RawMessage `json:"generation"`
}

const maxMetadataBodyBytes = 1 << 20

// parseObjectResource reads and strictly parses size and generation from a
// GCS JSON object resource body (accepting JSON strings or JSON integers).
func parseObjectResource(r io.Reader) (size, gen int64, err error) {
	raw, err := io.ReadAll(io.LimitReader(r, maxMetadataBodyBytes))
	if err != nil {
		return 0, 0, err
	}
	var obj objectResource
	if err := json.Unmarshal(raw, &obj); err != nil {
		return 0, 0, fmt.Errorf("gcs: malformed object metadata: %w", err)
	}
	size, err = parseInt64Field(obj.Size, "size")
	if err != nil {
		return 0, 0, err
	}
	if size < 0 {
		return 0, 0, fmt.Errorf("gcs: negative object size %d", size)
	}
	gen, err = parseInt64Field(obj.Generation, "generation")
	if err != nil {
		return 0, 0, err
	}
	if gen <= 0 {
		return 0, 0, fmt.Errorf("gcs: invalid object generation %d", gen)
	}
	return size, gen, nil
}

func parseInt64Field(raw json.RawMessage, field string) (int64, error) {
	trimmed := strings.TrimSpace(string(raw))
	if trimmed == "" || trimmed == "null" {
		return 0, fmt.Errorf("gcs: missing %s in object metadata", field)
	}
	if trimmed[0] == '"' {
		var s string
		if err := json.Unmarshal(raw, &s); err != nil {
			return 0, fmt.Errorf("gcs: invalid %s in object metadata: %w", field, err)
		}
		v, err := strconv.ParseInt(s, 10, 64)
		if err != nil {
			return 0, fmt.Errorf("gcs: invalid %s %q in object metadata: %w", field, s, err)
		}
		return v, nil
	}
	v, err := strconv.ParseInt(trimmed, 10, 64)
	if err != nil {
		return 0, fmt.Errorf("gcs: invalid %s %q in object metadata: %w", field, trimmed, err)
	}
	return v, nil
}
