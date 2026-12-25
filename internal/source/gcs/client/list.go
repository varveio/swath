// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package client

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/varveio/swath/internal/buildinfo"
	"github.com/varveio/swath/internal/faults"
	"github.com/varveio/swath/internal/source/objhttp"
	"github.com/varveio/swath/objfile"
)

// List sends one objects.list request per attempt, retrying retryable
// failures (objhttp.Do). Each attempt is reported to ctx's
// objfile.Observer as a list request of in.Prefix.
func (c *Client) List(ctx context.Context, in *ListInput) (*Page, error) {
	r := &objfile.Request{Kind: objfile.ListRequest, Name: in.Prefix}
	target := c.listURL(in)
	return objhttp.Do(ctx, c.Retry, &c.Tally, func(ctx context.Context) (*Page, error) {
		return exchange(c, ctx, r, target, false, page)
	})
}

// selector is the partial-response selector a listing sends (versions: a
// generations listing's), on Google's endpoint only: emulators and the
// replay server refuse or ignore one; "" elsewhere.
func (c *Client) selector(versions bool) string {
	switch {
	case c.endpoint != DefaultEndpoint:
		return ""
	case versions:
		return versionFields
	}
	return fields
}

// listURL is in's objects.list request URL.
func (c *Client) listURL(in *ListInput) *url.URL {
	q := url.Values{
		"alt":         {"json"},
		"prettyPrint": {"false"},
		"projection":  {"noAcl"},
	}
	if f := c.selector(in.Versions); f != "" {
		q.Set("fields", f)
	}
	if in.Versions {
		q.Set("versions", "true")
	}
	if in.Prefix != "" {
		q.Set("prefix", in.Prefix)
	}
	if in.Delimiter != "" {
		q.Set("delimiter", in.Delimiter)
	}
	if in.StartOffset != "" {
		q.Set("startOffset", in.StartOffset)
	}
	if in.EndOffset != "" {
		q.Set("endOffset", in.EndOffset)
	}
	if in.PageToken != "" {
		q.Set(pageTokenParam, in.PageToken)
	}
	if p := c.cfg.UserProject; p != "" {
		q.Set("userProject", p)
	}
	if in.MaxResults > 0 {
		q.Set("maxResults", strconv.Itoa(in.MaxResults))
	}
	return c.requestURL(q, "b", in.Bucket, "o")
}

// exchange is one attempt of a GET request to target on the next pooled
// client, sent on the attempt's deadline with the Guard's capture; parse
// converts the decoded 200. The attempt carries swath's User-Agent and the
// credentials' token, is counted, and is reported to ctx's objfile.Observer
// as r (observe). A non-200 status becomes an *Error; a transport, Guard or
// decode failure is normalized accordingly.
func exchange[T, R any](c *Client, ctx context.Context, r *objfile.Request, target *url.URL, placement bool, parse func(*T) (R, error)) (R, error) {
	var zero R
	actx, cancel := context.WithTimeout(ctx, c.cfg.RequestTimeout)
	defer cancel()
	var s objhttp.Capture
	req, err := http.NewRequestWithContext(objhttp.WithCapture(actx, &s), http.MethodGet, target.String(), nil)
	if err != nil {
		return zero, err
	}
	req.Header.Set("User-Agent", buildinfo.UserAgent())
	tok, err := c.ts.Wait(actx, c.cfg.RequestTimeout)
	if err != nil {
		return zero, err
	}
	if tok != nil {
		req.Header.Set("Authorization", tok.Type()+" "+tok.AccessToken)
	}

	end := observe(ctx, r, placement)
	done := c.Tally.Attempt()
	resp, err := c.http[c.pick()].Do(req)
	done()
	if e, ok := errors.AsType[*url.Error](err); ok {
		e.URL = objhttp.ShownURL(req.URL) // net/http names the whole query, the page token in it
	}
	v, err := outcome(c, actx, ctx, &s, resp, err, parse)
	end(int64(len(s.Body)), err)
	return v, err
}

// outcome reads an attempt's answer: a 200 is decoded into *T and converted
// by parse, any other status becomes an *Error, and a transport or Guard
// failure is classified as syntax or timeout as appropriate.
func outcome[T, R any](c *Client, actx, ctx context.Context, s *objhttp.Capture, resp *http.Response, err error, parse func(*T) (R, error)) (R, error) {
	var zero R
	if err != nil {
		if resp != nil && resp.Body != nil {
			resp.Body.Close()
		}
		if errors.Is(err, objhttp.ErrSyntax) {
			return zero, err
		}
		return zero, objhttp.Timeout(actx, ctx, c.cfg.RequestTimeout, err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(resp.Body) // already bounded and buffered by the Guard
		return zero, responseError(resp.StatusCode, resp.Header, body, s.URL)
	}
	if err := faults.At("response-read"); err != nil {
		return zero, err
	}
	var out *T
	if err := json.Unmarshal(s.Body, &out); err != nil {
		return zero, fmt.Errorf("%w: %w", objhttp.ErrSyntax, err)
	}
	return parse(out)
}

// observe reports an attempt of r to ctx's objfile.Observer, when it
// carries one, and returns what reports the attempt's end, with the bytes
// of the answer read and its bounded failure. Every attempt after the
// first is a retry.
func observe(ctx context.Context, r *objfile.Request, placement bool) func(bytes int64, err error) {
	o := objfile.ObserverFromContext(ctx)
	if o == nil {
		return func(int64, error) {}
	}

	end := o.Begin(*r)
	r.Retry = true
	return func(bytes int64, err error) {
		if end != nil {
			if placement {
				err = objhttp.PlacementError(err, "GCS")
			} else {
				err = objhttp.AttemptError(err, "GCS")
			}
			end(objfile.RequestResult{Bytes: bytes, Err: err})
		}
	}
}

// validate rejects a 200 whose body carries a top-level error member
// (error:null included), which the generated decoder would drop, reading
// the envelope as an empty final page. It parses only a body that can hold
// one: any backslash (an escaped key), or "error" in any letter case (the
// decoder matches keys case-insensitively); without either, no key can
// decode as error, so the pre-filter has no false negatives. A body that
// does not parse is the decoder's to refuse.
func validate(_ *http.Request, status int, _ http.Header, body []byte) error {
	if status != http.StatusOK || !mayHoldError(body) {
		return nil
	}
	var w struct {
		Error json.RawMessage `json:"error"`
	}
	if json.Unmarshal(body, &w) == nil && w.Error != nil {
		return fmt.Errorf("%w: a 200 carrying an error envelope: %.200s", objhttp.ErrSyntax, w.Error)
	}
	return nil
}

// mayHoldError reports a backslash or "error" (quoted, any case) in body.
func mayHoldError(body []byte) bool {
	if bytes.IndexByte(body, '\\') >= 0 {
		return true
	}
	const key = `"error"`
	for i := 0; ; {
		j := bytes.IndexByte(body[i:], '"')
		if j < 0 || i+j+len(key) > len(body) {
			return false
		}
		i += j
		if bytes.EqualFold(body[i:i+len(key)], []byte(key)) {
			return true
		}
		i++
	}
}

// responseError builds an *Error from a non-200 HTTP response: the HTTP
// status sent (ignoring any body-supplied code), the JSON error envelope's
// message, without the request's page token, and first reason when present, a redacted redirect target on 3xx,
// the request's query on 400, and a status-text fallback on non-2xx answers
// without an error envelope.
func responseError(status int, header http.Header, body []byte, u *url.URL) *Error {
	e := &Error{Status: status}
	var w struct {
		Error struct {
			Message string `json:"message"`
			Errors  []struct {
				Reason string `json:"reason"`
			} `json:"errors"`
		} `json:"error"`
	}
	if json.Unmarshal(body, &w) == nil {
		e.Message = w.Error.Message
		if len(w.Error.Errors) > 0 {
			e.Reason = w.Error.Errors[0].Reason
		}
	}
	if status/100 == 2 {
		return e
	}
	if loc := header.Get("Location"); status/100 == 3 && e.Message == "" && loc != "" {
		loc, _, _ = strings.Cut(loc, "?") // a signed URL's credentials are its query
		e.Message = "redirect to " + loc + " (not followed)"
	}
	if u != nil {
		e.Message = objhttp.HideParam(e.Message, u, pageTokenParam)
	}
	if status == http.StatusBadRequest && u != nil {
		e.Query = u.RawQuery // a malformed request names itself
	}
	if e.Message == "" && e.Reason == "" && u != nil {
		// No error envelope (a proxy's or a wrong endpoint's answer):
		// the status's text and the path asked for say what failed.
		e.Message = http.StatusText(status) + " for " + u.Path
	}
	return e
}

// wireSize unmarshals a non-negative object size that fits in int64,
// encoded either as a decimal string (the GCS JSON API wire form) or as a
// JSON integer (some emulators).
type wireSize int64

func (n *wireSize) UnmarshalJSON(b []byte) error {
	if bytes.Equal(b, []byte("null")) {
		return nil
	}
	s := string(b)
	if len(b) > 0 && b[0] == '"' {
		if err := json.Unmarshal(b, &s); err != nil {
			return err
		}
	}
	v, err := strconv.ParseUint(s, 10, 64)
	if err != nil {
		return fmt.Errorf("size %s: %w", b, err)
	}
	if v > math.MaxInt64 {
		return fmt.Errorf("size %d overflows int64", v)
	}
	*n = wireSize(v)
	return nil
}

// wireInt64 unmarshals a JSON int64 encoded either as a decimal string (the
// GCS JSON API wire form) or as a JSON integer (some emulators).
type wireInt64 int64

func (n *wireInt64) UnmarshalJSON(b []byte) error {
	if bytes.Equal(b, []byte("null")) {
		return nil
	}
	s := string(b)
	if len(b) > 0 && b[0] == '"' {
		if err := json.Unmarshal(b, &s); err != nil {
			return err
		}
	}
	v, err := strconv.ParseInt(s, 10, 64)
	if err != nil {
		return fmt.Errorf("integer %s: %w", b, err)
	}
	*n = wireInt64(v)
	return nil
}

type wireObjects struct {
	Kind          string        `json:"kind"`
	NextPageToken string        `json:"nextPageToken"`
	Prefixes      []string      `json:"prefixes"`
	Items         []*wireObject `json:"items"`
}

type wireObject struct {
	Kind           string    `json:"kind"`
	Name           string    `json:"name"`
	Size           wireSize  `json:"size"`
	Updated        string    `json:"updated"`
	TimeCreated    string    `json:"timeCreated"`
	TimeDeleted    string    `json:"timeDeleted"`
	Etag           string    `json:"etag"`
	Generation     wireInt64 `json:"generation"`
	Metageneration wireInt64 `json:"metageneration"`
	StorageClass   string    `json:"storageClass"`
	Md5Hash        string    `json:"md5Hash"`
	Crc32c         string    `json:"crc32c"`
	ContentType    string    `json:"contentType"`
}

type wireBucket struct {
	Kind string `json:"kind"`
	Name string `json:"name"`
}

// page converts a decoded 200 strictly: an objects envelope (kind), every
// item present, sizes that fit int64, RFC 3339 times.
func page(out *wireObjects) (*Page, error) {
	switch {
	case out == nil:
		return nil, fmt.Errorf("%w: a 200 whose body is null", objhttp.ErrSyntax)
	case out.Kind != "storage#objects":
		return nil, fmt.Errorf("%w: a 200 that is not an objects envelope (kind %q)", objhttp.ErrSyntax, out.Kind)
	}
	p := &Page{Prefixes: out.Prefixes, NextPageToken: out.NextPageToken, Items: make([]Object, len(out.Items))}
	for i, o := range out.Items {
		if o == nil {
			return nil, fmt.Errorf("%w: item %d is null", objhttp.ErrSyntax, i)
		}
		var err error
		if p.Items[i], err = item(o); err != nil {
			return nil, err
		}
	}
	return p, nil
}

// item converts one decoded object resource strictly: RFC 3339 times.
func item(o *wireObject) (Object, error) {
	x := Object{Name: o.Name, Size: int64(o.Size), ETag: o.Etag, Generation: int64(o.Generation), Metageneration: int64(o.Metageneration),
		StorageClass: o.StorageClass, MD5: o.Md5Hash, CRC32C: o.Crc32c, ContentType: o.ContentType}
	var err error
	if x.Updated, err = micros("updated", o.Updated); err != nil {
		return Object{}, err
	}
	if x.TimeCreated, err = micros("timeCreated", o.TimeCreated); err != nil {
		return Object{}, err
	}
	if x.TimeDeleted, err = micros("timeDeleted", o.TimeDeleted); err != nil {
		return Object{}, err
	}
	return x, nil
}

// micros reads field's RFC 3339 time as Unix microseconds; 0 when absent.
func micros(field, s string) (int64, error) {
	if s == "" {
		return 0, nil
	}
	t, err := time.Parse(time.RFC3339Nano, s)
	if err != nil {
		return 0, fmt.Errorf("%w: %s %q", objhttp.ErrSyntax, field, s)
	}
	return t.UnixMicro(), nil
}
