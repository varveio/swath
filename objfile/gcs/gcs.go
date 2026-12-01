// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

// Package gcs reads and creates objects in a Google Cloud Storage bucket over
// the GCS JSON API. New supplies an objfile.Opener; NewWriter supplies an
// objfile.Writer. Open learns the object's size and generation from its JSON
// metadata; OpenSized takes the generation from its first range request (of
// size 0, from metadata: objfile.OpenEmpty), and ReadObject from its one media
// request of the whole object, with no Range. Every request after that is a
// ranged media request of one byte range of that generation, of the stored
// bytes (Accept-Encoding: gzip, no decompressive transcoding): one for each
// ReadAt, and one for each merged span of a ReadRanges batch, sent
// concurrently. A read of a generation that no longer exists, or one finding
// another size, fails with objfile.ErrObjectChanged. Before a pin (a first
// sized read, a whole-object read), a missing object is an error wrapping
// fs.ErrNotExist; a first sized read (OpenSized) that finds another size is an
// objfile.SizeMismatchError. A whole-object read has no size to expect: one
// over its limit is objfile.ErrTooLarge. One served from another offset fails.
// A whole-object read is read to the body's end, where the client verifies the
// object's CRC32C when X-Goog-Hash provides it; ranged reads carry no
// full-object checksum.
//
// Responses are validated directly by this package (status, Content-Range,
// Content-Length, and lack of transport decompression), and cut bodies are
// never silently reopened without validation: objfile requests the remaining
// range itself as a checked, pinned ranged read.
package gcs

import (
	"context"
	"encoding/base64"
	"encoding/binary"
	"errors"
	"fmt"
	"hash"
	"hash/crc32"
	"io"
	"io/fs"
	"net/http"
	"net/url"
	"strconv"
	"strings"

	"github.com/varveio/swath/objfile"
	"github.com/varveio/swath/objfile/internal/ranged"
)

var crc32cTable = crc32.MakeTable(crc32.Castagnoli)

// New returns an Opener of the objects of bucket through client, which
// carries the caller's credentials, endpoint, transport and retry settings.
func New(client *Client, bucket string) objfile.Opener {
	return opener{client: client, bucket: bucket, observed: ranged.Observing(client)}
}

type opener struct {
	client   *Client
	bucket   string
	observed bool // the client's transport reports every attempt
}

// ReportsIO reports whether every request's attempts are observed
// (objfile.IOReporter): only for a client whose transport is wrapped with
// ranged.Observe and registered via ranged.SetObserving.
func (o opener) ReportsIO() bool { return o.observed }

func (o opener) Open(ctx context.Context, name string) (objfile.Object, error) {
	size, pin, err := ranged.Metadata(ctx, name, o.observed, func(ctx context.Context) (int64, ranged.Pin, error) { return o.stat(ctx, name) })
	if err != nil {
		return nil, &fs.PathError{Op: "open", Path: name, Err: err}
	}
	return ranged.New(name, size, pin, o.getter(name), o.observed), nil
}

func (o opener) OpenSized(ctx context.Context, name string, size int64) (objfile.Object, error) {
	if err := ranged.CheckSize(name, size); err != nil {
		return nil, err
	}
	if size == 0 {
		return objfile.OpenEmpty(ctx, name, o.Open)
	}
	return ranged.NewSized(name, size, o.getter(name), func(ctx context.Context) (int64, ranged.Pin, error) {
		return o.stat(ctx, name)
	}, o.observed), nil
}

// ReadObject reads name whole with one media request, with no Range.
func (o opener) ReadObject(ctx context.Context, name string, limit int64) ([]byte, string, error) {
	return ranged.ReadObject(ctx, name, limit, o.observed, o.getter(name))
}

// stat reads the object's JSON metadata for its size and generation.
func (o opener) stat(ctx context.Context, name string) (int64, ranged.Pin, error) {
	return statObject(ctx, o.client, o.bucket, name, o.client.maxAttempts, nil)
}

func statObject(ctx context.Context, client *Client, bucket, name string, maxAttempts int, retried func(string, error)) (int64, ranged.Pin, error) {
	u := client.objectURL(bucket, name, nil)
	bo := newBackoff()
	for attempt := 1; ; attempt++ {
		size, gen, err := statOnce(ctx, client, u)
		if err == nil {
			return size, ranged.Pin{Version: strconv.FormatInt(gen, 10)}, nil
		}
		if !retryable(err) || (maxAttempts > 0 && attempt >= maxAttempts) {
			if status(err) == http.StatusNotFound {
				err = fmt.Errorf("%w: %w", fs.ErrNotExist, err)
			}
			return 0, ranged.Pin{}, err
		}
		if retried != nil {
			retried("metadata", objfile.WithHTTPStatus(err, status(err)))
		}
		if serr := sleep(ctx, bo.next()); serr != nil {
			return 0, ranged.Pin{}, serr
		}
	}
}

func statOnce(ctx context.Context, client *Client, u *url.URL) (int64, int64, error) {
	req, err := client.newRequest(ctx, http.MethodGet, u, nil)
	if err != nil {
		return 0, 0, err
	}
	res, err := client.httpClient.Do(req)
	if err != nil {
		return 0, 0, err
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusOK {
		return 0, 0, readHTTPError(res)
	}
	return parseObjectResource(res.Body)
}

func (o opener) getter(name string) ranged.Getter {
	return func(ctx context.Context, off, n int64, pin ranged.Pin) (ranged.Response, error) {
		q := url.Values{"alt": {"media"}}
		if pin.Version != "" {
			if _, err := strconv.ParseInt(pin.Version, 10, 64); err != nil {
				return ranged.Response{}, err
			}
			q.Set("generation", pin.Version)
		}
		u := o.client.objectURL(o.bucket, name, q)
		bo := newBackoff()
		for attempt := 1; ; attempt++ {
			res, err := o.getOnce(ctx, u, off, n)
			if err == nil {
				return res, nil
			}
			if !retryable(err) || (o.client.maxAttempts > 0 && attempt >= o.client.maxAttempts) {
				return ranged.Response{}, mapGetError(err, pin)
			}
			if serr := sleep(ctx, bo.next()); serr != nil {
				return ranged.Response{}, serr
			}
		}
	}
}

func mapGetError(err error, pin ranged.Pin) error {
	switch status(err) {
	case http.StatusNotFound:
		if pin.IsZero() {
			return fmt.Errorf("%w: %w", fs.ErrNotExist, err)
		}
		return fmt.Errorf("%w: %w", objfile.ErrObjectChanged, err)
	case http.StatusRequestedRangeNotSatisfiable:
		return fmt.Errorf("%w: %w", ranged.ErrUnsatisfiable, err)
	}
	return err
}

func (o opener) getOnce(ctx context.Context, u *url.URL, off, n int64) (ranged.Response, error) {
	req, err := o.client.newRequest(ctx, http.MethodGet, u, nil)
	if err != nil {
		return ranged.Response{}, err
	}
	// Request stored bytes (no decompressive transcoding) and disable net/http's
	// automatic transparent gzip decoding.
	req.Header.Set("Accept-Encoding", "gzip")
	if n >= 0 {
		if n == 0 {
			return ranged.Response{}, fmt.Errorf("gcs: invalid zero-length range request at offset %d", off)
		}
		req.Header.Set("Range", fmt.Sprintf("bytes=%d-%d", off, off+n-1))
	} else if off > 0 {
		req.Header.Set("Range", fmt.Sprintf("bytes=%d-", off))
	}

	res, err := o.client.httpClient.Do(req)
	if err != nil {
		return ranged.Response{}, err
	}
	if res.StatusCode < 200 || res.StatusCode > 299 {
		herr := readHTTPError(res)
		res.Body.Close()
		return ranged.Response{}, herr
	}
	if res.Uncompressed {
		res.Body.Close()
		return ranged.Response{}, errors.New("gcs: the response was decompressed in transit")
	}

	var resPin ranged.Pin
	if genStr := res.Header.Get("X-Goog-Generation"); genStr != "" {
		if gen, err := strconv.ParseInt(genStr, 10, 64); err == nil && gen > 0 {
			resPin.Version = strconv.FormatInt(gen, 10)
		}
	}

	if n >= 0 {
		end := off + n - 1
		if res.StatusCode != http.StatusPartialContent {
			res.Body.Close()
			return ranged.Response{}, fmt.Errorf("gcs: the store answered a range request with %s", res.Status)
		}
		cr := res.Header.Get("Content-Range")
		a, b, total, ok := ranged.ContentRange(cr)
		if ok && a == off && b < end && b == total-1 && res.ContentLength == b-a+1 {
			res.Body.Close()
			return ranged.Response{}, &ranged.StatedTotal{
				Total: total,
				Err:   fmt.Errorf("gcs: range bytes %d-%d clipped at %d/%d", off, end, b, total),
			}
		}
		if !ok || a != off || b != end || total <= end {
			res.Body.Close()
			return ranged.Response{}, fmt.Errorf("gcs: the store served Content-Range %q for bytes %d-%d", cr, off, end)
		}
		if res.ContentLength != n {
			res.Body.Close()
			return ranged.Response{}, fmt.Errorf("gcs: the store served %d bytes for a range of %d", res.ContentLength, n)
		}
		return ranged.Response{
			Body:   res.Body,
			Pin:    resPin,
			Start:  a,
			Total:  total,
			Length: res.ContentLength,
		}, nil
	}

	// Whole-object read (n < 0).
	if res.StatusCode != http.StatusOK {
		res.Body.Close()
		return ranged.Response{}, fmt.Errorf("gcs: whole-object read answered with %s", res.Status)
	}
	var start int64
	if cr := res.Header.Get("Content-Range"); cr != "" {
		s, _ := ranged.Stated(cr)
		if s != 0 {
			res.Body.Close()
			return ranged.Response{}, fmt.Errorf("gcs: whole-object read served Content-Range %q", cr)
		}
		start = s
	}

	body := res.Body
	if expected, hasCRC, err := parseCRC32CHash(res.Header.Values("X-Goog-Hash")); err != nil {
		res.Body.Close()
		return ranged.Response{}, err
	} else if hasCRC {
		body = &crcReader{
			body:     res.Body,
			ctx:      ctx,
			expected: expected,
			wantLen:  res.ContentLength,
			hash:     crc32.New(crc32cTable),
		}
	}

	total, length := res.ContentLength, res.ContentLength
	if total < 0 {
		total, length = -1, -1
	}
	return ranged.Response{
		Body:   body,
		Pin:    resPin,
		Start:  start,
		Total:  total,
		Length: length,
	}, nil
}

// parseCRC32CHash extracts a crc32c checksum from one or more X-Goog-Hash
// header values, supporting both multiple header lines and comma-separated
// entries (e.g. "md5=..., crc32c=...").
func parseCRC32CHash(vals []string) (sum uint32, ok bool, err error) {
	for _, line := range vals {
		for part := range strings.SplitSeq(line, ",") {
			part = strings.TrimSpace(part)
			b64, found := strings.CutPrefix(part, "crc32c=")
			if !found {
				continue
			}
			raw, derr := base64.StdEncoding.DecodeString(strings.TrimSpace(b64))
			if derr != nil || len(raw) != 4 {
				return 0, false, fmt.Errorf("gcs: invalid X-Goog-Hash crc32c value %q", b64)
			}
			return binary.BigEndian.Uint32(raw), true, nil
		}
	}
	return 0, false, nil
}

// crcReader verifies the CRC32C of a whole-object response at EOF.
// For known-length responses, verification runs only when all expected bytes
// have arrived so a cut body returns EOF/error cleanly for ranged resumption.
// For chunked responses (wantLen < 0), ctx cancellation is checked first so it
// is not masked by a checksum mismatch.
type crcReader struct {
	body     io.ReadCloser
	ctx      context.Context
	expected uint32
	wantLen  int64
	hash     hash.Hash32
	read     int64
	checked  bool
	crcErr   error
}

func (r *crcReader) Read(p []byte) (int, error) {
	if r.checked {
		if r.crcErr != nil {
			return 0, r.crcErr
		}
		return 0, io.EOF
	}
	n, err := r.body.Read(p)
	if n > 0 {
		_, _ = r.hash.Write(p[:n])
		r.read += int64(n)
	}
	if err == io.EOF {
		if r.wantLen < 0 {
			if cerr := r.ctx.Err(); cerr != nil {
				return n, cerr
			}
			r.checked = true
			if got := r.hash.Sum32(); got != r.expected {
				r.crcErr = fmt.Errorf("gcs: CRC32C mismatch: got %08x, want %08x", got, r.expected)
				return n, r.crcErr
			}
		} else if r.read == r.wantLen {
			r.checked = true
			if got := r.hash.Sum32(); got != r.expected {
				r.crcErr = fmt.Errorf("gcs: CRC32C mismatch: got %08x, want %08x", got, r.expected)
				return n, r.crcErr
			}
		}
	}
	return n, err
}

func (r *crcReader) Close() error {
	return r.body.Close()
}
