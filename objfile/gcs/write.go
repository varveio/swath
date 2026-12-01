// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package gcs

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/base64"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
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
	"sync"
	"sync/atomic"
	"time"

	"github.com/varveio/swath/objfile"
	"github.com/varveio/swath/objfile/internal/redact"
)

const (
	minUploadChunkSize        = 256 << 10 // 256 KiB, GCS resumable upload quantum
	defaultChunkRetryDeadline = 32 * time.Second
)

// ChunkBytes is the chunk a resumable upload of chunk size n sends and
// buffers: n rounded up to a multiple of 256 KiB; DefaultChunkSize for 0 or
// less. It is the upload's memory a caller admits.
func ChunkBytes(n int) int {
	if n <= 0 {
		return DefaultChunkSize
	}
	const unit = minUploadChunkSize
	return (n + unit - 1) / unit * unit
}

// WriteOptions configure a Writer.
type WriteOptions struct {
	// ChunkSize is a resumable upload's request size and buffer (0:
	// DefaultChunkSize). Rounded up to a multiple of 256 KiB. An object of at
	// most one chunk is created in one multipart request.
	ChunkSize int
	// MaxAttempts sets the retry allowance (0: DefaultMaxAttempts). For an
	// upload, the allowance is cumulative: MaxAttempts-1 retries for its first
	// request and as many more for each chunk it has sent, spent wherever its
	// failures fall; a chunk's retries also stop at ChunkRetryDeadline.
	MaxAttempts int
	// ChunkRetryDeadline bounds the time one chunk is retried (0: 32 seconds).
	ChunkRetryDeadline time.Duration
	// ChunkTransferTimeout bounds one chunk request, so a stalled request
	// is retried (within ChunkRetryDeadline) instead of waited on (0:
	// DefaultChunkTransferTimeout).
	ChunkTransferTimeout time.Duration
	// Retried, if set, is called with each failed attempt the retry policy
	// retries, and the operation it belongs to (a caller's account of retries
	// and their classes). A service answer's status is reachable through the
	// error's HTTPStatusCode (objfile.WithHTTPStatus). It must return quickly.
	Retried func(op string, err error)
}

// NewWriter returns a Writer of the objects of bucket through client, which
// carries the caller's credentials (with a write scope), endpoint and
// transport. Uploads are resumable in chunks of o.ChunkSize; CreateOnly is
// ifGenerationMatch=0, which the service checks when the object is created.
// Content is stored as given: no content-type sniffing, no transcoding.
// Each upload buffers at most one chunk and flushes synchronously on Write
// when full. Abort cancels requests without deleting the resumable session;
// unfinished sessions expire after a week. Session URIs are bearer credentials
// and are removed from request errors.
//
// DeleteIf deletes a specific generation, including an older one retained by
// versioning. If it is missing, a separate metadata read reports
// objfile.ErrObjectChanged when another generation is current, or
// fs.ErrNotExist otherwise. The delete and metadata read are not atomic.
func NewWriter(client *Client, bucket string, o WriteOptions) objfile.Writer {
	o.ChunkSize = ChunkBytes(o.ChunkSize)
	if o.MaxAttempts <= 0 {
		o.MaxAttempts = DefaultMaxAttempts
	}
	if o.ChunkRetryDeadline <= 0 {
		o.ChunkRetryDeadline = defaultChunkRetryDeadline
	}
	if o.ChunkTransferTimeout <= 0 {
		o.ChunkTransferTimeout = DefaultChunkTransferTimeout
	}
	return writer{client: client, bucket: bucket, o: o}
}

type writer struct {
	client *Client
	bucket string
	o      WriteOptions
}

func (w writer) NewWriter(ctx context.Context, name string, c objfile.Condition) (objfile.Upload, error) {
	switch c {
	case objfile.CreateOnly:
	default:
		return nil, fmt.Errorf("objfile/gcs: write %s: unsupported condition %d", name, c)
	}
	uctx, cancel := context.WithCancel(ctx)
	return &upload{
		w:      w,
		name:   name,
		ctx:    uctx,
		cancel: cancel,
		crc:    crc32.New(crc32cTable),
	}, nil
}

// upload is one object's upload, buffering at most one chunk in memory.
// Objects up to ChunkSize bytes are uploaded in a single multipart/related
// request on Close; larger objects initiate a resumable session on the first
// overflow and stream full ChunkSize chunks synchronously on Write.
type upload struct {
	w      writer
	name   string
	ctx    context.Context
	cancel context.CancelFunc

	written   atomic.Int64
	retries   atomic.Int64
	uncertain atomic.Bool

	// wmu serializes Write and Close; Abort never blocks on wmu so it can
	// cancel an in-flight Write immediately.
	wmu        sync.Mutex
	buf        []byte
	crc        hash.Hash32
	sessionURI string
	sentOffset int64
	chunksSent int64
	writeErr   error

	mu      sync.Mutex
	state   int // 0 open, 1 closing or closed, 2 aborted
	receipt objfile.Receipt
	done    bool
}

func (u *upload) closedOrAborted() bool {
	u.mu.Lock()
	s := u.state
	u.mu.Unlock()
	return s != 0
}

func (u *upload) Write(p []byte) (int, error) {
	u.wmu.Lock()
	defer u.wmu.Unlock()
	if u.closedOrAborted() {
		return 0, redact.URLs(fmt.Errorf("objfile/gcs: write %s: upload closed or aborted", u.name))
	}
	if u.writeErr != nil {
		return 0, u.formatWriteError(u.writeErr)
	}
	chunkSize := u.w.o.ChunkSize
	total := 0
	for len(p) > 0 {
		if u.closedOrAborted() {
			return total, redact.URLs(fmt.Errorf("objfile/gcs: write %s: upload closed or aborted", u.name))
		}
		if len(u.buf) == chunkSize {
			if err := u.flushChunk(); err != nil {
				u.writeErr = err
				return total, u.formatWriteError(err)
			}
			u.buf = u.buf[:0]
		}
		space := chunkSize - len(u.buf)
		take := min(len(p), space)
		if len(u.buf)+take > cap(u.buf) && len(u.buf)+take >= 64<<10 {
			nb := make([]byte, len(u.buf), chunkSize)
			copy(nb, u.buf)
			u.buf = nb
		}
		u.buf = append(u.buf, p[:take]...)
		_, _ = u.crc.Write(p[:take])
		u.written.Add(int64(take))
		total += take
		p = p[take:]
	}
	return total, nil
}

func (u *upload) formatWriteError(err error) error {
	// A session start or a middle chunk creates no object: a failed Write is
	// never unresolved. The session's precondition may fail here (ErrExists).
	if status(err) == http.StatusPreconditionFailed {
		err = fmt.Errorf("%w: %w", objfile.ErrExists, err)
	}
	return redact.URLs(&fs.PathError{Op: "write", Path: u.name, Err: err})
}

func (u *upload) Close() error {
	u.mu.Lock()
	if u.state != 0 {
		u.mu.Unlock()
		return redact.URLs(fmt.Errorf("objfile/gcs: write %s: upload already closed or aborted", u.name))
	}
	u.state = 1
	u.mu.Unlock()

	u.wmu.Lock()
	defer u.wmu.Unlock()
	defer u.cancel()

	if u.writeErr != nil {
		return completionError(u.name, u.writeErr, u.uncertain.Load())
	}

	var (
		size, gen int64
		err       error
	)
	if u.sessionURI == "" {
		size, gen, err = u.uploadMultipart()
	} else {
		size, gen, err = u.sendFinalChunk()
	}
	if err == nil {
		switch {
		case gen <= 0:
			err = fmt.Errorf("%w: the service returned no object", objfile.ErrUnresolved)
		case size != u.written.Load():
			err = fmt.Errorf("the service stored %d bytes of %d written", size, u.written.Load())
		default:
			u.mu.Lock()
			u.receipt = objfile.Receipt{Name: u.name, Size: size, Identity: strconv.FormatInt(gen, 10)}
			u.done = true
			u.mu.Unlock()
		}
	}
	if err != nil {
		return completionError(u.name, err, u.uncertain.Load())
	}
	return nil
}

// Abort cancels the upload before Close: any in-flight request is cancelled
// immediately and no object is created, since only Close sends the creation
// request. Unfinished resumable sessions expire on the service.
func (u *upload) Abort() error {
	u.mu.Lock()
	if u.state == 0 {
		u.state = 2
	}
	u.mu.Unlock()
	u.cancel()
	return nil
}

func (u *upload) Receipt() (objfile.Receipt, bool) {
	u.mu.Lock()
	defer u.mu.Unlock()
	return u.receipt, u.done
}

func (u *upload) crc32cBase64() string {
	var b [4]byte
	binary.BigEndian.PutUint32(b[:], u.crc.Sum32())
	return base64.StdEncoding.EncodeToString(b[:])
}

func (u *upload) retryBudgetRemaining() bool {
	limit := int64(u.w.o.MaxAttempts-1) * (1 + u.chunksSent)
	return u.retries.Load() < limit
}

// prepareRetry waits for backoff (within deadline) if retry budget allows, and
// only accounts the retry (incrementing retries, marking uncertain, invoking
// Retried) once the next attempt is actually about to begin.
func (u *upload) prepareRetry(op string, err error, deadline time.Time, bo *backoff) (bool, error) {
	if !u.retryBudgetRemaining() {
		return false, nil
	}
	ok, serr := u.retryWait(deadline, bo)
	if serr != nil || !ok {
		return false, serr
	}
	limit := int64(u.w.o.MaxAttempts-1) * (1 + u.chunksSent)
	if u.retries.Add(1) > limit {
		return false, nil
	}
	u.uncertain.Store(true)
	if u.w.o.Retried != nil {
		u.w.o.Retried(op, redact.URLs(objfile.WithHTTPStatus(err, status(err))))
	}
	return true, nil
}

func (u *upload) canRetryAttempt(err error) bool {
	if u.ctx.Err() != nil {
		return false
	}
	return retryable(u.ctx, err)
}

// retryWait checks whether another attempt can still begin before deadline,
// sleeps for the next backoff interval (stopping early if the backoff itself
// would run past deadline), and re-verifies deadline before returning ok=true.
func (u *upload) retryWait(deadline time.Time, bo *backoff) (bool, error) {
	rem := time.Until(deadline)
	if rem <= 0 {
		return false, nil
	}
	d := bo.next()
	if d >= rem {
		return false, nil
	}
	if err := sleep(u.ctx, d); err != nil {
		return false, err
	}
	if !time.Now().Before(deadline) {
		return false, nil
	}
	return true, nil
}

func (u *upload) flushChunk() error {
	if u.sessionURI == "" {
		if err := u.initiateSession(); err != nil {
			return err
		}
	}
	if err := u.sendMiddleChunk(u.buf); err != nil {
		return err
	}
	u.chunksSent++
	return nil
}

func (u *upload) initiateSession() error {
	metaBytes, err := json.Marshal(struct {
		Name string `json:"name"`
	}{Name: u.name})
	if err != nil {
		return err
	}
	target := u.w.client.uploadObjectURL(u.w.bucket, url.Values{
		"uploadType":        {"resumable"},
		"name":              {u.name},
		"ifGenerationMatch": {"0"},
	})
	deadline := time.Now().Add(u.w.o.ChunkRetryDeadline)
	bo := newBackoff()
	for {
		attemptCtx, cancelAttempt := context.WithTimeout(u.ctx, u.w.o.ChunkTransferTimeout)
		loc, err := u.initiateOnce(attemptCtx, target, metaBytes)
		cancelAttempt()
		if err == nil {
			u.sessionURI = loc
			return nil
		}
		if !u.canRetryAttempt(err) {
			return err
		}
		ok, serr := u.prepareRetry("upload", err, deadline, &bo)
		if serr != nil {
			return serr
		}
		if !ok {
			return err
		}
	}
}

func (u *upload) initiateOnce(ctx context.Context, target *url.URL, metaBytes []byte) (string, error) {
	req, err := u.w.client.newRequest(ctx, http.MethodPost, target, bytes.NewReader(metaBytes))
	if err != nil {
		return "", err
	}
	req.ContentLength = int64(len(metaBytes))
	req.Header.Set("Content-Type", "application/json; charset=UTF-8")
	req.Header.Set("X-Upload-Content-Type", "application/octet-stream")

	res, err := u.w.client.httpClient.Do(req)
	if err != nil {
		return "", err
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusOK && res.StatusCode != http.StatusCreated {
		return "", readHTTPError(res)
	}
	_, _ = io.Copy(io.Discard, io.LimitReader(res.Body, maxErrorBodyBytes))
	loc := res.Header.Get("Location")
	if loc == "" {
		return "", errors.New("gcs: resumable upload initiation returned no Location header")
	}
	parsed, err := target.Parse(loc)
	if err != nil {
		// Do not wrap url.Parse's error: a malformed relative Location lacks
		// "://" and could quote upload_id past redact.URLs.
		return "", errors.New("gcs: invalid resumable session URI")
	}
	if parsed.Scheme != target.Scheme || !strings.EqualFold(parsed.Host, target.Host) {
		return "", errors.New("gcs: resumable session URI points to a different origin")
	}
	return parsed.String(), nil
}

// errRetryableAck marks a 308 response that made no forward progress or had a
// malformed Range header so it consumes the retry budget and backoff.
type errRetryableAck struct{ msg string }

func (e errRetryableAck) Error() string { return e.msg }

func (u *upload) sendMiddleChunk(data []byte) error {
	token := randomHex(16)
	deadline := time.Now().Add(u.w.o.ChunkRetryDeadline)
	bo := newBackoff()
	chunkStart := u.sentOffset
	chunkEnd := chunkStart + int64(len(data))
	off := chunkStart
	for off < chunkEnd {
		slice := data[off-chunkStart:]
		attemptCtx, cancelAttempt := context.WithTimeout(u.ctx, u.w.o.ChunkTransferTimeout)
		committedEnd, err := u.sendMiddleOnce(attemptCtx, off, slice, token)
		cancelAttempt()
		if err == nil {
			switch {
			case committedEnd > chunkEnd:
				return fmt.Errorf("gcs: server committed %d bytes, past chunk end %d", committedEnd, chunkEnd)
			case committedEnd == chunkEnd:
				u.sentOffset = chunkEnd
				return nil
			case committedEnd > off:
				// Server committed a strict prefix of the chunk; advance and send the rest.
				off = committedEnd
				u.sentOffset = off
				token = randomHex(16)
				if !time.Now().Before(deadline) {
					return fmt.Errorf("gcs: resumable chunk stalled at offset %d before deadline", off)
				}
				continue
			default:
				// No forward progress (including a 308 with no Range header):
				// fall through to bounded retry + deadline + backoff.
				err = errRetryableAck{fmt.Sprintf("gcs: server made no progress on resumable chunk at offset %d (committed %d)", off, committedEnd)}
			}
		}
		var ackErr errRetryableAck
		if !errors.As(err, &ackErr) && !u.canRetryAttempt(err) {
			return err
		}
		ok, serr := u.prepareRetry("upload", err, deadline, &bo)
		if serr != nil {
			return serr
		}
		if !ok {
			return err
		}
	}
	u.sentOffset = chunkEnd
	return nil
}

func isResumeIncomplete(res *http.Response) bool {
	return res.StatusCode == http.StatusPermanentRedirect ||
		(res.StatusCode == http.StatusOK && res.Header.Get("X-Http-Status-Code-Override") == "308")
}

// committedOffsetFrom308 interprets a 308 Resume Incomplete response's Range
// header: per GCS protocol, an absent Range header means 0 bytes persisted;
// a malformed Range header is returned as a retryable error rather than
// inferring full commitment.
func committedOffsetFrom308(res *http.Response, offset int64) (int64, error) {
	rng := res.Header.Get("Range")
	if rng == "" {
		if offset > 0 {
			return 0, fmt.Errorf("gcs: server acknowledged 0 bytes, behind chunk offset %d", offset)
		}
		return 0, nil
	}
	committed, ok := parseCommittedRange(rng)
	if !ok {
		return 0, errRetryableAck{fmt.Sprintf("gcs: malformed Range header %q on 308 response", rng)}
	}
	if committed < offset {
		return 0, fmt.Errorf("gcs: server committed %d bytes, behind chunk offset %d", committed, offset)
	}
	return committed, nil
}

func (u *upload) sendMiddleOnce(ctx context.Context, offset int64, chunk []byte, token string) (int64, error) {
	req, err := u.w.client.newRawRequest(ctx, http.MethodPost, u.sessionURI, bytes.NewReader(chunk))
	if err != nil {
		return 0, err
	}
	req.ContentLength = int64(len(chunk))
	req.Header.Set("Content-Type", "application/octet-stream")
	req.Header.Set("X-GUploader-No-308", "yes")
	req.Header.Set("X-Goog-Gcs-Idempotency-Token", token)
	req.Header.Set("Content-Range", fmt.Sprintf("bytes %d-%d/*", offset, offset+int64(len(chunk))-1))

	res, err := u.w.client.httpClient.Do(req)
	if err != nil {
		return 0, err
	}
	defer res.Body.Close()

	if !isResumeIncomplete(res) {
		if res.StatusCode >= 200 && res.StatusCode <= 299 {
			return 0, fmt.Errorf("gcs: unexpected status %d for intermediate resumable chunk", res.StatusCode)
		}
		return 0, readHTTPError(res)
	}
	_, _ = io.Copy(io.Discard, io.LimitReader(res.Body, maxErrorBodyBytes))
	return committedOffsetFrom308(res, offset)
}

// parseCommittedRange parses GCS's 308 "Range: bytes=0-N" header and returns
// the next uncommitted byte offset (N+1).
func parseCommittedRange(v string) (int64, bool) {
	rng, ok := strings.CutPrefix(v, "bytes=")
	if !ok {
		return 0, false
	}
	startStr, endStr, ok := strings.Cut(rng, "-")
	if !ok || startStr != "0" {
		return 0, false
	}
	end, err := strconv.ParseInt(endStr, 10, 64)
	if err != nil || end < 0 {
		return 0, false
	}
	return end + 1, true
}

func (u *upload) sendFinalChunk() (int64, int64, error) {
	total := u.written.Load()
	token := randomHex(16)
	crcHeader := "crc32c=" + u.crc32cBase64()
	deadline := time.Now().Add(u.w.o.ChunkRetryDeadline)
	bo := newBackoff()
	chunkStart := u.sentOffset
	off := chunkStart
	for {
		var slice []byte
		if off < total {
			slice = u.buf[off-chunkStart:]
		}
		attemptCtx, cancelAttempt := context.WithTimeout(u.ctx, u.w.o.ChunkTransferTimeout)
		size, gen, committedEnd, incomplete, err := u.sendFinalOnce(attemptCtx, off, slice, total, crcHeader, token)
		cancelAttempt()
		if err == nil && !incomplete {
			return size, gen, nil
		}
		if err == nil && incomplete {
			switch {
			case committedEnd > total:
				return 0, 0, fmt.Errorf("gcs: server committed %d bytes, past object total %d", committedEnd, total)
			case committedEnd > off:
				off = committedEnd
				u.sentOffset = off
				token = randomHex(16)
				if !time.Now().Before(deadline) {
					return 0, 0, fmt.Errorf("gcs: final resumable chunk stalled at offset %d before deadline", off)
				}
				continue
			default:
				err = errRetryableAck{fmt.Sprintf("gcs: server made no progress on final chunk at offset %d (committed %d)", off, committedEnd)}
			}
		}
		var ackErr errRetryableAck
		if !errors.As(err, &ackErr) && !u.canRetryAttempt(err) {
			return 0, 0, err
		}
		ok, serr := u.prepareRetry("upload", err, deadline, &bo)
		if serr != nil {
			return 0, 0, serr
		}
		if !ok {
			return 0, 0, err
		}
	}
}

func (u *upload) sendFinalOnce(ctx context.Context, offset int64, chunk []byte, total int64, crcHeader, token string) (size, gen, committed int64, incomplete bool, err error) {
	var body io.Reader = http.NoBody
	var cr string
	if len(chunk) > 0 {
		body = bytes.NewReader(chunk)
		cr = fmt.Sprintf("bytes %d-%d/%d", offset, offset+int64(len(chunk))-1, total)
	} else {
		cr = fmt.Sprintf("bytes */%d", total)
	}
	req, err := u.w.client.newRawRequest(ctx, http.MethodPost, u.sessionURI, body)
	if err != nil {
		return 0, 0, 0, false, err
	}
	req.ContentLength = int64(len(chunk))
	req.Header.Set("Content-Type", "application/octet-stream")
	req.Header.Set("X-GUploader-No-308", "yes")
	req.Header.Set("X-Goog-Gcs-Idempotency-Token", token)
	req.Header.Set("Content-Range", cr)
	req.Header.Set("X-Goog-Hash", crcHeader)

	res, err := u.w.client.httpClient.Do(req)
	if err != nil {
		return 0, 0, 0, false, err
	}
	defer res.Body.Close()
	if isResumeIncomplete(res) {
		_, _ = io.Copy(io.Discard, io.LimitReader(res.Body, maxErrorBodyBytes))
		c, cerr := committedOffsetFrom308(res, offset)
		return 0, 0, c, true, cerr
	}
	if res.StatusCode != http.StatusOK && res.StatusCode != http.StatusCreated {
		return 0, 0, 0, false, readHTTPError(res)
	}
	size, gen, err = parseObjectResource(res.Body)
	return size, gen, 0, false, err
}

func (u *upload) uploadMultipart() (int64, int64, error) {
	metaBytes, err := json.Marshal(struct {
		Name        string `json:"name"`
		CRC32C      string `json:"crc32c"`
		ContentType string `json:"contentType"`
	}{
		Name:        u.name,
		CRC32C:      u.crc32cBase64(),
		ContentType: "application/octet-stream",
	})
	if err != nil {
		return 0, 0, err
	}
	boundary := randomHex(30)
	prefix := fmt.Sprintf("--%s\r\nContent-Type: application/json; charset=UTF-8\r\n\r\n%s\r\n--%s\r\nContent-Type: application/octet-stream\r\n\r\n",
		boundary, metaBytes, boundary)
	suffix := fmt.Sprintf("\r\n--%s--\r\n", boundary)
	contentType := "multipart/related; boundary=" + boundary
	contentLen := int64(len(prefix)) + int64(len(u.buf)) + int64(len(suffix))

	target := u.w.client.uploadObjectURL(u.w.bucket, url.Values{
		"uploadType":        {"multipart"},
		"name":              {u.name},
		"ifGenerationMatch": {"0"},
	})
	deadline := time.Now().Add(u.w.o.ChunkRetryDeadline)
	bo := newBackoff()
	for {
		attemptCtx, cancelAttempt := context.WithTimeout(u.ctx, u.w.o.ChunkTransferTimeout)
		body := io.MultiReader(strings.NewReader(prefix), bytes.NewReader(u.buf), strings.NewReader(suffix))
		size, gen, err := u.multipartOnce(attemptCtx, target, contentType, contentLen, body)
		cancelAttempt()
		if err == nil {
			return size, gen, nil
		}
		if !u.canRetryAttempt(err) {
			return 0, 0, err
		}
		ok, serr := u.prepareRetry("upload", err, deadline, &bo)
		if serr != nil {
			return 0, 0, serr
		}
		if !ok {
			return 0, 0, err
		}
	}
}

func (u *upload) multipartOnce(ctx context.Context, target *url.URL, contentType string, contentLen int64, body io.Reader) (int64, int64, error) {
	req, err := u.w.client.newRequest(ctx, http.MethodPost, target, body)
	if err != nil {
		return 0, 0, err
	}
	req.ContentLength = contentLen
	req.Header.Set("Content-Type", contentType)

	res, err := u.w.client.httpClient.Do(req)
	if err != nil {
		return 0, 0, err
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusOK && res.StatusCode != http.StatusCreated {
		return 0, 0, readHTTPError(res)
	}
	return parseObjectResource(res.Body)
}

func randomHex(nBytes int) string {
	b := make([]byte, nBytes)
	_, _ = rand.Read(b)
	return hex.EncodeToString(b)
}

func (w writer) PutIfAbsent(ctx context.Context, name string, data []byte) (objfile.Receipt, error) {
	u, err := w.NewWriter(ctx, name, objfile.CreateOnly)
	if err != nil {
		return objfile.Receipt{}, err
	}
	if _, err := u.Write(data); err != nil {
		_ = u.Abort()
		return objfile.Receipt{}, err
	}
	if err := u.Close(); err != nil {
		return objfile.Receipt{}, err
	}
	r, _ := u.Receipt()
	return r, nil
}

// DeleteIf deletes the named generation with a generation-match precondition.
func (w writer) DeleteIf(ctx context.Context, name, identity string) error {
	return redact.URLs(w.deleteIf(ctx, name, identity))
}

func (w writer) deleteIf(ctx context.Context, name, identity string) error {
	gen, err := strconv.ParseInt(identity, 10, 64)
	if err != nil || gen <= 0 {
		return &fs.PathError{Op: "delete", Path: name, Err: fmt.Errorf("%w: identity %q is not a generation", fs.ErrInvalid, identity)}
	}
	genStr := strconv.FormatInt(gen, 10)
	u := w.client.objectURL(w.bucket, name, url.Values{
		"generation":        {genStr},
		"ifGenerationMatch": {genStr},
	})
	bo := newBackoff()
	for attempt := 1; ; attempt++ {
		err = w.deleteOnce(ctx, u)
		if err == nil {
			return nil
		}
		if !retryable(ctx, err) || attempt >= w.o.MaxAttempts {
			break
		}
		if w.o.Retried != nil {
			w.o.Retried("delete", redact.URLs(objfile.WithHTTPStatus(err, status(err))))
		}
		if serr := sleep(ctx, bo.next()); serr != nil {
			return &fs.PathError{Op: "delete", Path: name, Err: serr}
		}
	}
	switch status(err) {
	case http.StatusNotFound:
		// Gone, or another generation is live: tell them apart.
		if _, pin, aerr := statObject(ctx, w.client, w.bucket, name, w.o.MaxAttempts, w.o.Retried); aerr == nil {
			if liveGen, perr := strconv.ParseInt(pin.Version, 10, 64); perr == nil && liveGen != gen {
				err = fmt.Errorf("%w: generation %d is live, not %d", objfile.ErrObjectChanged, liveGen, gen)
			} else {
				err = fmt.Errorf("%w: %w", fs.ErrNotExist, err)
			}
		} else {
			err = fmt.Errorf("%w: %w", fs.ErrNotExist, err)
		}
	case http.StatusPreconditionFailed:
		err = fmt.Errorf("%w: %w", objfile.ErrObjectChanged, err)
	}
	return &fs.PathError{Op: "delete", Path: name, Err: err}
}

func (w writer) deleteOnce(ctx context.Context, u *url.URL) error {
	req, err := w.client.newRequest(ctx, http.MethodDelete, u, nil)
	if err != nil {
		return err
	}
	res, err := w.client.httpClient.Do(req)
	if err != nil {
		return err
	}
	defer res.Body.Close()
	if res.StatusCode == http.StatusNoContent || res.StatusCode == http.StatusOK {
		_, _ = io.Copy(io.Discard, io.LimitReader(res.Body, maxErrorBodyBytes))
		return nil
	}
	return readHTTPError(res)
}

// completionError classifies a failed completion (the request that creates
// the object): a failed precondition is objfile.ErrExists, including a retry
// after a lost success response; a service answer that refuses the request
// (4xx except 408 and 429) leaves no object, unless an earlier attempt of the
// upload failed ambiguously (uncertain: it was retried), which the refusal
// does not undo; anything else (a transport failure, a timeout, a cancellation
// in flight, a server error, a throttle a proxy may have answered for a request
// still in flight) is objfile.ErrUnresolved. The text is redacted.
func completionError(name string, err error, uncertain bool) error {
	switch code := status(err); {
	case errors.Is(err, objfile.ErrUnresolved):
	case code == http.StatusPreconditionFailed:
		err = fmt.Errorf("%w: %w", objfile.ErrExists, err)
	case code >= 400 && code < 500 && code != http.StatusRequestTimeout && code != http.StatusTooManyRequests && !uncertain:
	default:
		err = fmt.Errorf("%w: %w", objfile.ErrUnresolved, err)
	}
	return redact.URLs(&fs.PathError{Op: "write", Path: name, Err: err})
}
