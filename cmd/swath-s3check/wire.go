// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	v4 "github.com/aws/aws-sdk-go-v2/aws/signer/v4"
)

// maxBody bounds a response body the store sends.
const maxBody = 16 << 20

// httpClient sends each request once, follows no redirect (an answer
// elsewhere is not the store's), and gives up after timeout.
func httpClient(timeout time.Duration) *http.Client {
	tr := http.DefaultTransport.(*http.Transport).Clone()
	tr.MaxIdleConnsPerHost = 2 * cleanupWorkers // the cleanup's workers keep their connections
	return &http.Client{
		Transport:     tr,
		Timeout:       timeout,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
}

// store sends signed S3 requests to one bucket and returns the answers as
// sent: no retries, no decoding beyond what a check asks for.
type store struct {
	name        string // bucketStore or versionsStore, as the journal names it
	http        *http.Client
	signer      *v4.Signer
	creds       aws.CredentialsProvider // nil: unsigned
	endpoint    *url.URL
	region      string
	bucket      string
	virtualHost bool
	secrets     *signingSecrets // what it signs with, for the scrubber; nil: not tracked
	// sent is how many requests it has sent, answered or not, counted
	// atomically: the cleanup's workers send at once. A plain integer, so a
	// store can be copied before it sends.
	sent int64
}

// sentBy is how many requests the stores have sent; a nil store has sent
// none.
func sentBy(stores ...*store) int {
	n := 0
	for _, s := range stores {
		if s != nil {
			n += int(atomic.LoadInt64(&s.sent))
		}
	}
	return n
}

// signingSecrets is what a run has signed with and must scrub from what
// it records: every access key id, secret key and session token. A provider of
// temporary credentials may renew them, and the new ones mid-run.
type signingSecrets struct {
	mu     sync.Mutex
	values []string
}

func secretsOf(values ...string) *signingSecrets { return &signingSecrets{values: values} }

func (k *signingSecrets) add(v string) {
	k.mu.Lock()
	defer k.mu.Unlock()
	if v != "" && !slices.Contains(k.values, v) {
		k.values = append(k.values, v)
	}
}

func (k *signingSecrets) list() []string {
	k.mu.Lock()
	defer k.mu.Unlock()
	return slices.Clone(k.values)
}

// identity is where the store is: endpoint and bucket, as a journal binds it.
func (s *store) identity() string {
	addressing := "path-style"
	if s.virtualHost {
		addressing = "virtual-host"
	}
	return fmt.Sprintf("%s://%s%s bucket %s %s", s.endpoint.Scheme, s.endpoint.Host, strings.TrimSuffix(s.endpoint.Path, "/"), s.bucket, addressing)
}

// request is one S3 call on the store's bucket: Key "" is the bucket itself.
// Query holds the parameters in the order given; a value may hold any bytes.
type request struct {
	Method string
	Key    string
	Query  [][2]string
	Header http.Header
	Body   []byte
}

// response is the store's answer, its body kept whole.
type response struct {
	Status int
	Header http.Header
	Body   []byte
}

// escape percent-encodes every byte of s but the unreserved ones and, in a
// path, '/': S3's canonical form, sent exactly as signed.
func escape(s string, path bool) string {
	var b strings.Builder
	for i := 0; i < len(s); i++ {
		c := s[i]
		if 'A' <= c && c <= 'Z' || 'a' <= c && c <= 'z' || '0' <= c && c <= '9' || strings.IndexByte("-._~", c) >= 0 || path && c == '/' {
			b.WriteByte(c)
			continue
		}
		fmt.Fprintf(&b, "%%%02X", c)
	}
	return b.String()
}

// url is r's address: path-style /bucket/key, or bucket.host/key.
func (s *store) url(r *request) *url.URL {
	u := *s.endpoint
	path := strings.TrimSuffix(u.Path, "/")
	if s.virtualHost {
		u.Host = s.bucket + "." + u.Host
	} else {
		path += "/" + s.bucket
	}
	if r.Key != "" || !s.virtualHost {
		path += "/" + r.Key
	}
	u.Path, u.RawPath = path, escape(path, true)
	// Each parameter is escaped as SigV4 escapes it. The signer rewrites a
	// signed request's query in its canonical order, sorted by name, so
	// that is the order it is sent in; an unsigned one is sent in this.
	q := make([]string, len(r.Query))
	for i, p := range r.Query {
		q[i] = escape(p[0], false) + "=" + escape(p[1], false)
	}
	u.RawQuery = strings.Join(q, "&")
	return &u
}

// send signs and sends r once.
func (s *store) send(ctx context.Context, r *request) (*response, error) {
	atomic.AddInt64(&s.sent, 1)
	u := s.url(r)
	req, err := http.NewRequestWithContext(ctx, r.Method, u.String(), bytes.NewReader(r.Body))
	if err != nil {
		return nil, err
	}
	req.URL = u // keep RawPath and the escaping: parsing the string again could fold them
	for k, v := range r.Header {
		req.Header[k] = slices.Clone(v)
	}
	req.ContentLength = int64(len(r.Body))
	if s.creds != nil { // nil: --anonymous, sent unsigned
		sum := sha256.Sum256(r.Body)
		hash := hex.EncodeToString(sum[:])
		req.Header.Set("X-Amz-Content-Sha256", hash)
		creds, err := s.creds.Retrieve(ctx)
		if err != nil {
			return nil, fmt.Errorf("credentials: %w", err)
		}
		if s.secrets != nil {
			s.secrets.add(creds.AccessKeyID) // before the answer is recorded: it may echo them
			s.secrets.add(creds.SecretAccessKey)
			s.secrets.add(creds.SessionToken)
		}
		if err := s.signer.SignHTTP(ctx, creds, req, hash, "s3", s.region, time.Now()); err != nil {
			return nil, err
		}
	}
	resp, err := s.http.Do(req)
	if err != nil {
		// Go's client names the URL, query and all, percent-encoded: a
		// token or marker there escapes the scrubber's match of raw text.
		var ue *url.Error
		if errors.As(err, &ue) {
			ue.URL = "(the URL left out)"
		}
		return nil, err
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(io.LimitReader(resp.Body, maxBody+1))
	if err != nil {
		return nil, err
	}
	if len(body) > maxBody {
		return nil, fmt.Errorf("a response body over %d bytes", maxBody)
	}
	return &response{Status: resp.StatusCode, Header: resp.Header, Body: body}, nil
}

// acked reports whether a write's answer says it was done: a 2xx with no
// <Error> body (S3 may answer 200 and an error).
func acked(r *response) bool { return r.Status/100 == 2 && errorCode(r.Body) == "" }

// operational reports whether a status and error code are about the
// request rather than what it asked: the store throttling, or refusing the
// caller. Such an answer is an error of the run, never a check's verdict.
func operational(status int, code string) bool {
	return status == http.StatusServiceUnavailable || status == http.StatusTooManyRequests || code == "SlowDown" || deniedCode(status, code)
}

// throttled reports whether an answer asks the client to slow down.
func throttled(r *response) bool {
	return r.Status == http.StatusServiceUnavailable || r.Status == http.StatusTooManyRequests || errorCode(r.Body) == "SlowDown"
}

// slowedDown reports whether an answer names throttling (429, or the
// SlowDown code), not a 503 alone: a store may answer 503 to a key it
// cannot take, however long the client backs off.
func slowedDown(r *response) bool {
	return r.Status == http.StatusTooManyRequests || errorCode(r.Body) == "SlowDown"
}

// refuses reports whether a write's answer, once the writer has backed
// off, is the store refusing the key itself: a 4xx that is not about the
// caller, or a server error that backing off did not end. Throttling and
// refused credentials are the run's, not the key's.
func refuses(r *response) bool {
	return !slowedDown(r) && (r.Status/100 == 4 && !denied(r) || r.Status/100 == 5)
}

// denied reports whether an answer refuses the caller rather than the
// request: credentials that may not write, or are not valid.
func denied(r *response) bool { return deniedCode(r.Status, errorCode(r.Body)) }

func deniedCode(status int, code string) bool {
	switch code {
	case "AccessDenied", "InvalidAccessKeyId", "ExpiredToken", "InvalidToken", "AllAccessDisabled", "AccountProblem":
		return true
	}
	return status == http.StatusUnauthorized
}
