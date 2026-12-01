// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package gcs

import (
	"context"
	"errors"
	"io"
	"math/rand/v2"
	"net"
	"net/http"
	"net/url"
	"strings"
	"syscall"
	"time"
)

// retryable reports whether err is a transient failure that may be retried
// while caller context ctx is still active, matching cloud.google.com/go/storage's
// ShouldRetry policy plus Windows connection-reset error numbers via connReset:
// HTTP 408, 429, 5xx; unexpected EOF; closed network connections; attempt-level
// transport timeouts (including http.Transport ResponseHeaderTimeout, which
// satisfies context.DeadlineExceeded even when ctx is still alive); temporary
// DNS errors; and socket/transport connection resets, broken pipes, refusals,
// or EOF wrapped in a net/url error. Caller context cancellation or expiration
// is never retried.
func retryable(ctx context.Context, err error) bool {
	if err == nil {
		return false
	}
	if ctx != nil && ctx.Err() != nil {
		return false
	}
	if errors.Is(err, context.Canceled) {
		return false
	}
	if code := status(err); code != 0 {
		return code == http.StatusRequestTimeout ||
			code == http.StatusTooManyRequests ||
			(code >= 500 && code < 600)
	}
	if errors.Is(err, io.ErrUnexpectedEOF) || errors.Is(err, net.ErrClosed) {
		return true
	}
	var ne net.Error
	if errors.As(err, &ne) && ne.Timeout() {
		return true
	}
	if errors.Is(err, context.DeadlineExceeded) {
		// Caller ctx is still active (checked above), so this deadline came
		// from an attempt-level transport timeout (e.g. ResponseHeaderTimeout).
		return true
	}
	var dnsErr *net.DNSError
	if errors.As(err, &dnsErr) && dnsErr.IsTemporary {
		return true
	}
	var tempErr interface{ Temporary() bool }
	if errors.As(err, &tempErr) && tempErr.Temporary() {
		// Transient credential errors (e.g. cloud.google.com/go/auth *auth.Error
		// on a 503 token endpoint) implement Temporary() == true.
		return true
	}
	if connReset(err) ||
		errors.Is(err, syscall.ECONNRESET) ||
		errors.Is(err, syscall.ECONNABORTED) ||
		errors.Is(err, syscall.EPIPE) {
		return true
	}
	var opErr *net.OpError
	var urlErr *url.Error
	if errors.As(err, &opErr) || errors.As(err, &urlErr) {
		if errors.Is(err, io.EOF) {
			return true
		}
		msg := err.Error()
		for _, sub := range []string{
			"connection refused",
			"connection reset",
			"broken pipe",
			"client connection lost",
			"server closed idle connection",
			"use of closed network connection",
		} {
			if strings.Contains(msg, sub) {
				return true
			}
		}
	}
	if strings.Contains(err.Error(), "connection reset") {
		return true
	}
	return false
}

// backoff computes full-jitter exponential backoff delays.
type backoff struct {
	base time.Duration
	max  time.Duration
	n    int
}

func newBackoff() backoff {
	return backoff{
		base: 50 * time.Millisecond,
		max:  32 * time.Second,
	}
}

func (b *backoff) next() time.Duration {
	ceil := b.base
	for range b.n {
		if ceil >= b.max/2 {
			ceil = b.max
			break
		}
		ceil *= 2
	}
	b.n++
	if ceil <= 0 {
		return 0
	}
	return time.Duration(rand.Int64N(int64(ceil) + 1))
}

func sleep(ctx context.Context, d time.Duration) error {
	if d <= 0 {
		return ctx.Err()
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}
