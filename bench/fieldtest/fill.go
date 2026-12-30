// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"slices"
	"sync"
	"time"

	"github.com/aws/smithy-go"
	smithyhttp "github.com/aws/smithy-go/transport/http"

	"github.com/varveio/swath/internal/plains3"
)

// client is a plain S3 client for s, which is resolved: one attempt a call, at most max requests.
func (s site) client(ctx context.Context, max int64) (*plains3.Client, error) {
	return plains3.New(ctx, plains3.Options{Endpoint: s.endpoint, Region: s.region, Credentials: s.credentials,
		MaxRequests: max, NoRetries: true})
}

// walk lists the corpus's prefix the plain way.
func (s site) walk(ctx context.Context, client *plains3.Client) ([]row, error) {
	entries, err := plains3.Walk{Client: client, Bucket: s.bucket, Owner: s.owner, Prefix: s.prefix}.All(ctx)
	rows := make([]row, len(entries))
	for i, e := range entries {
		rows[i] = row{e.Key, e.Size, e.ETag, e.Class, e.Modified}
	}
	return rows, err
}

// fill writes the corpus under the site's prefix, which must be empty, reads it
// back with an independent listing and, only when that shows exactly what
// was written, writes the fill record. Whatever it did not expect stops it:
// an answer other than the spec's for a refused key, an accepted one, a
// failure whose write may or may not have landed. What it wrote then stays,
// and the prefix is spent. The caller caps its time (timed). The error is a
// notBegun if no request was sent.
func fill(ctx context.Context, s site, record string, out io.Writer) (err error) {
	var client *plains3.Client
	defer func() {
		if err != nil && (client == nil || client.Sent() == 0) {
			err = notBegun{err}
		}
	}()
	if _, err := os.Stat(record); err == nil {
		return fmt.Errorf("%s exists: a fill writes a record of its own", record)
	}
	if err := writable(record); err != nil {
		return fmt.Errorf("the fill record could not be written: %w", err)
	}
	accept, refuse := s.objects()
	var bytes int64
	suites := map[string]string{}
	for _, o := range slices.Concat(accept, refuse) {
		bytes += o.size
		suites[o.key] = o.suite
	}
	if bytes > s.caps.fillBytes {
		return fmt.Errorf("the corpus is %d bytes, over the cap of %d", bytes, s.caps.fillBytes)
	}
	if client, err = s.client(ctx, s.caps.fillRequests); err != nil {
		return err
	}
	// Past the time cap, or after a signal, each request fails with an error
	// of its own: what ended them is the fill's.
	defer func() {
		if ctx.Err() != nil && err != nil && !errors.Is(err, context.Cause(ctx)) {
			err = fmt.Errorf("%w: %w", context.Cause(ctx), err)
		}
	}()
	err = plains3.Walk{Client: client, Bucket: s.bucket, Owner: s.owner, Prefix: s.prefix, MaxKeys: 1}.Each(ctx, func(p plains3.Page) error {
		if len(p.Entries) > 0 {
			return fmt.Errorf("%s already holds %q; %s", s.source(), p.Entries[0].Key, s.spent())
		}
		return nil // an empty page may be followed by others
	})
	if err != nil {
		return err
	}

	w := filling{site: s, suites: suites, etags: map[string]string{},
		w: plains3.Writer{Client: client, Bucket: s.bucket, Owner: s.owner, Class: standard, CreateOnly: true}}
	// The refusals first: they are few, and a store that takes one has spent
	// the prefix.
	for _, objects := range [][]object{refuse, accept} {
		if err := w.write(ctx, objects); err != nil {
			requests := fmt.Sprint(client.Sent())
			if over := client.Sent() - s.caps.fillRequests; over > 0 {
				requests += fmt.Sprintf(" (%d past the cap of %d, to abort uploads)", over, s.caps.fillRequests)
			}
			return fmt.Errorf("the fill stopped after %s requests, without a record (%s): %w", requests, s.spent(), err)
		}
	}

	want := make([]row, len(accept))
	for i, o := range accept {
		want[i] = row{key: o.key, size: o.size, etag: w.etags[o.key], class: standard}
	}
	got, err := s.walk(ctx, client)
	if err != nil {
		return fmt.Errorf("read back, without a record (%s): %w", s.spent(), err)
	}
	if d := compare(want, got); d.Count > 0 {
		for _, line := range d.Sample {
			fmt.Fprintln(out, " ", line)
		}
		return fmt.Errorf("the store lists something else than was written, in %d places; %s", d.Count, s.spent())
	}
	// A check could not hold a listing to such a row.
	for _, g := range got {
		if g.etag == "" || g.modified.IsZero() {
			return fmt.Errorf("the store lists %q with ETag %q and time %s, and a record needs both; %s", g.key, g.etag, g.modified, s.spent())
		}
	}
	h := s.header()
	h.FilledAt, h.Requests, h.Accepted, h.Refused = time.Now().UTC().Truncate(time.Second), client.Sent(), len(accept), len(refuse)
	if err := writeRecord(record, h, got); err != nil {
		return fmt.Errorf("the fill is whole but has no record (%s): %w", s.spent(), err)
	}
	fmt.Fprintf(out, "%s: %d objects, %d refused as expected, %d requests; the record is %s\n",
		s.source(), len(accept), len(refuse), client.Sent(), record)
	return nil
}

// notBegun is why a fill sent no request.
type notBegun struct{ error }

func (e notBegun) Unwrap() error { return e.error }

// timed is ctx with the time cap of a fill or a check of s, which holds from
// before the credentials are looked for.
func (s site) timed(ctx context.Context, command string) (context.Context, context.CancelFunc) {
	limit := s.caps.checkTime
	if command == "fill" {
		limit = s.caps.fillTime
	}
	return withTimeCap(ctx, limit, fmt.Errorf("the %s took longer than %s", command, limit))
}

// withTimeCap ends ctx, for the cause why, once limit has passed.
var withTimeCap = func(ctx context.Context, limit time.Duration, why error) (context.Context, context.CancelFunc) {
	return context.WithTimeoutCause(ctx, limit, why)
}

// filling is one fill's writes.
type filling struct {
	site   site
	w      plains3.Writer
	suites map[string]string // each key's
	mu     sync.Mutex
	etags  map[string]string // of the accepted objects, as the store answered each write
}

func (f *filling) write(ctx context.Context, objects []object) error {
	return plains3.Fill(ctx, func(yield func(plains3.Object) bool) {
		for _, o := range objects {
			if !yield(o.write()) {
				return
			}
		}
	}, f.site.caps.fillWorkers, f.put)
}

// put writes one object and judges the answer. Only a throttle is retried:
// the store says it did nothing. If it did all the same, the retry finds the
// object there (If-None-Match) and that stops the fill.
func (f *filling) put(ctx context.Context, o plains3.Object) error {
	refusal, refused := f.site.refuses[f.suites[o.Key]]
	for try := 0; ; try++ {
		etag, err := f.w.Put(ctx, o)
		if err == nil {
			if refused {
				return fmt.Errorf("the store accepted %q, which it was to %s", o.Key, refusal)
			}
			f.mu.Lock()
			f.etags[o.Key] = etag
			f.mu.Unlock()
			return nil
		}
		// An upload left in the bucket (plains3.UnabortedUpload) shows neither
		// status nor code, so whatever began it, it is fatal below.
		status, code := answer(err)
		switch {
		case refused && status == refusal.status && code == refusal.code:
			return nil
		case (status == http.StatusServiceUnavailable || status == http.StatusTooManyRequests) && try < f.site.caps.fillRetries:
			select {
			case <-time.After(f.site.caps.retryWait << try):
			case <-ctx.Done():
				return context.Cause(ctx)
			}
		case refused:
			return fmt.Errorf("%q was to %s: %w", o.Key, refusal, err)
		default:
			return fmt.Errorf("write %q: %w", o.Key, err)
		}
	}
}

// answer is the status and code of the store's error answer; zero when it
// gave none, and whether the write landed is then unknown.
func answer(err error) (status int, code string) {
	var re *smithyhttp.ResponseError
	if errors.As(err, &re) {
		status = re.HTTPStatusCode()
	}
	var api smithy.APIError
	if errors.As(err, &api) {
		code = api.ErrorCode()
	}
	return status, code
}
