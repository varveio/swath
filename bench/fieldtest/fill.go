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

	awscredentials "github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/smithy-go"
	smithyhttp "github.com/aws/smithy-go/transport/http"

	"github.com/varveio/swath/internal/plains3"
)

// client is a plain S3 client for t: one attempt a call, at most max requests.
func (t target) client(ctx context.Context, c credentials, max int64) (*plains3.Client, error) {
	return plains3.New(ctx, plains3.Options{Endpoint: t.endpoint, Region: t.region, MaxRequests: max, NoRetries: true,
		Credentials: awscredentials.NewStaticCredentialsProvider(c.id, c.secret, "")})
}

// walk lists the corpus's prefix the plain way.
func (t target) walk(ctx context.Context, client *plains3.Client, c credentials) ([]row, error) {
	entries, err := plains3.Walk{Client: client, Bucket: t.bucket, Owner: c.account, Prefix: t.prefix()}.All(ctx)
	rows := make([]row, len(entries))
	for i, e := range entries {
		rows[i] = row{e.Key, e.Size, e.ETag, e.Class, e.Modified}
	}
	return rows, err
}

// fill writes the target's corpus under an empty revision prefix, reads it
// back with an independent listing and, only when that shows exactly what
// was written, writes the fill record. Whatever it did not expect stops it:
// an answer other than the spec's for a refused key, an accepted one, a
// failure whose write may or may not have landed. What it wrote then stays,
// and the revision is spent. The error is a notBegun if no request was sent.
func fill(ctx context.Context, t target, c credentials, record string, out io.Writer) (err error) {
	var client *plains3.Client
	defer func() {
		if err != nil && (client == nil || client.Sent() == 0) {
			err = notBegun{err}
		}
	}()
	if _, err := os.Stat(record); err == nil {
		return fmt.Errorf("%s exists: revision %s of target %s is filled", record, t.revision, t.name)
	}
	if err := writable(record); err != nil {
		return fmt.Errorf("the fill record could not be written: %w", err)
	}
	accept, refuse := t.objects()
	var bytes int64
	suites := map[string]string{}
	for _, o := range slices.Concat(accept, refuse) {
		bytes += o.size
		suites[o.key] = o.suite
	}
	if bytes > t.caps.fillBytes {
		return fmt.Errorf("the corpus is %d bytes, over the cap of %d", bytes, t.caps.fillBytes)
	}
	ctx, cancel := withTimeCap(ctx, t.caps.fillTime, fmt.Errorf("the fill took longer than %s", t.caps.fillTime))
	defer cancel()
	if client, err = t.client(ctx, c, t.caps.fillRequests); err != nil {
		return err
	}
	// Past the time cap, or after a signal, each request fails with an error
	// of its own: what ended them is the fill's.
	defer func() {
		if ctx.Err() != nil && err != nil && !errors.Is(err, context.Cause(ctx)) {
			err = fmt.Errorf("%w: %w", context.Cause(ctx), err)
		}
	}()
	err = plains3.Walk{Client: client, Bucket: t.bucket, Owner: c.account, Prefix: t.prefix(), MaxKeys: 1}.Each(ctx, func(p plains3.Page) error {
		if len(p.Entries) > 0 {
			return fmt.Errorf("%s/%s already holds %q: a fill stopped there, or its record is lost; %s", t.bucket, t.prefix(), p.Entries[0].Key, t.next())
		}
		return nil // an empty page may be followed by others
	})
	if err != nil {
		return err
	}

	w := filling{t: t, suites: suites, etags: map[string]string{},
		w: plains3.Writer{Client: client, Bucket: t.bucket, Owner: c.account, Class: standard, CreateOnly: true}}
	// The refusals first: they are few, and a store that takes one has spent
	// the revision.
	for _, objects := range [][]object{refuse, accept} {
		if err := w.write(ctx, objects); err != nil {
			requests := fmt.Sprint(client.Sent())
			if over := client.Sent() - t.caps.fillRequests; over > 0 {
				requests += fmt.Sprintf(" (%d past the cap of %d, to abort uploads)", over, t.caps.fillRequests)
			}
			return fmt.Errorf("the fill stopped after %s requests, without a record (%s): %w", requests, t.next(), err)
		}
	}

	want := make([]row, len(accept))
	for i, o := range accept {
		want[i] = row{key: o.key, size: o.size, etag: w.etags[o.key], class: standard}
	}
	got, err := t.walk(ctx, client, c)
	if err != nil {
		return fmt.Errorf("read back, without a record (%s): %w", t.next(), err)
	}
	if d := compare(want, got); d.Count > 0 {
		for _, s := range d.Sample {
			fmt.Fprintln(out, " ", s)
		}
		return fmt.Errorf("the store lists something else than was written, in %d places; %s", d.Count, t.next())
	}
	// A check could not hold a listing to such a row.
	for _, g := range got {
		if g.etag == "" || g.modified.IsZero() {
			return fmt.Errorf("the store lists %q with ETag %q and time %s, and a record needs both; %s", g.key, g.etag, g.modified, t.next())
		}
	}
	h := t.header()
	h.FilledAt, h.Requests, h.Accepted, h.Refused = time.Now().UTC().Truncate(time.Second), client.Sent(), len(accept), len(refuse)
	if err := writeRecord(record, h, got); err != nil {
		return fmt.Errorf("the fill is whole but has no record (%s): %w", t.next(), err)
	}
	fmt.Fprintf(out, "%s: %d objects under %s/%s, %d refused as expected, %d requests; the record is %s\n",
		t.name, len(accept), t.bucket, t.prefix(), len(refuse), client.Sent(), record)
	return nil
}

// notBegun is why a fill sent no request.
type notBegun struct{ error }

func (e notBegun) Unwrap() error { return e.error }

// withTimeCap ends ctx, for the cause why, once limit has passed.
var withTimeCap = func(ctx context.Context, limit time.Duration, why error) (context.Context, context.CancelFunc) {
	return context.WithTimeoutCause(ctx, limit, why)
}

// filling is one fill's writes.
type filling struct {
	t      target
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
	}, f.t.caps.fillWorkers, f.put)
}

// put writes one object and judges the answer. Only a throttle is retried:
// the store says it did nothing. If it did all the same, the retry finds the
// object there (If-None-Match) and that stops the fill.
func (f *filling) put(ctx context.Context, o plains3.Object) error {
	refusal, refused := f.t.refuses[f.suites[o.Key]]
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
		case (status == http.StatusServiceUnavailable || status == http.StatusTooManyRequests) && try < f.t.caps.fillRetries:
			select {
			case <-time.After(f.t.caps.retryWait << try):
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
