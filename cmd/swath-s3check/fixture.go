// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"time"
)

// fixtureRefused is a check that cannot be judged because the store
// refused fixture keys it needs: a capability difference (key-charset
// says which keys), not a deviation, and no evidence either way.
type fixtureRefused struct{ keys []string }

func (e *fixtureRefused) Error() string {
	return fmt.Sprintf("the store refuses fixture keys the check needs: %s", strings.Join(e.keys, "; "))
}

// notJudged is a check whose answers say nothing either way (the store
// answers its probe with a server error): skipped, with why, and no error
// of the run.
type notJudged struct{ why string }

func (e *notJudged) Error() string { return "not judged, " + e.why }

// plant writes objects under the check's prefix (names relative to it),
// each body as given, backing off while the store throttles or fails, and
// returns the absolute keys stored, in byte order. The store refusing a
// key (a 4xx that is not about the caller, or a server error backing off
// did not end) is recorded in the result's Refused; unless optional says
// the check can do without it, the check is then skipped
// (fixtureRefused). Any other failure (throttling that does not end, an
// answer lost, credentials refused) is an error: an empty fixture proves
// nothing.
func (t *checkRun) plant(objs map[string]string, optional func(name string) bool) ([]string, error) {
	names := make([]string, 0, len(objs))
	for n := range objs {
		names = append(names, n)
	}
	slices.Sort(names)
	switch t.phase {
	case fixtureOnly:
		keys := make([]string, len(names))
		for i, n := range names {
			keys[i] = t.key(n)
		}
		t.collect(keys...)
		return nil, errPlanted
	case readOnly:
		return t.held(names, optional)
	}
	var stored []string
	var missing []string
	for _, n := range names {
		k := t.key(n)
		resp, err := t.putPatiently(t.bucket, k, []byte(objs[n]))
		if t.probing && optional != nil && optional(n) && t.ctx.Err() == nil && (err != nil || !acked(resp) && (resp.Status/100 != 4 || throttled(resp) || denied(resp))) {
			t.unjudge(k, err, resp)
			continue
		}
		switch {
		case err != nil:
			return nil, err
		case acked(resp):
			stored = append(stored, k)
		case slowedDown(resp):
			return nil, fmt.Errorf("planting %q: still throttled (%d %s) after backing off %s", n, resp.Status, errorCode(resp.Body), t.patience.limit)
		case refuses(resp):
			why := fmt.Sprintf("%s: %d %s", quoteKey(n), resp.Status, errorCode(resp.Body))
			t.res.Refused = append(t.res.Refused, why)
			t.refusals = append(t.refusals, t.latest()...)
			if optional == nil || !optional(n) {
				missing = append(missing, why)
			}
		default:
			return nil, fmt.Errorf("planting %q: %d %s", n, resp.Status, errorCode(resp.Body))
		}
	}
	if len(missing) > 0 {
		return nil, &fixtureRefused{missing}
	}
	if t.phase == plantOnly {
		return stored, errPlanted
	}
	return stored, nil
}

// unjudge records that a probe's write of k got no usable answer.
func (t *checkRun) unjudge(k string, err error, resp *response) {
	if t.unjudged == nil {
		t.unjudged = map[string]failedProbe{}
	}
	if err != nil {
		t.unjudged[k] = failedProbe{why: err.Error(), exchanges: t.latest()}
	} else {
		// Throttling that did not end is the run's, whatever its status.
		t.unjudged[k] = failedProbe{fmt.Sprintf("%d %s", resp.Status, errorCode(resp.Body)), resp.Status/100 == 5 && !slowedDown(resp), t.latest()}
	}
}

// held is plant for a store that already holds the fixture (fixture judge):
// the keys the fixture plant run's journal says were stored, or, with no
// journal, every name; a name not stored counts as refused.
func (t *checkRun) held(names []string, optional func(name string) bool) ([]string, error) {
	var keys, missing []string
	for _, n := range names {
		k := t.key(n)
		if t.stored == nil || t.stored[k] {
			keys = append(keys, k)
			continue
		}
		why := fmt.Sprintf("%s: not stored by the fixture plant run", quoteKey(n))
		t.res.Refused = append(t.res.Refused, why)
		if optional == nil || !optional(n) {
			missing = append(missing, why)
		}
	}
	if len(missing) > 0 {
		return nil, &fixtureRefused{missing}
	}
	return keys, nil
}

// backoff is how a request is sent again while the store throttles it or
// fails: after waits doubling from first, until the next wait would reach
// limit. try is what one try is allowed on average, for a time budget
// sized from it (0: none).
type backoff struct{ first, limit, try time.Duration }

// The run's two backoffs. patience is a fixture write's: 10 tries, with
// waits of 0.1 s doubling to 25.6 s between them (51.1 s in all), since a
// fixture the store does not hold proves nothing. cleanupPatience is a
// cleanup request's: 5 tries, with waits of 0.25 s doubling to 2 s (3.75 s
// in all), since what the cleanup cannot delete is better named, with the
// store's answer, than waited on: the cleanup command finishes it. Tests
// give their runs shorter ones.
var (
	patience        = backoff{first: 100 * time.Millisecond, limit: 30 * time.Second}
	cleanupPatience = backoff{first: 250 * time.Millisecond, limit: 4 * time.Second, try: 2 * time.Second}
)

// tries is how many times b sends a request that keeps failing.
func (b backoff) tries() int {
	n := 1
	for wait := b.first; wait > 0 && wait < b.limit; wait *= 2 {
		n++
	}
	return n
}

// budget is how long n requests sent as b allows may take, each try taking
// b.try; 0 when b sets no try.
func (b backoff) budget(n int) time.Duration {
	if b.try <= 0 {
		return 0
	}
	waits := time.Duration(0)
	for wait := b.first; wait > 0 && wait < b.limit; wait *= 2 {
		waits += wait
	}
	return time.Duration(n) * (waits + time.Duration(b.tries())*b.try)
}

// retry sends with send again while the answer is transient (throttling,
// or a server error other than 501) and the backoff lasts, and returns the
// last answer as it is, also when ctx ends the wait before the next try. A
// transport error is transient only for an idempotent request: a write
// whose answer was lost may have been done.
func (b backoff) retry(ctx context.Context, idempotent bool, send func() (*response, error)) (*response, error) {
	for wait := b.first; ; wait *= 2 {
		resp, err := send()
		transient := err == nil && (throttled(resp) || resp.Status/100 == 5 && resp.Status != http.StatusNotImplemented) ||
			err != nil && idempotent && ctx.Err() == nil
		if !transient || wait <= 0 || wait >= b.limit || sleep(ctx, wait) != nil {
			return resp, err
		}
	}
}

// putPatiently puts an object, waiting out throttling.
func (t *checkRun) putPatiently(s *store, key string, body []byte) (*response, error) {
	return t.patiently(func() (*response, error) { return t.put(s, key, body, nil) })
}

// patiently sends a write again while the store throttles it or answers
// with a server error, as the run's patience allows; the last answer is
// returned as it is.
func (t *checkRun) patiently(write func() (*response, error)) (*response, error) {
	return t.patience.retry(t.ctx, false, write)
}

// plantKeys plants empty objects at names, every one needed.
func (t *checkRun) plantKeys(names ...string) ([]string, error) {
	return t.plant(empty(names), nil)
}

// plantSome plants empty objects at names; those optional picks may be
// refused.
func (t *checkRun) plantSome(optional func(name string) bool, names ...string) ([]string, error) {
	return t.plant(empty(names), optional)
}

func empty(names []string) map[string]string {
	objs := make(map[string]string, len(names))
	for _, n := range names {
		objs[n] = ""
	}
	return objs
}

func sleep(ctx context.Context, d time.Duration) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(d):
		return nil
	}
}
