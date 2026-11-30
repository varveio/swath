// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"fmt"
	"net/http"
	"strings"
)

func checkConditionalPut(t *checkRun) error {
	k, absent := t.key("c"), t.key("absent")
	first, err := t.put(t.bucket, k, []byte("1"), http.Header{"If-None-Match": {"*"}})
	if err != nil {
		return err
	}
	// S3 answers 200: the key is new, the check's prefix fresh. A refusal
	// is the store's (the rule is documented, so a stop, not a difference
	// in capability): unless it is about the run (throttling, the caller
	// refused) or a server error, which says nothing of conditional writes.
	switch code := errorCode(first.Body); {
	case acked(first):
	case operational(first.Status, code), first.Status/100 == 5 && first.Status != http.StatusNotImplemented:
		return fmt.Errorf("If-None-Match: * on a new key: %d %s", first.Status, code)
	case first.Status == http.StatusNotImplemented || code == "NotImplemented":
		t.deviate(stop, "conditional writes are not supported: If-None-Match: * on a new key answers %d %s", first.Status, code)
		return nil
	default:
		t.deviate(stop, "If-None-Match: * on a new key: %d %s, S3 answers 200", first.Status, code)
		return nil
	}
	// Each write is judged by what the store did, read back, as well as by
	// the status it answered: a store may answer 412 and write, or 200 and
	// not store.
	cur, err := t.get(t.bucket, k)
	if err != nil {
		return err
	}
	if cur.Status != http.StatusOK || string(cur.Body) != "1" {
		return fmt.Errorf("reading back the first write: %d %q", cur.Status, cur.Body)
	}
	body, etag := "1", cur.Header.Get("ETag") // the current object's
	// Each conditional PUT, and the status S3 answers it with.
	for _, p := range []struct {
		what   string
		key    string
		header http.Header
		want   int
	}{
		{"If-None-Match: * on an existing key", k, http.Header{"If-None-Match": {"*"}}, http.StatusPreconditionFailed},
		{"If-Match with a wrong ETag", k, http.Header{"If-Match": {`"00000000000000000000000000000000"`}}, http.StatusPreconditionFailed},
		{"If-Match with the ETag", k, nil, http.StatusOK},
		{"If-Match on a missing key", absent, http.Header{"If-Match": {`"00000000000000000000000000000000"`}}, http.StatusNotFound},
	} {
		h := p.header
		if h == nil {
			h = http.Header{"If-Match": {etag}}
		}
		mark := t.mark()
		resp, err := t.put(t.bucket, p.key, []byte(p.what), h)
		if err != nil {
			return err
		}
		if operational(resp.Status, errorCode(resp.Body)) {
			return fmt.Errorf("%s: %d %s", p.what, resp.Status, errorCode(resp.Body))
		}
		got, err := t.get(t.bucket, p.key)
		if err == nil && got.Status != http.StatusOK && got.Status != http.StatusNotFound {
			err = fmt.Errorf("reading back after %s: %d %s", p.what, got.Status, errorCode(got.Body))
		}
		if err != nil {
			if p.key == absent || !acked(resp) {
				// What the write did is not known: the journal may record it
				// refused, while it made a version (on a versioned bucket,
				// existing key or not), so an intent with no outcome sends
				// the cleanup to recover the key.
				if jerr := t.j.add(entry{Store: t.bucket.name, Op: opPut, Key: p.key}); jerr != nil {
					return jerr
				}
			}
			return err
		}
		stored := got.Status == http.StatusOK && string(got.Body) == p.what
		changed := p.key == k && (got.Status != http.StatusOK || string(got.Body) != body) || p.key == absent && got.Status != http.StatusNotFound
		if changed && !acked(resp) {
			// Written while refused: the journal records the write as
			// refused, and on a versioned bucket it made a version the
			// journal has no id for. An intent with no outcome sends the
			// cleanup to recover the key.
			if err := t.j.add(entry{Store: t.bucket.name, Op: opPut, Key: p.key}); err != nil {
				return err
			}
		}
		// What S3 answers, and what reading the key back then shows.
		expected := []string{fmt.Sprintf("PUT: %d %s", p.want, http.StatusText(p.want))}
		switch {
		case p.want/100 == 2:
			expected = append(expected, fmt.Sprintf("GET: 200 %q (the write)", p.what))
		case p.key == absent:
			expected = append(expected, "GET: 404 (nothing written)")
		default:
			expected = append(expected, fmt.Sprintf("GET: 200 %q (unchanged)", body))
		}
		found := func(sev severity, format string, args ...any) {
			t.find(finding{Severity: sev, Text: fmt.Sprintf(format, args...), Exchanges: t.since(mark), Expected: expected,
				Actual: []string{strings.TrimSpace(fmt.Sprintf("PUT: %d %s", resp.Status, errorCode(resp.Body))), fmt.Sprintf("GET: %d %q", got.Status, clipBody(got.Body))}}, nil)
		}
		switch {
		case resp.Status == p.want && p.want/100 == 2 && !stored:
			found(silent, "%s: answered %d, but GET returns %d %q, not the write", p.what, resp.Status, got.Status, clipBody(got.Body))
		case resp.Status == p.want && p.want/100 != 2 && changed:
			found(silent, "%s: answered %d, S3's answer, but the object changed: GET returns %d %q", p.what, resp.Status, got.Status, clipBody(got.Body))
		case resp.Status == p.want:
		case acked(resp) && stored:
			found(silent, "%s: written (%d, read back), S3 answers %d", p.what, resp.Status, p.want)
		case acked(resp):
			found(silent, "%s: answered %d but not stored (GET %d %q), S3 answers %d", p.what, resp.Status, got.Status, clipBody(got.Body), p.want)
		case resp.Status/100 == 5 && resp.Status != http.StatusNotImplemented:
			return fmt.Errorf("%s: %d %s", p.what, resp.Status, errorCode(resp.Body))
		case changed:
			found(silent, "%s: %d %s, S3 answers %d, and the object changed: GET returns %d %q", p.what, resp.Status, errorCode(resp.Body), p.want, got.Status, clipBody(got.Body))
		default:
			found(stop, "%s: %d %s, S3 answers %d", p.what, resp.Status, errorCode(resp.Body), p.want)
		}
		if p.key == k && got.Status == http.StatusOK {
			body, etag = string(got.Body), got.Header.Get("ETag")
		}
	}
	return nil
}

// clipBody is a body as a finding quotes it: its first bytes.
func clipBody(b []byte) string {
	if len(b) > 40 {
		return string(b[:40]) + "…"
	}
	return string(b)
}
