// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package s3

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"unicode/utf8"

	"github.com/varveio/swath/internal/source"
	"github.com/varveio/swath/internal/source/s3/client"
)

// tokenCheck guards the continuation tokens of pages that end on an entry
// XML cannot carry (tokenRisk). A store that writes the page's last key into
// NextContinuationToken as text has to change such a key to put it in XML,
// and then resumes from bytes that are not the key: Tigris replaces each
// such character with U+FFFD, skipping, without any sign on the pages, every
// key between the real key and the changed one (or sending the key again).
// An opaque token, as AWS's, is unaffected, and nothing in a page can tell
// the two apart.
//
// So after such a page the check lists once more from start-after the
// entry's longest prefix S3 takes as a bound (AcceptBound refuses control
// characters), finds the first entry after it, and requires the token's
// page to begin there. A page that differs is a protocol violation: the
// listing stops rather than miss keys. The keys checked are rare, so the
// cost is one request on rare pages; a correct store answers the same either
// way.
type tokenCheck struct {
	mu   sync.Mutex
	want map[string]next // by the token whose page is checked

	pages, requests, unverified, repaired atomic.Int64
}

// next is where the page after a token must begin: at key, or nowhere
// (end) when no entry follows.
type next struct {
	after, key string // after: the entry the page ended on
	end        bool
}

// tokenCheckPages bounds the start-after listing that finds the next entry:
// past this many pages of entries between the bound and the entry, the
// token is not checked (tokenCheck.unverified).
const tokenCheckPages = 4

// tokenRisk reports whether XML 1.0 cannot carry s unchanged as text: a C0
// control other than tab and newline (carriage return included, which XML
// parsing turns into a newline), U+FFFE, U+FFFF, or invalid UTF-8.
func tokenRisk(s string) bool {
	for i := 0; i < len(s); {
		r, n := utf8.DecodeRuneInString(s[i:])
		switch {
		case r == utf8.RuneError && n == 1, r < 0x20 && r != '\t' && r != '\n', r == 0xFFFE, r == 0xFFFF:
			return true
		}
		i += n
	}
	return false
}

// textToken sets a truncated page's continuation token back to the entry
// it stands for: when the page ends on an entry XML cannot carry
// (tokenRisk) and the token is exactly that entry in its XML text form
// (xmlTextForm), the store writes the page's last entry into the token as
// text, and resumes from the changed bytes. versitygw 1.11 (POSIX backend)
// does, as Tigris does: from U+FFFD in place of a control character it
// skipped every key left in a folder, 5,000 of 6,000, which the check could
// not verify (its own listing ends on such keys); from the key itself it
// resumed exactly (measured 2026-11-29). The check still runs on the page
// after it. A token that is not that text form is the store's own and is
// sent as it came: AWS's is opaque, and Ceph RGW's reads back as the key.
//
// The rule is an inference, and its scope is why it is safe. The text form
// differs from the key (a token that is the key is kept), so it holds
// U+FFFD where the key holds a character XML cannot carry: an opaque token
// of printable ASCII, as AWS's are, never matches. A store whose own token
// were that string by chance, and needed it back, is sent the key: it
// refuses it and the run stops (TestTextTokenOpaqueCoincidence), or it
// resumes from the key. A next page that begins at or before the key is
// refused on every path: the range engine's order check, the folder
// walk's entry listed twice, the live page's order check. A store that
// resumed past keys from the key itself could not be seen on the folder
// and live paths; none measured does.
func textToken(out *client.Page) bool {
	if !out.IsTruncated || out.NextContinuationToken == "" {
		return false
	}
	last := lastEntry(out)
	if !tokenRisk(last) || out.NextContinuationToken == last || out.NextContinuationToken != xmlTextForm(last) {
		return false
	}
	out.NextContinuationToken = last
	return true
}

// safeBound is the longest prefix of s that AcceptBound takes: s cut before
// its first scalar the bound policy refuses.
func safeBound(s string) string {
	for i := 0; i < len(s); {
		r, n := utf8.DecodeRuneInString(s[i:])
		if (r == utf8.RuneError && n == 1) || !AcceptBound(s[i:i+n]) {
			return s[:i]
		}
		i += n
	}
	return s
}

// firstAfter is a page's least entry greater than after, if any.
func firstAfter(out *client.Page, after string) (string, bool) {
	var first string
	ok := false
	for _, o := range out.Contents {
		if o.Key > after && (!ok || o.Key < first) {
			first, ok = o.Key, true
			break // keys are in order
		}
	}
	for _, p := range out.CommonPrefixes {
		if p > after && (!ok || p < first) {
			first, ok = p, true
		}
	}
	return first, ok
}

// check runs after every list request of the range engine: it checks a
// page fetched by a token the check holds an expectation for, then records
// one for the page's own token if the page ends on a risky entry.
func (c *tokenCheck) check(ctx context.Context, api API, in *client.ListInput, out *client.Page) error {
	if in.ContinuationToken != "" {
		c.mu.Lock()
		w, ok := c.want[in.ContinuationToken]
		delete(c.want, in.ContinuationToken)
		c.mu.Unlock()
		if ok {
			first, has := firstAfter(out, "")
			switch {
			case !has && out.IsTruncated && out.NextContinuationToken != "":
				// An empty continuing page: the next one must begin there.
				c.expect(out.NextContinuationToken, w)
				return nil
			case w.end && has, !w.end && (!has || first != w.key):
				got := "no entry"
				if has {
					got = fmt.Sprintf("%q", first)
				}
				want := "no entry"
				if !w.end {
					want = fmt.Sprintf("%q", w.key)
				}
				return source.Violation(fmt.Errorf("s3: the continuation token after %q resumed at %s, but a listing from "+
					"start-after %q continues at %s: the store's token does not resume where its page ended",
					w.after, got, safeBound(w.after), want))
			}
		}
	}
	if !out.IsTruncated || out.NextContinuationToken == "" {
		return nil
	}
	last := lastEntry(out)
	if !tokenRisk(last) {
		return nil
	}
	c.pages.Add(1)
	w, ok, err := c.find(ctx, api, in, last)
	if err != nil {
		return err
	}
	if !ok {
		c.unverified.Add(1)
		return nil
	}
	c.expect(out.NextContinuationToken, w)
	return nil
}

func (c *tokenCheck) expect(token string, w next) {
	c.mu.Lock()
	if c.want == nil {
		c.want = map[string]next{}
	}
	c.want[token] = w
	c.mu.Unlock()
}

// find lists from start-after last's safe bound to the first entry after
// last. ok is false when that takes more than tokenCheckPages pages, or a
// page on the way ends on a risky entry itself (its token is the one being
// doubted).
func (c *tokenCheck) find(ctx context.Context, api API, in *client.ListInput, last string) (next, bool, error) {
	q := &client.ListInput{Bucket: in.Bucket, Prefix: in.Prefix, Delimiter: in.Delimiter, StartAfter: safeBound(last), MaxKeys: in.MaxKeys}
	for range tokenCheckPages {
		c.requests.Add(1)
		v, err := api.ListObjectsV2(ctx, q)
		if err != nil {
			return next{}, false, err
		}
		if k, ok := firstAfter(v, last); ok {
			return next{after: last, key: k}, true, nil
		}
		if !v.IsTruncated {
			return next{after: last, end: true}, true, nil
		}
		if v.NextContinuationToken == "" {
			return next{}, false, source.Violation(errors.New("s3: a truncated page has no continuation token"))
		}
		if l := lastEntry(v); l != "" && tokenRisk(l) {
			return next{}, false, nil
		}
		q = &client.ListInput{Bucket: in.Bucket, Prefix: in.Prefix, Delimiter: in.Delimiter, ContinuationToken: v.NextContinuationToken, MaxKeys: in.MaxKeys}
	}
	return next{}, false, nil
}
