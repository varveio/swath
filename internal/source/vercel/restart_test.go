// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package vercel

import (
	"fmt"
	"net/http"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/varveio/swath/internal/bind"
	"github.com/varveio/swath/internal/order"
	"github.com/varveio/swath/internal/schema"
	"github.com/varveio/swath/internal/source"
)

// restartKeys is a store whose folders a resume reads again, skips or
// walks: markers ("a/", "a/marker/"), an empty segment ("a//"), keys that
// are prefixes of folders ("a", "a.foo"), a folder two levels down, and
// folders whose names have another Unicode spelling (a decomposed "é", the
// Kelvin sign's "K"), which a store matching prefixes by their raw bytes
// keeps apart.
var restartKeys = []string{"/leading", "K/x", "a", "a-foo", "a.foo", "a/", "a//", "a//x", "a/marker/", "a/nested/x", "a/nested/y/z",
	"a0", "ab/x", "b/", "é/x", "é/y", "k?%+/x", "é/x", "é/y/z", "K/x", "", "\U00010000"}

// recorder is a fixture store's transport that records the folder (prefix)
// and cursor of every request.
type recorder struct {
	mu       sync.Mutex
	requests [][2]string
}

func (l *recorder) client(t *testing.T, limit int) *http.Client {
	blobs := make(map[string]wireBlob, len(restartKeys))
	for i, key := range restartKeys {
		blobs[key] = wireBlob{key, int64(i), "2026-01-01T00:00:00Z", fmt.Sprintf("e%d", i)}
	}
	return &http.Client{Transport: listTransport(func(r *http.Request) (*http.Response, error) {
		q := r.URL.Query()
		l.mu.Lock()
		l.requests = append(l.requests, [2]string{q.Get("prefix"), q.Get("cursor")})
		l.mu.Unlock()
		page, err := foldedPage(blobs, q.Get("prefix"), q.Get("cursor"), limit)
		if err != nil {
			t.Error(err)
			return nil, err
		}
		return response(page)
	})}
}

// walkAfter lists scope through the folder walk and the order stage,
// restarted after the key after when restart is set.
func walkAfter(t *testing.T, scope string, workers, limit int, restart bool, after string) (*Opened, rowSink, *recorder) {
	t.Helper()
	l := &recorder{}
	o, err := Open(t.Context(), testRoot+"/"+scope, Options{Token: testToken, Workers: workers, PageSize: limit, HTTPClient: l.client(t, limit)})
	if err != nil {
		t.Fatal(err)
	}
	if restart {
		if err := o.Restart(after); err != nil {
			t.Fatal(err)
		}
	}
	prepared, err := o.Bound().Prepare(bind.Env{Order: order.Options{Workers: workers, Budget: 1 << 20}})
	if err != nil {
		t.Fatal(err)
	}
	var got rowSink
	if _, err := prepared.Run(t.Context(), &got); err != nil {
		t.Fatalf("scope %+q workers %d limit %d after %+q: %v", scope, workers, limit, after, err)
	}
	return o, got, l
}

// TestRestart: the walk restarted after a key K it listed (Restart, a
// resume) lists exactly the rows of the full listing after K, each once,
// so the rows up to K and the restarted listing are the full listing: in
// scopes that end in '/', that do not, and the whole store, at pages of
// one key and of a whole folder, with one worker and four, K every key of
// the scope (folder markers, keys that are prefixes of folders, the last
// key, after which nothing is listed). It lists again only the folders on
// K's path, one per '/' of K below the walk's root and the root, and no
// folder wholly before K: Vercel matches prefixes by their raw bytes
// (ExactPrefixes), so a folder name that has another Unicode spelling is
// skipped unread too, never read to be checked. Every folder after K is
// listed from its first page; no cursor outlives a run.
func TestRestart(t *testing.T) {
	for _, scope := range []string{"", "a", "a/", "e", "é/"} {
		for _, limit := range []int{1, 1000} {
			_, full, _ := walkAfter(t, scope, 4, limit, false, "")
			var want []string
			for _, k := range slices.Sorted(slices.Values(restartKeys)) {
				if strings.HasPrefix(k, scope) {
					want = append(want, k)
				}
			}
			if keys := rowKeys(full); !slices.Equal(keys, want) || len(want) < 2 {
				t.Fatalf("scope %+q limit %d: the full listing is %q, want %q", scope, limit, keys, want)
			}
			root := scope[:strings.LastIndexByte(scope, '/')+1]
			for i, r := range full {
				k := r.Key
				workers := 1 + 3*(i%2)
				what := fmt.Sprintf("scope %+q limit %d workers %d after %+q (row %d of %d)", scope, limit, workers, k, i, len(full))
				o, got, l := walkAfter(t, scope, workers, limit, true, k)
				if !slices.Equal(got, full[i+1:]) {
					t.Fatalf("%s: listed %q, want %q", what, rowKeys(got), rowKeys(full[i+1:]))
				}
				var reread int64
				for _, q := range l.requests {
					p, cursor := q[0], q[1]
					switch {
					case strings.HasPrefix(k, p):
						if cursor == "" {
							reread++
						}
					case p < k:
						t.Fatalf("%s: listed folder %+q, wholly before the key", what, p)
					}
				}
				rep := o.Report()
				v := rep.Stats.(*Stats).Counters.Value
				want := int64(strings.Count(k[len(root):], "/")) + 1
				if reread != want || v("tree.resume_folders_reread") != want || v("tree.resume_checked_folders") != 0 || !rep.Coverage.Complete {
					t.Fatalf("%s: %d folders of the key's path listed, %d counted, %d checked, complete %v: want %d, none checked, complete",
						what, reread, v("tree.resume_folders_reread"), v("tree.resume_checked_folders"), rep.Coverage.Complete, want)
				}
			}
		}
	}
}

// TestRestartOutsideScope: a key outside the scope is refused before any
// request.
func TestRestartOutsideScope(t *testing.T) {
	l := &recorder{}
	o, err := Open(t.Context(), testRoot+"/a/", Options{Token: testToken, HTTPClient: l.client(t, 1000)})
	if err != nil {
		t.Fatal(err)
	}
	if err := o.Restart("b/x"); err == nil || !strings.Contains(err.Error(), "not a key of the scope") || len(l.requests) != 0 {
		t.Fatalf("Restart outside the scope = %v after %d requests", err, len(l.requests))
	}
}

// TestEnded: the capabilities declare resume, and a resume whose earlier
// attempt saved the last part (Ended, a run with nothing to list) sends no
// request and reports its coverage complete, as the attempt that reached
// the end of the scope left it; one that has not ended reports it
// incomplete.
func TestEnded(t *testing.T) {
	for _, ended := range []bool{false, true} {
		l := &recorder{}
		o, err := Open(t.Context(), testRoot+"/a/", Options{Token: testToken, HTTPClient: l.client(t, 1000)})
		if err != nil {
			t.Fatal(err)
		}
		if c := o.Capabilities(); c != (source.Capabilities{Resume: true, Seek: source.SeekTokenOnly, Order: source.OrderNone}) {
			t.Fatalf("capabilities %+v", c)
		}
		if err := o.Restart("a/nested/y/z"); err != nil {
			t.Fatal(err)
		}
		if ended {
			o.Ended()
		}
		prepared, err := o.Bound().Prepare(bind.Env{Order: order.Options{Workers: 1, Budget: 1 << 20}, Empty: true})
		if err != nil {
			t.Fatal(err)
		}
		var got rowSink
		if _, err := prepared.Run(t.Context(), &got); err != nil || len(got) != 0 || len(l.requests) != 0 {
			t.Fatalf("an empty resume: %d rows, %d requests, %v", len(got), len(l.requests), err)
		}
		if rep := o.Report(); rep.Coverage.Complete != ended || (rep.Coverage.StopReason == source.StopEndOfScope) != ended {
			t.Fatalf("ended %v: coverage %+v", ended, rep.Coverage)
		}
	}
}

func rowKeys(rs []schema.Row[Object]) []string {
	keys := make([]string, len(rs))
	for i, r := range rs {
		keys[i] = r.Key
	}
	return keys
}
