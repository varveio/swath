// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package tree

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/varveio/swath/internal/source"
)

// restartDelimited walks keys under sel restarted after k, size entries a
// page, and returns the keys emitted, the prefix of every request and the
// reader.
func restartDelimited(t *testing.T, keys []string, sel, k string, size int) ([]string, []string, *Delimited[int64]) {
	t.Helper()
	l := &memLister{keys: keys, size: size}
	d := NewDelimited(l, DelimitedOptions[int64]{Select: sel})
	if err := d.Restart(k); err != nil {
		t.Fatalf("restart after %+q: %v", k, err)
	}
	w := NewWalker(d.Root(), d, Options[int64]{})
	return drain(t, w), l.prefixes, d
}

// TestDelimitedRestart: a walk restarted after K emits exactly the keys of
// the scope that sort after K, in order, and sends no request to a folder
// wholly before K: every folder it lists either holds K below it (K starts
// with its prefix: read again, whole) or sorts after K. K is every key of
// the fixture in turn (the root's, a deep chain's, folder markers, the
// last key, the last key of a folder with a sibling after it), and keys
// the walk never emitted (a key since deleted): each key followed by a
// zero byte, and cut one byte short. Scopes: the whole bucket, a folder,
// and prefixes that do not end in '/'.
func TestDelimitedRestart(t *testing.T) {
	keys := append(delimitedKeys(), "lo/x", "log", "logs", "logs-old/a", "logs/", "logs/a", "logs/b/c", "logsx", "m")
	slices.Sort(keys)
	for _, sel := range []string{"", "a/", "a", "logs", "l1", "d/0", "l0/l1/l2/"} {
		var scope []string
		for _, k := range keys {
			if strings.HasPrefix(k, sel) {
				scope = append(scope, k)
			}
		}
		cuts := map[string]bool{}
		for _, k := range scope {
			cuts[k], cuts[k+"\x00"] = true, true
			if short := k[:len(k)-1]; strings.HasPrefix(short, sel) {
				cuts[short] = true
			}
		}
		for k := range cuts {
			for _, size := range []int{1, 2, 1000} {
				what := fmt.Sprintf("scope %+q, after %+q, page %d", sel, k, size)
				got, asked, d := restartDelimited(t, keys, sel, k, size)
				at, _ := slices.BinarySearch(scope, k+"\x00") // the first key after k
				if want := scope[at:]; !slices.Equal(got, want) {
					t.Fatalf("%s:\n got %q\nwant %q", what, got, want)
				}
				reread := int64(0)
				for i, p := range asked {
					switch {
					case strings.HasPrefix(k, p):
						if i == 0 || asked[i-1] != p {
							reread++
						}
					case p < k && !checked(k, p):
						t.Fatalf("%s: listed folder %+q, wholly before the key (requests %q)", what, p, asked)
					}
				}
				s := d.opt.Counters.Snapshot()
				if n := s.Value("tree.resume_folders_reread"); n != reread || n == 0 {
					t.Fatalf("%s: %d folders read again, the requests say %d (%q)", what, n, reread, asked)
				}
				if s.Value("tree.folders_started") != s.Value("tree.folders_completed") || d.Staged() != 0 {
					t.Fatalf("%s: counters %s, staged %d", what, mustJSON(s), d.Staged())
				}
			}
		}
	}
}

// TestDelimitedRestartRequests: the folders a restarted walk lists, by
// name. After a key of the root every folder before it is skipped
// unlisted; after a folder marker (d/) the marker's folder is read again
// and its marker dropped; after the last key of a folder only that
// folder's path is read again; after the bucket's last key only its path
// is, and nothing is emitted; under a prefix that does not end in '/' the
// start folder's siblings before the key are skipped too.
func TestDelimitedRestartRequests(t *testing.T) {
	keys := []string{"a/1", "a/b/2", "a/b/3", "c", "d/", "d/0", "d/e/4", "f/5", "logs-old/a", "logs/a", "logs/b/c", "z/9"}
	for _, tc := range []struct {
		sel, after   string
		want, listed []string
		skipped      int64 // folders left out unlisted
	}{
		{"", "c", []string{"d/", "d/0", "d/e/4", "f/5", "logs-old/a", "logs/a", "logs/b/c", "z/9"}, []string{"", "d/", "d/e/", "f/", "logs-old/", "logs/", "logs/b/", "z/"}, 1},
		{"", "a/b/2", []string{"a/b/3", "c", "d/", "d/0", "d/e/4", "f/5", "logs-old/a", "logs/a", "logs/b/c", "z/9"}, []string{"", "a/", "a/b/", "d/", "d/e/", "f/", "logs-old/", "logs/", "logs/b/", "z/"}, 0},
		{"", "d/", []string{"d/0", "d/e/4", "f/5", "logs-old/a", "logs/a", "logs/b/c", "z/9"}, []string{"", "d/", "d/e/", "f/", "logs-old/", "logs/", "logs/b/", "z/"}, 1},
		{"", "d/e/4", []string{"f/5", "logs-old/a", "logs/a", "logs/b/c", "z/9"}, []string{"", "d/", "d/e/", "f/", "logs-old/", "logs/", "logs/b/", "z/"}, 1},
		{"", "z/9", nil, []string{"", "z/"}, 5},
		{"logs", "logs-old/a", []string{"logs/a", "logs/b/c"}, []string{"", "logs-old/", "logs/", "logs/b/"}, 0},
		{"logs", "logs/a", []string{"logs/b/c"}, []string{"", "logs/", "logs/b/"}, 1},
		{"logs", "logs/b/c", nil, []string{"", "logs/", "logs/b/"}, 1},
	} {
		got, asked, d := restartDelimited(t, keys, tc.sel, tc.after, 1000)
		if !slices.Equal(got, tc.want) || !slices.Equal(asked, tc.listed) {
			t.Errorf("scope %+q after %+q:\n emitted %q, want %q\n listed %q, want %q", tc.sel, tc.after, got, tc.want, asked, tc.listed)
		}
		if n := d.opt.Counters.Snapshot().Value("tree.resume_skipped_folders"); n != tc.skipped {
			t.Errorf("scope %+q after %+q: %d folders skipped unlisted, want %d", tc.sel, tc.after, n, tc.skipped)
		}
	}
}

// TestDelimitedRestartOutsideScope: a key that is not of the scope is no
// key a walk of it emitted, and is refused before any request.
func TestDelimitedRestartOutsideScope(t *testing.T) {
	l := &memLister{keys: []string{"logs/a"}, size: 2}
	d := NewDelimited(l, DelimitedOptions[int64]{Select: "logs/"})
	if err := d.Restart("log"); err == nil || !strings.Contains(err.Error(), "not a key of the scope") || l.calls != 0 {
		t.Fatalf("restart: %v, %d requests", err, l.calls)
	}
}

// TestDelimitedRestartValidates: a restarted walk checks a folder it reads
// again as a first walk does: a duplicate at or before the key, which the
// restart would drop, still stops it.
func TestDelimitedRestartValidates(t *testing.T) {
	l := &memLister{keys: []string{"a", "b", "c/x"}, size: 1000, edit: func(prefix string, _ int, p *FolderPage[int64]) {
		if prefix == "" {
			p.Objects = append(p.Objects, objects("a")...)
		}
	}}
	d := NewDelimited(l, DelimitedOptions[int64]{})
	if err := d.Restart("b"); err != nil {
		t.Fatal(err)
	}
	w := NewWalker(d.Root(), d, Options[int64]{})
	var items []any
	err := w.Expand(context.Background(), w.Root(), &recorder[struct{}, struct{}, int64]{items: &items})
	if err == nil || len(items) != 0 || !strings.Contains(err.Error(), "listed twice") || d.opt.Counters.Snapshot().Value("tree.violations.duplicate") != 1 {
		t.Fatalf("walk: %v", err)
	}
}

// TestDelimitedRestartScopeAlias: a restarted walk refuses, as a first walk
// does, a folder outside the scope that could hold its keys under another
// spelling: the restart fails (protocol) before that folder is requested.
func TestDelimitedRestartScopeAlias(t *testing.T) {
	const decomposed, composed = "e\u0301/", "\u00e9/"
	l := &aliasLister{folders: map[string]*FolderPage[int64]{
		"":         {Folders: []string{decomposed, composed}},
		decomposed: {Objects: objects(decomposed+"x", decomposed+"y")},
		composed:   {Objects: objects(composed + "z")},
	}}
	d := NewDelimited(l, DelimitedOptions[int64]{Select: "e"})
	if err := d.Restart(decomposed + "x"); err != nil {
		t.Fatal(err)
	}
	w := NewWalker(d.Root(), d, Options[int64]{})
	var items []any
	err := w.Expand(t.Context(), w.Root(), &recorder[struct{}, struct{}, int64]{items: &items})
	if !errors.Is(err, source.ErrProtocol) || len(items) != 0 || !slices.Equal(l.prefixes, []string{""}) {
		t.Fatalf("err %v, emitted %q, requests %+q", err, items, l.prefixes)
	}
}

// checked reports that a walk restarted after k may read folder p, which
// is wholly before k: the folder where p's path leaves k's has a name that
// may have another Unicode spelling, so it and every folder below it are
// read to be checked (Delimited.resume).
func checked(k, p string) bool {
	at := 0
	for {
		i := strings.IndexByte(p[at:], '/')
		if i < 0 {
			return false
		}
		if !strings.HasPrefix(k, p[:at+i+1]) {
			return !SpelledOnce(p[at : at+i+1])
		}
		at += i + 1
	}
}
