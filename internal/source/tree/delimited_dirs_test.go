// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package tree

import (
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/varveio/swath/internal/schema"
)

// dirTree is a filesystem's keys: every directory has a key, and so a row,
// of its own. Its names place a directory among the names its key sorts
// between (a-b < a.b < a/ < a0), an object beside a directory of the same
// name (a, a/), empty directories, a deep chain, and names above 0x7f.
func dirTree(t *testing.T) []string {
	t.Helper()
	keys := []string{"a", "a-b", "a-b/", "a-b/f", "a.b", "a/", "a/b", "a/x/", "a/x/y", "a/x/y/", "a0", "a0/", "a0/f",
		"e/", "é/", "é/x", "\x7f", "l0/", "l0/l1/", "l0/l1/l2/", "l0/l1/l2/f", "z"}
	slices.Sort(keys)
	for _, k := range keys {
		for i := range len(k) - 1 {
			if _, ok := slices.BinarySearch(keys, k[:i+1]); k[i] == '/' && !ok {
				t.Fatalf("the fixture has %+q but not its directory %+q", k, k[:i+1])
			}
		}
	}
	return keys
}

// TestDelimitedDirs: child directories with rows of their own are emitted
// in key order, each row before its subtree, however the store pages
// them; each is counted once, and the walk completes every folder it
// starts, its root and each directory.
func TestDelimitedDirs(t *testing.T) {
	keys := dirTree(t)
	dirs := 0
	for _, k := range keys {
		if strings.HasSuffix(k, "/") {
			dirs++
		}
	}
	for _, size := range []int{1, 2, 3, 1000} {
		got, d, w, err := walkDelimited(t, &memLister{keys: keys, size: size, dirs: true}, DelimitedOptions[int64]{})
		if err != nil {
			t.Fatal(err)
		}
		if !slices.Equal(got, keys) {
			t.Fatalf("page size %d:\n got %q\nwant %q", size, got, keys)
		}
		s, st := d.opt.Counters.Snapshot(), w.Stats()
		if s.Value("tree.dirs") != int64(dirs) || st.Dirs != int64(dirs) || st.Folders != 0 || s.Value("tree.prefixes") != 0 ||
			s.Value("tree.folders_completed") != 1+st.Dirs || s.Value("tree.markers") != 0 {
			t.Fatalf("page size %d: counters %s, walk %+v", size, mustJSON(s), st)
		}
	}
}

// TestDelimitedDirsRestart: a walk of directories restarted after K emits
// exactly the keys an uninterrupted walk emits after K, in order: a
// directory at or before K, whose row the run that published K emitted,
// is walked without its row (K's ancestors, K itself when K is a
// directory, and folders read to be checked), and no folder wholly before
// K is listed unless it is read to be checked. K is every key of the
// fixture, each followed by a zero byte and each cut one byte short;
// scopes are the whole tree, directories (whose own row is not of the
// scope) and a prefix that ends within a name, on stores that match prefixes by their bytes and stores that may
// not.
func TestDelimitedDirsRestart(t *testing.T) {
	keys := dirTree(t)
	for _, exact := range []bool{false, true} {
		for _, sel := range []string{"", "a", "a/", "a/x/", "l0/l1/"} {
			full, _, _ := restartDirs(t, keys, sel, "", exact, 1000)
			var scope []string
			root := sel[:strings.LastIndexByte(sel, '/')+1] // its row is its parent's
			for _, k := range keys {
				if strings.HasPrefix(k, sel) && k != root {
					scope = append(scope, k)
				}
			}
			if !slices.Equal(full, scope) {
				t.Fatalf("scope %+q: an uninterrupted walk emits %q, want %q", sel, full, scope)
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
					what := fmt.Sprintf("exact %t, scope %+q, after %+q, page %d", exact, sel, k, size)
					got, asked, d := restartDirs(t, keys, sel, k, exact, size)
					at, _ := slices.BinarySearch(full, k+"\x00")
					if want := full[at:]; !slices.Equal(got, want) {
						t.Fatalf("%s:\n got %q\nwant %q", what, got, want)
					}
					for _, p := range asked {
						if p < k && !strings.HasPrefix(k, p) && (exact || !checked(k, p)) {
							t.Fatalf("%s: listed folder %+q, wholly before the key (requests %q)", what, p, asked)
						}
					}
					if s := d.opt.Counters.Snapshot(); s.Value("tree.folders_started") != s.Value("tree.folders_completed") || d.Staged() != 0 {
						t.Fatalf("%s: counters %s, staged %d", what, mustJSON(s), d.Staged())
					}
				}
			}
		}
	}
}

// restartDirs walks the directory tree keys under sel, size entries a
// page, restarted after k unless k is "", and returns the keys emitted,
// every request's prefix and the reader.
func restartDirs(t *testing.T, keys []string, sel, k string, exact bool, size int) ([]string, []string, *Delimited[int64]) {
	t.Helper()
	l := &memLister{keys: keys, size: size, dirs: true}
	d := NewDelimited(l, DelimitedOptions[int64]{Select: sel, ExactPrefixes: exact})
	if k != "" {
		if err := d.Restart(k); err != nil {
			t.Fatalf("restart after %+q: %v", k, err)
		}
	}
	w := NewWalker(d.Root(), d, Options[int64]{})
	got := drain(t, w)
	if s, st := d.opt.Counters.Snapshot(), w.Stats(); s.Value("tree.folders_completed") != 1+st.Folders+st.Dirs {
		t.Fatalf("after %+q: %d folders completed, the walk descended %+v", k, s.Value("tree.folders_completed"), st)
	}
	return got, l.prefixes, d
}

// TestDelimitedDirsChecked: a directory's key is checked as a child
// folder's is, and one key is one entry of a folder whatever its kind: a
// directory listed twice, or as a directory and as a child folder, stops
// the run; an object beside a directory of the same name is two keys.
func TestDelimitedDirsChecked(t *testing.T) {
	dir := func(keys ...string) []schema.Row[int64] { return objects(keys...) }
	for _, tc := range []struct {
		name    string
		root    *FolderPage[int64]
		counter string // "" when the walk succeeds
	}{
		{"an object and a directory of one name", &FolderPage[int64]{Objects: objects("a"), Dirs: dir("a/")}, ""},
		{"a directory and a child folder", &FolderPage[int64]{Folders: []string{"a/"}, Dirs: dir("a/")}, "tree.violations.duplicate"},
		{"a directory twice", &FolderPage[int64]{Dirs: dir("a/", "a/")}, "tree.violations.duplicate"},
		{"without its slash", &FolderPage[int64]{Dirs: dir("a")}, "tree.violations.delimiter"},
		{"two segments", &FolderPage[int64]{Dirs: dir("a/b/")}, "tree.violations.delimiter"},
		{"its own folder", &FolderPage[int64]{Dirs: dir("")}, "tree.violations.self_reference"},
	} {
		l := &aliasLister{folders: map[string]*FolderPage[int64]{"": tc.root}}
		got, d, _, err := walkDelimited(t, l, DelimitedOptions[int64]{})
		s := d.opt.Counters.Snapshot()
		if tc.counter == "" {
			if err != nil || !slices.Equal(got, []string{"a", "a/"}) {
				t.Errorf("%s: %q, %v", tc.name, got, err)
			}
			continue
		}
		if err == nil || len(got) != 0 || s.Value(tc.counter) != 1 {
			t.Errorf("%s: emitted %q, %v, counters %s", tc.name, got, err, mustJSON(s))
		}
	}
	l := &aliasLister{folders: map[string]*FolderPage[int64]{"x/": {Dirs: dir("y/a/")}}}
	if _, _, _, err := walkDelimited(t, l, DelimitedOptions[int64]{Select: "x/"}); err == nil || !strings.Contains(err.Error(), "by its raw bytes") {
		t.Errorf("a directory of another folder: %v", err)
	}
}
