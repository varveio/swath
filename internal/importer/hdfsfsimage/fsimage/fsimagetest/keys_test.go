// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package fsimagetest_test

import (
	"bytes"
	"context"
	"fmt"
	"math"
	"slices"
	"strings"
	"testing"

	"github.com/varveio/swath/internal/importer/hdfsfsimage/fsimage"
	"github.com/varveio/swath/internal/importer/hdfsfsimage/fsimage/fsimagetest"
	"github.com/varveio/swath/internal/shapes"
)

// listing decodes an image into one line per inode but the root, "path
// kind size" sorted, a directory's path ending in '/', and checks that each
// directory lists its children in Hadoop's signed byte order.
func listing(t *testing.T, b []byte) []string {
	t.Helper()
	im, err := fsimage.Open(bytes.NewReader(b), int64(len(b)))
	if err != nil {
		t.Fatal(err)
	}
	type node struct {
		name   string
		dir    bool
		length int64
		parent uint64
	}
	nodes := map[uint64]*node{}
	ctx := context.Background()
	if err := im.INodes(ctx, func(n *fsimage.INode) error {
		nodes[n.ID] = &node{name: string(n.Name), dir: n.Type == fsimage.TypeDirectory, length: n.Length}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := im.Directories(ctx, math.MaxInt, math.MaxInt, func(e *fsimage.DirEntry) error {
		for i, c := range e.Children {
			nodes[c].parent = e.Parent
			if i > 0 && signed(nodes[e.Children[i-1]].name) >= signed(nodes[c].name) {
				t.Errorf("directory %d lists %q before %q", e.Parent, nodes[e.Children[i-1]].name, nodes[c].name)
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	var out []string
	for id, n := range nodes {
		if id == fsimage.RootID {
			continue
		}
		p := n.name
		if n.dir {
			p += "/"
		}
		for q := n.parent; q != fsimage.RootID; q = nodes[q].parent {
			if q == 0 {
				t.Fatalf("inode %d (%q) is not reachable from the root", id, p)
			}
			p = nodes[q].name + "/" + p
		}
		out = append(out, line(p, n.dir, uint64(n.length)))
	}
	slices.Sort(out)
	return out
}

// signed maps a name to a string whose byte order is the name's signed
// byte order.
func signed(s string) string {
	b := []byte(s)
	for i := range b {
		b[i] ^= 0x80
	}
	return string(b)
}

func line(path string, dir bool, size uint64) string {
	if dir {
		return path + " d 0"
	}
	return fmt.Sprintf("%s f %d", path, size)
}

// write builds keys' image and returns it with its stats and what Visit
// saw.
func write(t *testing.T, keys []string, o fsimagetest.Options) ([]byte, fsimagetest.KeyStats, []string) {
	t.Helper()
	var b bytes.Buffer
	var visited []string
	st, err := fsimagetest.WriteKeys(&b, fsimagetest.KeyTree{Options: o, Keys: slices.Values(keys),
		Visit: func(path string, dir bool, m fsimagetest.Meta) { visited = append(visited, line(path, dir, m.Size)) }})
	if err != nil {
		t.Fatal(err)
	}
	return b.Bytes(), st, visited
}

// want is the namespace keys describe by the rule of KeyTree, computed
// naively, and the number of keys it skips as invalid and as under a file.
func want(keys []string) (lines []string, invalid, under int) {
	files, dirs := map[string]bool{}, map[string]bool{}
next:
	for _, k := range keys {
		segs := strings.Split(k, "/")
		for i, s := range segs {
			end := i == len(segs)-1 && i > 0 // after a trailing '/'
			if s == "" && !end || s == "." || s == ".." || strings.Contains(s, ":") || i == 0 && s == ".reserved" {
				invalid++
				continue next
			}
		}
		for i := range len(k) {
			if k[i] == '/' && files[k[:i]] {
				under++
				continue next
			}
		}
		for i := range len(k) {
			if k[i] == '/' && !dirs[k[:i+1]] {
				dirs[k[:i+1]] = true
				lines = append(lines, line(k[:i+1], true, 0))
			}
		}
		if !strings.HasSuffix(k, "/") {
			files[k] = true
			lines = append(lines, line(k, false, fsimagetest.KeyMeta(k, false).Size))
		}
	}
	slices.Sort(lines)
	return lines, invalid, under
}

func TestWriteKeysRoundTrip(t *testing.T) {
	keys := []string{
		"a b/x",
		"a!/x",
		"a.bak",
		"a/",
		"a/b/c/d",
		"a/b/c/e",
		"a/b/f",
		"a/empty/",
		"a/z",
		"a_v2/x",
		"top",
		"\xc3\xa9t\xc3\xa9/x", // été: Hadoop lists it before "a b"
	}
	for _, o := range []fsimagetest.Options{{}, {Codec: fsimagetest.Zlib}, {Codec: fsimagetest.Gzip}, {SubSection: 3}} {
		b, st, visited := write(t, keys, o)
		got := listing(t, b)
		if w, _, _ := want(keys); !slices.Equal(got, w) {
			t.Fatalf("%+v: the image holds\n%s\nwant\n%s", o, strings.Join(got, "\n"), strings.Join(w, "\n"))
		}
		if !slices.Equal(visited, got) {
			t.Errorf("Visit saw\n%s\nnot the image's\n%s", strings.Join(visited, "\n"), strings.Join(got, "\n"))
		}
		if st.Keys != len(keys) || st.Invalid+st.UnderFile != 0 || st.INodes() != 1+len(got) || st.Dirs != 8 {
			t.Errorf("%+v: stats %+v", o, st)
		}
	}
}

// Keys HDFS cannot hold are skipped and counted: invalid segments, and keys
// under a key that is a file, with keys between them and the file.
func TestWriteKeysAwkward(t *testing.T) {
	invalid := []string{"/abs", ".reserved/x", "a//b", "a/./b", "a/../b", "a/c:d", "x/..", "x/./"}
	under := []string{"f/", "f/g", "f/g/h", "g!/h/", "g!/i", "g/h"}
	valid := []string{".reservedx/y", "a/.../b", "a/.b", "a/b", "f", "f!", "g", "g!", "g.d/z", "x/...", "x/y"}
	keys := slices.Sorted(slices.Values(slices.Concat(invalid, under, valid)))
	b, st, _ := write(t, keys, fsimagetest.Options{})
	if st.Invalid != len(invalid) || st.UnderFile != len(under) || st.Keys != len(keys) {
		t.Errorf("stats %+v: want %d invalid, %d under a file", st, len(invalid), len(under))
	}
	w, inv, und := want(keys)
	if got := listing(t, b); !slices.Equal(got, w) || inv != len(invalid) || und != len(under) {
		t.Errorf("the image holds\n%s\nwant (%d invalid, %d under a file)\n%s", strings.Join(got, "\n"), inv, und, strings.Join(w, "\n"))
	}
	if v, _, _ := want(valid); !slices.Equal(w, v) {
		t.Errorf("the rule keeps\n%s\nnot the valid keys'\n%s", strings.Join(w, "\n"), strings.Join(v, "\n"))
	}
}

func TestWriteKeysOrder(t *testing.T) {
	for _, keys := range [][]string{{"b", "a"}, {"a", "a"}} {
		_, err := fsimagetest.WriteKeys(&bytes.Buffer{}, fsimagetest.KeyTree{Keys: slices.Values(keys)})
		if err == nil || !strings.Contains(err.Error(), "keys must ascend") {
			t.Errorf("%q: err %v, want the order refusal", keys, err)
		}
	}
}

// Every shape at a small scale: the image holds its keys and their
// directories but for the keys the rule skips.
func TestWriteKeysShapes(t *testing.T) {
	for _, s := range shapes.All {
		keys := s.Keys(2_000)
		b, st, _ := write(t, keys, fsimagetest.Options{SubSection: 500})
		w, inv, und := want(keys)
		if got := listing(t, b); !slices.Equal(got, w) {
			t.Errorf("%s: the image holds %d inodes, want %d", s.Name, len(got), len(w))
		}
		if st.Invalid != inv || st.UnderFile != und {
			t.Errorf("%s: stats %+v, want %d invalid, %d under a file", s.Name, st, inv, und)
		}
		t.Logf("%s: %d keys, %d invalid, %d under a file, %d dirs, %d files", s.Name, st.Keys, st.Invalid, st.UnderFile, st.Dirs, st.Files)
	}
}

func TestWarehouse(t *testing.T) {
	for _, n := range []int{1, 1_000, 200_000} {
		keys := slices.Collect(fsimagetest.Warehouse(n))
		if !slices.IsSorted(keys) || len(slices.Compact(slices.Clone(keys))) != len(keys) {
			t.Fatalf("n=%d: keys not strictly ascending", n)
		}
		if n >= 1_000 && (len(keys) < n*8/10 || len(keys) > n*12/10) {
			t.Errorf("n=%d: %d keys", n, len(keys))
		}
		if again := slices.Collect(fsimagetest.Warehouse(n)); !slices.Equal(keys, again) {
			t.Errorf("n=%d: not deterministic", n)
		}
		_, st, _ := write(t, keys, fsimagetest.Options{})
		if st.Invalid+st.UnderFile != 0 || st.Files != len(keys) {
			t.Errorf("n=%d: stats %+v", n, st)
		}
		t.Logf("n=%d: %d keys, %d dirs", n, len(keys), st.Dirs)
	}
}
