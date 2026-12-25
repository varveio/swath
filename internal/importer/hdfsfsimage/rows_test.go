// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package hdfsfsimage

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"slices"
	"strings"
	"testing"

	"github.com/varveio/swath/internal/importer"
	ft "github.com/varveio/swath/internal/importer/hdfsfsimage/fsimage/fsimagetest"
	"github.com/varveio/swath/internal/source/hdfs"
)

// describe renders a row, its times in milliseconds since t0.
func describe(r *row, t0 int64) string {
	e := &r.Data
	opt := func(p hdfs.Presence, v any) string {
		if !e.Has(p) {
			return "null"
		}
		return fmt.Sprint(v)
	}
	return fmt.Sprintf("%+q %s size=%s mtime=%d atime=%s mode=%o owner=%s group=%s repl=%s blocks=%s inode=%d link=%s", r.Key, e.Kind,
		opt(hdfs.HasSize, e.Size), e.Mtime/1000-t0, opt(hdfs.HasAtime, e.Atime/1000-t0), e.Mode, opt(hdfs.HasOwner, e.Owner), opt(hdfs.HasGroup, e.Group),
		opt(hdfs.HasReplication, e.Repl), opt(hdfs.HasBlocks, e.Blocks), e.Inode, opt(hdfs.HasLink, e.LinkTarget))
}

// TestSample: every inode type, a multi-block file, an open file, an
// erasure-coded file, a name of invalid UTF-8, a rename reference (listed
// under the referred inode's own name) and an inode only a snapshot keeps
// (not listed).
func TestSample(t *testing.T) {
	im := mustLoad(t, ft.Sample(ft.Options{}), Options{}, frameBytes)
	rows := drain(t, im)
	want := []string{
		`"a/" dir size=null mtime=1 atime=null mode=755 owner=hdfs group=supergroup repl=null blocks=null inode=16386 link=null`,
		`"a/f1" file size=268436746 mtime=2 atime=3 mode=644 owner=hdfs group=supergroup repl=3 blocks=3 inode=16387 link=null`,
		`"a/link" symlink size=0 mtime=4 atime=5 mode=777 owner=hdfs group=supergroup repl=null blocks=null inode=16388 link=../a/f1`,
		`"a/renamed" file size=0 mtime=9 atime=9 mode=644 owner=hdfs group=supergroup repl=2 blocks=0 inode=16392 link=null`,
		`"b\xff%41\x01/" dir size=null mtime=6 atime=null mode=1777 owner=hdfs group=supergroup repl=null blocks=null inode=16389 link=null`,
		`"b\xff%41\x01/ec" file size=393216 mtime=8 atime=8 mode=640 owner=hdfs group=supergroup repl=null blocks=1 inode=16391 link=null`,
		`"b\xff%41\x01/uc" file size=7 mtime=7 atime=7 mode=600 owner=hdfs group=supergroup repl=1 blocks=1 inode=16390 link=null`,
		`"e/" dir size=null mtime=11 atime=null mode=700 owner=hdfs group=supergroup repl=null blocks=null inode=16394 link=null`,
	}
	if len(rows) != len(want) {
		t.Fatalf("keys %+q", keys(rows))
	}
	for i := range rows {
		if got := describe(&rows[i], 1700000000000); got != want[i] {
			t.Errorf("%s\nwant %s", got, want[i])
		}
	}
	if n := im.rep.Counts; n != (Counts{INodes: 10, Unreachable: 1, Tally: Tally{Files: 4, Dirs: 3, Symlinks: 1}}) {
		t.Errorf("counts %+v", n)
	}
	if o := im.origin; o.TransactionID != 4242 || o.NamespaceID != 123456789 || o.LayoutVersion != -67 {
		t.Errorf("origin %+v", o)
	}
}

// TestAccessTimeZero: a file's or symlink's access time is the image's, also
// at the epoch, which a user can set; a directory has none.
func TestAccessTimeZero(t *testing.T) {
	img := chain(1, 2, ft.INode{Type: ft.File, Name: []byte("f")}, ft.INode{Type: ft.Symlink, Name: []byte("l"), Target: []byte("f")})
	for i, r := range drain(t, mustLoad(t, img, Options{}, frameBytes)) {
		if want := i > 0; r.Data.Has(hdfs.HasAtime) != want || r.Data.Atime != 0 {
			t.Errorf("%s: access time %d, present %t, want 0, %t", r.Key, r.Data.Atime, r.Data.Has(hdfs.HasAtime), want)
		}
	}
}

// chain is an image of n directories of names of nameLen bytes, each the
// only child of the last, the deepest holding leaves.
func chain(n, nameLen int, leaves ...ft.INode) *ft.Image {
	img := &ft.Image{INodes: []ft.INode{{ID: ft.RootID, Type: ft.Directory}}}
	id := ft.RootID
	for range n {
		img.Dirs = append(img.Dirs, ft.DirEntry{Parent: id, Children: []uint64{id + 1}})
		id++
		img.INodes = append(img.INodes, ft.INode{ID: id, Type: ft.Directory, Name: bytes.Repeat([]byte{'a'}, nameLen)})
	}
	last := ft.DirEntry{Parent: id}
	for _, leaf := range leaves {
		id++
		leaf.ID = id
		img.INodes = append(img.INodes, leaf)
		last.Children = append(last.Children, id)
	}
	if len(leaves) > 0 {
		img.Dirs = append(img.Dirs, last)
	}
	return img
}

// TestLongKey: a key of hdfs.MaxKey bytes, longer than any path HDFS creates,
// which a rename of an ancestor can leave in a namespace, is read; a
// longer one is refused, naming its inode and length, not the key.
func TestLongKey(t *testing.T) {
	rows := drain(t, mustLoad(t, chain(hdfs.MaxKey/1024, 1023), Options{}, frameBytes))
	if k := rows[len(rows)-1].Key; len(k) != hdfs.MaxKey {
		t.Fatalf("the deepest key is %d bytes, want %d", len(k), hdfs.MaxKey)
	}
	im := mustLoad(t, chain(hdfs.MaxKey/1024, 1023, ft.INode{Type: ft.File, Name: []byte("f")}), Options{}, frameBytes)
	_, err := im.rows.Read()
	if want := fmt.Sprintf("inode %d: a key of %d bytes", ft.RootID+uint64(hdfs.MaxKey)/1024+1, hdfs.MaxKey+1); err == nil || !strings.Contains(err.Error(), want) || strings.Contains(err.Error(), "aaa") {
		t.Fatalf("%v, want the longer key refused, saying %q", err, want)
	}
}

// TestBatchBytes: a batch ends once its keys and symlink targets reach
// batchBytes, long before it has as many rows as it may, and no row is lost
// between batches.
func TestBatchBytes(t *testing.T) {
	var files, links []ft.INode
	for i := range 300 {
		name := fmt.Appendf(nil, "f%03d", i)
		files = append(files, ft.INode{Type: ft.File, Name: name})
		links = append(links, ft.INode{Type: ft.Symlink, Name: name, Target: make([]byte, hdfs.MaxPathBytes)})
	}
	for name, img := range map[string]*ft.Image{"keys": chain(3, 20000, files...), "targets": chain(0, 0, links...)} {
		t.Run(name, func(t *testing.T) {
			im := mustLoad(t, img, Options{}, frameBytes)
			var got []string
			for {
				rows, err := im.rows.Read()
				if err == io.EOF {
					break
				}
				if err != nil {
					t.Fatal(err)
				}
				size := 0
				for i := range rows {
					size += len(rows[i].Key) + len(rows[i].Data.LinkTarget)
				}
				if size >= batchBytes+hdfs.MaxKey+hdfs.MaxPathBytes {
					t.Fatalf("a batch of %d rows holds %d bytes", len(rows), size)
				}
				got = append(got, keys(rows)...)
			}
			if n := im.rep.Counts.total(); int64(len(got)) != n || !slices.IsSorted(got) {
				t.Fatalf("%d rows of %d, sorted %t", len(got), n, slices.IsSorted(got))
			}
		})
	}
}

// TestAscending: rows are handed on while every key is past the last, also
// from one batch to the next; one that is not is an importer.OrderError.
func TestAscending(t *testing.T) {
	for _, c := range []struct {
		batches [][]string
		want    error
	}{
		{[][]string{{"a", "a-", "a/"}, {"a/b"}}, nil},
		{[][]string{{"b", "a"}}, &importer.OrderError{Prev: "b", Key: "a"}},
		{[][]string{{"a", "b"}, {"b"}}, &importer.OrderError{Prev: "b", Key: "b", Repeat: true}},
	} {
		var emitted []string
		o := ascending(func(rows []row) error {
			emitted = append(emitted, keys(rows)...)
			return nil
		})
		var err error
		for _, b := range c.batches {
			rows := make([]row, len(b))
			for i := range b {
				rows[i].Key = b[i]
			}
			if err = o.Add(rows); err != nil {
				break
			}
		}
		var got *importer.OrderError
		if c.want == nil {
			if err != nil || !slices.Equal(emitted, slices.Concat(c.batches...)) {
				t.Errorf("%q: %v, handed on %q", c.batches, err, emitted)
			}
		} else if !errors.As(err, &got) || got.Error() != c.want.Error() {
			t.Errorf("%q: %v, want %v", c.batches, err, c.want)
		}
	}
}
