// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package hdfsfsimage

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math"
	"math/rand/v2"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"testing"

	"github.com/varveio/swath/internal/importer"
	"github.com/varveio/swath/internal/importer/hdfsfsimage/fsimage"
	ft "github.com/varveio/swath/internal/importer/hdfsfsimage/fsimage/fsimagetest"
	"github.com/varveio/swath/internal/schema"
	"github.com/varveio/swath/internal/source"
	"github.com/varveio/swath/internal/source/hdfs"
)

// openImage writes img and loads it with workers decoding and t's tuning.
func openImage(t testing.TB, img *ft.Image, workers int, tu tuning) (*namespace, error) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "fsimage")
	if _, err := img.WriteFile(path); err != nil {
		t.Fatal(err)
	}
	return load(context.Background(), Options{Image: path, Nameservice: "ns", Common: importer.Common{Workers: workers}}, tu)
}

func mustOpen(t testing.TB, img *ft.Image, workers int, tu tuning) *namespace {
	t.Helper()
	o, err := openImage(t, img, workers, tu)
	if err != nil {
		t.Fatal(err)
	}
	return o
}

// keys is rows' keys.
func keys(rows []schema.Row[hdfs.Entry]) []string {
	out := make([]string, len(rows))
	for i := range rows {
		out[i] = rows[i].Key
	}
	return out
}

// TestSample lists fsimagetest.Sample: every inode type, a multi-block
// file, an open file, an erasure-coded file, a name of invalid UTF-8, a
// rename reference (listed under the referred inode's own name) and a
// snapshot-only inode (not listed).
func TestSample(t *testing.T) {
	o := mustOpen(t, ft.Sample(ft.Options{}), 1, defaults)
	rows := list(t, context.Background(), o)
	b := "b\xff%41\x01/"
	if got, want := keys(rows), []string{"a/", "a/f1", "a/link", "a/renamed", b, b + "ec", b + "uc", "e/"}; !slices.Equal(got, want) {
		t.Fatalf("keys %+q, want %+q", got, want)
	}
	const t0 = 1700000000000 * 1000
	for i, want := range []string{
		"dir size=null mtime=1 atime=null mode=755 owner=hdfs group=supergroup repl=null blocks=null inode=16386 link=null",
		"file size=268436746 mtime=2 atime=3 mode=644 owner=hdfs group=supergroup repl=3 blocks=3 inode=16387 link=null",
		"symlink size=0 mtime=4 atime=5 mode=777 owner=hdfs group=supergroup repl=null blocks=null inode=16388 link=../a/f1",
		"file size=0 mtime=9 atime=9 mode=644 owner=hdfs group=supergroup repl=2 blocks=0 inode=16392 link=null",
		"dir size=null mtime=6 atime=null mode=1777 owner=hdfs group=supergroup repl=null blocks=null inode=16389 link=null",
		"file size=393216 mtime=8 atime=8 mode=640 owner=hdfs group=supergroup repl=null blocks=1 inode=16391 link=null",
		"file size=7 mtime=7 atime=7 mode=600 owner=hdfs group=supergroup repl=1 blocks=1 inode=16390 link=null",
		"dir size=null mtime=11 atime=null mode=700 owner=hdfs group=supergroup repl=null blocks=null inode=16394 link=null",
	} {
		if got := describe(&rows[i].Data, t0); got != want {
			t.Errorf("%+q: %s\nwant %s", rows[i].Key, got, want)
		}
	}
	st := o.report()
	if st.Namespace != (Tally{Files: 4, Dirs: 3, Symlinks: 1, UnderConstruction: 1, Striped: 1, WidestDir: 3}) || st.Unreachable != 1 ||
		st.Index.References != 2 || st.Index.Resolved != 1 || st.Rows != st.Selected.Entries() || o.origin.TransactionID != 4242 || o.origin.NamespaceID != 123456789 {
		t.Fatalf("stats %+v, origin %+v", st, o.origin)
	}
}

// describe renders e with times relative to t0 in milliseconds.
func describe(e *hdfs.Entry, t0 int64) string {
	opt := func(p hdfs.Presence, v any) string {
		if !e.Has(p) {
			return "null"
		}
		return fmt.Sprint(v)
	}
	return fmt.Sprintf("%s size=%s mtime=%d atime=%s mode=%o owner=%s group=%s repl=%s blocks=%s inode=%d link=%s", e.Kind,
		opt(hdfs.HasSize, e.Size), (e.Mtime-t0)/1000, opt(hdfs.HasAtime, (e.Atime-t0)/1000), e.Mode, opt(hdfs.HasOwner, e.Owner), opt(hdfs.HasGroup, e.Group),
		opt(hdfs.HasReplication, e.Repl), opt(hdfs.HasBlocks, e.Blocks), e.Inode, opt(hdfs.HasLink, e.LinkTarget))
}

// TestCompareKey: the key order, a directory's name taking a trailing
// "/", in unsigned bytes.
func TestCompareKey(t *testing.T) {
	type name struct {
		s   string
		dir bool
	}
	sorted := []name{{"a-b", false}, {"a.b", false}, {"a", true}, {"a0", false}, {"part", false}, {"part-001", false}, {"part.txt", false},
		{"part", true}, {"z", false}, {"é", false}, {"日本", false}, {"", false}, {"ｘ", false},
		{"�", false}, {"\U0001f600", false}, {"\xff", true}}
	for i := range sorted {
		for j := range sorted {
			a, b := sorted[i], sorted[j]
			if got, want := compareKey([]byte(a.s), a.dir, []byte(b.s), b.dir), cmpInt(i, j); got != want {
				t.Errorf("compareKey(%+q dir=%t, %+q dir=%t) = %d, want %d", a.s, a.dir, b.s, b.dir, got, want)
			}
		}
	}
}

func cmpInt(a, b int) int {
	switch {
	case a < b:
		return -1
	case a > b:
		return 1
	}
	return 0
}

// sample is a small valid namespace the validation cases break: the root
// with a directory sec-d holding files sec-f and sec-g; no error may carry
// "sec-".
func sample() *ft.Image {
	p := ft.Perm(1, 1, 0o755)
	return &ft.Image{
		Options: ft.Options{StringMaskBits: ft.MaskBits, Strings: []ft.String{{ID: ft.Key(ft.UserOrdinal, 1), Str: "u"}, {ID: ft.Key(ft.GroupOrdinal, 1), Str: "g"}}},
		INodes: []ft.INode{
			{ID: ft.RootID, Type: ft.Directory, Perm: p},
			{ID: 20, Type: ft.Directory, Name: []byte("sec-d"), Perm: p},
			{ID: 30, Type: ft.File, Name: []byte("sec-f"), Perm: p, Replication: 1},
			{ID: 40, Type: ft.File, Name: []byte("sec-g"), Perm: p, Replication: 1},
		},
		Dirs: []ft.DirEntry{{Parent: ft.RootID, Children: []uint64{20}}, {Parent: 20, Children: []uint64{30, 40}}},
		Refs: []ft.Reference{{ReferredID: 40, HasDst: true, DstSnapshotID: 1}, {ReferredID: 40, Name: []byte("old"), LastSnapshotID: 1}},
	}
}

// TestValidation: each way an image's namespace can fail to be a tree of
// valid names fails the run as a protocol violation, before any row.
func TestValidation(t *testing.T) {
	if _, err := openImage(t, sample(), 1, defaults); err != nil {
		t.Fatalf("the valid sample: %v", err)
	}
	name := func(n []byte) func(*ft.Image) { return func(img *ft.Image) { img.INodes[2].Name = n } }
	for _, c := range []struct {
		name, want string
		edit       func(*ft.Image)
	}{
		{"duplicate inode ID", "appears twice", func(img *ft.Image) { img.INodes[3].ID = 30 }},
		{"no root", "no root directory", func(img *ft.Image) { img.INodes[0].ID = 10 }},
		{"root a file", "no root directory", func(img *ft.Image) { img.INodes[0].Type = ft.File }},
		{"count unlike the header", "its header says", func(img *ft.Image) { img.NumINodes = 5 }},
		{"two entries of one parent", "two entries", func(img *ft.Image) { img.Dirs = append(img.Dirs, ft.DirEntry{Parent: 20, Children: []uint64{40}}) }},
		{"missing parent", "parent 99", func(img *ft.Image) { img.Dirs[1].Parent = 99 }},
		{"missing child", "child 99", func(img *ft.Image) { img.Dirs[1].Children[0] = 99 }},
		{"missing referred inode", "refers to inode 99", func(img *ft.Image) { img.Refs[0].ReferredID = 99 }},
		{"reference out of range", "reference 2 of 2", func(img *ft.Image) { img.Dirs[1].RefChildren = []uint32{2} }},
		{"reference out of a 32-bit int's range", "reference 2147483648 of 2", func(img *ft.Image) { img.Dirs[1].RefChildren = []uint32{1 << 31} }},
		{"more entries than inodes", "more entries than", func(img *ft.Image) {
			for range 4 {
				img.Dirs = append(img.Dirs, ft.DirEntry{Parent: ft.RootID})
			}
		}},
		{"more rename destinations than inodes", "more rename destinations than", func(img *ft.Image) {
			for range 4 {
				img.Refs = append(img.Refs, ft.Reference{ReferredID: 40, HasDst: true, DstSnapshotID: 1})
			}
		}},
		{"more children than inodes", "more children than", func(img *ft.Image) { img.Dirs[0].Children = []uint64{20, 30, 30, 30} }},
		{"a record of more children than inodes", "more than 4 children", func(img *ft.Image) { img.Dirs[0].Children = []uint64{20, 30, 30, 30, 30} }},
		{"a record of more reference children than rename destinations", "more than 1 reference children", func(img *ft.Image) { img.Dirs[1].RefChildren = []uint32{0, 0, 0} }},
		{"live WithName reference", "no rename destination", func(img *ft.Image) {
			img.Dirs[1].Children, img.Dirs[1].RefChildren = []uint64{30}, []uint32{1}
		}},
		{"listed under two directories", "listed under two", func(img *ft.Image) { img.Dirs[0].Children = []uint64{20, 30} }},
		{"listed twice through a reference", "listed under two", func(img *ft.Image) { img.Dirs[1].RefChildren = []uint32{0} }},
		{"a cycle the root reaches", "listed under two", func(img *ft.Image) { img.Dirs[1].Children = append(img.Dirs[1].Children, 20) }},
		{"root as a child", "root is a child", func(img *ft.Image) { img.Dirs[1].Children = append(img.Dirs[1].Children, ft.RootID) }},
		{"a file with children", "a FILE, has children", func(img *ft.Image) { img.Dirs[1].Parent = 30; img.Dirs[1].Children = []uint64{40} }},
		{"empty name", "an empty name", name(nil)},
		{"name with a slash", "an empty name", name([]byte("a/b"))},
		{"name with NUL", "an empty name", name([]byte("a\x00"))},
		{"name .", "an empty name", name([]byte("."))},
		{"name ..", "an empty name", name([]byte(".."))},
		{"two files of one name", "two children of the name", func(img *ft.Image) { img.INodes[3].Name = []byte("sec-f") }},
		{"a file and a directory of one name", "two children of the name", func(img *ft.Image) {
			// sec-f-x sorts between the file sec-f and the directory sec-f/.
			img.INodes = append(img.INodes, ft.INode{ID: 50, Type: ft.Directory, Name: []byte("sec-f"), Perm: img.INodes[1].Perm})
			img.INodes[3].Name = []byte("sec-f-x")
			img.Dirs[1].Children = append(img.Dirs[1].Children, 50)
		}},
		{"replication over 16 bits", "replication", func(img *ft.Image) { img.INodes[2].Replication = 1 << 16 }},
		{"time beyond microseconds", "outside the range", func(img *ft.Image) { img.INodes[2].ModTime = 1 << 62 }},
	} {
		t.Run(c.name, func(t *testing.T) {
			img := sample()
			c.edit(img)
			_, err := openImage(t, img, 1, defaults)
			if !errors.Is(err, source.ErrProtocol) || !strings.Contains(err.Error(), c.want) {
				t.Fatalf("%v, want a protocol violation saying %q", err, c.want)
			}
			if strings.Contains(err.Error(), "sec-") {
				t.Fatalf("%v: carries a name", err)
			}
			if n := strings.Count(err.Error(), "hdfs: "); n != 1 {
				t.Fatalf("%v: hdfs: %d times", err, n)
			}
		})
	}
}

// TestWithNameNotHeld: a WithName reference, which only snapshot diffs
// name, costs the index nothing, however many an image holds.
func TestWithNameNotHeld(t *testing.T) {
	allocated := func(refs int) uint64 {
		img := sample()
		img.Codec = ft.Gzip
		for range refs {
			img.Refs = append(img.Refs, ft.Reference{ReferredID: 40, LastSnapshotID: 1})
		}
		path := filepath.Join(t.TempDir(), "fsimage")
		if _, err := img.WriteFile(path); err != nil {
			t.Fatal(err)
		}
		var before, after runtime.MemStats
		runtime.ReadMemStats(&before)
		if _, err := load(context.Background(), Options{Image: path, Nameservice: "ns", Common: importer.Common{Workers: 1}}, defaults); err != nil {
			t.Fatal(err)
		}
		runtime.ReadMemStats(&after)
		return after.TotalAlloc - before.TotalAlloc
	}
	if few, many := allocated(0), allocated(1<<20); many > few+1<<20 {
		t.Fatalf("a million WithName references allocated %d bytes, none %d", many, few)
	}
}

// TestUnreachableCycle: directories the root does not reach are not
// imported, even two that list each other. Every inode is listed at most
// once and the root never, so what the root reaches is a tree.
func TestUnreachableCycle(t *testing.T) {
	img := sample()
	p := img.INodes[1].Perm
	img.INodes = append(img.INodes, ft.INode{ID: 50, Type: ft.Directory, Name: []byte("x"), Perm: p}, ft.INode{ID: 60, Type: ft.Directory, Name: []byte("y"), Perm: p})
	img.Dirs = append(img.Dirs, ft.DirEntry{Parent: 50, Children: []uint64{60}}, ft.DirEntry{Parent: 60, Children: []uint64{50}})
	o := mustOpen(t, img, 1, defaults)
	if got := keys(list(t, context.Background(), o)); !slices.Equal(got, []string{"sec-d/", "sec-d/sec-f", "sec-d/sec-g"}) {
		t.Fatalf("keys %q", got)
	}
	if st := o.report(); st.Unreachable != 2 || st.Rows != st.Selected.Entries() {
		t.Fatalf("stats %+v", st)
	}
}

// TestOwnerNotUTF8: an owner name that is not UTF-8 fails the load; an id
// the string table lacks is null, counted.
func TestOwnerNotUTF8(t *testing.T) {
	img := sample()
	img.Strings[0].Str = "\xff"
	if _, err := openImage(t, img, 1, defaults); !errors.Is(err, source.ErrProtocol) || !strings.Contains(err.Error(), "not UTF-8") {
		t.Fatalf("%v", err)
	}
	img = sample()
	img.Strings = img.Strings[1:]
	o := mustOpen(t, img, 1, defaults)
	rows := list(t, context.Background(), o)
	if rows[0].Data.Has(hdfs.HasOwner) || !rows[0].Data.Has(hdfs.HasGroup) || o.r.unresolved.Load() != 3 {
		t.Fatalf("row %+v, %d unresolved", rows[0], o.r.unresolved.Load())
	}
}

// TestUnsupportedImage: a codec the decoder does not read is a refusal
// (source.ErrUnsupported), which the command reports with exit 2.
func TestUnsupportedImage(t *testing.T) {
	img := sample()
	img.EditSummary = func(s *ft.Summary) { s.Codec = "org.apache.hadoop.io.compress.SnappyCodec" }
	_, err := openImage(t, img, 1, defaults)
	if !errors.Is(err, source.ErrUnsupported) || !errors.Is(err, fsimage.ErrUnsupported) || !strings.Contains(err.Error(), "dfs.image.compress=false") {
		t.Fatalf("%v", err)
	}
}

// segments records the segments a walk hands out.
type segments struct {
	emitter
	spans []span
}

func (s *segments) Child(r dirRange) error {
	if r.InSeg {
		s.spans = append(s.spans, r.Seg)
	}
	return s.o.walk.Expand(s.ctx, r, s)
}

// TestWideDirectory: a directory wider than the chunk is its first chunk
// and segments that tile the rest, each at most a chunk, in order, with no
// gap or overlap; the rows are the directory's children in key order.
func TestWideDirectory(t *testing.T) {
	for _, width := range []int{1, 6, 7, 8, 20, 21} {
		img := &ft.Image{INodes: []ft.INode{{ID: ft.RootID, Type: ft.Directory}}, Dirs: []ft.DirEntry{{Parent: ft.RootID}}}
		var want []string
		for i := range width {
			id := ft.RootID + 1 + uint64(i)
			n := ft.INode{ID: id, Type: ft.File, Name: fmt.Appendf(nil, "f%03d", (i*11)%width)}
			if i%3 == 0 {
				n.Type = ft.Directory
			}
			img.INodes = append(img.INodes, n)
			img.Dirs[0].Children = append(img.Dirs[0].Children, id)
			want = append(want, string(n.Name)+map[bool]string{true: "/"}[n.Type == ft.Directory])
		}
		slices.Sort(want)
		const chunk = 7
		o := mustOpen(t, img, 1, tuning{frameBytes: 1 << 20, chunk: chunk})
		s := &segments{emitter: emitter{ctx: context.Background(), o: o}}
		if err := o.walk.Expand(s.ctx, o.walk.Root(), s); err != nil {
			t.Fatal(err)
		}
		if got := keys(s.rows); !slices.Equal(got, want) {
			t.Fatalf("width %d: %q, want %q", width, got, want)
		}
		at := uint32(min(width, chunk))
		for _, sp := range s.spans {
			if sp.lo != at || sp.hi <= sp.lo || sp.hi-sp.lo > chunk {
				t.Fatalf("width %d: segments %v", width, s.spans)
			}
			at = sp.hi
		}
		if at != uint32(width) || len(s.spans) != (width-1)/chunk {
			t.Fatalf("width %d: segments %v end at %d", width, s.spans, at)
		}
	}
}

// TestChunkNoWrap: a chunk's end past 2^32 positions is the directory's
// end, never a position wrapped around below its start.
func TestChunkNoWrap(t *testing.T) {
	o := mustOpen(t, sample(), 1, defaults)
	o.r.chunk = math.MaxUint32
	if got := keys(list(t, context.Background(), o)); !slices.Equal(got, []string{"sec-d/", "sec-d/sec-f", "sec-d/sec-g"}) {
		t.Fatalf("keys %q", got)
	}
}

// TestDeepChain: a chain of 3,000 directories, each the only child of the
// last, is listed in order to its end.
func TestDeepChain(t *testing.T) {
	var buf bytes.Buffer
	if _, err := ft.WriteSynthetic(&buf, ft.Synthetic{INodes: 3000, FanOut: 1, Width: 0, IDStride: 1 << 30}); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "fsimage")
	if err := os.WriteFile(path, buf.Bytes(), 0o600); err != nil {
		t.Fatal(err)
	}
	o, err := load(context.Background(), Options{Image: path, Nameservice: "ns"}, defaults)
	if err != nil {
		t.Fatal(err)
	}
	rows := list(t, context.Background(), o)
	if len(rows) != 2999 || strings.Count(rows[len(rows)-1].Key, "/") != 2999 || !slices.IsSortedFunc(rows, func(a, b schema.Row[hdfs.Entry]) int { return strings.Compare(a.Key, b.Key) }) {
		t.Fatalf("%d rows, the last %d deep", len(rows), strings.Count(rows[len(rows)-1].Key, "/"))
	}
}

// TestLongKey: a key of hdfs.MaxKey bytes, longer than any path HDFS
// creates, which a rename of an ancestor can leave in a namespace, is
// imported; a longer one refuses the import, naming its inode and length,
// not the key.
func TestLongKey(t *testing.T) {
	// chain is directories of 1,023-byte names, each the only child of the
	// last, the deepest keyed hdfs.MaxKey bytes; leaf adds a file in it.
	chain := func(leaf bool) *ft.Image {
		img := &ft.Image{INodes: []ft.INode{{ID: ft.RootID, Type: ft.Directory}}}
		parent := uint64(ft.RootID)
		for i := range hdfs.MaxKey / 1024 {
			id := ft.RootID + 1 + uint64(i)
			img.INodes = append(img.INodes, ft.INode{ID: id, Type: ft.Directory, Name: bytes.Repeat([]byte{'a'}, 1023)})
			img.Dirs = append(img.Dirs, ft.DirEntry{Parent: parent, Children: []uint64{id}})
			parent = id
		}
		if leaf {
			img.INodes = append(img.INodes, ft.INode{ID: parent + 1, Type: ft.File, Name: []byte("f"), Replication: 1})
			img.Dirs = append(img.Dirs, ft.DirEntry{Parent: parent, Children: []uint64{parent + 1}})
		}
		return img
	}
	rows := list(t, context.Background(), mustOpen(t, chain(false), 1, defaults))
	if k := rows[len(rows)-1].Key; len(k) != hdfs.MaxKey {
		t.Fatalf("the deepest key is %d bytes, want %d", len(k), hdfs.MaxKey)
	}
	img := chain(true)
	image := filepath.Join(t.TempDir(), "fsimage")
	if _, err := img.WriteFile(image); err != nil {
		t.Fatal(err)
	}
	rep, err := Run(context.Background(), Options{Image: image, Nameservice: "ns", Common: importer.Common{Destination: importer.Destination{Out: filepath.Join(t.TempDir(), "ds")}}})
	want := fmt.Sprintf("inode %d: a key of %d bytes", img.INodes[len(img.INodes)-1].ID, hdfs.MaxKey+1)
	if !errors.Is(err, source.ErrUnsupported) || !strings.Contains(err.Error(), want) || strings.Contains(err.Error(), "aaa") || rep.Rows != 0 {
		t.Fatalf("%v, report %+v: want a key past hdfs.MaxKey refused, saying %q", err, rep, want)
	}
}

// TestCancel: a walk canceled midway returns the context's error at the
// next directory or chunk, and an open canceled before it starts decodes
// nothing.
func TestCancel(t *testing.T) {
	var buf bytes.Buffer
	if _, err := ft.WriteSynthetic(&buf, ft.Synthetic{INodes: 5000, FanOut: 3, Width: 20}); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "fsimage")
	if err := os.WriteFile(path, buf.Bytes(), 0o600); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := load(ctx, Options{Image: path, Nameservice: "ns"}, defaults); !errors.Is(err, context.Canceled) {
		t.Fatalf("open: %v", err)
	}
	o, err := load(context.Background(), Options{Image: path, Nameservice: "ns"}, defaults)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel = context.WithCancel(context.Background())
	e := &cancelAt{emitter: emitter{ctx: ctx, o: o}, after: 100, cancel: cancel}
	if err := o.walk.Expand(ctx, o.walk.Root(), e); !errors.Is(err, context.Canceled) {
		t.Fatalf("walk: %v", err)
	}
	if n := len(e.rows); n < 100 || n > 100+defaults.chunk {
		t.Fatalf("%d rows after the cancel at 100", n)
	}
}

// cancelAt cancels once it holds after rows.
type cancelAt struct {
	emitter
	after  int
	cancel func()
}

func (c *cancelAt) Rows(rows []schema.Row[hdfs.Entry]) error {
	c.rows = append(c.rows, rows...)
	if len(c.rows) >= c.after {
		c.cancel()
	}
	return nil
}

func (c *cancelAt) Child(r dirRange) error { return c.o.walk.Expand(c.ctx, r, c) }

// model is a random namespace and the rows a listing of it must hold.
type model struct {
	img  *ft.Image
	want []string // "key kind inode", sorted by key bytes
}

// randomModel draws a namespace: random sparse IDs, names of bytes that
// stress the key order, every inode type, renamed children reached
// through DstReferences, WithName references, snapshot-only inodes (in no
// directory, and a whole unreachable directory), inodes, entries and
// children in random order.
func randomModel(r *rand.Rand) model {
	type inode struct {
		ft.INode
		path string
	}
	alphabet := []byte{'a', 'b', '-', '.', '0', ' ', 0xc3, 0xa9, 0xff, 0x7f}
	ids := map[uint64]bool{ft.RootID: true}
	newID := func() uint64 {
		for {
			id := ft.RootID + 1 + r.Uint64N(1<<40)
			if !ids[id] {
				ids[id] = true
				return id
			}
		}
	}
	nodes := []inode{{INode: ft.INode{ID: ft.RootID, Type: ft.Directory}}}
	kids := map[int][]int{} // parent index → child indices
	names := map[int]map[string]bool{0: {}}
	dirs := []int{0}
	n := 1 + r.IntN(400)
	for range n {
		p := dirs[r.IntN(len(dirs))]
		var name []byte
		for name == nil || names[p][string(name)] || string(name) == "." || string(name) == ".." {
			name = name[:0]
			for range 1 + r.IntN(3) {
				name = append(name, alphabet[r.IntN(len(alphabet))])
			}
		}
		names[p][string(name)] = true
		x := inode{INode: ft.INode{ID: newID(), Name: slices.Clone(name), Type: ft.File, Perm: ft.Perm(1, 1, 0o644),
			ModTime: r.Int64N(1 << 41), Replication: uint32(r.IntN(4))}}
		switch k := r.IntN(10); {
		case k < 3:
			x.Type = ft.Directory
		case k == 3:
			x.Type, x.Target = ft.Symlink, []byte("/t")
		}
		x.path = nodes[p].path + string(name)
		if x.Type == ft.Directory {
			x.path += "/"
			names[len(nodes)] = map[string]bool{}
			dirs = append(dirs, len(nodes))
		}
		kids[p] = append(kids[p], len(nodes))
		nodes = append(nodes, x)
	}
	m := model{img: &ft.Image{}}
	for _, x := range nodes[1:] {
		kind := map[ft.Type]string{ft.File: "file", ft.Directory: "dir", ft.Symlink: "symlink"}[x.Type]
		m.want = append(m.want, fmt.Sprintf("%s %s %d", x.path, kind, x.ID))
	}
	slices.SortFunc(m.want, func(a, b string) int {
		return bytes.Compare([]byte(a[:strings.LastIndexByte(a[:strings.LastIndexByte(a, ' ')], ' ')]), []byte(b[:strings.LastIndexByte(b[:strings.LastIndexByte(b, ' ')], ' ')]))
	})
	// Snapshot-only inodes: files in no directory, and a directory with a
	// child whose own entry the root never reaches.
	for range r.IntN(5) {
		nodes = append(nodes, inode{INode: ft.INode{ID: newID(), Type: ft.File, Name: []byte("gone")}})
	}
	if r.IntN(2) == 0 {
		d := len(nodes)
		nodes = append(nodes, inode{INode: ft.INode{ID: newID(), Type: ft.Directory, Name: []byte("gone-dir")}},
			inode{INode: ft.INode{ID: newID(), Type: ft.File, Name: []byte("x")}})
		kids[d] = []int{d + 1}
	}
	for _, i := range r.Perm(len(nodes)) {
		m.img.INodes = append(m.img.INodes, nodes[i].INode)
	}
	for range r.IntN(3) {
		m.img.Refs = append(m.img.Refs, ft.Reference{ReferredID: nodes[r.IntN(len(nodes))].ID, Name: []byte("old"), LastSnapshotID: 1})
	}
	for p, ks := range kids {
		e := ft.DirEntry{Parent: nodes[p].ID, Unpacked: r.IntN(2) == 0}
		for _, i := range r.Perm(len(ks)) {
			if r.IntN(8) == 0 {
				e.RefChildren = append(e.RefChildren, uint32(len(m.img.Refs)))
				m.img.Refs = append(m.img.Refs, ft.Reference{ReferredID: nodes[ks[i]].ID, HasDst: true, DstSnapshotID: 1})
			} else {
				e.Children = append(e.Children, nodes[ks[i]].ID)
			}
		}
		m.img.Dirs = append(m.img.Dirs, e)
	}
	r.Shuffle(len(m.img.Dirs), func(i, j int) { m.img.Dirs[i], m.img.Dirs[j] = m.img.Dirs[j], m.img.Dirs[i] })
	return m
}

// TestRandomNamespaces: random namespaces list exactly the rows of a naive
// reference (each live path keyed, all keys sorted by bytes), and one or
// many workers, small frames, a sub-sectioned and a compressed image build
// identical indexes.
func TestRandomNamespaces(t *testing.T) {
	small := tuning{frameBytes: 64, chunk: 5}
	for seed := range uint64(60) {
		r := rand.New(rand.NewPCG(seed, 854))
		m := randomModel(r)
		var first *index
		for _, c := range []struct {
			name    string
			o       ft.Options
			workers int
			t       tuning
		}{
			{"one worker", ft.Options{}, 1, defaults},
			{"small frames", ft.Options{}, 4, small},
			{"sub-sections", ft.Options{SubSection: 1 + r.IntN(40)}, 3, small},
			{"compressed", ft.Options{Codec: ft.Zlib}, 2, small},
		} {
			m.img.Options = c.o
			o := mustOpen(t, m.img, c.workers, c.t)
			got := list(t, context.Background(), o)
			lines := make([]string, len(got))
			for i := range got {
				lines[i] = fmt.Sprintf("%s %s %d", got[i].Key, got[i].Data.Kind, got[i].Data.Inode)
			}
			if !slices.Equal(lines, m.want) {
				t.Fatalf("seed %d %s: listed\n%q\nwant\n%q", seed, c.name, lines, m.want)
			}
			ix := o.r.ix
			if first == nil {
				first = ix
			} else if !slices.Equal(ix.nodes, first.nodes) || !slices.Equal(ix.kids, first.kids) || !bytes.Equal(ix.arena, first.arena) {
				t.Fatalf("seed %d: the %s index differs from the first", seed, c.name)
			}
		}
	}
}
