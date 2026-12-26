// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package hdfsfsimage

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"math/rand/v2"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"testing"
	"unicode/utf8"

	"github.com/varveio/swath/internal/importer"
	"github.com/varveio/swath/internal/importer/hdfsfsimage/fsimage"
	ft "github.com/varveio/swath/internal/importer/hdfsfsimage/fsimage/fsimagetest"
	"github.com/varveio/swath/internal/source/hdfs"
)

// writeImage writes img to a file of its own.
func writeImage(t testing.TB, img *ft.Image) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "fsimage")
	if _, err := img.WriteFile(path); err != nil {
		t.Fatal(err)
	}
	return path
}

// loadFile loads opt.Image as Run does, in batches of frameBytes.
func loadFile(opt Options, frameBytes int) (*job, error) {
	opt.Nameservice = "ns"
	if err := opt.Complete(); err != nil {
		return nil, err
	}
	if err := opt.check(); err != nil {
		return nil, err
	}
	im := &job{opt: opt, rep: &Report{}}
	return im, im.load(context.Background(), frameBytes)
}

// loadImage is loadFile of img.
func loadImage(t testing.TB, img *ft.Image, opt Options, frameBytes int) (*job, error) {
	t.Helper()
	opt.Image = writeImage(t, img)
	return loadFile(opt, frameBytes)
}

func mustLoad(t testing.TB, img *ft.Image, opt Options, frameBytes int) *job {
	t.Helper()
	im, err := loadImage(t, img, opt, frameBytes)
	if err != nil {
		t.Fatal(err)
	}
	return im
}

// drain is every row im has to import, in the order read, which must be as
// many as it counted.
func drain(t testing.TB, im *job) []row {
	t.Helper()
	var out []row
	for {
		rows, err := im.rows.Read()
		if err == io.EOF {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		out = append(out, rows...)
	}
	if n := im.rep.Counts.total(); n != int64(len(out)) {
		t.Fatalf("%d rows, %d inodes counted", len(out), n)
	}
	return out
}

// keys is rows' keys.
func keys(rows []row) []string {
	out := make([]string, len(rows))
	for i := range rows {
		out[i] = rows[i].Key
	}
	return out
}

// lines is rows as "key kind inode".
func lines(rows []row) []string {
	out := make([]string, len(rows))
	for i := range rows {
		out[i] = fmt.Sprintf("%s %s %d", rows[i].Key, rows[i].Data.Kind, rows[i].Data.Inode)
	}
	return out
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
// valid names refuses it, before any row.
func TestValidation(t *testing.T) {
	if _, err := loadImage(t, sample(), Options{}, frameBytes); err != nil {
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
		{"a name longer than any path", "a name of 24001 bytes", name(bytes.Repeat([]byte("sec-"), hdfs.MaxPathBytes/4+1)[:hdfs.MaxPathBytes+1])},
		{"such a name out of the root's reach", "a name of 24001 bytes", func(img *ft.Image) {
			img.INodes = append(img.INodes, ft.INode{ID: 50, Type: ft.File, Name: make([]byte, hdfs.MaxPathBytes+1)})
		}},
		{"a target longer than any path", "a symlink target of 24001 bytes", func(img *ft.Image) {
			img.INodes[2].Type, img.INodes[2].Target = ft.Symlink, make([]byte, hdfs.MaxPathBytes+1)
		}},
		{"an owner longer than any path", "a string of 24001 bytes", func(img *ft.Image) {
			img.Strings = []ft.String{{ID: ft.Key(ft.UserOrdinal, 1), Str: strings.Repeat("sec-", hdfs.MaxPathBytes/4+1)[:hdfs.MaxPathBytes+1]}}
		}},
		{"files of 2^63 bytes in all", "more than 9223372036854775807 bytes", func(img *ft.Image) {
			img.INodes[2].Blocks, img.INodes[3].Blocks = []ft.Block{{ID: 1, NumBytes: math.MaxInt64}}, []ft.Block{{ID: 2, NumBytes: 1}}
		}},
		{"time beyond microseconds", "outside the range", func(img *ft.Image) { img.INodes[2].ModTime = 1 << 62 }},
	} {
		t.Run(c.name, func(t *testing.T) {
			img := sample()
			c.edit(img)
			_, err := loadImage(t, img, Options{}, frameBytes)
			if !errors.Is(err, importer.ErrMalformed) && !errors.Is(err, fsimage.ErrFormat) && !errors.Is(err, fsimage.ErrLimit) || !strings.Contains(err.Error(), c.want) {
				t.Fatalf("%v, want the image refused as malformed, saying %q", err, c.want)
			}
			if strings.Contains(err.Error(), "sec-") {
				t.Fatalf("%v: carries a name", err)
			}
		})
	}
}

// TestLengthsSum: files of 2^63-1 bytes in all, the most a total holds, are
// imported.
func TestLengthsSum(t *testing.T) {
	img := sample()
	img.INodes[2].Blocks, img.INodes[3].Blocks = []ft.Block{{ID: 1, NumBytes: math.MaxInt64 - 1}}, []ft.Block{{ID: 2, NumBytes: 1}}
	drain(t, mustLoad(t, img, Options{}, frameBytes))
}

// TestWithNameReferent: a WithName reference is only an old name in a
// snapshot, so one to an inode the image lacks changes no row; a directory
// that lists one is refused (TestValidation, "live WithName reference").
func TestWithNameReferent(t *testing.T) {
	want := lines(drain(t, mustLoad(t, sample(), Options{}, frameBytes)))
	img := sample()
	img.Refs = append(img.Refs, ft.Reference{ReferredID: 99, LastSnapshotID: 1}, ft.Reference{ReferredID: ft.RootID, LastSnapshotID: 1})
	if got := lines(drain(t, mustLoad(t, img, Options{}, frameBytes))); !slices.Equal(got, want) {
		t.Fatalf("listed %q, want %q", got, want)
	}
}

// cancelWhen is a context that is canceled when when says so.
type cancelWhen struct {
	context.Context
	when func() bool
}

func (c cancelWhen) Err() error {
	if c.when() {
		return context.Canceled
	}
	return nil
}

// TestBuildCanceled: a cancellation stops the index's build at each phase
// that reads nothing: before the IDs are sorted, before a directory's
// children are, and before a directory is counted.
func TestBuildCanceled(t *testing.T) {
	b, _ := sample().MustBuild()
	im, err := fsimage.Open(bytes.NewReader(b), int64(len(b)))
	if err != nil {
		t.Fatal(err)
	}
	bl := &builder{im: im, workers: 1, frameBytes: frameBytes, ix: &index{}}
	decoded := cancelWhen{context.Background(), func() bool { return len(bl.ix.nodes) > 0 }}
	if err := bl.build(decoded); !errors.Is(err, context.Canceled) || bl.ids != nil {
		t.Errorf("canceled once the inodes were decoded: %v, %d IDs sorted", err, len(bl.ids))
	}
	bl = &builder{im: im, workers: 1, frameBytes: frameBytes, ix: &index{}}
	if err := bl.build(context.Background()); err != nil {
		t.Fatal(err)
	}
	canceled, cancel := context.WithCancel(context.Background())
	cancel()
	if err := bl.order(canceled); !errors.Is(err, context.Canceled) {
		t.Errorf("sorting directories: %v", err)
	}
	if n, err := bl.ix.tally(canceled, bl.ix.root); !errors.Is(err, context.Canceled) {
		t.Errorf("counting: %+v, %v", n, err)
	}
}

// heldReader holds the read at offset at until released.
type heldReader struct {
	io.ReaderAt
	at            int64
	held, release chan struct{}
}

func (h *heldReader) ReadAt(p []byte, off int64) (int, error) {
	if off == h.at {
		close(h.held)
		<-h.release
	}
	return h.ReaderAt.ReadAt(p, off)
}

// TestDecodeCanceled: a cancellation while the directories are read, the
// inodes indexed, ends the import with it.
func TestDecodeCanceled(t *testing.T) {
	b, sum := sample().MustBuild()
	r := &heldReader{bytes.NewReader(b), int64(sum.Find(fsimage.SectionINodeDir).Offset), make(chan struct{}), make(chan struct{})}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	im := &job{opt: Options{Common: importer.Common{Workers: 2}}, rep: &Report{}}
	done := make(chan error, 1)
	go func() { done <- im.decode(ctx, r, int64(len(b)), nil, frameBytes) }()
	select {
	case <-r.held:
	case err := <-done:
		t.Fatalf("ended before the directories were read: %v", err)
	}
	cancel()
	close(r.release)
	if err := <-done; !errors.Is(err, context.Canceled) || im.rep.Counts.INodes != 0 {
		t.Fatalf("%v, counts %+v, want the build canceled", err, im.rep.Counts)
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
		path := writeImage(t, img)
		var before, after runtime.MemStats
		runtime.ReadMemStats(&before)
		if _, err := loadFile(Options{Image: path, Common: importer.Common{Workers: 1}}, frameBytes); err != nil {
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
	im := mustLoad(t, img, Options{}, frameBytes)
	if got := keys(drain(t, im)); !slices.Equal(got, []string{"sec-d/", "sec-d/sec-f", "sec-d/sec-g"}) {
		t.Fatalf("keys %q", got)
	}
	if n := im.rep.Counts; n.INodes != 6 || n.Unreachable != 2 {
		t.Fatalf("counts %+v", n)
	}
}

// TestOwnerNotUTF8: an owner name that is not UTF-8 fails the load; an id
// the string table lacks is null, counted.
func TestOwnerNotUTF8(t *testing.T) {
	img := sample()
	img.Strings[0].Str = "\xff"
	if _, err := loadImage(t, img, Options{}, frameBytes); !errors.Is(err, fsimage.ErrFormat) || !strings.Contains(err.Error(), "not UTF-8") {
		t.Fatalf("%v", err)
	}
	img = sample()
	img.Strings = img.Strings[1:]
	im := mustLoad(t, img, Options{}, frameBytes)
	rows := drain(t, im)
	if rows[0].Data.Has(hdfs.HasOwner) || !rows[0].Data.Has(hdfs.HasGroup) || im.rows.unnamed != 3 {
		t.Fatalf("row %+v, %d unnamed", rows[0], im.rows.unnamed)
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
	im, err := loadFile(Options{Image: path}, frameBytes)
	if err != nil {
		t.Fatal(err)
	}
	rows := drain(t, im)
	if len(rows) != 2999 || strings.Count(rows[len(rows)-1].Key, "/") != 2999 || !slices.IsSortedFunc(rows, func(a, b row) int { return strings.Compare(a.Key, b.Key) }) {
		t.Fatalf("%d rows, the last %d deep", len(rows), strings.Count(rows[len(rows)-1].Key, "/"))
	}
}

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
	const small = 64
	for seed := range uint64(60) {
		r := rand.New(rand.NewPCG(seed, 854))
		m := randomModel(r)
		var first *index
		for _, c := range []struct {
			name    string
			o       ft.Options
			workers int
			frame   int
		}{
			{"one worker", ft.Options{}, 1, frameBytes},
			{"small frames", ft.Options{}, 4, small},
			{"sub-sections", ft.Options{SubSection: 1 + r.IntN(40)}, 3, small},
			{"compressed", ft.Options{Codec: ft.Zlib}, 2, small},
		} {
			m.img.Options = c.o
			im := mustLoad(t, m.img, Options{Common: importer.Common{Workers: c.workers}}, c.frame)
			if got := lines(drain(t, im)); !slices.Equal(got, m.want) {
				t.Fatalf("seed %d %s: listed\n%q\nwant\n%q", seed, c.name, got, m.want)
			}
			ix := im.rows.ix
			if first == nil {
				first = ix
			} else if !slices.Equal(ix.nodes, first.nodes) || !slices.Equal(ix.kids, first.kids) || !bytes.Equal(ix.arena, first.arena) {
				t.Fatalf("seed %d: the %s index differs from the first", seed, c.name)
			}
		}
	}
}

// TestRandomPrefixes: an import of any directory of a random namespace
// (--prefix) lists exactly the rows of the naive reference below it, in
// the same order, the directory's own row left out: an empty directory
// lists nothing, and a directory reached through a rename reference is
// found under the name it is listed by.
func TestRandomPrefixes(t *testing.T) {
	for seed := range uint64(40) {
		r := rand.New(rand.NewPCG(seed, 911))
		m := randomModel(r)
		path := writeImage(t, m.img)
		var dirs []string
		for _, w := range m.want {
			if key, kind := split(w); kind == "dir" && utf8.ValidString(key) { // Common.Complete takes no other
				dirs = append(dirs, key)
			}
		}
		// Five directories a namespace, the deepest among them.
		r.Shuffle(len(dirs), func(i, j int) { dirs[i], dirs[j] = dirs[j], dirs[i] })
		if len(dirs) > 0 {
			deepest := slices.MaxFunc(dirs, func(a, b string) int { return strings.Count(a, "/") - strings.Count(b, "/") })
			dirs = append(dirs[:min(len(dirs), 4)], deepest)
		}
		for _, d := range dirs {
			im, err := loadFile(Options{Image: path, Common: importer.Common{Prefix: d, Workers: 1 + int(seed%3)}}, 64)
			if err != nil {
				t.Fatalf("seed %d prefix %+q: %v", seed, d, err)
			}
			var want []string
			for _, w := range m.want {
				if key, _ := split(w); strings.HasPrefix(key, d) && key != d {
					want = append(want, w)
				}
			}
			if got := lines(drain(t, im)); !slices.Equal(got, want) {
				t.Fatalf("seed %d prefix %+q: listed\n%q\nwant\n%q", seed, d, got, want)
			}
		}
	}
}

// split is the key and kind of a model's line "key kind inode", whose key
// may hold spaces.
func split(line string) (key, kind string) {
	line = line[:strings.LastIndexByte(line, ' ')]
	i := strings.LastIndexByte(line, ' ')
	return line[:i], line[i+1:]
}
