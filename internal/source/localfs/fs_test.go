// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package localfs

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"maps"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"sync"
	"testing"

	"github.com/varveio/swath/internal/bind"
	"github.com/varveio/swath/internal/order"
)

type collect struct {
	mu   sync.Mutex
	rows []Row
}

// unicodeNames: the file system refuses names that are not UTF-8 (NTFS names
// are UTF-16; APFS requires UTF-8).
var unicodeNames = runtime.GOOS == "windows" || runtime.GOOS == "darwin"

// permissionBits: chmod 0 makes a directory unreadable (Windows keeps only a
// read-only attribute, which does not stop a directory being listed).
var permissionBits = runtime.GOOS != "windows"

func (c *collect) Write(_ context.Context, segs [][]Row) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, s := range segs {
		c.rows = append(c.rows, s...)
	}
	return nil
}

func mk(t *testing.T, root, rel string, dir bool) {
	t.Helper()
	p := filepath.Join(root, filepath.FromSlash(rel))
	if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
		t.Fatal(err)
	}
	var err error
	if dir {
		err = os.MkdirAll(p, 0o755)
	} else {
		err = os.WriteFile(p, []byte("hello"), 0o644)
	}
	if err != nil {
		t.Fatal(err)
	}
}

// buildTree has the names that make the trailing-slash rule matter (a-b,
// a.b, a, a0, ab, a b) as files in one directory and as directories in
// another, bytes above 0x7f, symlinks (file, dir, dangling), a FIFO, a
// non-UTF-8 name, an unreadable directory and a directory large enough to be
// chunked.
func buildTree(t *testing.T) string {
	root := t.TempDir()
	tricky := []string{"a-b", "a.b", "a", "a0", "ab", "a b", "z", "~", "\x7f", "é", "日本"}
	for i, n := range tricky {
		mk(t, root, n, i%2 == 1)
		mk(t, root, "mixed/"+n, i%2 == 0)
		if i%2 == 1 {
			mk(t, root, n+"/inner.txt", false)
		} else {
			mk(t, root, "mixed/"+n+"/sub/leaf", false)
		}
	}
	mk(t, root, "empty", true)
	for i := range 5000 {
		mk(t, root, "big/f"+strconv.Itoa(i), false)
	}
	must := func(err error) {
		if err != nil {
			t.Fatal(err)
		}
	}
	must(os.Symlink("z", filepath.Join(root, "link-file")))
	must(os.Symlink("mixed", filepath.Join(root, "link-dir")))
	must(os.Symlink("/nonexistent", filepath.Join(root, "dangling")))
	if runtime.GOOS != "windows" {
		must(mkfifo(filepath.Join(root, "mixed", "fifo")))
	}
	if !unicodeNames {
		must(os.WriteFile(filepath.Join(root, "bad\xffname"), nil, 0o644))
		mk(t, root, "bad\xffdir/hidden", false)
	}
	mk(t, root, "locked/secret", false)
	must(os.Chmod(filepath.Join(root, "locked"), 0))
	t.Cleanup(func() { os.Chmod(filepath.Join(root, "locked"), 0o755) })
	return root
}

// oracle lists root with filepath.WalkDir and sorts the keys.
func oracle(t *testing.T, root string, dirs bool) []string {
	var keys []string
	filepath.WalkDir(root, func(p string, d fs.DirEntry, err error) error {
		if err != nil || p == root {
			return nil
		}
		rel, _ := filepath.Rel(root, p)
		rel = filepath.ToSlash(rel)
		if d.IsDir() {
			if dirs {
				keys = append(keys, rel+"/")
			}
			return nil
		}
		keys = append(keys, rel)
		return nil
	})
	slices.Sort(keys)
	return keys
}

func list(t *testing.T, root string, opt Options, workers, budget int) ([]Row, Stats) {
	t.Helper()
	p, err := New(root, opt)
	if err != nil {
		t.Fatal(err)
	}
	return walk(t, p, workers, budget)
}

// walk lists p's tree through the order stage.
func walk(t *testing.T, p *Provider, workers, budget int) ([]Row, Stats) {
	t.Helper()
	c := &collect{}
	if _, err := order.Run[Range, Entry](context.Background(), p, c, &Schema, order.Options{Workers: workers, Budget: int64(budget) * 256}); err != nil {
		t.Fatal(err)
	}
	return c.rows, p.Stats()
}

// TestDirOpensReported: the report's dir_opens carries what no other
// counter has (opens from an ancestor, directories not kept, the kept
// descriptors and, when an open fails, the reasons); the directories opened
// are dirs_read and are not repeated in it.
func TestDirOpensReported(t *testing.T) {
	root := t.TempDir()
	mk(t, root, "a/b/f", false)
	_, st := list(t, root, Options{Fields: Stat}, 2, 1<<12)
	if st.DirsRead != 3 || st.Errors() != 0 {
		t.Fatalf("dirs_read %d, errors %d %q", st.DirsRead, st.Errors(), st.Samples)
	}
	b, err := json.Marshal(st)
	if err != nil {
		t.Fatal(err)
	}
	var m struct {
		DirOpens map[string]json.RawMessage `json:"dir_opens"`
	}
	if err := json.Unmarshal(b, &m); err != nil {
		t.Fatal(err)
	}
	if got, want := slices.Sorted(maps.Keys(m.DirOpens)), []string{"max_kept", "peak_kept", "redescents", "refused"}; !slices.Equal(got, want) {
		t.Fatalf("dir_opens members %q, want %q: %s", got, want, b)
	}
}

func TestListingEqualsSortedOracle(t *testing.T) {
	root := buildTree(t)
	for _, portable := range []bool{false, true} {
		for _, fields := range []Fields{Names, Stat, Statx, Links} {
			if fields == Statx && (portable || !nativeEngine) || fields == Links && !handleLinks {
				continue
			}
			for _, noDirs := range []bool{false, true} {
				for _, wb := range [][2]int{{1, 1}, {4, 7}, {8, 1 << 20}} {
					name := fmt.Sprintf("portable=%v/%s/nodirs=%v/w%d_b%d", portable, fields, noDirs, wb[0], wb[1])
					t.Run(name, func(t *testing.T) {
						rows, st := list(t, root, Options{Fields: fields, NoDirs: noDirs, LinkTarget: true, Portable: portable}, wb[0], wb[1])
						keys := make([]string, len(rows))
						for i := range rows {
							keys[i] = rows[i].Key
						}
						want := oracle(t, root, !noDirs)
						if !slices.Equal(keys, want) {
							t.Fatalf("sequence differs: got %d keys, want %d", len(keys), len(want))
						}
						// Names that are not UTF-8 are listed with their exact bytes.
						if !unicodeNames && (!slices.Contains(keys, "bad\xffname") || !slices.Contains(keys, "bad\xffdir/hidden")) {
							t.Error("names that are not UTF-8 were not listed byte for byte")
						}
						if permissionBits && os.Geteuid() != 0 && st.OpenErrors == 0 {
							t.Error("unreadable directory not counted")
						}
						if !portable && nativeEngine && fields != Names && st.Chunks == 0 {
							t.Error("5000-entry directory was not chunked")
						}
						// The 5000-entry directory takes more than one read: a stat tier hints between them.
						if !portable && nativeEngine && (st.ReaddirplusHints > 0) != (fields != Names) {
							t.Errorf("readdirplus_hints %d at the %s tier", st.ReaddirplusHints, fields)
						}
						checkRows(t, rows, fields, portable)
					})
				}
			}
		}
	}
}

func checkRows(t *testing.T, rows []Row, fields Fields, portable bool) {
	t.Helper()
	by := map[string]Entry{}
	for _, r := range rows {
		by[r.Key] = r.Data
	}
	want := map[string]Kind{"z": KindFile, "link-file": KindSymlink, "link-dir": KindSymlink, "dangling": KindSymlink}
	if runtime.GOOS != "windows" {
		want["mixed/fifo"] = KindFIFO
	}
	for k, kind := range want {
		if by[k].Kind != kind {
			t.Errorf("%s: kind %v, want %v", k, by[k].Kind, kind)
		}
	}
	z := by["z"]
	if fields == Names {
		if z.Present != 0 {
			t.Errorf("names tier filled values: %b", z.Present)
		}
		return
	}
	if z.Size != 5 || !z.Has(HasSize|HasMtime|HasMode) {
		t.Errorf("z: size %d presence %b", z.Size, z.Present)
	}
	if (runtime.GOOS == "linux" || runtime.GOOS == "darwin") && (!z.Has(HasStat) || z.Inode == 0 || z.Nlink != 1) {
		t.Errorf("z: stat fields missing: %+v", z)
	}
	if runtime.GOOS == "darwin" && !z.Has(HasBtime) {
		t.Errorf("z: no birth time on darwin: %+v", z)
	}
	// A directory has a row of its own but with --no-dirs; the caller
	// checks which rows are listed.
	for k, n := range map[string]uint32{"z": 1, "dangling": 1, "mixed/": 1} {
		if e, ok := by[k]; fields == Links && (ok || k != "mixed/") && (e.Nlink != n || !e.Has(HasNlink|HasDev)) {
			t.Errorf("links tier: %s: nlink %d, presence %b", k, e.Nlink, e.Present)
		}
	}
	if l := by["link-file"]; l.LinkTarget != "z" || !l.Has(HasLink) {
		t.Errorf("link target %q", l.LinkTarget)
	}
	if fields == Statx && !z.Has(HasBtime) {
		t.Log("filesystem reports no birth time") // tmpfs, older kernels
	}
}

// TestTierNames: every tier parses from its name; the links tier lists on
// Windows only, and is refused where the stat tier reads link counts.
func TestTierNames(t *testing.T) {
	for _, f := range []Fields{Stat, Names, Statx, Links} {
		if g, err := ParseFields(f.String()); err != nil || g != f {
			t.Errorf("%s: %v, %v", f, g, err)
		}
	}
	if _, err := ParseFields("handles"); err == nil {
		t.Error("an unknown tier parsed")
	}
	_, err := New(t.TempDir(), Options{Fields: Links})
	if handleLinks != (err == nil) || !handleLinks && !errors.Is(err, errLinksTier) {
		t.Errorf("links tier: %v", err)
	}
}

// TestFileRoot: a root that is not a directory lists as its one entry,
// keyed by its name, with both engines and at the names tier.
func TestFileRoot(t *testing.T) {
	root := t.TempDir()
	mk(t, root, "d/f", false)
	file := filepath.Join(root, "d", "f")
	for _, opt := range []Options{{}, {Portable: true}, {Fields: Names}} {
		rows, st := list(t, file, opt, 2, 100)
		if len(rows) != 1 || rows[0].Key != "f" || rows[0].Data.Kind != KindFile || st.Files != 1 || st.Dirs != 0 {
			t.Fatalf("%+v: rows %+v, stats %+v", opt, rows, st)
		}
		if _, sized := Schema.Columns[0].Int(&rows[0].Data); sized == (opt.Fields == Names) {
			t.Fatalf("%+v: size present %v", opt, sized)
		}
	}
}

// TestUnreadableRoot: a root directory that cannot be opened is refused as
// one that does not exist, so no run commits an empty listing of it.
func TestUnreadableRoot(t *testing.T) {
	if !permissionBits || os.Geteuid() == 0 {
		t.Skip("needs permission bits that bind the process")
	}
	root := filepath.Join(t.TempDir(), "locked")
	mk(t, root, "f", false)
	if err := os.Chmod(root, 0); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chmod(root, 0o755) })
	if _, err := New(root, Options{}); !errors.Is(err, fs.ErrPermission) {
		t.Fatalf("New on an unreadable root: %v, want a permission error", err)
	}
}

// TestFileRootAsListed: a file root's row is the row its directory's
// listing gives the same entry, at every tier and with both engines: the
// statx tier's birth time included, and a symbolic link as itself, with
// its target, not followed.
func TestFileRootAsListed(t *testing.T) {
	root := t.TempDir()
	mk(t, root, "d/f", false)
	names := []string{"f"}
	if runtime.GOOS != "windows" {
		if err := os.Symlink("f", filepath.Join(root, "d", "l")); err != nil {
			t.Fatal(err)
		}
		names = append(names, "l")
	}
	for _, portable := range []bool{false, true} {
		for _, fields := range []Fields{Names, Stat, Statx, Links} {
			if fields == Statx && (portable || !nativeEngine) || fields == Links && !handleLinks {
				continue
			}
			opt := Options{Portable: portable, Fields: fields, LinkTarget: true}
			dir, _ := list(t, filepath.Join(root, "d"), opt, 2, 100)
			for _, name := range names {
				rows, _ := list(t, filepath.Join(root, "d", name), opt, 2, 100)
				i := slices.IndexFunc(dir, func(r Row) bool { return r.Key == name })
				if name == "l" && len(rows) == 1 && i >= 0 {
					rows[0].Data.Atime = dir[i].Data.Atime // reading a link's target touches it
				}
				if len(rows) != 1 || i < 0 || rows[0] != dir[i] {
					t.Errorf("portable=%v %v %s: file root %+v, listed %+v", portable, fields, name, rows, dir)
				}
			}
		}
	}
}

func TestSkipDirectory(t *testing.T) {
	root := t.TempDir()
	for _, f := range []string{"a/1", "a/out/data/x", "b"} {
		mk(t, root, f, false)
	}
	for _, portable := range []bool{false, true} {
		rows, st := list(t, root, Options{Skip: map[string]bool{"a/out/": true}, Portable: portable}, 2, 100)
		var keys []string
		for _, r := range rows {
			keys = append(keys, r.Key)
		}
		if !slices.Equal(keys, []string{"a/", "a/1", "b"}) || st.Skipped != 1 {
			t.Fatalf("portable=%v: keys %q skipped %d", portable, keys, st.Skipped)
		}
	}
}

// TestCancelReleasesChunkFDs: a run that fails while large-directory chunks
// are still queued releases their shared directory descriptor (the order
// stage disposes ranges it never expands).
func TestCancelReleasesChunkFDs(t *testing.T) {
	if !nativeEngine {
		t.Skip("chunks are a getdents-engine feature")
	}
	root := t.TempDir()
	for d := range 6 {
		dir := filepath.Join(root, fmt.Sprintf("big%d", d))
		os.Mkdir(dir, 0o755)
		for i := range 5000 {
			os.WriteFile(filepath.Join(dir, fmt.Sprintf("f%05d", i)), nil, 0o644)
		}
	}
	fds := func() int { ents, _ := os.ReadDir("/proc/self/fd"); return len(ents) }
	before := -1
	for i := range 6 { // the first run warms up the runtime's own descriptors (poller)
		if i == 1 {
			before = fds()
		}
		p, err := New(root, Options{Fields: Stat})
		if err != nil {
			t.Fatal(err)
		}
		c := &failAfter{n: 3000}
		if _, err := order.Run[Range, Entry](context.Background(), p, c, &Schema, order.Options{Workers: 4, Budget: 2000 * 256}); err == nil {
			t.Fatal("sink failure not reported")
		}
	}
	if after := fds(); after > before+2 {
		ents, _ := os.ReadDir("/proc/self/fd")
		var targets []string
		for _, e := range ents {
			l, _ := os.Readlink("/proc/self/fd/" + e.Name())
			targets = append(targets, l)
		}
		t.Fatalf("descriptors leaked: %d before, %d after: %v", before, after, targets)
	}
}

type failAfter struct{ n, seen int }

func (f *failAfter) Write(_ context.Context, segs [][]Row) error {
	for _, s := range segs {
		f.seen += len(s)
	}
	if f.seen >= f.n {
		return errors.New("sink failed")
	}
	return nil
}

// TestUnsortedCountEqualsSortedListing: a count does not sort a
// directory's entries (Opened.Begin sets unsorted and order's Unordered), yet
// it sees the same keys, sizes and counts as a sorted listing, at every
// tier and with a chunked directory.
func TestUnsortedCountEqualsSortedListing(t *testing.T) {
	root := buildTree(t)
	for _, portable := range []bool{false, true} {
		for _, fields := range []Fields{Names, Stat, Statx, Links} {
			if fields == Statx && (portable || !nativeEngine) || fields == Links && !handleLinks {
				continue
			}
			t.Run(fmt.Sprintf("portable=%v/%s", portable, fields), func(t *testing.T) {
				opt := Options{Fields: fields, LinkTarget: true, Portable: portable}
				sorted, want := list(t, root, opt, 4, 7)
				src, err := Open(root, opt, nil)
				if err != nil {
					t.Fatal(err)
				}
				p := src.p
				st, err := listOpened(context.Background(), src, nil, true, bind.Env{Order: order.Options{Workers: 4}}, nil)
				if err != nil {
					t.Fatal(err)
				}
				got := p.Stats()
				if st.Rows != int64(len(sorted)) || got.Files != want.Files || got.Dirs != want.Dirs || got.Bytes != want.Bytes {
					t.Fatalf("count: rows %d files %d dirs %d bytes %d; listing: rows %d files %d dirs %d bytes %d",
						st.Rows, got.Files, got.Dirs, got.Bytes, len(sorted), want.Files, want.Dirs, want.Bytes)
				}
				if got.Unsorted != got.DirsRead {
					t.Fatalf("unsorted_dirs %d, want every directory read (%d)", got.Unsorted, got.DirsRead)
				}
				// The Linux engine reads in slabs: every directory read is a slab at least, the 5000-entry
				// directory one (5000 < slabEntries) handed out as chunks at a stat tier, and nothing sorted.
				if !portable && nativeEngine && (got.Slabs < got.DirsRead || got.ParallelSorts != 0 || (got.Chunks == 0) != (fields == Names)) {
					t.Fatalf("count_slabs %d for %d directories, chunks %d, parallel_sorts %d", got.Slabs, got.DirsRead, got.Chunks, got.ParallelSorts)
				}
				// The same keys, through a sink on the provider the run left unsorted.
				c := &collect{}
				if _, err := order.CountWithSink[Range, Entry](context.Background(), p, nil, order.Options{Workers: 4, Unordered: true}, c); err != nil {
					t.Fatal(err)
				}
				keys := make([]string, len(c.rows))
				for i := range c.rows {
					keys[i] = c.rows[i].Key
				}
				slices.Sort(keys)
				if !slices.Equal(keys, oracle(t, root, true)) {
					t.Fatalf("count saw %d keys, want the listing's %d", len(keys), len(sorted))
				}
			})
		}
	}
}
