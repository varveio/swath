// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package localfs

import (
	"encoding/json"
	"errors"
	"maps"
	"os"
	"path/filepath"
	"sync"
	"testing"

	"golang.org/x/sys/windows"

	"github.com/varveio/swath/reader/listing"
)

// linksTree builds, below a new directory, a file a/f with a second name
// b/f-link (a hard link), grown by 1 MiB through a/f after the link was
// made, which leaves b/f-link's directory entry behind
// (docs/internals/measurements.md); a file c; a symbolic link s to a/f; a
// junction j to a/; and an empty directory e/. It returns the directory
// and its volume's serial number.
func linksTree(t *testing.T) (string, uint32) {
	t.Helper()
	root := t.TempDir()
	mk(t, root, "a", true)
	mk(t, root, "b", true)
	mk(t, root, "e", true)
	mk(t, root, "c", false)
	f := filepath.Join(root, "a", "f")
	writeFile(t, f, compressible(10000))
	if err := os.Link(f, filepath.Join(root, "b", "f-link")); err != nil {
		t.Fatal(err)
	}
	w, err := os.OpenFile(f, os.O_WRONLY|os.O_APPEND, 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := w.Write(make([]byte, 1<<20)); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(f, filepath.Join(root, "s")); err != nil {
		t.Fatal(err)
	}
	junction(t, filepath.Join(root, "j"), filepath.Join(root, "a"))
	vp, err := windows.UTF16PtrFromString(filepath.VolumeName(root) + `\`)
	if err != nil {
		t.Fatal(err)
	}
	var serial uint32
	if err := windows.GetVolumeInformation(vp, nil, 0, &serial, nil, nil, nil, 0); err != nil {
		t.Fatal(err)
	}
	return root, serial
}

// TestLinksTier: at the links tier a Windows listing reads each entry
// through a handle of its own. Both names of a hard-linked file have nlink
// 2, one dev (the volume's serial number) and one inode, and the length and
// space on disk a handle to the file gives, though the file grew through
// one name after the other was made; every other entry has nlink 1 and the
// same dev. A symbolic link and a junction are read as themselves, never
// followed. --one-file-system stops no directory for its dev. The stat tier
// opens no file (Handles.Files 0) and leaves nlink null, but gives every
// row the same dev, from the enumeration; the names tier opens nothing.
func TestLinksTier(t *testing.T) {
	root, serial := linksTree(t)
	const grown = 10000 + 1<<20
	for _, onefs := range []bool{false, true} {
		rows, st := list(t, root, Options{Fields: Links, LinkTarget: true, OneFilesystem: onefs}, 4, 1<<12)
		if st.Errors() != 0 || st.OtherDevice != 0 {
			t.Fatalf("onefs=%v: errors %d, other devices %d: %q", onefs, st.Errors(), st.OtherDevice, st.Samples)
		}
		by := map[string]Entry{}
		for _, r := range rows {
			by[r.Key] = r.Data
			s, idx, err := handleInfo(filepath.Join(root, filepath.FromSlash(r.Key)))
			if err != nil {
				t.Fatal(err)
			}
			d := r.Data
			if !d.Has(HasNlink|HasDev|HasInode|HasBlocks) || d.Dev != int64(serial) || d.Nlink != s.NumberOfLinks || d.Inode != idx ||
				d.Blocks != s.AllocationSize || d.Kind != KindDir && d.Size != s.EndOfFile {
				t.Errorf("onefs=%v: %s: nlink %d dev %d inode %d allocated %d size %d (present %b); the handle's %d, %d, %d, %d, %d",
					onefs, r.Key, d.Nlink, d.Dev, d.Inode, d.Blocks, d.Size, d.Present, s.NumberOfLinks, serial, idx, s.AllocationSize, s.EndOfFile)
			}
		}
		want := map[string]uint32{"a/": 1, "a/f": 2, "b/": 1, "b/f-link": 2, "c": 1, "e/": 1, "j": 1, "s": 1}
		if len(rows) != len(want) {
			t.Fatalf("onefs=%v: %d rows, want %d", onefs, len(rows), len(want))
		}
		for k, n := range want {
			if e, ok := by[k]; !ok || e.Nlink != n {
				t.Errorf("onefs=%v: %s: nlink %d (listed %v), want %d", onefs, k, e.Nlink, ok, n)
			}
		}
		if a, b := by["a/f"], by["b/f-link"]; a.Inode != b.Inode || a.Size != grown || b.Size != grown || a.Blocks != b.Blocks {
			t.Errorf("onefs=%v: a/f inode %d size %d allocated %d, b/f-link %d %d %d", onefs, a.Inode, a.Size, a.Blocks, b.Inode, b.Size, b.Blocks)
		}
		if by["s"].Kind != KindSymlink || by["j"].Kind != KindSymlink {
			t.Errorf("onefs=%v: s %v, j %v", onefs, by["s"].Kind, by["j"].Kind)
		}
		if st.Handles.Files != 5 || st.Handles.Dirs != 3 || len(st.Handles.Failed) != 0 {
			t.Errorf("onefs=%v: handles %+v, want 5 files and 3 directories", onefs, st.Handles)
		}
	}

	rows, st := list(t, root, Options{LinkTarget: true}, 4, 1<<12)
	if st.Handles.Files != 0 || st.Handles.Dirs != 3 {
		t.Errorf("stat tier: handles %+v, want no file and 3 directories", st.Handles)
	}
	if len(rows) != 8 {
		t.Fatalf("stat tier: %d rows, want 8", len(rows))
	}
	for _, r := range rows {
		if r.Data.Has(HasNlink) || !r.Data.Has(HasDev) || r.Data.Dev != int64(serial) {
			t.Errorf("stat tier: %s: nlink %d dev %d (present %b), want no nlink and dev %d", r.Key, r.Data.Nlink, r.Data.Dev, r.Data.Present, serial)
		}
	}
	if _, st := list(t, root, Options{Fields: Names}, 4, 1<<12); st.Handles.Files != 0 || st.Handles.Dirs != 0 {
		t.Errorf("names tier: handles %+v", st.Handles)
	}
	if !LinksRead(Links) || LinksRead(Stat) || LinksRead(Names) || !BlocksRead(Links) || !BlocksMayLack(Links) {
		t.Errorf("LinksRead links %v stat %v names %v, BlocksRead %v, BlocksMayLack %v",
			LinksRead(Links), LinksRead(Stat), LinksRead(Names), BlocksRead(Links), BlocksMayLack(Links))
	}
}

// TestLinksTierFileRoot: a file root at the links tier has its link count,
// dev and current length too (fillRoot); at the stat tier it has its dev,
// read through the handle that reads its space on disk, and no link count.
func TestLinksTierFileRoot(t *testing.T) {
	root, serial := linksTree(t)
	path := filepath.Join(root, "b", "f-link")
	s, idx, err := handleInfo(path)
	if err != nil {
		t.Fatal(err)
	}
	rows, st := list(t, path, Options{Fields: Links}, 1, 1<<12)
	if len(rows) != 1 || st.Errors() != 0 {
		t.Fatalf("rows %+v, errors %d", rows, st.Errors())
	}
	if d := rows[0].Data; !d.Has(HasNlink|HasDev|HasInode|HasBlocks) || d.Nlink != 2 || d.Dev != int64(serial) || d.Inode != idx ||
		d.Size != s.EndOfFile || d.Blocks != s.AllocationSize {
		t.Errorf("links tier: %+v, the handle's %d links, inode %d, %d bytes, %d allocated", d, s.NumberOfLinks, idx, s.EndOfFile, s.AllocationSize)
	}
	rows, _ = list(t, path, Options{}, 1, 1<<12)
	if d := rows[0].Data; d.Has(HasNlink) || !d.Has(HasDev) || d.Dev != int64(serial) {
		t.Errorf("stat tier: %+v, want no nlink and dev %d", d, serial)
	}
}

// TestLinksTierHandleFails: an entry the links tier cannot read through a
// handle is left out, as one whose stat fails on Unix, since the tier
// lists no row without its link count: one denied is counted as a stat
// error and reported unread (listing.ErrAuth); one whose handle finds a
// directory where the listing had a file is counted as changed and
// reported unread (listing.ErrUnavailable); one gone since the directory
// was listed has vanished, a directory with its subtree, and is neither.
// The handle failures are counted by reason, and the rest of the listing
// is read.
func TestLinksTierHandleFails(t *testing.T) {
	root := t.TempDir()
	mk(t, root, "a/f", false)
	mk(t, root, "c", false)
	mk(t, root, "x", false)
	mk(t, root, "y", false)
	fail := map[string]error{
		filepath.Join(root, "c"): windows.ERROR_ACCESS_DENIED,
		filepath.Join(root, "a"): windows.ERROR_FILE_NOT_FOUND,
	}
	openHandle = func(path string, ask handleAsk) (handleRead, error) {
		if err, ok := fail[path]; ok {
			return handleRead{}, err
		}
		if path == filepath.Join(root, "x") {
			return handleRead{dir: true, links: 1}, nil
		}
		return readHandle(path, ask)
	}
	defer func() { openHandle = readHandle }()
	p, err := New(root, Options{Fields: Links, LinkTarget: true})
	if err != nil {
		t.Fatal(err)
	}
	var mu sync.Mutex
	unread := map[string]error{}
	p.unreadTo = func(key string, reason error) {
		mu.Lock()
		defer mu.Unlock()
		unread[key] = reason
	}
	rows, st := walk(t, p, 2, 1<<12)
	if st.StatErrors != 1 || st.Changed != 1 || st.Vanished != 1 || st.VanishedDirs != 1 || st.Errors() != 3 || len(st.Samples) != 2 {
		t.Errorf("stat errors %d, changed %d, vanished %d (%d directories), errors %d: %q",
			st.StatErrors, st.Changed, st.Vanished, st.VanishedDirs, st.Errors(), st.Samples)
	}
	if want := map[string]int64{"permission": 1, "not_found": 1, "changed": 1}; !maps.Equal(st.Handles.Failed, want) {
		t.Errorf("failed %v, want %v", st.Handles.Failed, want)
	}
	if len(unread) != 2 || !errors.Is(unread["c"], listing.ErrAuth) || !errors.Is(unread["x"], listing.ErrUnavailable) {
		t.Errorf("unread %v, want c (ErrAuth) and x (ErrUnavailable)", unread)
	}
	if len(rows) != 1 || rows[0].Key != "y" {
		t.Fatalf("rows %v, want y alone", rows)
	}
	if d := rows[0].Data; d.Nlink != 1 || !d.Has(HasNlink|HasDev) {
		t.Errorf("y: %+v, want nlink 1 and dev", d)
	}
}

// TestLinksTierReplacedName: a name the enumeration gave one file's ID,
// replaced by a hard link to another file before its handle is opened,
// has no link count beside the first file's ID, which would make it a
// name of that file: it is left out and counted as changed, an error. The
// first file keeps a second name outside the tree, so that its link count
// is 2 either way. The other names are read as they are.
func TestLinksTierReplacedName(t *testing.T) {
	root, outside := t.TempDir(), t.TempDir()
	f, g, h := filepath.Join(root, "f"), filepath.Join(root, "g"), filepath.Join(root, "h")
	writeFile(t, f, compressible(10000))
	writeFile(t, h, compressible(7))
	for _, name := range []string{g, filepath.Join(outside, "f")} {
		if err := os.Link(f, name); err != nil {
			t.Fatal(err)
		}
	}
	_, a, err := handleInfo(f)
	if err != nil {
		t.Fatal(err)
	}
	_, b, err := handleInfo(h)
	if err != nil {
		t.Fatal(err)
	}
	// The first handle is opened after the directory is read whole: g
	// then names h's file.
	var once sync.Once
	replaced := false
	openHandle = func(path string, ask handleAsk) (handleRead, error) {
		once.Do(func() {
			if err := os.Remove(g); err != nil {
				t.Error(err)
				return
			}
			if err := os.Link(h, g); err != nil {
				t.Error(err)
				return
			}
			replaced = true
		})
		return readHandle(path, ask)
	}
	defer func() { openHandle = readHandle }()
	rows, st := list(t, root, Options{Fields: Links}, 1, 1<<12)
	if !replaced {
		t.Fatal("g was not replaced")
	}
	if st.Changed != 1 || st.Errors() != 1 || !maps.Equal(st.Handles.Failed, map[string]int64{"changed": 1}) {
		t.Fatalf("changed %d, errors %d %q, failed %v, want one changed", st.Changed, st.Errors(), st.Samples, st.Handles.Failed)
	}
	by := map[string]Entry{}
	for _, r := range rows {
		by[r.Key] = r.Data
	}
	if _, ok := by["g"]; ok || len(rows) != 2 {
		t.Fatalf("%d rows: %v, want f and h", len(rows), rows)
	}
	for k, want := range map[string]int64{"f": a, "h": b} {
		if d := by[k]; d.Inode != want || d.Nlink != 2 || !d.Has(HasNlink|HasDev|HasInode) {
			t.Errorf("%s: inode %d nlink %d (present %b), want inode %d and nlink 2", k, d.Inode, d.Nlink, d.Present, want)
		}
	}
}

// TestHandlesReportLinksTierOnly: the run report has entry_handles at the
// links tier only. At the stat tier the walk still reads a directory's own
// space on disk, and a file root's, through a handle, and counts it, but
// its report is the one it was before the links tier.
func TestHandlesReportLinksTierOnly(t *testing.T) {
	root, _ := linksTree(t)
	for _, tc := range []struct {
		root        string
		fields      Fields
		files, dirs int64
		reported    bool
	}{
		{root, Stat, 0, 3, false},
		{filepath.Join(root, "c"), Stat, 1, 0, false},
		{root, Links, 5, 3, true},
		{filepath.Join(root, "c"), Links, 1, 0, true},
	} {
		o, err := Open(tc.root, Options{Fields: tc.fields}, nil)
		if err != nil {
			t.Fatal(err)
		}
		walk(t, o.p, 2, 1<<12)
		rep := o.Report()
		st := rep.Stats.(*Stats)
		if st.Handles.Files != tc.files || st.Handles.Dirs != tc.dirs {
			t.Errorf("%s %s: handles %+v, want %d files and %d directories", tc.root, tc.fields, st.Handles, tc.files, tc.dirs)
		}
		b, err := json.Marshal(rep.Stats)
		if err != nil {
			t.Fatal(err)
		}
		var m map[string]json.RawMessage
		if err := json.Unmarshal(b, &m); err != nil {
			t.Fatal(err)
		}
		if _, ok := m["entry_handles"]; ok != tc.reported {
			t.Errorf("%s %s: entry_handles reported %v, want %v: %s", tc.root, tc.fields, ok, tc.reported, m["entry_handles"])
		}
	}
}
