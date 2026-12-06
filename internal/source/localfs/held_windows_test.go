// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package localfs

import (
	"context"
	"errors"
	"io/fs"
	"math"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"syscall"
	"testing"

	"golang.org/x/sys/windows"

	"github.com/varveio/swath/internal/live"
	"github.com/varveio/swath/internal/source"
	"github.com/varveio/swath/reader/listing"
)

func openWindowsTestRoot(t *testing.T, path string) *os.File {
	t.Helper()
	name, err := windows.UTF16PtrFromString(path)
	if err != nil {
		t.Fatal(err)
	}
	h, err := windows.CreateFile(name, windows.FILE_GENERIC_READ,
		windows.FILE_SHARE_READ|windows.FILE_SHARE_WRITE|windows.FILE_SHARE_DELETE,
		nil, windows.OPEN_EXISTING, windows.FILE_FLAG_BACKUP_SEMANTICS|windows.FILE_FLAG_OPEN_REPARSE_POINT, 0)
	if err != nil {
		t.Fatal(err)
	}
	f := os.NewFile(uintptr(h), path)
	t.Cleanup(func() { f.Close() })
	return f
}

func TestWindowsHeldDirectoryVanishedBeforeOpen(t *testing.T) {
	root := t.TempDir()
	mk(t, root, "gone/sub/file", false)
	o, err := OpenDir(openWindowsTestRoot(t, root), "", Options{Fields: Stat})
	if err != nil {
		t.Fatal(err)
	}
	vanishedDirectory(t, o, root)
	if st := o.p.Stats(); st.DirOpens.Failed["not_found"] != 1 {
		t.Fatalf("missing held open unaccounted: %+v", st.DirOpens)
	}
}

func TestWindowsHeldRootListing(t *testing.T) {
	base := t.TempDir()
	path, outside := filepath.Join(base, "root"), filepath.Join(base, "outside")
	mk(t, path, "in/a", false)
	mk(t, path, "in/sub/b", false)
	mk(t, outside, "secret", false)
	root := openWindowsTestRoot(t, path)
	ctx := context.Background()
	o, err := OpenHeld(root, "label://root", "virtual/base/", Options{Fields: Stat, LinkTarget: true}, nil)
	if err != nil {
		t.Fatalf("OpenHeld: %v", err)
	}
	moved := path + ".moved"
	if err := os.Rename(path, moved); err != nil {
		t.Fatal(err)
	}
	junction(t, path, outside)
	junction(t, filepath.Join(moved, "in", "junction"), outside)

	if loc := o.Locator(); loc.Root != "label://root" || loc.Path != "" {
		t.Fatalf("locator = %+v", loc)
	}
	rows, _ := walk(t, o.p, 4, 1<<20)
	want := []string{"virtual/base/in/", "virtual/base/in/a", "virtual/base/in/junction", "virtual/base/in/sub/", "virtual/base/in/sub/b"}
	var got []string
	for _, row := range rows {
		got = append(got, row.Key)
		if strings.HasSuffix(row.Key, "/junction") && (row.Data.Kind != KindSymlink ||
			!row.Data.Has(HasLink) || row.Data.LinkTarget != filepath.ToSlash(outside)) {
			t.Fatalf("junction row = %+v", row)
		}
	}
	if !slices.Equal(got, want) {
		t.Fatalf("dataset keys = %q, want %q", got, want)
	}
	if st := o.p.Stats(); st.DirsRead != 3 || st.FilesystemBoundary == "" {
		t.Fatalf("held directories read = %d, dir_opens %+v, boundary %q", st.DirsRead, st.DirOpens, st.FilesystemBoundary)
	}
	o, err = OpenDir(root, "in/sub/", Options{Fields: Stat})
	if err != nil {
		t.Fatalf("OpenDir: %v", err)
	}
	rows, _ = walk(t, o.p, 4, 1<<20)
	if len(rows) != 1 || rows[0].Key != "in/sub/b" {
		t.Fatalf("prefix rows = %+v", rows)
	}
	for _, tt := range []struct {
		key   string
		state listing.LookupState
		kind  Kind
	}{
		{"in", listing.LookupPresent, KindDir},
		{"in/sub/b", listing.LookupPresent, KindFile},
		{"in/junction", listing.LookupPresent, KindSymlink},
		{"in/junction/secret", listing.LookupUnknown, KindUnknown},
		{"in/absent/secret", listing.LookupAbsent, KindUnknown},
		{"in/a/secret", listing.LookupAbsent, KindUnknown},
		{"in/a/", listing.LookupAbsent, KindUnknown},
		{"secret", listing.LookupAbsent, KindUnknown},
	} {
		r, err := o.Lookup(ctx, tt.key)
		if err != nil || r.State != tt.state || r.Row.Data.Kind != tt.kind {
			t.Errorf("Lookup(%q) = %+v, %v", tt.key, r, err)
		}
		if tt.key == "in" && r.Row.Key != "in/" {
			t.Errorf("directory key = %q", r.Row.Key)
		}
		if tt.state == listing.LookupUnknown && !errors.Is(r.Err, listing.ErrNotDirectory) {
			t.Errorf("Lookup(%q) reason = %v", tt.key, r.Err)
		}
	}
	refused, err := OpenDir(root, "in/junction/deeper/", Options{Fields: Stat})
	if err != nil {
		t.Fatal(err)
	}
	rows, st := walk(t, refused.p, 2, 64)
	if len(rows) != 0 || st.Unsafe != 1 || st.DirOpens.Failed["symlink"] != 1 {
		t.Fatalf("reparse prefix rows = %+v, unsafe = %d, failed = %v", rows, st.Unsafe, st.DirOpens.Failed)
	}
	for _, bad := range []string{`in\sub/b`, "in/a:stream", "in/../secret", "/in/a", "in/./a", "in//a"} {
		if _, err := o.Lookup(ctx, bad); err == nil {
			t.Errorf("Lookup(%q) accepted", bad)
		}
	}
}

func TestWindowsHeldRootSpace(t *testing.T) {
	path := filepath.Join(t.TempDir(), "root")
	mk(t, path, "file", false)
	root := openWindowsTestRoot(t, path)
	o, err := OpenHeld(root, "label://root", "", Options{Fields: Stat}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(path, path+".moved"); err != nil {
		t.Fatal(err)
	}
	walk(t, o.p, 1, 1<<20)
	query := queryVolumeSize
	t.Cleanup(func() { queryVolumeSize = query })
	var queried windows.Handle
	queryVolumeSize = func(h windows.Handle, size *fsFullSizeInformation) windows.NTStatus {
		queried = h
		return query(h, size)
	}
	space := o.Report().Filesystem
	if space == nil || space.TotalBytes <= 0 || space.FreeBytes < 0 ||
		space.AvailableBytes < 0 || space.AvailableBytes > space.TotalBytes || space.MeasuredAt.IsZero() {
		t.Fatalf("held root filesystem space = %+v", space)
	}
	if want := windows.Handle(root.Fd()); queried != want {
		t.Fatalf("volume query handle = %#x, want held root %#x", queried, want)
	}
}

type heldWindowsSink struct {
	mu     sync.Mutex
	keys   []string
	unread []listing.Unread
}

func (s *heldWindowsSink) Entries(_ context.Context, entries []listing.Entry) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, e := range entries {
		s.keys = append(s.keys, string(e.Key))
	}
	return nil
}

func (s *heldWindowsSink) Unread(u listing.Unread) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.unread = append(s.unread, u)
}

func TestWindowsHeldRootLive(t *testing.T) {
	path := t.TempDir()
	mk(t, path, "data/a", false)
	mk(t, path, "data/b", false)
	junction(t, filepath.Join(path, "junction"), filepath.Join(path, "data"))
	root := openWindowsTestRoot(t, path)
	store, err := OpenLive(root)
	if err != nil {
		t.Fatalf("OpenLive: %v", err)
	}
	ctx := context.Background()
	lvl, err := store.List(ctx, []byte("data/"), "", 1)
	if err != nil || len(lvl.Objects) != 2 || string(lvl.Objects[0].Key) != "data/" ||
		string(lvl.Objects[1].Key) != "data/a" || !lvl.Truncated || lvl.Next != "data/a" {
		t.Fatalf("first level = %+v, %v", lvl, err)
	}
	lvl, err = store.List(ctx, []byte("data/"), lvl.Next, 1)
	if err != nil || len(lvl.Objects) != 1 || string(lvl.Objects[0].Key) != "data/b" || lvl.Truncated {
		t.Fatalf("second level = %+v, %v", lvl, err)
	}
	for _, tc := range []struct {
		key    string
		reason error
	}{
		{"junction/", listing.ErrNotDirectory}, {"absent/", listing.ErrNotFound},
		{"data/a/", listing.ErrNotDirectory}, {"data/a/deeper/", listing.ErrNotFound},
	} {
		if _, err := store.List(ctx, []byte(tc.key), "", 1); !errors.Is(err, tc.reason) {
			t.Errorf("List(%q) = %v, want %v", tc.key, err, tc.reason)
		}
	}
	r, err := store.Lookup(ctx, []byte("junction/a"))
	if err != nil || r.State != listing.LookupUnknown || !errors.Is(r.Reason, listing.ErrNotDirectory) {
		t.Errorf("junction lookup = %+v, %v", r, err)
	}
	sink := &heldWindowsSink{}
	if err := store.Walk(ctx, live.Walk{Workers: 2}, sink); err != nil {
		t.Fatal(err)
	}
	if len(sink.unread) != 0 {
		t.Fatalf("walk unreads: %+v", sink.unread)
	}
	slices.Sort(sink.keys)
	if want := []string{"data/", "data/a", "data/b", "junction"}; !slices.Equal(sink.keys, want) {
		t.Fatalf("walk keys = %q, want %q", sink.keys, want)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := root.Stat(); err != nil {
		t.Fatalf("caller handle after Close: %v", err)
	}
	link := openWindowsTestRoot(t, filepath.Join(path, "junction"))
	if _, err := OpenLive(link); !errors.Is(err, listing.ErrNotDirectory) {
		t.Fatalf("OpenLive on a reparse handle = %v", err)
	}
}

func TestWindowsHeldRootSymlink(t *testing.T) {
	rootPath := t.TempDir()
	target := t.TempDir()
	mk(t, target, "outside", false)
	link := filepath.Join(rootPath, "link")
	if err := os.Symlink(target, link); err != nil {
		if errors.Is(err, windows.ERROR_PRIVILEGE_NOT_HELD) {
			t.Skipf("creating symlinks requires privilege on this host: %v", err)
		}
		t.Fatal(err)
	}
	root := openWindowsTestRoot(t, rootPath)
	o, err := OpenDir(root, "", Options{Fields: Stat, LinkTarget: true})
	if err != nil {
		t.Fatalf("OpenDir: %v", err)
	}
	rows, _ := walk(t, o.p, 2, 64)
	if len(rows) != 1 || rows[0].Key != "link" || rows[0].Data.Kind != KindSymlink ||
		rows[0].Data.LinkTarget != filepath.ToSlash(target) {
		t.Fatalf("symlink listing = %+v", rows)
	}
	r, err := o.Lookup(context.Background(), "link/outside")
	if err != nil || r.State != listing.LookupUnknown || !errors.Is(r.Err, listing.ErrNotDirectory) {
		t.Fatalf("lookup through symlink = %+v, %v", r, err)
	}
}

func TestWindowsHeldRootUnread(t *testing.T) {
	path := t.TempDir()
	mk(t, path, "file", false)
	target := t.TempDir()
	junction(t, filepath.Join(path, "junction"), target)
	root := openWindowsTestRoot(t, path)
	for _, tt := range []struct {
		prefix string
		reason error
	}{
		{"missing/", listing.ErrUnavailable},
		{"file/", listing.ErrUnavailable},
		{"file/deeper/", listing.ErrUnavailable},
		{"junction/", listing.ErrNotDirectory},
	} {
		t.Run(tt.prefix, func(t *testing.T) {
			o, err := OpenDir(root, tt.prefix, Options{Fields: Stat})
			if err != nil {
				t.Fatal(err)
			}
			sink := &heldWindowsSink{}
			o.p.unreadTo = func(key string, reason error) {
				sink.Unread(listing.Unread{Key: []byte(key), Reason: reason})
			}
			rows, _ := walk(t, o.p, 2, 64)
			if len(rows) != 0 || len(sink.unread) != 1 {
				t.Fatalf("rows = %+v, unreads = %+v, want no rows and one unread", rows, sink.unread)
			}
			u := sink.unread[0]
			if string(u.Key) != tt.prefix || !errors.Is(u.Reason, tt.reason) ||
				(tt.reason == listing.ErrUnavailable &&
					(errors.Is(u.Reason, listing.ErrNotFound) || errors.Is(u.Reason, listing.ErrNotDirectory) ||
						(tt.prefix != "missing/" && heldMissing(u.Reason)))) {
				t.Errorf("unread = %q, %v, want %q with class %v", u.Key, u.Reason, tt.prefix, tt.reason)
			}
			// "file", above the scope file/deeper/, is the failing level:
			// a refresh refuses its place rather than take file/deeper/ for it.
			if above := errors.Is(u.Reason, source.ErrAboveScope); above != (tt.prefix == "file/deeper/") {
				t.Errorf("unread = %q, %v: above the scope %v, want %v", u.Key, u.Reason, above, !above)
			}
			if tt.prefix == "missing/" && !errors.Is(u.Reason, fs.ErrNotExist) {
				t.Errorf("unread = %q, %v, want filesystem cause %v", u.Key, u.Reason, fs.ErrNotExist)
			}
		})
	}
}

func TestWindowsHeldRootOpenFallback(t *testing.T) {
	path := t.TempDir()
	mk(t, path, "dir/file", false)
	junction(t, filepath.Join(path, "junction"), filepath.Join(path, "dir"))
	root := openWindowsTestRoot(t, path)

	open := ntCreateHeldFile
	t.Cleanup(func() { ntCreateHeldFile = open })
	var first, retries int
	var parent windows.Handle
	var name *windows.NTUnicodeString
	ntCreateHeldFile = func(h *windows.Handle, access uint32, attr *windows.OBJECT_ATTRIBUTES,
		status *windows.IO_STATUS_BLOCK, size *int64, fileAttrs, share, disposition, options uint32,
		ea uintptr, eaLen uint32) error {
		if attr.Attributes&windows.OBJ_DONT_REPARSE != 0 {
			first++
			parent, name = attr.RootDirectory, attr.ObjectName
			return windows.STATUS_INVALID_PARAMETER
		}
		retries++
		if first != retries || attr.RootDirectory == 0 || attr.RootDirectory != parent ||
			attr.ObjectName != name || options&windows.FILE_OPEN_REPARSE_POINT == 0 {
			t.Fatalf("retry changed the relative open: first=%d retries=%d attributes=%+v options=%#x", first, retries, *attr, options)
		}
		return open(h, access, attr, status, size, fileAttrs, share, disposition, options, ea, eaLen)
	}

	ctx := context.Background()
	o, err := OpenDir(root, "", Options{Fields: Stat})
	if err != nil {
		t.Fatal(err)
	}
	if r, err := o.Lookup(ctx, "missing"); err != nil || r.State != listing.LookupAbsent {
		t.Errorf("Lookup(missing) = %+v, %v, want absent", r, err)
	}
	if r, err := o.Lookup(ctx, "junction/file"); err != nil ||
		r.State != listing.LookupUnknown || !errors.Is(r.Err, listing.ErrNotDirectory) {
		t.Errorf("Lookup(junction/file) = %+v, %v, want unknown with %v", r, err, listing.ErrNotDirectory)
	}
	f, _, err := o.p.openHeldLevel(ctx, "dir/")
	if err != nil {
		t.Errorf("openHeldLevel(dir/) = %v", err)
	} else {
		f.Close()
	}
	if first != 4 || retries != first {
		t.Errorf("opens with OBJ_DONT_REPARSE = %d, retries = %d, want four of each", first, retries)
	}
}

func TestWindowsHeldRootPageMaxLimit(t *testing.T) {
	// Report the panic as a test failure so the other regressions can run.
	defer func() {
		if p := recover(); p != nil {
			t.Fatalf("Page with Limit math.MaxInt panicked: %v", p)
		}
	}()
	store, err := OpenLive(openWindowsTestRoot(t, t.TempDir()))
	if err != nil {
		t.Fatal(err)
	}
	page, err := live.NewSource(store, true).Page(context.Background(), listing.PageRequest{Limit: math.MaxInt})
	if err != nil || len(page.Entries) != 0 || page.Next != "" {
		t.Fatalf("Page with Limit math.MaxInt = %+v, %v, want empty page", page, err)
	}
}

func TestWindowsHeldRootLookupEncoding(t *testing.T) {
	path := t.TempDir()
	const surrogate = "\xed\xa0\x80"
	mk(t, path, "\ufffd", false)
	mk(t, path, "dir\ufffd/file", false)
	mk(t, path, surrogate, false)
	store, err := OpenLive(openWindowsTestRoot(t, path))
	if err != nil {
		t.Fatal(err)
	}
	src := live.NewSource(store, true)
	for _, key := range []string{"\xff", "dir\xff/file"} {
		r, err := src.Lookup(context.Background(), []byte(key))
		if err != nil || r.State != listing.LookupAbsent || r.Entry != nil || r.Reason != nil {
			t.Errorf("Lookup(%q) = %+v, %v, want absent", key, r, err)
		}
	}
	r, err := src.Lookup(context.Background(), []byte(surrogate))
	if err != nil || r.State != listing.LookupPresent || r.Entry == nil || string(r.Entry.Key) != surrogate {
		t.Errorf("Lookup(%q) = %+v, %v, want present under the exact key", surrogate, r, err)
	}
}

func TestWindowsHeldRootTokenWithoutFileIndex(t *testing.T) {
	getInfo := liveRootInfo
	t.Cleanup(func() { liveRootInfo = getInfo })
	liveRootInfo = func(root *os.File) (windows.ByHandleFileInformation, error) {
		info, err := getInfo(root)
		info.FileIndexHigh, info.FileIndexLow = 0, 0
		return info, err
	}
	first, second := t.TempDir(), t.TempDir()
	mk(t, first, "b", false)
	mk(t, first, "c", false)
	mk(t, second, "a", false)
	a, err := OpenLive(openWindowsTestRoot(t, first))
	if err != nil {
		t.Fatal(err)
	}
	b, err := OpenLive(openWindowsTestRoot(t, second))
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	src := live.NewSource(a, true)
	page, err := src.Page(ctx, listing.PageRequest{Limit: 1})
	if err != nil || page.Next == "" || len(page.Entries) != 1 || string(page.Entries[0].Key) != "b" {
		t.Fatalf("first page = %+v, %v, want b and a continuation", page, err)
	}
	req := listing.PageRequest{Limit: 1, Token: page.Next}
	if next, err := src.Page(ctx, req); err != nil || len(next.Entries) != 1 || string(next.Entries[0].Key) != "c" || next.Next != "" {
		t.Fatalf("continuation on first root = %+v, %v, want c and no continuation", next, err)
	}
	if other, err := live.NewSource(b, true).Page(ctx, req); !errors.Is(err, listing.ErrInvalidToken) {
		t.Errorf("continuation on second root = %+v, %v, want ErrInvalidToken", other, err)
	}
}

// TestWindowsHeldRootSpelling: a lookup's key is a listing's. A name NTFS
// resolves from another case is absent, at the key and at a directory on
// the way, and a level of a directory spelled otherwise is not found; the
// stored spelling is present under its own key. A stored name that cannot
// be had leaves the key unknown, never present.
func TestWindowsHeldRootSpelling(t *testing.T) {
	path := t.TempDir()
	mk(t, path, "Notes/Sub/x", false)
	ctx := context.Background()
	o, err := OpenDir(openWindowsTestRoot(t, path), "", Options{Fields: Stat})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(path, "notes", "sub", "X")); err != nil {
		t.Skipf("the volume resolves no name from another case: %v", err)
	}

	for key, want := range map[string]listing.LookupState{
		"Notes": listing.LookupPresent, "Notes/": listing.LookupPresent, "Notes/Sub/x": listing.LookupPresent,
		"notes": listing.LookupAbsent, "notes/": listing.LookupAbsent, "NOTES/Sub/x": listing.LookupAbsent,
		"Notes/sub/x": listing.LookupAbsent, "Notes/Sub/X": listing.LookupAbsent,
	} {
		r, err := o.Lookup(ctx, key)
		if err != nil || r.State != want {
			t.Errorf("Lookup(%q) = %v, %v, %v; want %v", key, r.State, r.Err, err, want)
		}
		if want == listing.LookupPresent && strings.TrimSuffix(r.Row.Key, "/") != strings.TrimSuffix(key, "/") {
			t.Errorf("Lookup(%q) answers the key %q", key, r.Row.Key)
		}
	}
	if f, _, err := o.p.openHeldLevel(ctx, "notes/sub/"); !errors.Is(err, listing.ErrNotFound) {
		if err == nil {
			f.Close()
		}
		t.Errorf("a level spelled otherwise: %v, want ErrNotFound", err)
	}
	f, _, err := o.p.openHeldLevel(ctx, "Notes/Sub/")
	if err != nil {
		t.Fatalf("a level spelled as stored: %v", err)
	}
	f.Close()

	// A level and a walk answer a prefix as a lookup answers its key.
	st, err := OpenLive(openWindowsTestRoot(t, path))
	if err != nil {
		t.Fatal(err)
	}
	src := live.NewSource(st, true)
	for prefix, want := range map[string]error{"Notes/": nil, "Notes/Sub/": nil, "notes/": listing.ErrNotFound, "Notes/sub/": listing.ErrNotFound, "NOTES/Sub/": listing.ErrNotFound} {
		var keys []string
		_, err := src.Walk(ctx, listing.WalkRequest{Prefix: []byte(prefix)}, func(b listing.WalkBatch) error {
			for _, e := range b.Entries {
				keys = append(keys, string(e.Key))
			}
			return nil
		})
		if !errors.Is(err, want) || want != nil && len(keys) != 0 {
			t.Errorf("a walk of %q: %v, entries %q; want %v", prefix, err, keys, want)
		}
		if _, err := st.List(ctx, []byte(prefix), "", 10); !errors.Is(err, want) {
			t.Errorf("a level of %q: %v, want %v", prefix, err, want)
		}
	}

	saved := heldFinalPath
	defer func() { heldFinalPath = saved }()
	heldFinalPath = func(windows.Handle, *uint16, uint32, uint32) (uint32, error) { return 0, windows.ERROR_ACCESS_DENIED }
	if r, err := o.Lookup(ctx, "Notes/Sub/x"); err != nil || r.State != listing.LookupUnknown || r.Err == nil {
		t.Errorf("a stored name that cannot be had: %v, %v, %v; want unknown with the reason", r.State, r.Err, err)
	}
}

// TestHeldReparseKind: a held root gives a directory reparse point the
// kind a listing by path gives it, by its tag: a junction's a symbolic
// link, another name surrogate's unknown, and any other tag's (a cloud
// placeholder's, a DFS link's, a deduplicated directory's) a directory,
// which a listing by path walks.
func TestHeldReparseKind(t *testing.T) {
	const (
		wciLink     = 0xA0000027 // IO_REPARSE_TAG_WCI_LINK
		cloud       = 0x9000001A // IO_REPARSE_TAG_CLOUD
		dfs         = 0x8000000A // IO_REPARSE_TAG_DFS
		placeholder = 0x80000015 // IO_REPARSE_TAG_FILE_PLACEHOLDER
	)
	for _, tc := range []struct {
		name string
		tag  uint32
		want Kind
	}{
		{"a junction", ioReparseTagMountPoint, KindSymlink},
		{"a symbolic link", syscall.IO_REPARSE_TAG_SYMLINK, KindSymlink},
		{"another name surrogate", wciLink, KindUnknown},
		{"a cloud placeholder", cloud, KindDir},
		{"a DFS link", dfs, KindDir},
		{"an obsolete placeholder", placeholder, KindDir},
		{"a deduplicated directory", ioReparseTagDedup, KindDir},
	} {
		e := winEntry{name: "d", info: winInfo{Win32FileAttributeData: syscall.Win32FileAttributeData{FileAttributes: surrogateDirectory}, ReparseTag: tc.tag}}
		e.mode = winMode(e.info.FileAttributes, tc.tag)
		var row Entry
		fromFileInfo(&row, &e)
		heldReparseKind(&e.info, &row)
		if row.Kind != tc.want {
			t.Errorf("%s (tag %#x): kind %v, want %v", tc.name, tc.tag, row.Kind, tc.want)
		}
	}
}

// TestWindowsHeldRootPlaceholderDirectory: a directory that is a reparse
// point of a tag that is no name surrogate, as a cloud placeholder is,
// lists from a held root as a listing by path lists it, a directory under
// its key with a "/", and the held root, which opens no reparse point as a
// directory, reports it unread: the listing is incomplete, and the
// directory is no leaf that hides what it holds.
func TestWindowsHeldRootPlaceholderDirectory(t *testing.T) {
	const placeholder = 0x80000015 // IO_REPARSE_TAG_FILE_PLACEHOLDER
	path := t.TempDir()
	mk(t, path, "a/x", false)
	mk(t, path, "z", false)
	if !otherSurrogate(t, filepath.Join(path, "p"), placeholder) {
		t.Skip("no reparse point of a tag that is no name surrogate can be set here")
	}

	byPath, err := New(path, Options{})
	if err != nil {
		t.Fatal(err)
	}
	listed, _ := walk(t, byPath, 2, 64)
	i := slices.IndexFunc(listed, func(r Row) bool { return strings.TrimSuffix(r.Key, "/") == "p" })
	if i < 0 || listed[i].Key != "p/" || listed[i].Data.Kind != KindDir {
		t.Fatalf("a listing by path: rows %v; want p/ a directory (the test's premise)", listed)
	}

	o, err := OpenDir(openWindowsTestRoot(t, path), "", Options{Fields: Stat})
	if err != nil {
		t.Fatal(err)
	}
	sink := &heldWindowsSink{}
	o.p.unreadTo = func(key string, reason error) {
		sink.Unread(listing.Unread{Key: []byte(key), Reason: reason})
	}
	rows, st := walk(t, o.p, 2, 64)
	i = slices.IndexFunc(rows, func(r Row) bool { return strings.TrimSuffix(r.Key, "/") == "p" })
	if i < 0 || rows[i].Key != "p/" || rows[i].Data.Kind != KindDir {
		t.Fatalf("the held root: rows %v; want p/ a directory, as the listing by path has it", rows)
	}
	if len(sink.unread) != 1 || string(sink.unread[0].Key) != "p/" || st.Errors() == 0 || o.Report().Coverage.Complete {
		t.Fatalf("the held root: unread %v, %d errors, complete %v; want p/ unread and the listing incomplete",
			sink.unread, st.Errors(), o.Report().Coverage.Complete)
	}
	if r, err := o.Lookup(context.Background(), "p"); err != nil || r.State != listing.LookupPresent || r.Row.Key != "p/" || r.Row.Data.Kind != KindDir {
		t.Errorf("Lookup(p) = %+v, %v; want the directory's row", r, err)
	}
}

// TestWindowsHeldRootPlaceholderPage: a level lists a directory that is a
// reparse point of a tag that is no name surrogate as the walk lists it,
// a directory under its key with a "/": a root whose only child is one
// pages one entry.
func TestWindowsHeldRootPlaceholderPage(t *testing.T) {
	const placeholder = 0x80000015 // IO_REPARSE_TAG_FILE_PLACEHOLDER
	path := t.TempDir()
	if !otherSurrogate(t, filepath.Join(path, "p"), placeholder) {
		t.Skip("no reparse point of a tag that is no name surrogate can be set here")
	}
	st, err := OpenLive(openWindowsTestRoot(t, path))
	if err != nil {
		t.Fatal(err)
	}
	lvl, err := st.List(context.Background(), nil, "", 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(lvl.Objects) != 1 || string(lvl.Objects[0].Key) != "p/" || lvl.Objects[0].Kind != listing.KindDir || lvl.Truncated {
		t.Fatalf("the level: %+v, truncated %v; want the one directory p/", lvl.Objects, lvl.Truncated)
	}
}

// An entry replaced between enumeration and the attributes open must not
// inherit the replacement's facts, even if the kind and volume still match.
func TestWindowsLiveRejectsReplacementHandle(t *testing.T) {
	testWindowsLiveReplacementHandle(t, true)
}

func TestWindowsLiveReplacementWithoutListedID(t *testing.T) {
	testWindowsLiveReplacementHandle(t, false)
}

func testWindowsLiveReplacementHandle(t *testing.T, withID bool) {
	t.Helper()
	previous := readDirFileIDs
	t.Cleanup(func() { readDirFileIDs = previous })
	readDirFileIDs = withID
	path := t.TempDir()
	mk(t, path, "original", false)
	mk(t, path, "replacement", false)
	store, err := OpenLive(openWindowsTestRoot(t, path))
	if err != nil {
		t.Fatal(err)
	}
	replacement, err := windows.NewNTUnicodeString("replacement")
	if err != nil {
		t.Fatal(err)
	}
	open := ntCreateHeldFile
	t.Cleanup(func() { ntCreateHeldFile = open })
	ntCreateHeldFile = func(h *windows.Handle, access uint32, attr *windows.OBJECT_ATTRIBUTES,
		status *windows.IO_STATUS_BLOCK, size *int64, fileAttrs, share, disposition, options uint32,
		ea uintptr, eaLen uint32) error {
		if attr.ObjectName.String() == "original" {
			if access != windows.FILE_READ_ATTRIBUTES|windows.SYNCHRONIZE || options&windows.FILE_OPEN_REPARSE_POINT == 0 {
				t.Errorf("attributes open requested access %#x and options %#x", access, options)
			}
			redirected := *attr
			redirected.ObjectName = replacement
			attr = &redirected
		}
		return open(h, access, attr, status, size, fileAttrs, share, disposition, options, ea, eaLen)
	}
	level, err := store.List(t.Context(), nil, "", 10)
	if !withID {
		if err != nil || len(level.Objects) != 2 ||
			string(level.Objects[0].Key) != "original" || string(level.Objects[1].Key) != "replacement" {
			t.Fatalf("level without listed IDs = %+v, %v; want original and replacement", level, err)
		}
		for _, entry := range level.Objects {
			if entry.Size != nil || entry.AllocatedBytes != nil || entry.LastModified != nil ||
				entry.Device != nil || entry.Inode != nil || entry.Links != nil {
				t.Errorf("Page published handle facts for %q without a listed file ID", entry.Key)
			}
		}
	} else if err != nil || len(level.Objects) != 1 || string(level.Objects[0].Key) != "replacement" {
		t.Fatalf("level with replaced entry = %+v, %v; want only replacement", level, err)
	}
	sink := &heldWindowsSink{}
	if err := store.Walk(t.Context(), live.Walk{Workers: 1}, sink); err != nil {
		t.Fatal(err)
	}
	if !withID {
		if len(sink.keys) != 0 || len(sink.unread) != 2 {
			t.Fatalf("Walk without listed IDs emitted keys %q and %d unread entries; want both children unread", sink.keys, len(sink.unread))
		}
		slices.SortFunc(sink.unread, func(a, b listing.Unread) int {
			return strings.Compare(string(a.Key), string(b.Key))
		})
		for i, key := range []string{"original", "replacement"} {
			if string(sink.unread[i].Key) != key || !errors.Is(sink.unread[i].Reason, listing.ErrUnavailable) {
				t.Errorf("Walk unread entry %d = %+v; want %q unavailable", i, sink.unread[i], key)
			}
		}
		return
	}
	if !slices.Equal(sink.keys, []string{"replacement"}) || len(sink.unread) != 1 ||
		string(sink.unread[0].Key) != "original" || !errors.Is(sink.unread[0].Reason, listing.ErrUnavailable) {
		t.Fatalf("walk with replaced entry = %q, unread %+v; want replacement and original unread", sink.keys, sink.unread)
	}
}

func TestWindowsLiveWalkKeepsScopeHandle(t *testing.T) {
	path := t.TempDir()
	mk(t, path, "data/original", false)
	store, err := OpenLive(openWindowsTestRoot(t, path))
	if err != nil {
		t.Fatal(err)
	}
	src := live.NewSource(store, true)
	var keys []string
	summary, err := src.Walk(t.Context(), listing.WalkRequest{Prefix: []byte("data/"), Workers: 1}, func(b listing.WalkBatch) error {
		for _, entry := range b.Entries {
			key := string(entry.Key)
			keys = append(keys, key)
			if key == "data/" {
				if err := os.Rename(filepath.Join(path, "data"), filepath.Join(path, "old")); err != nil {
					return err
				}
				mk(t, path, "data/replacement", false)
			}
		}
		return nil
	})
	if err != nil || !summary.Complete || !slices.Equal(keys, []string{"data/", "data/original"}) {
		t.Fatalf("walk after scope rename = %q, %+v, %v; want the original scope and child", keys, summary, err)
	}
}
