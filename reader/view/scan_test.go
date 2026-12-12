// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package view

import (
	"bytes"
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"

	seekparquet "github.com/varveio/seekparquet/go"

	"github.com/varveio/swath/reader"
	"github.com/varveio/swath/reader/listing"
)

// scanned pages through a scan from req, continuing with each page's
// Next, and checks each page's shape: at most Limit entries, exactly Limit
// with the page's last key as Next when it does not end the scan, keys
// strictly ascending across pages, Unread only on the last page. It
// returns the entries and the last page.
func scanned(t *testing.T, inv *Inventory, req listing.ScanRequest) ([]listing.Entry, listing.ScanPage) {
	t.Helper()
	var entries []listing.Entry
	for n := 0; ; n++ {
		p, err := inv.Scan(context.Background(), req)
		if err != nil {
			t.Fatalf("page %d of %+v: %v", n, req, err)
		}
		if len(p.Entries) > req.Limit {
			t.Fatalf("page %d of %+v holds %d entries", n, req, len(p.Entries))
		}
		for _, e := range p.Entries {
			if len(entries) > 0 && bytes.Compare(entries[len(entries)-1].Key, e.Key) >= 0 {
				t.Fatalf("page %d of %+v: %q after %q", n, req, e.Key, entries[len(entries)-1].Key)
			}
			entries = append(entries, e)
		}
		if len(p.Next) == 0 {
			return entries, p
		}
		if len(p.Entries) != req.Limit || !bytes.Equal(p.Next, p.Entries[len(p.Entries)-1].Key) || len(p.Unread) > 0 {
			t.Fatalf("page %d of %+v: %d entries, next %q, unread %v", n, req, len(p.Entries), p.Next, p.Unread)
		}
		req.After, req.AfterSubtree = p.Next, false
	}
}

// sortedUnder lists what a scan of prefix after after returns, from the
// records alone: every record whose key begins with prefix and sorts after
// after, in byte order.
func sortedUnder(rs []rec, prefix, after string, isLocal bool) []string {
	var out []string
	for _, r := range rs {
		if strings.HasPrefix(r.key, prefix) && r.key > after {
			out = append(out, r.key+" "+kindOf(r, isLocal).String())
		}
	}
	slices.Sort(out)
	return out
}

// inOrder is the entries' keys and kinds, in the order given.
func inOrder(entries []listing.Entry) []string {
	out := make([]string, len(entries))
	for i, e := range entries {
		out[i] = string(e.Key) + " " + e.Kind.String()
	}
	return out
}

// TestScanMatchesTheWalkInKeyOrder scans every level of every schema's
// fixture, spread over key pages and row groups, in pages of several sizes: the
// pages hand on exactly the entries the walk does, each once, in byte
// order of their keys, with their values and the page's evidence.
func TestScanMatchesTheWalkInKeyOrder(t *testing.T) {
	for _, id := range append(slices.Clone(objectSchemas), reader.LocalV1) {
		t.Run(string(id), func(t *testing.T) {
			isLocal := id == reader.LocalV1
			// Most of the bulk of the objects is left out, so that pages of
			// one do not make the test slow; what is left spans key pages
			// and row groups.
			rs := slices.DeleteFunc(objects(), func(r rec) bool { return r.key > "bulk/00040" && r.key < "bulk/z" })
			if isLocal {
				rs = tree()
			}
			byKey := map[string]rec{}
			for _, r := range rs {
				byKey[r.key] = r
			}
			inv := open(t, write(t, fixture{id: id, rows: rs, pageRows: 4, groupRows: 8}))
			for _, prefix := range scopes(rs, isLocal) {
				w, _, err := walk(t, inv, listing.WalkRequest{Prefix: []byte(prefix), Workers: 1})
				if err != nil {
					t.Fatal(err)
				}
				walked := keysOf(w.entries)
				want := sortedUnder(rs, prefix, "", isLocal)
				for _, limit := range []int{1, 2, 7, len(rs) + 1} {
					got, last := scanned(t, inv, listing.ScanRequest{Prefix: []byte(prefix), Limit: limit})
					if !slices.Equal(inOrder(got), want) {
						t.Fatalf("scan %q by %d:\n got %q\nwant %q", prefix, limit, inOrder(got), want)
					}
					if !slices.Equal(keysOf(got), walked) {
						t.Fatalf("scan %q by %d holds other entries than the walk", prefix, limit)
					}
					for _, e := range got {
						if !sameEntry(e, byKey[string(e.Key)], isLocal) {
							t.Fatalf("entry %+v, want %+v", e, byKey[string(e.Key)])
						}
					}
					if p, err := inv.Page(context.Background(), listing.PageRequest{Prefix: []byte(prefix), Limit: 1}); err != nil || !reflect.DeepEqual(last.Evidence, p.Evidence) {
						t.Fatalf("scan %q evidence %+v, the page's %+v (%v)", prefix, last.Evidence, p.Evidence, err)
					}
				}
			}
		})
	}
}

// TestScanAcrossParts: a scan of a dataset of several parts hands on
// every key once, in byte order, across the parts' boundaries.
func TestScanAcrossParts(t *testing.T) {
	for _, id := range []reader.SchemaID{reader.S3ObjectsV1, reader.LocalV1} {
		isLocal := id == reader.LocalV1
		var rs []rec
		for d := range 40 {
			if isLocal {
				rs = append(rs, rec{key: fmt.Sprintf("d%02d/", d), kind: "dir"})
			}
			for f := range 60 {
				rs = append(rs, rec{key: fmt.Sprintf("d%02d/f%03d", d, f), kind: "file", size: ptr(int64(f))})
			}
		}
		dir := write(t, fixture{id: id, rows: rs, pageRows: 16, groupRows: 64, partBytes: 4 << 10})
		if parts, _ := filepath.Glob(filepath.Join(dir, "data", "*.parquet")); len(parts) < 2 {
			t.Fatalf("%s: the fixture has %d parts, want several", id, len(parts))
		}
		inv := open(t, dir)
		for _, prefix := range []string{"", "d17/"} {
			want := sortedUnder(rs, prefix, "", isLocal)
			for _, limit := range []int{13, len(rs)} {
				if got, _ := scanned(t, inv, listing.ScanRequest{Prefix: []byte(prefix), Limit: limit}); !slices.Equal(inOrder(got), want) {
					t.Fatalf("%s: scan %q by %d: %d entries, want %d", id, prefix, limit, len(got), len(want))
				}
			}
		}
	}
}

// TestScanAfter: a scan after a key returns exactly the keys under the
// prefix that sort after it, whether the key is an entry's, a prefix's own,
// or none, its bytes UTF-8 or not, and continues by the raw bytes of
// each page's last key. After a key outside the prefix it is refused.
func TestScanAfter(t *testing.T) {
	for _, id := range []reader.SchemaID{reader.S3ObjectsV1, reader.LocalV1} {
		t.Run(string(id), func(t *testing.T) {
			isLocal := id == reader.LocalV1
			// The bulk of the objects is left out: every key there is an
			// After, and each scan pages to the end.
			rs := slices.DeleteFunc(objects(), func(r rec) bool { return r.key > "bulk/00020" && r.key < "bulk/z" })
			if isLocal {
				rs = tree()
			}
			inv := open(t, write(t, fixture{id: id, rows: rs, pageRows: 4, groupRows: 8, partBytes: 1 << 10}))
			for _, prefix := range scopes(rs, isLocal) {
				afters := []string{prefix}
				for _, r := range rs {
					if strings.HasPrefix(r.key, prefix) {
						// The key itself, one just after it that no entry has,
						// and one just before it.
						afters = append(afters, r.key, r.key+"\x01", r.key[:len(r.key)-1])
					}
				}
				for _, after := range afters {
					if after == "" || !strings.HasPrefix(after, prefix) {
						continue
					}
					for _, limit := range []int{1, 3} {
						got, _ := scanned(t, inv, listing.ScanRequest{Prefix: []byte(prefix), After: []byte(after), Limit: limit})
						if want := sortedUnder(rs, prefix, after, isLocal); !slices.Equal(inOrder(got), want) {
							t.Fatalf("scan %q after %q by %d:\n got %q\nwant %q", prefix, after, limit, inOrder(got), want)
						}
					}
				}
			}

			prefix := "d/"
			if !isLocal {
				prefix = "bulk/"
			}
			for _, after := range []string{"a", "c", "z", strings.TrimSuffix(prefix, "/"), prefix[:len(prefix)-1] + "0", "\xff"} {
				_, err := inv.Scan(context.Background(), listing.ScanRequest{Prefix: []byte(prefix), After: []byte(after), Limit: 1})
				if !errors.Is(err, listing.ErrInvalidRequest) {
					t.Errorf("scan %q after %q outside it: %v", prefix, after, err)
				}
			}
			for _, req := range []listing.ScanRequest{
				{Prefix: []byte(prefix), After: []byte(prefix + "x\x00"), Limit: 1},
				{Prefix: []byte(prefix), AfterSubtree: true, Limit: 1},
				{Prefix: []byte(prefix)},
				{Prefix: []byte(prefix), Limit: -1},
			} {
				if _, err := inv.Scan(context.Background(), req); !errors.Is(err, listing.ErrInvalidRequest) {
					t.Errorf("scan %+v: %v", req, err)
				}
			}
		})
	}

	// A local name that is not UTF-8 comes back, and continues the scan,
	// as its bytes.
	inv := open(t, write(t, fixture{id: reader.LocalV1, rows: tree()}))
	p, err := inv.Scan(context.Background(), listing.ScanRequest{After: []byte("a.txt"), Limit: 1})
	if err != nil || len(p.Entries) != 1 || string(p.Entries[0].Key) != "bad\xffname.txt" || string(p.Next) != "bad\xffname.txt" {
		t.Fatalf("scan after a.txt: %+v, %v", p, err)
	}
	if p, err = inv.Scan(context.Background(), listing.ScanRequest{After: p.Next, Limit: 1}); err != nil || len(p.Entries) != 1 || string(p.Entries[0].Key) != "d/" {
		t.Fatalf("scan after the name that is not UTF-8: %+v, %v", p, err)
	}
}

// TestScanLimitBoundsThePage: a page holds at most Limit entries, and
// with more to come carries the key to resume after, though no entry on it
// is one its caller keeps: a caller that keeps files alone and scans "z/"
// by 2 gets two directories, then the file, and the scan ends.
func TestScanLimitBoundsThePage(t *testing.T) {
	inv := open(t, write(t, fixture{id: reader.LocalV1, rows: tree()}))
	ctx := context.Background()
	p, err := inv.Scan(ctx, listing.ScanRequest{Prefix: []byte("z/"), Limit: 2})
	if err != nil || len(p.Entries) != 2 || p.Entries[0].Kind != listing.KindDir || p.Entries[1].Kind != listing.KindDir || string(p.Next) != "z/y/" {
		t.Fatalf("first page: %+v, %v; want two directories and Next z/y/", p, err)
	}
	p, err = inv.Scan(ctx, listing.ScanRequest{Prefix: []byte("z/"), After: p.Next, Limit: 2})
	if err != nil || len(p.Entries) != 1 || string(p.Entries[0].Key) != "z/y/f" || len(p.Next) != 0 {
		t.Fatalf("second page: %+v, %v; want z/y/f and the end", p, err)
	}
	// A level that ends exactly at the limit ends on that page.
	if p, err = inv.Scan(ctx, listing.ScanRequest{Prefix: []byte("z/"), Limit: 3}); err != nil || len(p.Entries) != 3 || len(p.Next) != 0 {
		t.Fatalf("page of the whole prefix: %+v, %v", p, err)
	}
}

// TestScanSkipsASubtree: After with AfterSubtree resumes after every key
// that begins with it, and at a key just past them that a resume after
// the subtree's upper bound would skip ("a/b0" past "a/b/").
func TestScanSkipsASubtree(t *testing.T) {
	file := func(key string) rec {
		r := rec{key: key, kind: "file", size: ptr[int64](1)}
		if strings.HasSuffix(key, "/") {
			r.kind = "dir"
		}
		return r
	}
	var rs []rec
	for _, k := range []string{"a/", "a/b/", "a/b/1", "a/b/c/", "a/b/c/3", "a/b/\x7f", "a/b0", "a/c", "b"} {
		rs = append(rs, file(k))
	}
	for _, id := range []reader.SchemaID{reader.S3ObjectsV1, reader.LocalV1} {
		inv := open(t, write(t, fixture{id: id, rows: rs, pageRows: 2, groupRows: 2}))
		for _, c := range []struct {
			prefix, after string
			want          []string
		}{
			{"", "a/b/", []string{"a/b0", "a/c", "b"}},
			{"a/", "a/b/", []string{"a/b0", "a/c"}},
			{"a/", "a/b/c/", []string{"a/b/\x7f", "a/b0", "a/c"}},
			{"a/", "a/", nil},
			{"", "\xff", nil},
		} {
			for _, limit := range []int{1, 5} {
				got, _ := scanned(t, inv, listing.ScanRequest{Prefix: []byte(c.prefix), After: []byte(c.after), AfterSubtree: true, Limit: limit})
				var keys []string
				for _, e := range got {
					keys = append(keys, string(e.Key))
				}
				if !slices.Equal(keys, c.want) {
					t.Errorf("%s: scan %q after the subtree %q by %d = %q, want %q", id, c.prefix, c.after, limit, keys, c.want)
				}
			}
		}
	}
}

// TestScanEmptyAndMissingPrefixes: a prefix with nothing under it is an
// empty page that ends the scan, as a Page is; a local directory the
// inventory proves absent is ErrNotFound, on a continuation too, one it
// has as another kind or below a symbolic link ErrNotDirectory; a prefix
// outside the scope is ErrOutOfScope.
func TestScanEmptyAndMissingPrefixes(t *testing.T) {
	ctx := context.Background()
	objectInv := open(t, write(t, fixture{id: reader.S3ObjectsV1, rows: objects()}))
	for _, prefix := range []string{"zz-empty/", "a/nothing/"} {
		if p, err := objectInv.Scan(ctx, listing.ScanRequest{Prefix: []byte(prefix), Limit: 3}); err != nil || len(p.Entries) != 0 || len(p.Next) != 0 {
			t.Errorf("scan %q: %+v, %v", prefix, p, err)
		}
	}

	files := open(t, write(t, fixture{id: reader.LocalV1, rows: tree()}))
	for _, c := range []struct {
		prefix, after string
		want          error
	}{
		{"missing/", "", listing.ErrNotFound},
		{"missing/", "missing/x", listing.ErrNotFound},
		{"a.txt/", "", listing.ErrNotDirectory},
		{"link/x/", "", listing.ErrNotDirectory},
		{"u/", "", nil},
		{"empty/", "empty/", nil},
		{"d/", "d/~", nil},
	} {
		p, err := files.Scan(ctx, listing.ScanRequest{Prefix: []byte(c.prefix), After: []byte(c.after), Limit: 3})
		if !errors.Is(err, c.want) || err == nil && (len(p.Entries) != 0 || len(p.Next) != 0) {
			t.Errorf("scan %q after %q: %+v, %v; want %v", c.prefix, c.after, p, err, c.want)
		}
	}
	if p, err := files.Scan(ctx, listing.ScanRequest{Prefix: []byte("empty/"), Limit: 3}); err != nil || len(p.Entries) != 1 || p.Entries[0].Kind != listing.KindDir {
		t.Errorf("scan of an empty directory: %+v, %v", p, err)
	}

	ext := extension(reader.S3ObjectsV1)
	ext["scope"] = map[string]any{"kind": "prefix", "prefix": "a/"}
	prefixed := open(t, write(t, fixture{id: reader.S3ObjectsV1, ext: ext, rows: objects()[1:5]}))
	if _, err := prefixed.Scan(ctx, listing.ScanRequest{Limit: 1}); !errors.Is(err, listing.ErrOutOfScope) {
		t.Errorf("scan outside the scope: %v", err)
	}
}

// TestScanHandsOnUnreadPlaces: the page that ends a scan carries the
// places the listing could not read that bear on its prefix, as a walk
// hands them on; no other page does.
func TestScanHandsOnUnreadPlaces(t *testing.T) {
	place := map[string]any{"key_base64": base64.StdEncoding.EncodeToString([]byte("d/nested/")), "reason": "io_error"}
	ext := coverage(extension(reader.LocalV1), map[string]any{"complete": false, "unreadable": 1, "unread": []any{place}, "unread_recorded": true})
	inv := open(t, write(t, fixture{id: reader.LocalV1, rows: tree(), ext: ext}))
	for _, prefix := range []string{"", "d/", "d/nested/"} {
		w, _, err := walk(t, inv, listing.WalkRequest{Prefix: []byte(prefix), Workers: 1})
		if err != nil || len(w.unread) != 1 {
			t.Fatalf("walk %q: %+v, %v", prefix, w.unread, err)
		}
		_, last := scanned(t, inv, listing.ScanRequest{Prefix: []byte(prefix), Limit: 1})
		if !reflect.DeepEqual(last.Unread, w.unread) {
			t.Errorf("scan %q ends with %v, the walk hands on %v", prefix, last.Unread, w.unread)
		}
	}
	if _, last := scanned(t, inv, listing.ScanRequest{Prefix: []byte("z/"), Limit: 1}); len(last.Unread) != 0 {
		t.Errorf("scan z/ ends with %v", last.Unread)
	}
}

// countingSource opens the files of a dataset directory and counts the
// bytes read from each, by path.
type countingSource struct {
	dir  string
	mu   sync.Mutex
	read map[string]int64
}

type countedFile struct {
	*os.File
	size int64
	path string
	src  *countingSource
}

func (s *countingSource) Open(_ context.Context, path string) (seekparquet.SourceFile, error) {
	f, err := os.Open(filepath.Join(s.dir, filepath.FromSlash(path)))
	if err != nil {
		return nil, err
	}
	info, err := f.Stat()
	if err != nil {
		return nil, errors.Join(err, f.Close())
	}
	return &countedFile{File: f, size: info.Size(), path: path, src: s}, nil
}

func (f *countedFile) Size() int64 { return f.size }

func (f *countedFile) ReadAt(p []byte, off int64) (int, error) {
	f.src.mu.Lock()
	f.src.read[f.path] += int64(len(p))
	f.src.mu.Unlock()
	return f.File.ReadAt(p, off)
}

// reads opens a fresh inventory of dir, checks its schema, then reports
// the bytes of each file that scan reads.
func reads(t *testing.T, dir string, req listing.ScanRequest) map[string]int64 {
	t.Helper()
	src := &countingSource{dir: dir, read: map[string]int64{}}
	d, err := reader.Open(context.Background(), src, seekparquet.OpenOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	if err := d.CheckSchema(context.Background()); err != nil {
		t.Fatal(err)
	}
	inv, err := Open(d)
	if err != nil {
		t.Fatal(err)
	}
	src.mu.Lock()
	clear(src.read)
	src.mu.Unlock()
	p, err := inv.Scan(context.Background(), req)
	if err != nil || len(p.Entries) != req.Limit {
		t.Fatalf("scan %+v: %d entries, %v", req, len(p.Entries), err)
	}
	return src.read
}

// TestScanSeeksToItsStart: a page late in a large prefix reads none of
// the parts before its start, and within its part about what the first
// page reads in its own, not the row groups before its start.
func TestScanSeeksToItsStart(t *testing.T) {
	rs := make([]rec, 5000)
	for i := range rs {
		rs[i] = rec{key: fmt.Sprintf("k/%06d", i), size: ptr(int64(i))}
	}
	first := listing.ScanRequest{Prefix: []byte("k/"), Limit: 5}
	late := listing.ScanRequest{Prefix: []byte("k/"), After: []byte("k/004900"), Limit: 5}
	const firstPart = "data/part-00000.parquet"

	parts := write(t, fixture{id: reader.S3ObjectsV1, rows: rs, pageRows: 64, partBytes: 16 << 10})
	if got := reads(t, parts, first); got[firstPart] == 0 {
		t.Fatalf("the first page reads %v, nothing of %s", got, firstPart)
	}
	got := reads(t, parts, late)
	if got[firstPart] != 0 || len(got) > 2 {
		t.Fatalf("a late page reads %v: parts before its start", got)
	}

	groups := write(t, fixture{id: reader.S3ObjectsV1, rows: rs, pageRows: 64, groupRows: 256, partBytes: 1 << 30})
	info, err := os.Stat(filepath.Join(groups, filepath.FromSlash(firstPart)))
	if err != nil {
		t.Fatal(err)
	}
	early, lateBytes := reads(t, groups, first)[firstPart], reads(t, groups, late)[firstPart]
	if lateBytes > 2*early || lateBytes > info.Size()/8 {
		t.Fatalf("a late page reads %d bytes of a %d-byte part, the first page %d", lateBytes, info.Size(), early)
	}
}

// TestScanCanceled scans with a canceled context a span that selects no
// row, which reads nothing: the scan still answers the cancellation.
func TestScanCanceled(t *testing.T) {
	rs := []rec{{key: "a/", kind: "dir"}, {key: "a/x", kind: "file", size: ptr[int64](1)}}
	inv := open(t, write(t, fixture{id: reader.S3ObjectsV1, rows: rs[1:]}))
	ctx, cancel := context.WithCancel(t.Context())
	cancel()

	_, err := inv.Scan(ctx, listing.ScanRequest{Prefix: []byte("a/"), After: []byte("a/"), AfterSubtree: true, Limit: 1})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("scan with a canceled context: %v, want %v", err, context.Canceled)
	}
}
