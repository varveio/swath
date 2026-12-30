// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package view

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/parquet-go/parquet-go"
	seekparquet "github.com/varveio/seekparquet/go"

	"github.com/varveio/swath/reader"
	"github.com/varveio/swath/reader/listing"
)

// cold opens the dataset in dir through src, no part of it checked, with
// the smallest tail read and no read-ahead, which reads across small gaps
// between key pages, so that it reads no page by chance.
func cold(t *testing.T, src seekparquet.Source) *Inventory {
	t.Helper()
	d, err := reader.Open(t.Context(), src, seekparquet.OpenOptions{Read: seekparquet.ReadPolicy{MetadataPrefetchBytes: 8, DisableSpeculation: true}})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { d.Close() })
	inv, err := Open(d)
	if err != nil {
		t.Fatal(err)
	}
	return inv
}

// plannedRows is the count of prefix's rows a plan of its own gives, and
// whether SeekParquet calls it exact.
func plannedRows(t *testing.T, inv *Inventory, prefix []byte) (int64, bool) {
	t.Helper()
	plan, err := inv.sp.Plan(t.Context(), []seekparquet.Selection{{Span: seekparquet.PrefixSpan(prefix)}}, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	return plan.Count()
}

// TestPageSubtreeEntriesAndSelf: a common prefix's or directory's
// SubtreeEntries is the count of the records under it, its own included, and
// of a plan of its own, on pages of any size; every count is known once
// every part is checked. A common prefix's Self is the object at its key, as
// the page of that prefix returns it. No other entry has either.
func TestPageSubtreeEntriesAndSelf(t *testing.T) {
	for _, id := range []reader.SchemaID{reader.S3ObjectsV1, reader.LocalV1, reader.ExternalV1} {
		t.Run(string(id), func(t *testing.T) {
			rs, tiered := markerObjects(), id != reader.S3ObjectsV1
			switch id {
			case reader.LocalV1:
				rs = tree()
			case reader.ExternalV1:
				rs = externalConformanceRows()
			}
			dir := write(t, fixture{id: id, rows: rs, groupRows: 32})
			for _, checked := range []bool{true, false} {
				inv := cold(t, &countingSource{dir: dir, read: map[string]int64{}})
				if checked {
					inv = open(t, dir)
				}
				known, selfs := 0, 0
				for _, prefix := range scopes(rs, tiered) {
					for _, limit := range []int{1, 2, 7, 1000} {
						_, entries := level(t, inv, prefix, limit)
						for _, e := range entries {
							under := e.Kind == listing.KindPrefix || e.Kind == listing.KindDir
							if e.SubtreeEntries != nil {
								known++
								want := int64(0)
								for _, r := range rs {
									if strings.HasPrefix(r.key, string(e.Key)) {
										want++
									}
								}
								planned, _ := plannedRows(t, inv, e.Key)
								if !under || *e.SubtreeEntries != want || planned != want {
									t.Fatalf("%q by %d: %q has SubtreeEntries %d, a plan %d; want %d", prefix, limit, e.Key, *e.SubtreeEntries, planned, want)
								}
							} else if under && checked {
								t.Fatalf("%q by %d: %q has no SubtreeEntries, with every part checked", prefix, limit, e.Key)
							}
							if e.Kind != listing.KindPrefix {
								if e.Self != nil {
									t.Fatalf("%q: a %s has a Self", e.Key, e.Kind)
								}
								continue
							}
							own, err := inv.Page(t.Context(), listing.PageRequest{Prefix: e.Key, Limit: 1})
							if err != nil {
								t.Fatal(err)
							}
							if !reflect.DeepEqual(e.Self, own.Self) {
								t.Fatalf("%q by %d: %q has Self %+v, its own page %+v", prefix, limit, e.Key, e.Self, own.Self)
							}
							if e.Self != nil {
								selfs++
							}
						}
					}
				}
				if known == 0 || !tiered && selfs == 0 {
					t.Fatalf("checked=%v: %d counts, %d Selfs", checked, known, selfs)
				}
			}
		})
	}
}

// TestPageSubtreeEntriesUnknown: a child that spans a part no read has
// checked has no SubtreeEntries, though its neighbors do, and no zero. Once
// a read has checked the part, the count is there.
func TestPageSubtreeEntriesUnknown(t *testing.T) {
	var rows []rec
	for i := range 4000 {
		rows = append(rows, rec{key: fmt.Sprintf("m/%05d/%016x", i, uint64(i+1)*0x9e3779b97f4a7c15), size: ptr(int64(1)), modified: ptr(base)})
	}
	rows = append([]rec{{key: "a/x", size: ptr(int64(1)), modified: ptr(base)}}, rows...)
	rows = append(rows, rec{key: "z/x", size: ptr(int64(1)), modified: ptr(base)})
	dir := write(t, fixture{id: reader.S3ObjectsV1, rows: rows, groupRows: 500, partBytes: 8 << 10})
	if parts, _ := shape(t, dir); parts < 4 {
		t.Fatalf("%d parts: the fixture needs one within m/", parts)
	}
	inv := cold(t, &countingSource{dir: dir, read: map[string]int64{}})
	page := func() []listing.Entry {
		t.Helper()
		p, err := inv.Page(t.Context(), listing.PageRequest{Limit: 10})
		if err != nil || len(p.Entries) != 3 {
			t.Fatalf("%d entries, %v", len(p.Entries), err)
		}
		return p.Entries
	}
	e := page()
	if e[0].SubtreeEntries == nil || *e[0].SubtreeEntries != 1 || e[2].SubtreeEntries == nil || *e[2].SubtreeEntries != 1 {
		t.Errorf("the children in checked parts: SubtreeEntries %v and %v, want 1 and 1", e[0].SubtreeEntries, e[2].SubtreeEntries)
	}
	if e[1].SubtreeEntries != nil {
		t.Errorf("m/ has SubtreeEntries %d, with parts of it unread", *e[1].SubtreeEntries)
	}
	if n, exact := plannedRows(t, inv, []byte("m/")); exact {
		t.Fatalf("a plan calls %d rows exact: no part of m/ is unread", n)
	}
	if err := inv.sp.Verify(t.Context(), nil); err != nil {
		t.Fatal(err)
	}
	if e := page(); e[1].SubtreeEntries == nil || *e[1].SubtreeEntries != 4000 {
		t.Errorf("m/ has SubtreeEntries %v once every part is checked, want 4000", e[1].SubtreeEntries)
	}
}

// rangeSource opens the files of a dataset directory and records the
// ranges read from each.
type rangeSource struct {
	dir  string
	mu   sync.Mutex
	read map[string][][2]int64
}

type rangeFile struct {
	*os.File
	size int64
	path string
	src  *rangeSource
}

func (s *rangeSource) Open(_ context.Context, path string) (seekparquet.SourceFile, error) {
	f, err := os.Open(filepath.Join(s.dir, filepath.FromSlash(path)))
	if err != nil {
		return nil, err
	}
	info, err := f.Stat()
	if err != nil {
		return nil, errors.Join(err, f.Close())
	}
	return &rangeFile{File: f, size: info.Size(), path: path, src: s}, nil
}

func (f *rangeFile) Size() int64 { return f.size }

func (f *rangeFile) ReadAt(p []byte, off int64) (int, error) {
	f.src.mu.Lock()
	f.src.read[f.path] = append(f.src.read[f.path], [2]int64{off, off + int64(len(p))})
	f.src.mu.Unlock()
	return f.File.ReadAt(p, off)
}

// columnsRead are the columns other than the key whose chunks, dictionary
// and data pages, a read touched, in order.
func (s *rangeSource) columnsRead(t *testing.T) []string {
	t.Helper()
	var columns []string
	for path, ranges := range s.read {
		if !strings.HasSuffix(path, ".parquet") {
			continue
		}
		f, err := os.Open(filepath.Join(s.dir, filepath.FromSlash(path)))
		if err != nil {
			t.Fatal(err)
		}
		defer f.Close()
		info, err := f.Stat()
		if err != nil {
			t.Fatal(err)
		}
		pf, err := parquet.OpenFile(f, info.Size())
		if err != nil {
			t.Fatal(err)
		}
		for _, group := range pf.Metadata().RowGroups {
			for _, c := range group.Columns {
				m := c.MetaData
				lo := m.DataPageOffset
				if m.DictionaryPageOffset > 0 {
					lo = min(lo, m.DictionaryPageOffset)
				}
				name := strings.Join(m.PathInSchema, ".")
				if name != "key" && slices.ContainsFunc(ranges, func(r [2]int64) bool { return r[0] < lo+m.TotalCompressedSize && r[1] > lo }) {
					columns = append(columns, name)
				}
			}
		}
	}
	slices.Sort(columns)
	return slices.Compact(columns)
}

// TestPageOmitValues: a page without values has the keys, kinds, order,
// Self, SubtreeEntries and tokens of the page with them, and no value; it
// reads no value page of an object inventory, and of a tree's the kinds
// alone.
func TestPageOmitValues(t *testing.T) {
	bare := func(e *listing.Entry) *listing.Entry {
		if e == nil {
			return nil
		}
		return &listing.Entry{Key: e.Key, Kind: e.Kind}
	}
	for _, c := range []struct {
		id      reader.SchemaID
		rows    []rec
		columns []string // read without values
	}{
		{reader.S3ObjectsV1, markerObjects(), nil},
		{reader.LocalV1, tree(), []string{"kind"}},
		{reader.ExternalV1, externalConformanceRows(), []string{"kind"}},
	} {
		t.Run(string(c.id), func(t *testing.T) {
			dir := write(t, fixture{id: c.id, rows: c.rows, groupRows: 32})
			with, without := &rangeSource{dir: dir, read: map[string][][2]int64{}}, &rangeSource{dir: dir, read: map[string][][2]int64{}}
			full, names := cold(t, with), cold(t, without)
			for _, prefix := range scopes(c.rows, c.id != reader.S3ObjectsV1) {
				for _, limit := range []int{1, 7, 1000} {
					req := listing.PageRequest{Prefix: []byte(prefix), Limit: limit}
					for {
						want, err := full.Page(t.Context(), req)
						if err != nil {
							t.Fatal(err)
						}
						want.Self = bare(want.Self)
						for i, e := range want.Entries {
							want.Entries[i] = *bare(&e)
							want.Entries[i].Self, want.Entries[i].SubtreeEntries = bare(e.Self), e.SubtreeEntries
						}
						req.OmitValues = true
						got, err := names.Page(t.Context(), req)
						if err != nil || !reflect.DeepEqual(got, want) {
							t.Fatalf("%q by %d:\n%+v, %v, want\n%+v", prefix, limit, got, err, want)
						}
						if got.Next == "" {
							break
						}
						// Either page's token continues the other's level.
						req.Token, req.OmitValues = got.Next, false
					}
				}
			}
			if got := without.columnsRead(t); !slices.Equal(got, c.columns) {
				t.Errorf("the pages without values read columns %v, want %v", got, c.columns)
			}
			if got := with.columnsRead(t); !slices.Contains(got, "size") {
				t.Errorf("the pages with values read columns %v: the test sees no value page", got)
			}
		})
	}
}

// TestPageAfter: a page after a child's key is the rest of the level, as a
// token gives it, whether or not the child is still there, and has no Self;
// its own token goes on from there. A key that is no child's is refused.
func TestPageAfter(t *testing.T) {
	for _, id := range []reader.SchemaID{reader.S3ObjectsV1, reader.LocalV1} {
		rs, isLocal := append(markerObjects(), rec{key: "q//x", size: ptr(int64(1))}), false
		if id == reader.LocalV1 {
			rs, isLocal = tree(), true
		}
		slices.SortFunc(rs, func(a, b rec) int { return strings.Compare(a.key, b.key) })
		inv := open(t, write(t, fixture{id: id, rows: rs, groupRows: 32}))
		for _, prefix := range scopes(rs, isLocal) {
			_, want := level(t, inv, prefix, 1000)
			for i, e := range want {
				if len(want) > 50 && i%23 != 0 && i < len(want)-2 {
					continue // a few of a wide level's
				}
				for _, limit := range []int{1, 1000} {
					var got []listing.Entry
					req := listing.PageRequest{Prefix: []byte(prefix), After: e.Key, Limit: limit}
					for {
						p, err := inv.Page(t.Context(), req)
						if err != nil || p.Self != nil {
							t.Fatalf("%q after %q: Self %v, %v", prefix, e.Key, p.Self, err)
						}
						got = append(got, p.Entries...)
						if p.Next == "" {
							break
						}
						req.After, req.Token, req.Limit = nil, p.Next, 1000
					}
					if len(got) != len(want)-i-1 || len(got) > 0 && !reflect.DeepEqual(got, want[i+1:]) {
						t.Fatalf("%q after %q by %d: %d entries, want the last %d", prefix, e.Key, limit, len(got), len(want)-i-1)
					}
				}
			}
		}
		if isLocal {
			continue
		}
		// A child that is gone, by either form of key.
		_, root := level(t, inv, "", 1000)
		for _, after := range []string{"b", "b/", "~"} {
			p, err := inv.Page(t.Context(), listing.PageRequest{After: []byte(after), Limit: 1000})
			i := slices.IndexFunc(root, func(e listing.Entry) bool { return string(e.Key) > after })
			if i < 0 {
				i = len(root)
			}
			if err != nil || len(p.Entries) != len(root)-i {
				t.Errorf("after the absent %q: %d entries, %v; want %d", after, len(p.Entries), err, len(root)-i)
			}
		}
		first, err := inv.Page(t.Context(), listing.PageRequest{Prefix: []byte("a/"), Limit: 1})
		if err != nil || first.Next == "" {
			t.Fatal(first.Next, err)
		}
		for name, req := range map[string]listing.PageRequest{
			"the prefix itself":  {Prefix: []byte("a/"), After: []byte("a/")},
			"outside the prefix": {Prefix: []byte("a/"), After: []byte("b")},
			"below a child":      {Prefix: []byte("a/"), After: []byte("a/b/c")},
			"below, a prefix":    {Prefix: []byte("a/"), After: []byte("a/b/c/")},
			"a NUL":              {Prefix: []byte("a/"), After: []byte("a/\x00")},
			"with a token":       {Prefix: []byte("a/"), After: []byte("a/b"), Token: first.Next},
		} {
			req.Limit = 1
			if _, err := inv.Page(t.Context(), req); !errors.Is(err, listing.ErrInvalidRequest) {
				t.Errorf("%s: %v, want ErrInvalidRequest", name, err)
			}
		}
	}
}

// TestPageTokenBelowAChild: a token whose cursor is below a child of the
// level, which no page issues, would list part of that child: refused.
func TestPageTokenBelowAChild(t *testing.T) {
	inv := open(t, write(t, fixture{id: reader.S3ObjectsV1, rows: objects()}))
	prefix := []byte("a/")
	for _, c := range []*seekparquet.Cursor{seekparquet.RowCursor([]byte("a/c/d"), 0), seekparquet.PrefixCursor([]byte("a/c/e/"))} {
		token, err := encodeToken(inv.binding(prefix), c)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := inv.Page(t.Context(), listing.PageRequest{Prefix: prefix, Token: token, Limit: 5}); !errors.Is(err, listing.ErrInvalidToken) {
			t.Errorf("%+v: %v, want ErrInvalidToken", c, err)
		}
	}
}
