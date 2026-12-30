// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package view

import (
	"errors"
	"fmt"
	"reflect"
	"strings"
	"testing"

	seekparquet "github.com/varveio/seekparquet/go"

	"github.com/varveio/swath/reader"
	"github.com/varveio/swath/reader/listing"
)

// cold opens the dataset in dir, no part of it checked, with the smallest
// tail read and no read-ahead, which reads across small gaps between key
// pages, so that it reads no page by chance.
func cold(t *testing.T, dir string) (*Inventory, *countingSource) {
	t.Helper()
	src := &countingSource{dir: dir, read: map[string]int64{}}
	d, err := reader.Open(t.Context(), src, seekparquet.OpenOptions{Read: seekparquet.ReadPolicy{MetadataPrefetchBytes: 8, DisableSpeculation: true}})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { d.Close() })
	inv, err := Open(d)
	if err != nil {
		t.Fatal(err)
	}
	return inv, src
}

// TestPageSubtreeEntriesAndSelf: a common prefix's or directory's
// SubtreeEntries is the count of the records under it, its own included, on
// pages of any size; every count is known once every part is checked. A
// common prefix's Self is the object at its key, as the page of that prefix
// returns it. No other entry has either.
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
				inv, _ := cold(t, dir)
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
								if !under || *e.SubtreeEntries != want {
									t.Fatalf("%q by %d: %q has SubtreeEntries %d, want %d", prefix, limit, e.Key, *e.SubtreeEntries, want)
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
	inv, _ := cold(t, dir)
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
	if err := inv.sp.Verify(t.Context(), nil); err != nil {
		t.Fatal(err)
	}
	if e := page(); e[1].SubtreeEntries == nil || *e[1].SubtreeEntries != 4000 {
		t.Errorf("m/ has SubtreeEntries %v once every part is checked, want 4000", e[1].SubtreeEntries)
	}
}

// TestPageOmitValues: a page without values has the keys, kinds, order,
// Self, SubtreeEntries and tokens of the page with them, and no value.
func TestPageOmitValues(t *testing.T) {
	bare := func(e *listing.Entry) *listing.Entry {
		if e == nil {
			return nil
		}
		return &listing.Entry{Key: e.Key, Kind: e.Kind}
	}
	for _, c := range []struct {
		id   reader.SchemaID
		rows []rec
	}{
		{reader.S3ObjectsV1, markerObjects()},
		{reader.LocalV1, tree()},
		{reader.ExternalV1, externalConformanceRows()},
	} {
		t.Run(string(c.id), func(t *testing.T) {
			dir := write(t, fixture{id: c.id, rows: c.rows, groupRows: 32})
			full, _ := cold(t, dir)
			names, _ := cold(t, dir)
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
		})
	}
}

// TestSubtreeEntriesOfAFlatPage: a page with no common prefix asks nothing of
// the dataset, which this inventory does not have.
func TestSubtreeEntriesOfAFlatPage(t *testing.T) {
	var inv Inventory
	counts, err := inv.subtreeEntries(t.Context(), []seekparquet.ListEntry{{Row: &seekparquet.Row{}}})
	if err != nil || len(counts) != 1 || counts[0] != nil {
		t.Fatalf("%v, %v; want one nil count", counts, err)
	}
}

// TestPageOfAFile: a page of a file as a directory is ErrNotDirectory, once
// the file's row is checked: by its kind alone with OmitValues, else, as in
// a walk or a scan, with its values.
func TestPageOfAFile(t *testing.T) {
	inv := open(t, write(t, fixture{id: reader.LocalV1, rows: []rec{{key: "file", kind: "file", size: ptr(int64(-1))}}}))
	prefix := []byte("file/")
	for name, c := range map[string]struct{ err, want error }{
		"OmitValues": {second(inv.Page(t.Context(), listing.PageRequest{Prefix: prefix, Limit: 1, OmitValues: true})), listing.ErrNotDirectory},
		"Page":       {second(inv.Page(t.Context(), listing.PageRequest{Prefix: prefix, Limit: 1})), listing.ErrInvalidPage},
		"Scan":       {second(inv.Scan(t.Context(), listing.ScanRequest{Prefix: prefix, Limit: 1})), listing.ErrInvalidPage},
		"Walk":       {second(inv.Walk(t.Context(), listing.WalkRequest{Prefix: prefix}, func(listing.WalkBatch) error { return nil })), listing.ErrInvalidPage},
	} {
		if !errors.Is(c.err, c.want) {
			t.Errorf("%s of a file of negative size: %v, want %v", name, c.err, c.want)
		}
	}
}
