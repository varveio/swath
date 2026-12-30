// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package view

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"testing"

	seekparquet "github.com/varveio/seekparquet/go"
	"github.com/varveio/swath/reader"
	"github.com/varveio/swath/reader/listing"
)

// Exercise schema-derived projections independently of provider identity.
// The fixture has all metadata; the view must read only what the supplied
// schema declares, including schemas with just one of the optional fields.
func TestObjectMetadataProjection(t *testing.T) {
	for _, modified := range []bool{false, true} {
		for _, class := range []bool{false, true} {
			t.Run(fmt.Sprintf("modified=%t/class=%t", modified, class), func(t *testing.T) {
				records := objects()[:6]
				inv := open(t, write(t, fixture{id: reader.S3ObjectsV1, rows: records}))
				spec, _ := reader.Schema(reader.S3ObjectsV1)
				spec.Columns = slices.DeleteFunc(spec.Columns, func(c reader.ColumnSpec) bool {
					return c.Name == "last_modified" && !modified || c.Name == "storage_class" && !class
				})
				inv.rows = shapeOf(spec)
				want := slices.Clone(records)
				for i := range want {
					if !modified {
						want[i].modified = nil
					}
					if !class {
						want[i].class = nil
					}
					got, err := inv.Lookup(context.Background(), []byte(want[i].key))
					if err != nil || got.Entry == nil || !sameEntry(*got.Entry, want[i], false) {
						t.Fatalf("lookup %s: %+v, %v; want %+v", want[i].key, got.Entry, err, want[i])
					}
				}
				for _, split := range []listing.Split{{}, {StorageClass: true}, {StorageClass: true, SizeBounds: []int64{10, 100}}} {
					sums, _, err := inv.Summarize(context.Background(), []listing.Target{{Subtree: true}}, listing.SummaryOptions{Split: split})
					if err != nil || len(sums) != 1 {
						t.Fatalf("summarize: %+v %v", sums, err)
					}
					all := func(rec) bool { return true }
					if expected := totalsOf(want, false, nil, all); !sameTotals(sums[0].Totals, expected) {
						t.Fatalf("totals %s, want %s", showTotals(sums[0].Totals), showTotals(expected))
					}
					if expected := groupsOf(want, false, nil, all, split); !sameGroups(sums[0].Groups, expected) {
						t.Fatalf("groups %s, want %s", showGroups(sums[0].Groups), showGroups(expected))
					}
				}
			})
		}
	}
}

// The object projection must preserve a schema's required-size contract in
// both row lookups and batch summaries, even when a malformed part has a null.
func TestRequiredObjectSize(t *testing.T) {
	inv := open(t, write(t, fixture{id: reader.S3ObjectsV1, rows: []rec{{key: "missing"}}}))
	spec, _ := reader.Schema(reader.S3ObjectsV1)
	for i := range spec.Columns {
		if spec.Columns[i].Name == "size" {
			spec.Columns[i].Required = true
		}
	}
	inv.rows = shapeOf(spec)
	if _, err := inv.Lookup(context.Background(), []byte("missing")); !errors.Is(err, reader.ErrRow) {
		t.Errorf("lookup accepted required null size: %v", err)
	}
	if _, _, err := inv.Summarize(context.Background(), []listing.Target{{Subtree: true}}, listing.SummaryOptions{}); !errors.Is(err, reader.ErrRow) {
		t.Errorf("summary accepted required null size: %v", err)
	}
}

func TestRequiredObjectModified(t *testing.T) {
	ctx := t.Context()
	key := []byte("missing-time")
	inv := open(t, write(t, fixture{id: reader.S3ObjectsV1, rows: []rec{{key: string(key), size: ptr[int64](1)}}}))
	spec, _ := reader.Schema(reader.S3ObjectsV1)
	for i := range spec.Columns {
		if spec.Columns[i].Name == "last_modified" {
			spec.Columns[i].Required = true
		}
	}
	inv.rows = shapeOf(spec)
	_, lookupErr := inv.Lookup(ctx, key)
	_, _, summaryErr := inv.Summarize(ctx, []listing.Target{{Subtree: true}}, listing.SummaryOptions{})
	for _, check := range []struct {
		op  string
		err error
	}{{"lookup", lookupErr}, {"summary", summaryErr}} {
		var fault *reader.SemanticError
		if !errors.Is(check.err, reader.ErrRow) || !errors.As(check.err, &fault) || fault.Column != "last_modified" {
			t.Errorf("%s returned %v for a null required last_modified", check.op, check.err)
		}
	}
	// A summary that omits Newest counts without last_modified, so it
	// finds no fault; the target's own entry is read whole, and does.
	sums, _, err := inv.Summarize(ctx, []listing.Target{{Subtree: true}}, listing.SummaryOptions{OmitNewest: true})
	if err != nil || sums[0].Entries != 1 || sums[0].Newest != nil {
		t.Errorf("summary omitting Newest: %+v, %v", sums, err)
	}
	_, _, err = inv.Summarize(ctx, []listing.Target{{Key: key}}, listing.SummaryOptions{OmitNewest: true})
	var fault *reader.SemanticError
	if !errors.As(err, &fault) || fault.Column != "last_modified" {
		t.Errorf("summary omitting Newest of the entry itself: %v, want its null required last_modified", err)
	}
}

// A summary refuses a batch's negative size before a null in a required
// column, whichever row comes first, with or without Newest.
func TestSummaryRefusesNegativeSizeFirst(t *testing.T) {
	inv := open(t, write(t, fixture{id: reader.S3ObjectsV1, rows: []rec{{key: "a"}, {key: "b", size: ptr[int64](-1)}}}))
	spec, _ := reader.Schema(reader.S3ObjectsV1)
	for i := range spec.Columns {
		if spec.Columns[i].Name == "size" {
			spec.Columns[i].Required = true
		}
	}
	inv.rows = shapeOf(spec)
	for _, omit := range []bool{false, true} {
		_, _, err := inv.Summarize(t.Context(), []listing.Target{{Subtree: true}}, listing.SummaryOptions{OmitNewest: omit})
		var fault *reader.SemanticError
		if !errors.As(err, &fault) || fault.Column != "size" || fault.Err == nil || fault.Err.Error() != "negative" {
			t.Errorf("OmitNewest %t: %v, want the negative size", omit, err)
		}
	}
}

// Pin the common view's projection for each public schema: schema changes
// must not silently remove metadata from existing inventories.
func TestRegisteredProjections(t *testing.T) {
	object := rowShape{
		model:      reader.EntryObject,
		columns:    []string{"size", "last_modified", "storage_class"},
		modified:   1,
		class:      2,
		kind:       -1,
		links:      -1,
		inode:      -1,
		device:     -1,
		allocated:  -1,
		linkTarget: -1,
	}
	vercel := rowShape{
		model:            reader.EntryObject,
		columns:          []string{"size", "last_modified"},
		modified:         1,
		class:            -1,
		kind:             -1,
		links:            -1,
		inode:            -1,
		device:           -1,
		allocated:        -1,
		linkTarget:       -1,
		sizeRequired:     true,
		modifiedRequired: true,
	}
	local := rowShape{
		model:      reader.EntryLocal,
		columns:    []string{"size", "last_modified", "kind", "nlink", "inode", "dev", "allocated_bytes", "link_target"},
		modified:   1,
		class:      -1,
		kind:       2,
		links:      3,
		inode:      4,
		device:     5,
		allocated:  6,
		linkTarget: 7,
		kinds: map[string]listing.Kind{
			"file":         listing.KindFile,
			"dir":          listing.KindDir,
			"symlink":      listing.KindSymlink,
			"fifo":         listing.KindOther,
			"socket":       listing.KindOther,
			"char_device":  listing.KindOther,
			"block_device": listing.KindOther,
			"unknown":      listing.KindUnknown,
		},
	}
	hdfs := rowShape{
		model:            reader.EntryTree,
		columns:          []string{"size", "last_modified", "kind", "link_target"},
		modified:         1,
		class:            -1,
		kind:             2,
		links:            -1,
		inode:            -1,
		device:           -1,
		allocated:        -1,
		linkTarget:       3,
		modifiedRequired: true,
		kinds: map[string]listing.Kind{
			"file":    listing.KindFile,
			"dir":     listing.KindDir,
			"symlink": listing.KindSymlink,
		},
	}
	external := rowShape{
		model:      reader.EntryTree,
		columns:    []string{"size", "last_modified", "kind", "link_target"},
		modified:   1,
		class:      -1,
		kind:       2,
		links:      -1,
		inode:      -1,
		device:     -1,
		allocated:  -1,
		linkTarget: 3,
		kinds: map[string]listing.Kind{
			"file":     listing.KindFile,
			"dir":      listing.KindDir,
			"symlink":  listing.KindSymlink,
			"hardlink": listing.KindHardlink,
			"other":    listing.KindOther,
		},
	}

	want := map[reader.SchemaID]rowShape{
		reader.S3ObjectsV1:      object,
		reader.S3VersionsV1:     object,
		reader.GCSObjectsV1:     object,
		reader.GCSGenerationsV1: object,
		reader.AzureObjectsV1:   object,
		reader.AzureVersionsV1:  object,
		reader.VercelObjectsV1:  vercel,
		reader.LocalV1:          local,
		reader.HDFSEntriesV1:    hdfs,
		reader.ExternalV1:       external,
	}
	for _, id := range reader.SchemaIDs() {
		spec, _ := reader.Schema(id)
		expected, ok := want[id]
		if got := shapeOf(spec); !ok || !reflect.DeepEqual(got, expected) {
			t.Errorf("%s: projection %+v, want %+v (known %t)", id, got, expected, ok)
		}
		var names []string // a page without values
		if expected.kind >= 0 {
			names = []string{"kind"}
		}
		if got := shapeOf(spec).names().columns; !slices.Equal(got, names) {
			t.Errorf("%s: projection of names %v, want %v", id, got, names)
		}
	}
}

// A fold that omits Newest projects no last_modified, and the columns
// after it keep their slots. One that counts folder markers projects the
// key last, in an object inventory alone.
func TestFoldProjectionOmitsNewest(t *testing.T) {
	s3Spec, _ := reader.Schema(reader.S3ObjectsV1)
	localSpec, _ := reader.Schema(reader.LocalV1)
	hdfsSpec, _ := reader.Schema(reader.HDFSEntriesV1)
	externalSpec, _ := reader.Schema(reader.ExternalV1)
	object := shapeOf(s3Spec)
	local := shapeOf(localSpec)
	hdfs := shapeOf(hdfsSpec)
	external := shapeOf(externalSpec)
	for _, test := range []struct {
		name string
		fold seekparquet.Fold[tallies]
		want []string
	}{
		{"object", objectFold(object, listing.SummaryOptions{}), []string{"size", "last_modified"}},
		{"object omitting Newest", objectFold(object, listing.SummaryOptions{OmitNewest: true}), []string{"size"}},
		{"object by class", objectFold(object, listing.SummaryOptions{Split: listing.Split{StorageClass: true}}), []string{"size", "last_modified", "storage_class"}},
		{"object by class omitting Newest", objectFold(object, listing.SummaryOptions{OmitNewest: true, Split: listing.Split{StorageClass: true}}), []string{"size", "storage_class"}},
		{"object counting folder markers", objectFold(object, listing.SummaryOptions{CountFolderMarkers: true}), []string{"size", "last_modified", "key"}},
		{"object by class counting folder markers", objectFold(object, listing.SummaryOptions{CountFolderMarkers: true, Split: listing.Split{StorageClass: true}}), []string{"size", "last_modified", "storage_class", "key"}},
		{"local", treeFold(local, selection{}, listing.SummaryOptions{}), []string{"size", "allocated_bytes", "kind", "last_modified"}},
		{"local omitting Newest", treeFold(local, selection{}, listing.SummaryOptions{OmitNewest: true}), []string{"size", "allocated_bytes", "kind"}},
		{"local counting folder markers", treeFold(local, selection{}, listing.SummaryOptions{CountFolderMarkers: true}), []string{"size", "allocated_bytes", "kind", "last_modified"}},
		{"hdfs", treeFold(hdfs, selection{}, listing.SummaryOptions{}), []string{"size", "kind", "last_modified"}},
		{"hdfs omitting Newest", treeFold(hdfs, selection{}, listing.SummaryOptions{OmitNewest: true}), []string{"size", "kind"}},
		{"external", treeFold(external, selection{}, listing.SummaryOptions{}), []string{"size", "kind", "last_modified"}},
		{"external omitting Newest", treeFold(external, selection{}, listing.SummaryOptions{OmitNewest: true}), []string{"size", "kind"}},
		{"external counting folder markers", treeFold(external, selection{}, listing.SummaryOptions{CountFolderMarkers: true}), []string{"size", "kind", "last_modified"}},
	} {
		if !reflect.DeepEqual(test.fold.Columns, test.want) {
			t.Errorf("%s: columns %q, want %q", test.name, test.fold.Columns, test.want)
		}
	}
}

// TestFoldFolderMarkersReads: on a dataset whose keys an earlier fold has
// checked, a fold decodes no key page to check their order. One that
// counts folder markers decodes each key page as the key column's values,
// and one that does not reads none of them.
func TestFoldFolderMarkersReads(t *testing.T) {
	inv := open(t, write(t, fixture{id: reader.S3ObjectsV1, rows: markerObjects(), groupRows: 32}))
	ctx := t.Context()
	plan, err := inv.sp.Plan(ctx, []seekparquet.Selection{{Span: seekparquet.PrefixSpan(nil)}}, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	spans := plan.InputRowSpans()
	stats := func(opts listing.SummaryOptions) seekparquet.ReadStats {
		var st seekparquet.ReadStats
		_, err := seekparquet.FoldRows(ctx, inv.sp, spans, objectFold(inv.rows, opts), seekparquet.FoldOptions{Workers: 1, CheckKeys: true}, &st)
		if err != nil {
			t.Fatal(err)
		}
		return st
	}
	cold := stats(listing.SummaryOptions{})
	off, on := stats(listing.SummaryOptions{}), stats(listing.SummaryOptions{CountFolderMarkers: true})
	if cold.KeyPagesDecoded == 0 || off.KeyPagesDecoded != 0 || on.KeyPagesDecoded != 0 ||
		on.ValuePagesDecoded != off.ValuePagesDecoded+cold.KeyPagesDecoded || on.SourceBytes <= off.SourceBytes {
		t.Errorf("counting folder markers decoded %d key pages and %d value pages, read %d bytes; without, %d, %d and %d; the first fold decoded %d key pages",
			on.KeyPagesDecoded, on.ValuePagesDecoded, on.SourceBytes, off.KeyPagesDecoded, off.ValuePagesDecoded, off.SourceBytes, cold.KeyPagesDecoded)
	}
}
