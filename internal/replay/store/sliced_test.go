// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package store

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	seekparquet "github.com/varveio/seekparquet/go"
	"github.com/varveio/seekparquet/go/write"

	"github.com/varveio/swath/internal/replay/legacy"
)

// TestSlicedEntryCountsItsRowGroups: an entry that selects rows 25 to 55
// of a part of ten row groups of ten rows counts the four groups that hold
// them, the first starting at the entry's first key, not every group of
// the file.
func TestSlicedEntryCountsItsRowGroups(t *testing.T) {
	type row struct {
		Key string `parquet:"key"`
	}
	var rows []row
	for i := range 100 {
		rows = append(rows, row{Key: fmt.Sprintf("k%03d", i)})
	}
	dir := writeSeekWith(t, seekparquet.Key{Column: "key", Unique: true}, write.PartOptions{PageRows: 5, RowGroupRows: 10}, "swath/s3-objects/v1", partOf(rows))

	path := filepath.Join(dir, seekparquet.ManifestName)
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	m, err := seekparquet.ParseManifest(raw, seekparquet.Limits{})
	if err != nil {
		t.Fatal(err)
	}
	e := &m.Parts[0]
	e.FirstRow, e.Rows, e.MinKey, e.MaxKey = 25, 30, []byte("k025"), []byte("k054")
	m.Version.DraftRevision = 2
	if raw, err = seekparquet.MarshalManifest(m); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, raw, 0o644); err != nil {
		t.Fatal(err)
	}

	r, err := openSeek(context.Background(), dir, nil, legacy.NewFileCache(4))
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	var first []string
	for _, k := range r.FirstKeys() {
		first = append(first, string(k))
	}
	if r.RowGroups() != 4 || fmt.Sprint(first) != "[k025 k030 k040 k050]" {
		t.Fatalf("%d row groups, first keys %q; want 4 from k025", r.RowGroups(), first)
	}
}
