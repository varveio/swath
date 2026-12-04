// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package examples

import (
	"os"
	"regexp"
	"slices"
	"testing"

	"github.com/varveio/swath/docs"
	"github.com/varveio/swath/reader"
)

// Follow the registry when its table moves. An incidental mention elsewhere
// on the profile page cannot replace the missing row.
func TestDocsSchemaRegistry(t *testing.T) {
	page := docs.Path(t, "format/schemas.md")
	b, err := os.ReadFile(page)
	if os.IsNotExist(err) {
		page = docs.Path(t, "dataset.md")
		b, err = os.ReadFile(page)
	}
	if err != nil {
		t.Fatal(err)
	}
	var got []reader.SchemaID
	for _, m := range regexp.MustCompile("(?m)^\\| `(swath/[^`]+)` \\|").FindAllSubmatch(b, -1) {
		got = append(got, reader.SchemaID(m[1]))
	}
	slices.Sort(got)
	if want := reader.SchemaIDs(); !slices.Equal(got, want) {
		t.Errorf("%s schema rows %v, want %v", page, got, want)
	}
}
