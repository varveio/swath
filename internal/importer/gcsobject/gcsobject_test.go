// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package gcsobject

import (
	"slices"
	"testing"

	"github.com/varveio/swath/internal/schema"
)

// TestUpdated: last_modified is null for a row without an updated only, not
// for one updated at the epoch.
func TestUpdated(t *testing.T) {
	updated := Fields[slices.IndexFunc(Fields, func(f Field) bool { return f.Name == "updated" })]
	for _, versions := range []bool{false, true} {
		s, _ := NewSchema(versions, nil)
		c := s.Columns[slices.IndexFunc(s.Columns, func(c schema.Column[Object]) bool { return c.Name == "last_modified" })]
		var r Row
		if _, ok := c.Int(&r.Data); ok {
			t.Errorf("versions %v: a time without an updated", versions)
		}
		updated.Int(&r, 0)
		if v, ok := c.Int(&r.Data); v != 0 || !ok {
			t.Errorf("versions %v: %d, %v; want the epoch", versions, v, ok)
		}
	}
}
