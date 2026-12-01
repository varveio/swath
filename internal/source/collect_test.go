// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package source

import (
	"slices"
	"testing"
)

// TestCollect: the options a saved listing's collected columns set are
// the ones whose report names those columns; a column of no group, a
// group held in part and a column named twice are refused.
func TestCollect(t *testing.T) {
	var owner, tags bool
	groups := []ColumnGroup{{On: &owner, Names: []string{"owner_id", "owner_display_name"}}, {On: &tags, Names: []string{"tags"}}}
	for _, tc := range []struct {
		columns     []string
		owner, tags bool
	}{
		{[]string{}, false, false},
		{[]string{"owner_display_name", "owner_id"}, true, false},
		{[]string{"tags"}, false, true},
		{[]string{"owner_id", "owner_display_name", "tags"}, true, true},
	} {
		owner, tags = !tc.owner, !tc.tags
		if err := Collect(tc.columns, groups...); err != nil || owner != tc.owner || tags != tc.tags {
			t.Errorf("%q: owner %v, tags %v, %v", tc.columns, owner, tags, err)
		}
		want := slices.Sorted(slices.Values(tc.columns))
		if got := slices.Sorted(slices.Values(Collected(groups...))); !slices.Equal(got, want) {
			t.Errorf("%q: a report of the options set names %q", tc.columns, got)
		}
	}
	for _, columns := range [][]string{{"owner_id"}, {"content_language"}, {"tags", "etag"}, {"tags", "tags"}} {
		if err := Collect(columns, groups...); err == nil {
			t.Errorf("%q: accepted", columns)
		}
	}
}
