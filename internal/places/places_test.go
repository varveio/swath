// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package places

import (
	"encoding/json"
	"testing"

	"github.com/varveio/swath/reader"
)

// Bytes prices a place as a manifest publishes it, indented, at the depth
// of a refreshed range's places: the bytes it adds to the list.
func TestBytesAsPublished(t *testing.T) {
	u := reader.Unread{Key: []byte("a/b/c/"), Reason: reader.UnreadPermissionDenied}
	size := func(n int) int {
		list := make([]reader.Unread, n)
		for i := range list {
			list[i] = u
		}
		m := map[string]any{"extensions": map[string]any{"swath": map[string]any{
			"refreshed_ranges": []any{map[string]any{"unread": list}}}}}
		b, err := json.MarshalIndent(m, "", "  ")
		if err != nil {
			t.Fatal(err)
		}
		return len(b)
	}
	if added := size(2) - size(1); Bytes(u) < added {
		t.Fatalf("Bytes = %d, but a place adds %d bytes as published", Bytes(u), added)
	}
}
