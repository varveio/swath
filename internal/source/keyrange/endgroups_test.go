// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package keyrange

import (
	"slices"
	"strings"
	"testing"
)

// endGroupEngine is a versions engine with the end check, whose bounds
// refuse control characters, as S3's do.
func endGroupEngine(t *testing.T, f Fetch[Object], opt Options) *Engine[Object] {
	t.Helper()
	p, err := New(opt, Description[Object]{Target: "test", Listing: Listing, Groups: true, Unbounded: true, Detach: groupSchema.Detach,
		AcceptBound: func(s string) bool {
			return SafeKey(s) && !strings.ContainsFunc(s, func(r rune) bool { return r < 0x20 })
		},
		Size: func(o *Object) int64 { return o.Size }}, f)
	if err != nil {
		t.Fatal(err)
	}
	return p
}

// TestEndCheckUnsafeTerminalVersions: on a correct versions listing whose
// last key holds a control character and has versions across pages, the
// ladder lists from the key's accepted prefix and drops its versions,
// equal keys, as the store lists them: the listing is exact, not refused.
func TestEndCheckUnsafeTerminalVersions(t *testing.T) {
	keys := []string{"a/1", "a/2", "a/3", "a/x\x01"}
	v := newVersioned(keys, func(i int) int { return 1 + 3*(i/3) }, 1) // a/x\x01 has four versions
	for _, page := range []int{1, 2, 1000} {
		p := endGroupEngine(t, v.fetch, Options{Workers: 1, PageSize: page, SplitCoin: func() bool { return false }})
		b := &batches{}
		if err := p.expandRange(t.Context(), Range{lo: "a/1", open: true, id: 1, born: fromSeed}, b); err != nil {
			t.Fatalf("page %d: %v", page, err)
		}
		if want := v.want("", "a/1"); !slices.Equal(b.keys, keysOf(want)) {
			t.Fatalf("page %d: listed %q, want %q", page, b.keys, keysOf(want))
		}
		if st := p.Stats(); st.Get(cEndLadders) == 0 {
			t.Fatalf("page %d: no ladder: the unsafe key's claim was not checked", page)
		}
	}
}
