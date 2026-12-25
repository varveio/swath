// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package source

import "testing"

func TestSpanWithinPrefixes(t *testing.T) {
	prefixes := []string{"a/", "c/"}
	for _, tc := range []struct {
		name string
		span Span
		want bool
	}{
		{"inside one", Span{Lo: "a/1", Hi: "a/9"}, true},
		{"from the exact prefix", Span{Lo: "c/", Hi: "c/9"}, true},
		{"from the start of the scope", Span{Hi: "a/9"}, false},
		{"open", Span{Lo: "c/1", HiOpen: true}, false},
		{"into the gap", Span{Lo: "a/1", Hi: "b/1"}, false},
		{"across both", Span{Lo: "a/1", Hi: "c/1"}, false},
		{"in the gap", Span{Lo: "b/1", Hi: "b/2"}, false},
		{"from the gap", Span{Lo: "b/1", Hi: "c/1"}, false},
		{"past the last", Span{Lo: "d/1", Hi: "d/2"}, false},
	} {
		if got := SpanWithinPrefixes(tc.span, prefixes); got != tc.want {
			t.Errorf("%s: %v, want %v", tc.name, got, tc.want)
		}
	}
}
