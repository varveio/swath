// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package view

import (
	"fmt"
	"testing"
)

// TestSlabClassesBounded: a slab keeps one copy of each storage class it
// meets only up to maxClasses of them, so that a part whose every row has
// another class, as a part from elsewhere may, holds no more of them than
// a batch does.
func TestSlabClassesBounded(t *testing.T) {
	var s slab
	for i := range 10 * maxClasses {
		v := fmt.Sprintf("class-%d", i)
		if got := s.string([]byte(v)); *got != v {
			t.Fatalf("string(%q) = %q", v, *got)
		}
	}
	if len(s.classes) > maxClasses {
		t.Fatalf("the slab keeps %d classes, want at most %d", len(s.classes), maxClasses)
	}
	if a, b := s.string([]byte("class-0")), s.string([]byte("class-0")); a != b {
		t.Fatal("a class kept is copied again")
	}
}
