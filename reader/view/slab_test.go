// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package view

import (
	"fmt"
	"strings"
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

// TestSlabClassesShort: a slab keeps no copy of a long storage class, so
// that the classes it keeps hold a few KiB whatever the pages of a part
// from elsewhere hold.
func TestSlabClassesShort(t *testing.T) {
	var s slab
	for i := range maxClasses {
		v := fmt.Sprintf("%d-%s", i, strings.Repeat("x", 1<<20))
		if got := s.string([]byte(v)); *got != v {
			t.Fatalf("string of %d bytes = %d bytes", len(v), len(*got))
		}
	}
	if len(s.classes) > 0 {
		t.Fatalf("the slab keeps %d classes of 1 MiB", len(s.classes))
	}
}
