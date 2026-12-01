// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package refresh

import (
	"errors"
	"testing"
	"time"
)

// TestClockSteppedBack: a read whose window ends before it starts on the
// wall clock dates nothing: ErrIncompleteWalk. time.Unix carries no
// monotonic reading, as a clock stepped back during the read shows it.
func TestClockSteppedBack(t *testing.T) {
	started, finished := time.Unix(100, 0), time.Unix(99, 0)
	back, forward := window{Started: started, Finished: finished}, window{Started: finished, Finished: started}
	f := []keyRange{exactRange("f"), prefixRange("f/")}
	if _, err := dateRanges(f, []window{back, back}); !errors.Is(err, ErrIncompleteWalk) {
		t.Fatalf("a window that ends before it starts: %v, want ErrIncompleteWalk", err)
	}
	af := []keyRange{exactRange("a"), exactRange("a/"), exactRange("a/f"), prefixRange("a/f/")}
	if _, err := dateRanges(af, []window{back, back, forward, forward}); !errors.Is(err, ErrIncompleteWalk) {
		t.Fatalf("an ancestor's window that ends before it starts: %v, want ErrIncompleteWalk", err)
	}
}
