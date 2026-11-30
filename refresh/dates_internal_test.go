// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package refresh

import (
	"errors"
	"testing"
	"time"

	"github.com/varveio/swath/internal/live"
)

// TestClockSteppedBack: a read whose window ends before it starts on the
// wall clock dates nothing: ErrIncompleteWalk. time.Unix carries no
// monotonic reading, as a clock stepped back during the read shows it.
func TestClockSteppedBack(t *testing.T) {
	started, finished := time.Unix(100, 0), time.Unix(99, 0)
	back, forward := live.Window{Started: started, Finished: finished}, live.Window{Started: finished, Finished: started}
	f := []live.KeyRange{live.ExactRange("f"), live.PrefixRange("f/")}
	if _, err := dateRanges(f, []live.Window{back, back}); !errors.Is(err, ErrIncompleteWalk) {
		t.Fatalf("a window that ends before it starts: %v, want ErrIncompleteWalk", err)
	}
	af := []live.KeyRange{live.ExactRange("a"), live.ExactRange("a/"), live.ExactRange("a/f"), live.PrefixRange("a/f/")}
	if _, err := dateRanges(af, []live.Window{back, back, forward, forward}); !errors.Is(err, ErrIncompleteWalk) {
		t.Fatalf("an ancestor's window that ends before it starts: %v, want ErrIncompleteWalk", err)
	}
}
