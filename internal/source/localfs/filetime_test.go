// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package localfs

import (
	"testing"
	"time"
)

func TestLiveFiletimeBeyondUnixNanoseconds(t *testing.T) {
	const want = "2300-01-01T00:00:00.1234567Z"
	got := liveFiletime(0x30faac1c690d687)
	if formatted := got.Format(time.RFC3339Nano); formatted != want {
		t.Fatalf("live FILETIME = %s, want %s", formatted, want)
	}
}
