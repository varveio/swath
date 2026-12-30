// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package units

import (
	"testing"
	"time"
)

// TestRecorded: what swath 0.6.0 read and recorded, with the value it read, and
// what no version did.
func TestRecorded(t *testing.T) {
	for text, want := range map[string]int64{
		"4K": 4096, ".5K": 512, "5.K": 5120, " 4K ": 4096, "4K\n": 4096, "4  K": 4096, "4\tKiB": 4096, "4\u212a": 4096, "4\u212aIB": 4096, "0 ": 0, " 7 b": 7, "1.5TB": 1.5e12, "05": 5,
		"1.1K": 1126, "1P": 1 << 50, // of this version
	} {
		if got, _, err := RecordedSize(text); err != nil || got != want {
			t.Errorf("size %q: %d, %v, want %d", text, got, err, want)
		}
	}
	for _, text := range []string{"", " ", ".", ".K", "-1", "+1K", "1e3", "1.2.3K", "1 K K", ".3K", "9000000T ", "1Q"} {
		if got, _, err := RecordedSize(text); err == nil {
			t.Errorf("size %q: %d, want it refused", text, got)
		}
	}
	for text, want := range map[string]time.Duration{
		"0": 0, "0s": 0, "+0": 0, "0d": 0, "0h0m": 0, "0.4ns": 0, "-0s": 0, "+5m": 5 * time.Minute, ".5h": 30 * time.Minute, "1.h": time.Hour, "1.5h.5m": 90*time.Minute + 30*time.Second,
		".5d1.h": 13 * time.Hour, "0w": 0, "1d12h": 36 * time.Hour, "250ms": 250 * time.Millisecond, "1h 30m": 90 * time.Minute, // this version's
	} {
		if got, err := RecordedDuration(text); err != nil || got != want {
			t.Errorf("duration %q: %v, %v, want %v", text, got, err, want)
		}
	}
	for _, text := range []string{"", "5", "-5m", " 5m", "+1d", "d", "1d ", "1dw", "1.2.3d", "100000w1d", "15250w1w.", "1y"} {
		if got, err := RecordedDuration(text); err == nil {
			t.Errorf("duration %q: %v, want it refused", text, got)
		}
	}
	for text, want := range map[string]string{
		"2026-01-01T12:00:00Z": "2026-01-01T12:00:00Z", " 2026-01-01T12:00:00Z\n": "2026-01-01T12:00:00Z", "2026-01-01 12:00:00Z": "2026-01-01T12:00:00Z",
		"2026-01-01   12:00:00+02:00": "2026-01-01T10:00:00Z", "2026-01-01T12:00:00+24:00": "2025-12-31T12:00:00Z", "2026-01-01T12:00:00.1234567890Z": "2026-01-01T12:00:00.123456789Z",
		"0000-01-01T00:00:00Z": "0000-01-01T00:00:00Z",
	} {
		if got, err := RecordedTime(text); err != nil || got.Start.Format(time.RFC3339Nano) != want {
			t.Errorf("time %q: %v, %v, want %s", text, got.Start, err, want)
		}
	}
	for _, text := range []string{"", "7d", "2026-01-01T12:00:00", "2026-13-01T12:00:00Z", "2026-01-01T12:00:00+25:00"} {
		if got, err := RecordedTime(text); err == nil {
			t.Errorf("time %q: %v, want it refused", text, got.Start)
		}
	}
}
