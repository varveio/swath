// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package sorted

import (
	"errors"
	"math"
	"testing"

	"github.com/parquet-go/parquet-go"
	"github.com/parquet-go/parquet-go/deprecated"

	"github.com/varveio/swath/internal/importer"
)

// TestTimeRange: a millisecond time, or an INT96 one, past int64
// microseconds is refused, not wrapped; a time before or after 1970 is
// read exactly, a nanosecond one to the microsecond at or before it.
func TestTimeRange(t *testing.T) {
	ms, err := Int64s(parquet.Timestamp(parquet.Millisecond).Type(), Time, false)
	if err != nil {
		t.Fatal(err)
	}
	for n, want := range map[int64]int64{-1500: -1_500_000, 1764496800123: 1764496800123000, math.MaxInt64 / 1000: math.MaxInt64 / 1000 * 1000} {
		if got, err := ms(parquet.Int64Value(n)); err != nil || got != want {
			t.Errorf("%d ms: %d, %v; want %d", n, got, err, want)
		}
	}
	for _, n := range []int64{math.MaxInt64/1000 + 1, math.MinInt64/1000 - 1, math.MaxInt64, math.MinInt64} {
		if got, err := ms(parquet.Int64Value(n)); !errors.Is(err, importer.ErrMalformed) {
			t.Errorf("%d ms: %d, %v; want importer.ErrMalformed", n, got, err)
		}
	}
	ns, err := Int64s(parquet.Timestamp(parquet.Nanosecond).Type(), Time, false)
	if err != nil {
		t.Fatal(err)
	}
	for n, want := range map[int64]int64{-1500: -2, -1: -1, -1000: -1, 1999: 1, math.MaxInt64: math.MaxInt64 / 1000, math.MinInt64: math.MinInt64/1000 - 1} {
		if got, err := ns(parquet.Int64Value(n)); err != nil || got != want {
			t.Errorf("%d ns: %d, %v; want %d", n, got, err, want)
		}
	}
	int96 := func(julianDay uint32, nanos uint64) deprecated.Int96 {
		return deprecated.Int96{uint32(nanos), uint32(nanos >> 32), julianDay}
	}
	if got, err := int96Micros(int96(2440588+1, 1500)); err != nil || got != 86_400_000_000+1 {
		t.Errorf("INT96 a day and 1.5us after 1970: %d, %v", got, err)
	}
	if got, err := int96Micros(int96(2440588-1, 0)); err != nil || got != -86_400_000_000 {
		t.Errorf("INT96 a day before 1970: %d, %v", got, err)
	}
	if got, err := int96Micros(int96(0, 0)); err != nil || got != -2440588*86_400_000_000 {
		t.Errorf("INT96 Julian day 0: %d, %v", got, err)
	}
	for name, v := range map[string]deprecated.Int96{
		"day past int64":         int96(math.MaxUint32, 0),
		"nanoseconds past a day": int96(2440588, 86_400_000_000_000),
	} {
		if got, err := int96Micros(v); !errors.Is(err, importer.ErrMalformed) {
			t.Errorf("INT96 %s: %d, %v; want importer.ErrMalformed", name, got, err)
		}
	}
}
