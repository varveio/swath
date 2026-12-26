// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package sorted

import (
	"errors"
	"math"
	"path/filepath"
	"strings"
	"testing"

	"github.com/parquet-go/parquet-go"
	"github.com/parquet-go/parquet-go/deprecated"

	"github.com/varveio/swath/internal/importer"
)

// TestIntegers: an unsigned integer is read as one, and refused past int64.
func TestIntegers(t *testing.T) {
	for _, c := range []struct {
		node parquet.Node
		v    parquet.Value
		want int64
		ok   bool
	}{
		{parquet.Uint(32), parquet.ValueOf(uint32(3_000_000_000)), 3_000_000_000, true},
		{parquet.Int(32), parquet.ValueOf(int32(-3)), -3, true},
		{parquet.Uint(64), parquet.ValueOf(uint64(math.MaxInt64)), math.MaxInt64, true},
		{parquet.Uint(64), parquet.ValueOf(uint64(1 << 63)), 0, false},
		{parquet.Int(64), parquet.ValueOf(int64(-3)), -3, true},
	} {
		num, err := Int64s(c.node.Type(), Int, false)
		if err != nil {
			t.Fatal(err)
		}
		if got, err := num(c.v); got != c.want || (err == nil) != c.ok {
			t.Errorf("%s %v: %d, %v; want %d", c.node.Type(), c.v, got, err, c.want)
		}
	}
	for _, n := range []parquet.Node{parquet.String(), parquet.Decimal(2, 10, parquet.Int64Type), parquet.Timestamp(parquet.Microsecond)} {
		if _, err := Int64s(n.Type(), Int, false); err == nil {
			t.Errorf("%s read as an integer", n.Type())
		}
	}
	if num, err := Int64s(parquet.Int64Type, Int, false); err != nil {
		t.Error(err)
	} else if got, err := num(parquet.ValueOf(int64(7))); got != 7 || err != nil {
		t.Error(got, err)
	}
}

// TestReadFooters: a column's range is that of all the row groups; it is not
// known of a column the file lacks.
func TestReadFooters(t *testing.T) {
	type r struct {
		Key string `parquet:"key"`
	}
	path := filepath.Join(t.TempDir(), "f.parquet")
	if err := parquet.WriteFile(path, []r{{"m"}, {"x"}, {"a"}, {"c"}, {"n"}}, parquet.MaxRowsPerRowGroup(2)); err != nil {
		t.Fatal(err)
	}
	files := []importer.File{{Path: path}}
	if f, err := ReadFooters(t.Context(), nil, files, "key"); err != nil || f[0] != (Footer{Rows: 5, Min: "a", Max: "x", Known: true}) {
		t.Errorf("%+v, %v", f, err)
	}
	if f, err := ReadFooters(t.Context(), nil, files, "name"); err != nil || f[0] != (Footer{Rows: 5}) {
		t.Errorf("no such column: %+v, %v", f, err)
	}
}

// TestCheckInputs: a file without a column read, or with it of another type
// than the first file's, is refused; its other columns are no matter.
func TestCheckInputs(t *testing.T) {
	dir := t.TempDir()
	write := func(name string, g parquet.Group) string {
		path := filepath.Join(dir, name)
		if err := parquet.WriteFile(path, []any{}, parquet.NewSchema(name, g)); err != nil {
			t.Fatal(err)
		}
		return path
	}
	open := func(path string) (File[from], error) {
		return OpenParquet(path, func(leaf parquet.LeafColumn) (Setter[row], error) {
			if leaf.Path[0] == "bytes" {
				return nil, nil
			}
			return func(*row, parquet.Value, *Arena) error { return nil }, nil
		}, func(r *row) (*row, error) { return r, nil })
	}
	first := write("first", parquet.Group{"key": parquet.String(), "size": parquet.Int(64)})
	for name, c := range map[string]struct {
		g    parquet.Group
		want string
	}{
		"same": {parquet.Group{"key": parquet.String(), "size": parquet.Optional(parquet.Int(64))}, ""},
		"type": {parquet.Group{"key": parquet.String(), "size": parquet.Int(32)}, "f2: column size is INT(32,true), and INT(64,true) in f0"},
		"name": {parquet.Group{"key": parquet.String(), "bytes": parquet.Int(64)}, "f2: column size is missing, and INT(64,true) in f0"},
		"more": {parquet.Group{"key": parquet.String(), "size": parquet.Int(64), "bytes": parquet.Int(64)}, ""},
	} {
		err := checkInputs(t.Context(), []importer.File{{Key: "f0"}, {Key: "f1"}, {Key: "f2"}}, []string{first, first, write(name, c.g)}, open)
		if (err == nil) != (c.want == "") || err != nil && !strings.Contains(err.Error(), c.want) {
			t.Errorf("%s: %v, want %q", name, err, c.want)
		}
	}
}

// TestTimeRange: a millisecond time, a date or an INT96 time past int64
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
	days, err := Int64s(parquet.Date().Type(), Time, false)
	if err != nil {
		t.Fatal(err)
	}
	for n, want := range map[int32]int64{0: 0, 20788: 1_796_083_200_000_000, -1: -86_400_000_000, 106751991: 106751991 * 86_400_000_000} {
		if got, err := days(parquet.Int32Value(n)); err != nil || got != want {
			t.Errorf("day %d: %d, %v; want %d", n, got, err, want)
		}
	}
	for _, n := range []int32{106751992, -106751992, math.MaxInt32} { // the last duckdb's infinity
		if got, err := days(parquet.Int32Value(n)); !errors.Is(err, importer.ErrMalformed) {
			t.Errorf("day %d: %d, %v; want importer.ErrMalformed", n, got, err)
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
