// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package importer

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"slices"
	"strings"
	"testing"
)

// needDuckDB is the duckdb command line a test runs, or skips.
func needDuckDB(t *testing.T) string {
	t.Helper()
	bin := os.Getenv("SWATH_TEST_DUCKDB")
	if bin == "" {
		bin = "duckdb"
	}
	if _, err := exec.LookPath(bin); err != nil {
		t.Skipf("no duckdb command line (%v); set SWATH_TEST_DUCKDB", err)
	}
	if _, err := FindDuckDB(context.Background(), bin); err != nil {
		t.Skipf("duckdb: %v", err)
	}
	return bin
}

// TestRouteExpr: the range router's CASE WHEN routes keys as Go's byte
// order does (bucket i holds the keys up to splitter i), splitters with NUL, 0x41, 0xff, quotes and non-ASCII
// bytes included, written as hex BLOB literals.
func TestRouteExpr(t *testing.T) {
	splitters := []string{"\x00", "A", "a'b", "é", "\xff"}
	e := RouteExpr(splitters)
	for _, s := range []string{"encode(key) <", `'\x00'::BLOB`, `'\x41'::BLOB`, `'\x61\x27\x62'::BLOB`, `'\xC3\xA9'::BLOB`, `'\xFF'::BLOB`} {
		if !strings.Contains(strings.ToUpper(e), strings.ToUpper(s)) {
			t.Fatalf("%s lacks %s", e, s)
		}
	}
	for _, bad := range []string{"CAST", "ASOF", "COLLATE"} {
		if strings.Contains(strings.ToUpper(e), bad) {
			t.Fatalf("%s holds %s", e, bad)
		}
	}
	bin := needDuckDB(t)
	keys := []string{"", "\x01", "@", "A", "A\x00", "B", "a'", "a'b", "a'c", "z", "é", "éa", "ê", "\U0001F600"}
	var vals []string
	for _, k := range keys {
		vals = append(vals, "(decode("+Blob(k)+"))") // a NUL ends SQL text: the key's bytes as a BLOB
	}
	d, err := FindDuckDB(context.Background(), bin)
	if err != nil {
		t.Fatal(err)
	}
	d.Temp = t.TempDir()
	sql := "SELECT key, " + e + " AS b FROM (VALUES " + strings.Join(vals, ",") + ") t(key) ORDER BY " + KeyBytes + ";\n"
	got, err := d.Run(context.Background(), Session{Threads: 1, Memory: 256}, sql)
	if err != nil {
		t.Fatal(err)
	}
	lines := strings.Split(strings.TrimSpace(string(got)), "\n")[1:]
	sorted := slices.Clone(keys)
	slices.Sort(sorted)
	if len(lines) != len(keys) {
		t.Fatalf("%d lines: %s", len(lines), got)
	}
	for i, k := range sorted {
		want, _ := slices.BinarySearch(splitters, k) // a splitter ends its bucket
		if !strings.HasSuffix(lines[i], fmt.Sprintf(",%d", want)) {
			t.Errorf("key %q: %q, want bucket %d", k, lines[i], want)
		}
	}
}
