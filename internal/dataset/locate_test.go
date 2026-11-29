// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package dataset

import (
	"os"
	"path/filepath"
	"testing"
)

// TestStoredName: a name is given the spelling its directory stores for
// the entry it reaches, recovered by identity: a filesystem that ignores
// case or Unicode normalization reaches out through OUT and the composed
// é through its decomposed spelling, which storedAs is told of here, so
// the recovery runs where neither alias exists too. An entry equal
// without case but of another identity is never taken; of two hard links
// to the entry, the one equal without case is, and neither when none or
// both are. No case needs two names a case-insensitive volume would take
// for one.
func TestStoredName(t *testing.T) {
	dir := t.TempDir() + string(filepath.Separator)
	for _, n := range []string{"out", "other", "Ab", "ö/é"} {
		if err := os.MkdirAll(filepath.Dir(dir+n), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(dir+n, nil, 0o644); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.Link(dir+"Ab", dir+"zz"); err != nil {
		t.Fatal(err)
	}
	elsewhere := filepath.Join(t.TempDir(), "other")
	if err := os.WriteFile(elsewhere, nil, 0o644); err != nil {
		t.Fatal(err)
	}
	stat := func(n string) os.FileInfo {
		fi, err := os.Lstat(n)
		if err != nil {
			t.Fatal(err)
		}
		return fi
	}
	// The é as stored (composed, or decomposed where the volume
	// normalizes so) and its other spelling, which no entry has.
	ents, err := os.ReadDir(dir + "ö")
	if err != nil || len(ents) != 1 {
		t.Fatalf("%v %v", ents, err)
	}
	accent, alias := ents[0].Name(), "é"
	if accent == alias {
		alias = "é"
	}
	for _, c := range []struct {
		dir, name string
		fi        os.FileInfo
		want      string
	}{
		{dir, "OUT", stat(dir + "out"), "out"},                 // found by identity
		{dir, "out", stat(dir + "out"), "out"},                 // spelled as stored
		{dir + "ö/", alias, stat(dir + "ö/" + accent), accent}, // another normalization
		{dir, "OTHER", stat(elsewhere), "OTHER"},               // equal without case, another entry
		{dir, "AB", stat(dir + "Ab"), "Ab"},                    // of two links, equal without case
		{dir, "QQ", stat(dir + "Ab"), "QQ"},                    // two links, neither equal without case
		{dir + "ö/", "missing", stat(dir + "out"), "missing"},  // no entry is it
	} {
		if got := storedAs(c.dir, c.name, c.fi); got != c.want {
			t.Errorf("storedAs(%+q) = %+q, want %+q", c.name, got, c.want)
		}
	}
	if got := StoredName(dir, "missing"); got != "missing" {
		t.Errorf("StoredName(missing) = %q", got)
	}
}
