// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package dataset

import (
	"os"
	"path/filepath"
	"testing"
)

// TestStoredName: a name is given the spelling its directory stores for
// the entry it reaches, recovered by identity: a case-insensitive
// filesystem reaches out through OUT, which storedAs is told of here, so
// the recovery runs on a case-sensitive one too. An entry equal without
// case but of another identity, or two candidates, are never taken.
func TestStoredName(t *testing.T) {
	dir := t.TempDir() + string(filepath.Separator)
	for _, n := range []string{"out", "other", "Ab"} {
		if err := os.WriteFile(dir+n, nil, 0o644); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.Link(dir+"Ab", dir+"aB"); err != nil {
		t.Fatal(err)
	}
	stat := func(n string) os.FileInfo {
		fi, err := os.Lstat(dir + n)
		if err != nil {
			t.Fatal(err)
		}
		return fi
	}
	for _, c := range []struct {
		name string
		fi   os.FileInfo
		want string
	}{
		{"OUT", stat("out"), "out"},     // found by identity
		{"out", stat("out"), "out"},     // spelled as stored
		{"OTHER", stat("out"), "OTHER"}, // equal without case, another entry
		{"AB", stat("Ab"), "AB"},        // two candidates
	} {
		if got := storedAs(dir, c.name, c.fi); got != c.want {
			t.Errorf("storedAs(%q) = %q, want %q", c.name, got, c.want)
		}
	}
	if got := StoredName(dir, "missing"); got != "missing" {
		t.Errorf("StoredName(missing) = %q", got)
	}
}
