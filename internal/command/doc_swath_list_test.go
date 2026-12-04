// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package command

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// runMediaExample lists one four-byte file and one empty subdirectory
// through the same command dispatch as the CLI documentation checks.
func runMediaExample(t *testing.T, args []string) string {
	t.Helper()
	t.Chdir(t.TempDir())
	if err := os.MkdirAll(filepath.Join("media", "empty"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join("media", "clip"), []byte("abcd"), 0o644); err != nil {
		t.Fatal(err)
	}
	var stdout bytes.Buffer
	stderr := captureSyncStderr(t)
	if code := conclude(dispatch(t.Context(), args, &stdout)); code != 0 || stderr.String() != "" {
		t.Fatalf("swath %v: exit %d, stderr %q", args, code, stderr.String())
	}
	return stdout.String()
}

func TestDocsSwathListExample(t *testing.T) {
	args := strings.Fields("ls media -q --no-dirs --format tsv --columns key,size")
	rows := runMediaExample(t, args)
	if rows != "key\tsize\nclip\t4\n" {
		t.Fatalf("TSV rows = %q", rows)
	}
	docBlock(t, "commands/swath-list.md", "example", "console", "$ swath "+strings.Join(args, " ")+"\n"+rows)
}
