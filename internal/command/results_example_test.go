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

// The example selects one of two files and shows why the other is absent.
func TestDocsResultsExample(t *testing.T) {
	t.Chdir(t.TempDir())
	t.Setenv("SWATH_CPUPROFILE", "")
	t.Setenv("SWATH_MEMPROFILE", "")
	t.Setenv("SWATH_MEMPROFILERATE", "")
	if err := os.Mkdir("media", 0o755); err != nil {
		t.Fatal(err)
	}
	for name, data := range map[string][]byte{"photo.jpg": make([]byte, 1024), "notes.txt": []byte("note\n")} {
		if err := os.WriteFile(filepath.Join("media", name), data, 0o644); err != nil {
			t.Fatal(err)
		}
	}

	commands := []string{"swath list media --min-size 1KiB -q -o media-inventory", "swath show media-inventory"}
	docBlock(t, "results.md", "results-commands", "sh", strings.Join(commands, "\n")+"\n")
	var stdout bytes.Buffer
	for _, command := range commands {
		if err := dispatch(t.Context(), strings.Fields(command)[1:], &stdout); err != nil {
			t.Fatalf("%s: %v", command, err)
		}
	}

	const excerpt = "  contents  1 entry, 1.00 KiB; keys \"photo.jpg\" .. \"photo.jpg\"\n" +
		"  coverage  nothing unreadable; filtered: min_size=1KiB; no exclusions\n"
	if !strings.HasPrefix(stdout.String(), "media-inventory: complete\n") || !strings.Contains(stdout.String(), "\n"+excerpt) {
		t.Fatalf("expected one photo and complete coverage for min_size=1KiB, got:\n%s", &stdout)
	}
	docBlock(t, "results.md", "results-coverage", "text", excerpt)
}
