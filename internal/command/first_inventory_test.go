// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

//go:build unix

package command

import (
	"bytes"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/varveio/swath/docs"
)

// These Unix-only tests count fences by language and use them in page order.
// They ignore the <!-- example: ... --> markers and the parked <details>.
// Swath runs in process; sh runs the fixture setup and the pipe's filter.
func guideFences(t *testing.T, page, language string, count int) []string {
	t.Helper()
	body, err := os.ReadFile(docs.Path(t, page))
	if err != nil {
		t.Fatal(err)
	}
	guide, _, _ := strings.Cut(string(body), "\n<details>")
	fence := regexp.MustCompile("(?ms)^```" + language + "\n(.*?)^```$")
	matches := fence.FindAllStringSubmatch(guide, -1)
	if len(matches) != count {
		t.Fatalf("%s: got %d %s fences, want %d", page, len(matches), language, count)
	}
	var blocks []string
	for _, match := range matches {
		blocks = append(blocks, match[1])
	}
	return blocks
}

func makeGuideMedia(t *testing.T, setup string) {
	t.Helper()
	t.Chdir(t.TempDir())
	if out, err := exec.CommandContext(t.Context(), "sh", "-ec", setup).CombinedOutput(); err != nil {
		t.Fatalf("create media: %v\n%s", err, out)
	}
	zone := time.Local
	time.Local = time.UTC
	t.Cleanup(func() { time.Local = zone })
	at := time.Date(2026, 12, 4, 10, 0, 0, 0, time.UTC)
	for _, name := range []string{"media/photos/cover.txt", "media/notes.txt"} {
		if err := os.Chtimes(name, at, at); err != nil {
			t.Fatal(err)
		}
	}
}

// The Swath invocations in these two pages have plain, unquoted arguments.
func guideSwath(t *testing.T, line string) (string, string) {
	t.Helper()
	args := strings.Fields(line)
	if len(args) < 2 || args[0] != "swath" {
		t.Fatalf("expected a swath command, got %q", line)
	}
	var stdout bytes.Buffer
	stderr := captureSyncStderr(t)
	if code := conclude(dispatch(t.Context(), args[1:], &stdout)); code != 0 {
		t.Fatalf("%s: exit %d\n%s", line, code, stderr.String())
	}
	return stdout.String(), stderr.String()
}

func TestDocsFirstInventory(t *testing.T) {
	commands := guideFences(t, "first-inventory.md", "sh", 4)
	shown := guideFences(t, "first-inventory.md", "text", 2)
	makeGuideMedia(t, commands[0])
	t.Setenv("NO_COLOR", "1")
	viewTerminal(t, 100, 24)

	out, verdict := guideSwath(t, commands[1])
	if out != "" || !strings.Contains(verdict, "  complete: 5 entries, 20 B in ") {
		t.Fatalf("save: stdout %q, stderr %q", out, verdict)
	}
	out, _ = guideSwath(t, commands[2])
	source, err := filepath.Abs("media")
	if err != nil {
		t.Fatal(err)
	}
	lines := strings.Split(strings.TrimSuffix(out, "\n"), "\n")
	if len(lines) != 6 || lines[0] != "media-inventory: complete" ||
		lines[1] != "  source    "+source+" (whole tree)" || !strings.HasPrefix(lines[2], "  listed    ") ||
		strings.Join(lines[3:5], "\n")+"\n" != shown[0] {
		t.Fatalf("show:\n%swant the displayed lines:\n%s", out, shown[0])
	}
	// A live walk here would either fail or read the wrong directory.
	if err := os.Rename("media", "moved"); err != nil {
		t.Fatal(err)
	}
	out, evidence := guideSwath(t, commands[3])
	provenance, figures, _ := strings.Cut(evidence, "\n")
	if !strings.HasSuffix(provenance, "; complete; filtered: one_file_system") {
		t.Fatalf("saved listing provenance: %q", provenance)
	}
	// File lengths and hard-link identity are fixed by the fixture. The
	// reported allocation depends on the filesystem holding t.TempDir().
	allocation := regexp.MustCompile(`[0-9]+(\.[0-9]+)? ([KMGT]i)?B on disk\n$`)
	got := out + figures
	if !allocation.MatchString(got) || !allocation.MatchString(shown[1]) {
		t.Fatalf("missing on-disk figure in command output %q or example %q", got, shown[1])
	}
	if allocation.ReplaceAllString(got, "<allocation>") != allocation.ReplaceAllString(shown[1], "<allocation>") {
		t.Fatalf("saved total:\n%swant (space on disk varies):\n%s", got, shown[1])
	}
}
