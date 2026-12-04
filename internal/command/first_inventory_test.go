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

	"github.com/varveio/swath/docs"
)

// Read the displayed fences in the tutorial or how-to. The details at the
// foot of each page preserve material for other pages during the manual split.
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
	shown := guideFences(t, "first-inventory.md", "text", 1)[0]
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
		strings.Join(lines[3:5], "\n")+"\n" != shown {
		t.Fatalf("show:\n%swant the displayed lines:\n%s", out, shown)
	}
	// A live walk here would either fail or read the wrong directory.
	if err := os.Rename("media", "moved"); err != nil {
		t.Fatal(err)
	}
	out, evidence := guideSwath(t, commands[3])
	rows := strings.Split(strings.TrimSpace(out), "\n")
	if len(rows) != 2 || !strings.HasPrefix(strings.Join(strings.Fields(rows[1]), " "), "16 B 2 2 ") ||
		!strings.HasSuffix(rows[1], "media-inventory (total)") ||
		!strings.Contains(evidence, "; complete; filtered: one_file_system\n") {
		t.Fatalf("saved total: stdout %q, stderr %q", out, evidence)
	}
}
