// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

//go:build unix

package command

import (
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"
)

func TestDocsTotals(t *testing.T) {
	commands := guideFences(t, "totals.md", "sh", 3)
	shown := guideFences(t, "totals.md", "text", 2)
	makeGuideMedia(t, guideFences(t, "first-inventory.md", "sh", 4)[0])
	zone := time.Local
	time.Local = time.UTC
	t.Cleanup(func() { time.Local = zone })
	at := time.Date(2026, 12, 4, 10, 0, 0, 0, time.UTC)
	for _, name := range []string{"media/photos/cover.txt", "media/notes.txt"} {
		if err := os.Chtimes(name, at, at); err != nil {
			t.Fatal(err)
		}
	}
	t.Setenv("NO_COLOR", "1")
	viewTerminal(t, 100, 24)

	if tree, _ := guideSwath(t, commands[0]); tree != shown[0] {
		t.Fatalf("terminal tree:\n%swant:\n%s", tree, shown[0])
	}
	table, _ := guideSwath(t, commands[1])
	want := "size files dirs newest (UTC) path\n" +
		"12 B 1 0 2026-12-04 10:00:00 photos/\n" +
		"0 B 0 0 - empty/\n" +
		"16 B 2 2 2026-12-04 10:00:00 media (total)"
	var rows []string
	for row := range strings.Lines(table) {
		rows = append(rows, strings.Join(strings.Fields(row), " "))
	}
	if strings.Join(rows, "\n") != want {
		t.Fatalf("terminal table:\n%swant:\n%s", table, want)
	}

	stdoutTerminal = func() bool { return false } // viewTerminal restores it
	left, right, ok := strings.Cut(commands[2], " | ")
	if !ok {
		t.Fatal("the breakdown example needs a pipe")
	}
	tsv, _ := guideSwath(t, left)
	filter := exec.CommandContext(t.Context(), "sh", "-ec", right)
	filter.Stdin = strings.NewReader(tsv)
	got, err := filter.CombinedOutput()
	if err != nil || string(got) != shown[1] {
		t.Fatalf("pipe: %v\n%swant:\n%s", err, got, shown[1])
	}
}
