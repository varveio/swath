// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

//go:build unix

package command

import (
	"os/exec"
	"strings"
	"testing"
)

func TestDocsTotals(t *testing.T) {
	commands := guideFences(t, "totals.md", "sh", 3)
	shown := guideFences(t, "totals.md", "text", 3)
	makeGuideMedia(t, guideFences(t, "first-inventory.md", "sh", 4)[0])
	t.Setenv("NO_COLOR", "1")
	viewTerminal(t, 100, 24)

	if tree, _ := guideSwath(t, commands[0]); tree != shown[0] {
		t.Fatalf("terminal tree:\n%swant:\n%s", tree, shown[0])
	}
	if table, _ := guideSwath(t, commands[1]); table != shown[1] {
		t.Fatalf("terminal table:\n%swant:\n%s", table, shown[1])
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
	if err != nil || string(got) != shown[2] {
		t.Fatalf("pipe: %v\n%swant:\n%s", err, got, shown[2])
	}
}
