// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package command

import (
	"bytes"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/varveio/swath/internal/inventory"
	"github.com/varveio/swath/internal/journal"
	"github.com/varveio/swath/internal/source/s3/s3test"
)

// TestDocsResumeExample checks the displayed command after a kill at the
// third published part. The reference lists the same fake without a stop.
func TestDocsResumeExample(t *testing.T) {
	bin := buildSwath(t)
	s3test.NoCredentials(t)
	url := s3test.Bucket(t, s3test.Keys(1000, 7))
	work := t.TempDir()
	list := func(dir string) *exec.Cmd {
		cmd := exec.CommandContext(t.Context(), bin, "list", "s3://bkt", "--endpoint-url", url,
			"--anonymous", "--workers", "4", "--part-max-rows", "100", "--part-interval", "0",
			"-q", "-o", dir)
		cmd.Dir = work
		return cmd
	}
	if out, err := list("reference").CombinedOutput(); err != nil || len(out) != 0 {
		t.Fatalf("reference listing: %v, output %q", err, out)
	}
	first := list("logs-inventory")
	first.Env = append(first.Environ(), "SWATH_TEST_KILL_AT=renamed:3")
	if out, err := first.CombinedOutput(); err == nil || first.ProcessState == nil || !selfKilled(first.ProcessState) {
		t.Fatalf("expected kill after third published part: %v, output %q", err, out)
	}
	state, err := journal.Read(filepath.Join(work, "logs-inventory"))
	if err != nil {
		t.Fatal(err)
	}
	if len(state.Records) != 3 {
		t.Fatalf("journal has %d parts, want 3", len(state.Records))
	}
	var dump bytes.Buffer
	if err := state.Dump(&dump); err != nil {
		t.Fatal(err)
	}
	show := []string{"show", "logs-inventory", "--journal"}
	inspect := exec.CommandContext(t.Context(), bin, show...)
	inspect.Dir = work
	if out, err := inspect.CombinedOutput(); err != nil || !bytes.Equal(out, dump.Bytes()) {
		t.Fatalf("show --journal: %v\ngot %s\nwant %s", err, out, dump.Bytes())
	}
	docBlock(t, "commands/swath-show.md", "show-journal", "sh", "swath "+strings.Join(show, " ")+"\n")

	args := []string{"resume", "logs-inventory", "--workers", "128", "--max-duration", "1h", "--report", "attempt-2.json", "-q"}
	cmd := exec.CommandContext(t.Context(), bin, args...)
	cmd.Dir = work
	if out, err := cmd.CombinedOutput(); err != nil || len(out) != 0 {
		t.Fatalf("resume: %v, output %q", err, out)
	}
	var report inventory.Report
	readJSON(t, filepath.Join(work, "attempt-2.json"), &report)
	if !report.Outcome.Complete || report.Output.PartsRetained != 3 || report.Output.RowsCommitted != 1000 {
		t.Fatalf("resume: outcome %+v, output %+v", report.Outcome, report.Output)
	}
	sameParts(t, "documented resume", filepath.Join(work, "reference"), filepath.Join(work, "logs-inventory"))
	docBlock(t, "commands/swath-resume.md", "resume-journal", "sh", "swath "+strings.Join(args, " ")+"\n")
}

func TestDocsInterruptedSummary(t *testing.T) {
	r := inventory.Report{
		Invocation: inventory.Invocation{Out: "inventory"},
		Timings:    inventory.Timings{SessionMs: 2991},
		Outcome:    inventory.Outcome{Status: inventory.StatusFailed, Class: inventory.ClassInterrupted, ExitCode: 130, Resumable: true},
		Output:     inventory.Output{RowsFetched: 2_233_277},
	}
	var out bytes.Buffer
	writeStats(&out, statsLines(&r, false, rowNouns(false, false), false), false, true)
	docBlock(t, "resume-and-refresh.md", "interrupted-summary", "text", out.String())
}
