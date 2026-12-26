// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package command

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"testing"

	"github.com/varveio/swath/internal/dataset"
	"github.com/varveio/swath/internal/inventory"
	"github.com/varveio/swath/internal/journal"
)

const preciousBytes = "precious source bytes\n"

// preciousSource is a local source and a file in it that a side file must
// not replace.
func preciousSource(t *testing.T) (src, item string) {
	t.Helper()
	src = t.TempDir()
	item = filepath.Join(src, "item")
	if err := os.WriteFile(item, []byte(preciousBytes), 0o644); err != nil {
		t.Fatal(err)
	}
	return src, item
}

func checkPrecious(t *testing.T, path string) {
	t.Helper()
	if b, err := os.ReadFile(path); err != nil || string(b) != preciousBytes {
		t.Errorf("%s changed: %d bytes, prefix %q (%v)", filepath.Base(path), len(b), b[:min(len(b), 24)], err)
	}
}

// interruptLocal lists src into a dataset with flags, stopped as
// --max-duration stops it. The deadline has passed when the run starts, so
// that the run cannot complete first.
func interruptLocal(t *testing.T, src, out string, flags ...string) {
	t.Helper()
	passed, cancel := context.WithCancelCause(context.Background())
	cancel(errDeadline)
	args := append([]string{src, "-o", out, "--no-progress", "--no-stats"}, flags...)
	if err := run(passed, args, io.Discard, false); exitOf(err) != exitDeadline {
		t.Fatalf("interrupted run: %v", err)
	}
}

// TestResumeProtectsInterruptedLocalSource: an interrupted local run keeps
// no journal, but its progress file names its source from before the
// listing, so a resume's side files cannot replace a file in it (#810).
func TestResumeProtectsInterruptedLocalSource(t *testing.T) {
	captureStderr(t)
	refused := func(t *testing.T, out, item string, flags ...string) {
		t.Helper()
		err := resume(context.Background(), append([]string{out}, flags...), io.Discard)
		if exitOf(err) != exitUsage || err == nil || !strings.Contains(err.Error(), "local source") {
			t.Errorf("%v: got %v, want source refusal (exit 2)", flags, err)
		}
		checkPrecious(t, item)
	}
	t.Run("deadline", func(t *testing.T) {
		src, item := preciousSource(t)
		out := filepath.Join(t.TempDir(), "ds")
		interruptLocal(t, src, out)
		var p inventory.ProgressSnapshot
		readJSON(t, filepath.Join(out, progressName), &p)
		if p.Source != src || p.State != inventory.StateFailed {
			t.Errorf("progress source %q, state %q, want %q, failed", p.Source, p.State, src)
		}
		refused(t, out, item, "--report", item)
		for _, env := range []string{"SWATH_CPUPROFILE", "SWATH_MEMPROFILE"} {
			t.Run(env, func(t *testing.T) {
				t.Setenv(env, item)
				refused(t, out, item)
			})
		}
	})
	t.Run("replacement", func(t *testing.T) {
		// The dataset replaced and its interrupted replacement list
		// different sources: both are protected.
		old, oldItem := preciousSource(t)
		src, item := preciousSource(t)
		out := filepath.Join(t.TempDir(), "ds")
		if err := run(context.Background(), []string{old, "-o", out, "--no-progress", "--no-stats"}, io.Discard, false); err != nil {
			t.Fatal(err)
		}
		interruptLocal(t, src, out, "--overwrite")
		refused(t, out, item, "--report", item)
		refused(t, out, oldItem, "--report", oldItem)
	})
	t.Run("killed", func(t *testing.T) {
		bin := buildSwath(t)
		src, item := preciousSource(t)
		out := filepath.Join(t.TempDir(), "ds")
		cmd := exec.Command(bin, "list", src, "-o", out, "--no-progress", "--no-stats")
		exited, _ := startHeld(t, cmd, "encoding:1")
		if err := cmd.Process.Kill(); err != nil {
			t.Fatal(err)
		}
		<-exited
		refused(t, out, item, "--report", item)
	})
}

// TestResumeWithoutRecordedSourceKeepsFiles: a run whose source nothing
// names (an older build's, or a damaged progress file) may have listed the
// file --report names, so the refusal's report replaces no existing file.
// The refusal itself, and a report under a new name, are as ever.
func TestResumeWithoutRecordedSourceKeepsFiles(t *testing.T) {
	captureStderr(t)
	for _, tc := range []struct {
		name    string
		damage  func(t *testing.T, out, progress string)
		refusal error
	}{
		{"older build", func(t *testing.T, _, progress string) {
			var m map[string]any
			readJSON(t, progress, &m)
			delete(m, "source")
			b, err := json.Marshal(m)
			if err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(progress, b, 0o644); err != nil {
				t.Fatal(err)
			}
		}, errUnjournaled},
		{"damaged", func(t *testing.T, _, progress string) {
			if err := os.WriteFile(progress, []byte("{"), 0o644); err != nil {
				t.Fatal(err)
			}
		}, errUnjournaled},
		{"no data", func(t *testing.T, out, progress string) {
			if err := errors.Join(os.Remove(progress), os.RemoveAll(filepath.Join(out, dataset.DataDir))); err != nil {
				t.Fatal(err)
			}
		}, inventory.ErrNothingToResume},
	} {
		t.Run(tc.name, func(t *testing.T) {
			src, item := preciousSource(t)
			base := t.TempDir()
			out, fresh := filepath.Join(base, "ds"), filepath.Join(base, "r.json")
			interruptLocal(t, src, out)
			tc.damage(t, out, filepath.Join(out, progressName))
			plain := resume(context.Background(), []string{out}, io.Discard)
			if exitOf(plain) != exitUsage || !errors.Is(plain, tc.refusal) {
				t.Fatalf("plain resume: got %v, want %v (exit 2)", plain, tc.refusal)
			}
			t.Setenv("SWATH_CPUPROFILE", filepath.Join(src, "cpu"))
			sideFiles := [][]string{{"--report", item}, {"--trace", item}, {"--report", fresh}}
			if runtime.GOOS == "linux" { // a stream that reaches the file
				f, err := os.OpenFile(item, os.O_WRONLY, 0)
				if err != nil {
					t.Fatal(err)
				}
				defer f.Close()
				sideFiles = append(sideFiles, []string{"--report", "/dev/fd/" + strconv.Itoa(int(f.Fd()))})
			}
			for _, flags := range sideFiles {
				err := resume(context.Background(), append([]string{out}, flags...), io.Discard)
				if exitOf(err) != exitUsage || err == nil || err.Error() != plain.Error() {
					t.Errorf("%v: got %v, want %v (exit 2)", flags, err, plain)
				}
				checkPrecious(t, item)
			}
			if _, err := os.Lstat(filepath.Join(src, "cpu")); !os.IsNotExist(err) {
				t.Errorf("the refused resume opened its profile: %v", err)
			}
			var r inventory.Report
			readJSON(t, fresh, &r)
			if r.Outcome.Class != inventory.ClassRefused {
				t.Errorf("report outcome: %+v", r.Outcome)
			}
		})
	}
}

// TestRefusedResumeReplacesReport: where the source is known not to be
// local, a refused resume's report replaces the last one, as any
// attempt's does.
func TestRefusedResumeReplacesReport(t *testing.T) {
	captureStderr(t)
	out := filepath.Join(t.TempDir(), "ds")
	report := filepath.Join(t.TempDir(), "r.json")
	progress := filepath.Join(out, progressName)
	if err := os.MkdirAll(filepath.Dir(progress), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(filepath.Join(out, dataset.DataDir), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := dataset.ReplaceJSON(progress, inventory.ProgressSnapshot{Source: "s3://bkt/"}, dataset.Atomic); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(out, dataset.Workspace, dataset.LockName), nil, 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(report, []byte("the last report"), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := journal.Read(out); !errors.Is(err, journal.ErrNoJournal) {
		t.Fatal(err)
	}
	if err := resume(context.Background(), []string{out, "--report", report}, io.Discard); !errors.Is(err, errUnjournaled) {
		t.Fatalf("got %v, want %v", err, errUnjournaled)
	}
	var r inventory.Report
	readJSON(t, report, &r)
	if r.Outcome.Class != inventory.ClassRefused {
		t.Errorf("report outcome: %+v", r.Outcome)
	}
}
