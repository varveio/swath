// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package command

import (
	"bytes"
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
	"github.com/varveio/swath/internal/source"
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

// dropSource leaves progress as an earlier version wrote it.
func dropSource(t *testing.T, progress string) {
	t.Helper()
	var m map[string]any
	readJSON(t, progress, &m)
	delete(m, "source")
	delete(m, "source_resolved")
	b, err := json.Marshal(m)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(progress, b, 0o644); err != nil {
		t.Fatal(err)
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
	t.Run("retargeted link", func(t *testing.T) {
		// What the link named when it was listed, and what it names now.
		src, item := preciousSource(t)
		other, otherItem := preciousSource(t)
		base := t.TempDir()
		link, out := filepath.Join(base, "current"), filepath.Join(base, "ds")
		if err := os.Symlink(src, link); err != nil {
			t.Skip("no symbolic links:", err)
		}
		interruptLocal(t, link, out)
		if err := errors.Join(os.Remove(link), os.Symlink(other, link)); err != nil {
			t.Fatal(err)
		}
		refused(t, out, item, "--report", item)
		refused(t, out, otherItem, "--report", otherItem)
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
	stderr := captureStderr(t)
	for _, tc := range []struct {
		name    string
		damage  func(t *testing.T, out, progress string)
		refusal error
	}{
		{"older build", func(t *testing.T, _, progress string) {
			dropSource(t, progress)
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
				stderr.Reset()
				err := resume(context.Background(), append([]string{out}, flags...), io.Discard)
				if exitOf(err) != exitUsage || err == nil || err.Error() != plain.Error() {
					t.Errorf("%v: got %v, want %v (exit 2)", flags, err, plain)
				}
				checkPrecious(t, item)
				if skipped := flags[0] == "--report" && flags[1] != fresh; skipped != strings.Contains(stderr.String(), reportSkipped(flags[1])) {
					t.Errorf("%v: stderr %q, want the skipped report named: %v", flags, stderr.String(), skipped)
				}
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

// reportSkipped is the warning that a resume did not write its report.
func reportSkipped(path string) string {
	return "swath: warning: --report " + escapeControl(path) + " is not written: it exists, and this run's source is not known"
}

// checkReportSkipped resumes dir with --report on item, which must keep its
// bytes, and returns what the resume did.
func checkReportSkipped(t *testing.T, stderr *bytes.Buffer, dir, item string) error {
	t.Helper()
	stderr.Reset()
	err := resume(context.Background(), []string{dir, "--report", item}, io.Discard)
	checkPrecious(t, item)
	if !strings.Contains(stderr.String(), reportSkipped(item)) {
		t.Errorf("stderr %q, want %q", stderr.String(), reportSkipped(item))
	}
	return err
}

// TestResumeCannotPlaceSource: a local source the progress file cannot
// name so that a resume finds it again is unknown, not another place.
func TestResumeCannotPlaceSource(t *testing.T) {
	stderr := captureStderr(t)
	t.Run("not UTF-8", func(t *testing.T) {
		src := filepath.Join(t.TempDir(), "s\xff")
		if err := os.Mkdir(src, 0o755); err != nil {
			t.Skip("no such names here:", err)
		}
		// Windows stores another name, a valid one, which the run records.
		if es, err := os.ReadDir(filepath.Dir(src)); err != nil || len(es) != 1 || es[0].Name() != filepath.Base(src) {
			t.Skip("the name is stored as another here:", es, err)
		}
		item := filepath.Join(src, "item")
		if err := os.WriteFile(item, []byte(preciousBytes), 0o644); err != nil {
			t.Fatal(err)
		}
		out := filepath.Join(t.TempDir(), "ds")
		interruptLocal(t, src, out)
		if err := checkReportSkipped(t, stderr, out, item); !errors.Is(err, errUnjournaled) {
			t.Errorf("got %v, want %v", err, errUnjournaled)
		}
	})
	t.Run("held under a bucket's name", func(t *testing.T) {
		src, item := preciousSource(t)
		f, err := os.Open(src)
		if err != nil {
			t.Fatal(err)
		}
		defer f.Close()
		out := filepath.Join(t.TempDir(), "ds")
		passed, cancel := context.WithCancelCause(context.Background())
		cancel(errDeadline)
		held := command{embed: &embedding{ctx: passed, held: &source.Held{Dir: f, URI: "s3://label/"}}}
		if err := runWith(passed, held, []string{"-o", out, "--no-progress", "--no-stats"}, io.Discard, nil, false, nil); exitOf(err) != exitDeadline {
			t.Fatalf("interrupted run: %v", err)
		}
		if err := checkReportSkipped(t, stderr, out, item); !errors.Is(err, errUnjournaled) {
			t.Errorf("got %v, want %v", err, errUnjournaled)
		}
	})
}

// TestResumeReplacementOfUnknownSource: the dataset is complete, but the
// last run to replace it stopped without naming its source: the resume
// replaces no file that run may have listed with its report, and so exits 1,
// as whenever a report asked for is not written: exit 0 beside that file would
// pass it off as this resume's report. Without --report it says complete.
func TestResumeReplacementOfUnknownSource(t *testing.T) {
	stderr := captureStderr(t)
	for _, tc := range []struct {
		name string
		stop func(t *testing.T, src, out string)
	}{
		{"killed before listing", func(t *testing.T, _, out string) {
			// As a kill leaves it once the replacement's directory is made;
			// the progress file is still the replaced dataset's.
			next := dataset.NextDir(out)
			for _, d := range []string{dataset.DataDir, dataset.Workspace} {
				if err := os.MkdirAll(filepath.Join(next, d), 0o755); err != nil {
					t.Fatal(err)
				}
			}
			if err := os.WriteFile(filepath.Join(next, dataset.Workspace, dataset.LockName), nil, 0o644); err != nil {
				t.Fatal(err)
			}
		}},
		{"older build", func(t *testing.T, src, out string) {
			interruptLocal(t, src, out, "--overwrite")
			dropSource(t, filepath.Join(out, progressName))
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			old, _ := preciousSource(t)
			src, item := preciousSource(t)
			out := filepath.Join(t.TempDir(), "ds")
			if err := run(context.Background(), []string{old, "-o", out, "--no-progress", "--no-stats"}, io.Discard, false); err != nil {
				t.Fatal(err)
			}
			tc.stop(t, src, out)
			if err := checkReportSkipped(t, stderr, out, item); exitOf(err) != exitFatal || err.Error() != "the report is not written: give --report a new name" {
				t.Errorf("got %v, want exit 1 for the report", err)
			}
			if err := resume(context.Background(), []string{out}, io.Discard); err != nil {
				t.Errorf("got %v, want complete", err)
			}
		})
	}
}

// TestResumeUnresumableKeepsFiles: a text run and an interrupted 0.3 run
// record no source either.
func TestResumeUnresumableKeepsFiles(t *testing.T) {
	stderr := captureStderr(t)
	_, item := preciousSource(t)
	text := filepath.Join(t.TempDir(), "rows.tsv")
	if err := os.WriteFile(text, nil, 0o644); err != nil {
		t.Fatal(err)
	}
	if err := checkReportSkipped(t, stderr, text, item); exitOf(err) != exitUsage || err.Error() != errText.Error() {
		t.Errorf("text run: got %v, want %v (exit 2)", err, errText)
	}
	prior := t.TempDir()
	if err := os.WriteFile(filepath.Join(prior, ".swath-state.json"), []byte("{}"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := checkReportSkipped(t, stderr, prior, item); !errors.Is(err, dataset.ErrPriorRelease) {
		t.Errorf("0.3 run: got %v, want %v", err, dataset.ErrPriorRelease)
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
