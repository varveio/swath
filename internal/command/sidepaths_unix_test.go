// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

//go:build unix

package command

import (
	"context"
	"encoding/json"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"syscall"
	"testing"

	"github.com/varveio/swath/internal/inventory"
)

// TestReportToDescriptorOrPipe: --report naming a descriptor (/dev/fd/N,
// here onto a regular file) or a named pipe is written there, not renamed
// over: before, the temporary file beside /dev/fd/N could not be created
// and the run failed after listing (exit 1), and a FIFO was replaced by a
// regular file (C-S4).
func TestReportToDescriptorOrPipe(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("/dev/fd and mkfifo as on Linux")
	}
	captureStderr(t)
	src := t.TempDir()
	if err := os.WriteFile(filepath.Join(src, "f"), []byte("x"), 0o644); err != nil {
		t.Fatal(err)
	}
	f, err := os.Create(filepath.Join(t.TempDir(), "r3.json"))
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	fd := "/dev/fd/" + strconv.Itoa(int(f.Fd()))
	if err := runDu(context.Background(), []string{src, "--format=tsv", "--report", fd}, io.Discard); err != nil {
		t.Fatalf("--report %s: %v", fd, err)
	}
	var rep inventory.Report
	readJSON(t, f.Name(), &rep)
	if rep.Outcome.Class != inventory.ClassOK {
		t.Fatalf("report through %s: %+v", fd, rep.Outcome)
	}
	fifo := filepath.Join(src, "report.fifo")
	if err := syscall.Mkfifo(fifo, 0o600); err != nil {
		t.Fatal(err)
	}
	got := make(chan []byte, 1)
	go func() {
		b, _ := os.ReadFile(fifo) // blocks until the run opens it for writing
		got <- b
	}()
	if err := runDu(context.Background(), []string{src, "--format=tsv", "--report", fifo}, io.Discard); err != nil {
		t.Fatalf("--report FIFO: %v", err)
	}
	rep = inventory.Report{}
	if err := json.Unmarshal(<-got, &rep); err != nil || rep.Outcome.Class != inventory.ClassOK {
		t.Fatalf("report through the FIFO: %v %+v", err, rep.Outcome)
	}
	if fi, err := os.Lstat(fifo); err != nil || fi.Mode()&os.ModeNamedPipe == 0 {
		t.Fatalf("the FIFO was replaced: %v %v", fi.Mode(), err)
	}
}

// Prune all root descendants so the literal / regression stays bounded.
func TestSidePathsRootSource(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("Linux root and /dev/stderr")
	}
	captureStderr(t)
	t.Setenv("SWATH_CPUPROFILE", "")
	t.Setenv("SWATH_MEMPROFILE", "")
	for _, report := range []string{filepath.Join(t.TempDir(), "r.json"), "/dev/stderr"} {
		t.Run(report, func(t *testing.T) {
			err := runDu(context.Background(), []string{"/", "--one-file-system", "-d", "0", "--exclude", "*/**", "--report", report, "--no-progress", "--no-stats"}, io.Discard)
			if c := exitOf(err); c != exitOK {
				t.Fatalf("exit %d (%v), want 0", c, err)
			}
			if report != "/dev/stderr" {
				var rep inventory.Report
				readJSON(t, report, &rep)
				if rep.Outcome.Class != inventory.ClassOK {
					t.Errorf("report outcome: %+v", rep.Outcome)
				}
			}
		})
	}
}

func TestProfilesRefuseHardLinks(t *testing.T) {
	captureStderr(t)
	for _, tc := range []struct{ env, phase string }{
		{"SWATH_CPUPROFILE", ""}, {"SWATH_MEMPROFILE", ""},
		{"SWATH_CPUPROFILE", phaseListing}, {"SWATH_CPUPROFILE", phaseTail},
		{"SWATH_MEMPROFILE", phaseListing}, {"SWATH_MEMPROFILE", phaseExit},
	} {
		t.Run(tc.env+tc.phase, func(t *testing.T) {
			t.Setenv("SWATH_CPUPROFILE", "")
			t.Setenv("SWATH_MEMPROFILE", "")
			base := t.TempDir()
			src := filepath.Join(base, "src")
			if err := os.Mkdir(src, 0o755); err != nil {
				t.Fatal(err)
			}
			item := filepath.Join(src, "item")
			const keep = "hard linked source bytes\n"
			if err := os.WriteFile(item, []byte(keep), 0o644); err != nil {
				t.Fatal(err)
			}
			profile := filepath.Join(base, "profile")
			if err := os.Link(item, profile+tc.phase); err != nil {
				t.Skip("no hard links:", err)
			}
			t.Setenv(tc.env, profile)
			err := run(context.Background(), []string{src, "-o", filepath.Join(base, "out"), "--no-progress", "--no-stats"}, io.Discard, false)
			if exitOf(err) != exitUsage || !strings.Contains(err.Error(), "multiple hard links") {
				t.Errorf("got %v, want hard-link refusal", err)
			}
			if b, err := os.ReadFile(item); err != nil || string(b) != keep {
				t.Errorf("source bytes changed: %q (%v)", b, err)
			}
		})
	}
	// --trace uses the same opener, including on providers with no local
	// source. Exercise it directly, as local sources refuse that flag.
	t.Run("shared trace opener", func(t *testing.T) {
		base := t.TempDir()
		item, link := filepath.Join(base, "item"), filepath.Join(base, "link")
		if err := os.WriteFile(item, []byte("keep"), 0o644); err != nil {
			t.Fatal(err)
		}
		if err := os.Link(item, link); err != nil {
			t.Skip("no hard links:", err)
		}
		f, err := createNoFollow(link)
		if f != nil {
			f.Close()
		}
		if err == nil || !strings.Contains(err.Error(), "multiple hard links") {
			t.Errorf("got %v, want hard-link refusal", err)
		}
		if b, err := os.ReadFile(item); err != nil || string(b) != "keep" {
			t.Errorf("shared bytes changed: %q (%v)", b, err)
		}
	})
}

// A report replaces its hard-linked destination entry, leaving the source's
// other name and its bytes intact; it does not need the in-place writer guard.
func TestReportMayReplaceHardLinkOutsideSource(t *testing.T) {
	captureStderr(t)
	base := t.TempDir()
	src := filepath.Join(base, "src")
	if err := os.Mkdir(src, 0o755); err != nil {
		t.Fatal(err)
	}
	item, report := filepath.Join(src, "item"), filepath.Join(base, "r.json")
	if err := os.WriteFile(item, []byte("keep"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.Link(item, report); err != nil {
		t.Skip("no hard links:", err)
	}
	if err := runDu(context.Background(), []string{src, "--report", report, "--no-progress", "--no-stats"}, io.Discard); err != nil {
		t.Fatal(err)
	}
	if b, err := os.ReadFile(item); err != nil || string(b) != "keep" {
		t.Errorf("source bytes changed: %q (%v)", b, err)
	}
	var rep inventory.Report
	readJSON(t, report, &rep)
	if rep.Outcome.Class != inventory.ClassOK {
		t.Errorf("report outcome: %+v", rep.Outcome)
	}
}
