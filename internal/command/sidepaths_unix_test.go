// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

//go:build unix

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
	"syscall"
	"testing"
	"time"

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
		t.Skip("Linux root and /dev/fd")
	}
	captureStderr(t)
	t.Setenv("SWATH_CPUPROFILE", "")
	t.Setenv("SWATH_MEMPROFILE", "")
	r, w, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	defer w.Close()
	got := make(chan []byte, 1)
	go func() { b, _ := io.ReadAll(r); got <- b }()
	fd := "/dev/fd/" + strconv.Itoa(int(w.Fd()))
	for _, report := range []string{filepath.Join(t.TempDir(), "r.json"), fd} {
		t.Run(report, func(t *testing.T) {
			err := runDu(context.Background(), []string{"/", "--one-file-system", "-d", "0", "--exclude", "*/**", "--report", report, "--no-progress", "--no-stats"}, io.Discard)
			if c := exitOf(err); c != exitOK {
				t.Fatalf("exit %d (%v), want 0", c, err)
			}
			if report != fd {
				var rep inventory.Report
				readJSON(t, report, &rep)
				if rep.Outcome.Class != inventory.ClassOK {
					t.Errorf("report outcome: %+v", rep.Outcome)
				}
			}
		})
	}
	w.Close()
	var rep inventory.Report
	if err := json.Unmarshal(<-got, &rep); err != nil || rep.Outcome.Class != inventory.ClassOK {
		t.Fatalf("pipe report: %v %+v", err, rep.Outcome)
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
			if exitOf(err) != exitUsage || !strings.Contains(err.Error(), "multiple hard links") || tc.phase == "" && strings.Count(err.Error(), profile) != 1 {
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

func TestStreamReportPreservesSource(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("Linux descriptors")
	}
	captureStderr(t)
	for _, kind := range []string{"inside", "root", "hardlink"} {
		t.Run(kind, func(t *testing.T) {
			hardlink := kind == "hardlink"
			src := t.TempDir()
			item := filepath.Join(src, "item?X-Amz-Signature=TESTSECRET")
			if err := os.WriteFile(item, []byte("keep"), 0o644); err != nil {
				t.Fatal(err)
			}
			target := item
			want := "resolves to " + filepath.Join(src, "item?[redacted]") + ", an existing file inside the local source"
			if hardlink {
				target = filepath.Join(t.TempDir(), "link?X-Amz-Signature=TESTSECRET")
				if err := os.Link(item, target); err != nil {
					t.Skip(err)
				}
				want = "resolves to " + filepath.Join(filepath.Dir(target), "link?[redacted]") + ", has multiple hard links"
			}
			f, err := os.OpenFile(target, os.O_WRONLY, 0)
			if err != nil {
				t.Fatal(err)
			}
			defer f.Close()
			fd := "/dev/fd/" + strconv.Itoa(int(f.Fd()))
			root := src
			if kind == "root" {
				root = "/"
			}
			err = runDu(context.Background(), []string{root, "--report", fd, "--no-progress", "--no-stats"}, io.Discard)
			if exitOf(err) != exitUsage || !strings.Contains(err.Error(), want) {
				t.Errorf("got %v, want exit 2 with %q", err, want)
			}
			if b, err := os.ReadFile(item); err != nil || string(b) != "keep" {
				t.Errorf("source bytes changed: %q (%v)", b, err)
			}
			if hardlink {
				// The writer must also check the opened descriptor before truncating,
				// protecting a destination changed after its pre-check.
				err := writeStream(fd, inventory.Report{})
				if err == nil || !strings.Contains(err.Error(), "multiple hard links") {
					t.Errorf("writer: %v, want hard-link refusal", err)
				}
				if b, err := os.ReadFile(item); err != nil || string(b) != "keep" {
					t.Errorf("writer changed source: %q (%v)", b, err)
				}
			}
		})
	}
}

func TestProfileUnwritableIsUsage(t *testing.T) {
	captureStderr(t)
	p := filepath.Join(t.TempDir(), "profile")
	if err := os.WriteFile(p, []byte("keep"), 0o444); err != nil {
		t.Fatal(err)
	}
	if f, err := os.OpenFile(p, os.O_WRONLY, 0); err == nil {
		f.Close()
		t.Skip("can write read-only files")
	}
	t.Setenv("SWATH_CPUPROFILE", p)
	err := runDu(context.Background(), []string{t.TempDir()}, io.Discard)
	if exitOf(err) != exitUsage {
		t.Errorf("got %v, want exit 2", err)
	}
	if b, err := os.ReadFile(p); err != nil || string(b) != "keep" {
		t.Errorf("profile changed: %q (%v)", b, err)
	}
}

// Exercise the opener with the FIFO that could replace the regular file
// after Lstat. A subprocess guard makes a blocking open fail without hanging
// the test process or requiring a reader that would hide the regression.
func TestProfilePrecheckSwappedFIFO(t *testing.T) {
	if fifo := os.Getenv("SWATH_TEST_PROFILE_FIFO"); fifo != "" {
		if err := checkInPlaceSideFile(fifo, true); !errors.Is(err, syscall.ENXIO) {
			t.Fatalf("FIFO pre-check: %v, want ENXIO with no reader", err)
		}
		return
	}
	fifo := filepath.Join(t.TempDir(), "profile")
	if err := syscall.Mkfifo(fifo, 0o600); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestProfilePrecheckSwappedFIFO$", "-test.count=1")
	cmd.Env = append(os.Environ(), "SWATH_TEST_PROFILE_FIFO="+fifo)
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("FIFO pre-check blocked or failed: %v (%v)\n%s", err, ctx.Err(), out)
	}
}

// TestImportReportToPipe: swath import's --report naming a named pipe is
// written there, as swath list's is, not renamed over.
func TestImportReportToPipe(t *testing.T) {
	captureStderr(t)
	src := csvInventory(t, `"bkt","a","1","2026-11-30T10:00:00.000Z"`)
	fifo := filepath.Join(t.TempDir(), "report.fifo")
	if err := syscall.Mkfifo(fifo, 0o600); err != nil {
		t.Fatal(err)
	}
	got := make(chan []byte, 1)
	go func() {
		b, _ := os.ReadFile(fifo) // blocks until the import opens it for writing
		got <- b
	}()
	if err := dispatch(context.Background(), []string{"import", "s3-inventory", src, "-o", filepath.Join(t.TempDir(), "ds"), "-q", "--report", fifo}, io.Discard); err != nil {
		t.Fatalf("--report FIFO: %v", err)
	}
	if fi, err := os.Lstat(fifo); err != nil || fi.Mode()&os.ModeNamedPipe == 0 {
		t.Fatalf("the FIFO was replaced: %v %v", fi.Mode(), err)
	}
	var rep struct {
		Kind string `json:"kind"`
		Rows int64  `json:"rows"`
	}
	if err := json.Unmarshal(<-got, &rep); err != nil || rep.Kind != "s3-inventory" || rep.Rows != 1 {
		t.Fatalf("report through the FIFO: %v %+v", err, rep)
	}
}
