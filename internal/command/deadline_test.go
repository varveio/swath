// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package command

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/varveio/swath/internal/dataset"
	"github.com/varveio/swath/internal/faults"
	"github.com/varveio/swath/internal/inventory"
	"github.com/varveio/swath/internal/source/gcs"
	"github.com/varveio/swath/internal/source/gcs/gcstest"
	"github.com/varveio/swath/internal/source/keyrange"
	"github.com/varveio/swath/internal/source/objhttp/objhttptest"
)

// rowlessService is a GCS bucket of 20,000 keys that, in mode "empty",
// answers every page of the range that starts at rowlessFrom after its first
// with an empty page continuing to a token never sent before, and lists
// every other range (those before it are more rows than the row budget
// holds, so parts are published): one chain of empty pages, whatever ranges
// the worker and the drainer list at once; in mode "hung" it never answers;
// in mode "healthy" it is the bucket.
type rowlessService struct {
	bucket http.Handler
	mode   atomic.Value
	fresh  atomic.Int64  // the empty pages sent
	pace   time.Duration // each empty page's delay
	url    string
}

// rowlessFrom is where the run's tiling starts a range.
const rowlessFrom = "d05/"

// newRowlessService serves the service on a socket.
func newRowlessService(t *testing.T) *rowlessService {
	s := rowless(5 * time.Millisecond)
	srv := httptest.NewServer(s)
	t.Cleanup(srv.Close)
	s.url = srv.URL + gcstest.Path
	return s
}

// inMemoryRowless is the service in a synctest bubble (inMemoryGCS). At
// 9 ms an empty page none comes at the instant a deadline or a stall
// timeout of whole seconds fires.
func inMemoryRowless(t *testing.T) *rowlessService {
	s := rowless(9 * time.Millisecond)
	s.url = inMemoryGCS(t, s.ServeHTTP)
	return s
}

func rowless(pace time.Duration) *rowlessService {
	s := &rowlessService{bucket: gcstest.Handler(gcstest.Keys(20000), 0), pace: pace}
	s.set("healthy")
	return s
}

// inMemoryGCS has h answer the GCS requests of the runs of this process
// without a connection, for a test in a synctest bubble, and returns the
// endpoint to give them.
func inMemoryGCS(t *testing.T, h http.HandlerFunc) string {
	gcs.CommandHTTPClient = objhttptest.InMemory(h)
	t.Cleanup(func() { gcs.CommandHTTPClient = nil })
	return "http://gcs.example" + gcstest.Path
}

func (s *rowlessService) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	switch s.mode.Load().(string) {
	case "hung":
		<-r.Context().Done()
		return
	case "empty":
		if q := r.URL.Query(); q.Get("startOffset") == rowlessFrom && q.Get("pageToken") != "" {
			select {
			case <-time.After(s.pace):
			case <-r.Context().Done():
				return
			}
			w.Header().Set("Content-Type", "application/json")
			fmt.Fprintf(w, `{"kind":"storage#objects","nextPageToken":"fresh-%d"}`, s.fresh.Add(1))
			return
		}
	}
	s.bucket.ServeHTTP(w, r)
}

func (s *rowlessService) set(m string) {
	s.mode.Store(m)
}

func (s *rowlessService) args(dir string, extra ...string) []string {
	return append([]string{"gs://bkt", "--endpoint-url", s.url, "--anonymous", "--workers", "1", "--part-size", "4KiB",
		"--sort-buffer", "512KiB", "-o", dir}, extra...)
}

func readJSON(t *testing.T, path string, v any) []byte {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil || json.Unmarshal(b, v) != nil {
		t.Fatalf("%s: %v %q", path, err, b)
	}
	return b
}

// TestInfiniteEmptyPagesHonorsDeadline: a service that answers every
// request with an empty page and a fresh continuation token keeps the stall
// clock alive for the first keyrange.EmptyChainLive pages of the run (9.2 s
// of them here, and the stall timeout's 3 s after those: past the deadline;
// TestEndlessEmptyPagesAreStuck covers what follows), so --max-duration
// stops the run, at its 10 s exactly: exit 124,
// with the report and error.json naming the same attempt, no manifest and
// the published parts kept; once the service lists again, swath resume
// completes the dataset of an uninterrupted run byte for byte, the kept
// parts unchanged (durability review).
func TestInfiniteEmptyPagesHonorsDeadline(t *testing.T) {
	synctest.Test(t, testInfiniteEmptyPagesHonorsDeadline)
}

func testInfiniteEmptyPagesHonorsDeadline(t *testing.T) {
	const deadline = 10 * time.Second
	captureStderr(t)
	s := inMemoryRowless(t)
	ctx := context.Background()
	ref := filepath.Join(t.TempDir(), "ref")
	if err := run(ctx, s.args(ref), io.Discard, false); err != nil {
		t.Fatal(err)
	}
	dir := filepath.Join(t.TempDir(), "ds")
	report := filepath.Join(t.TempDir(), "report.json")
	s.set("empty")
	start := time.Now()
	err := run(ctx, s.args(dir, "--no-progress", "--stall-timeout", "3s", "--max-duration", deadline.String(), "--report", report), io.Discard, false)
	took := time.Since(start)
	if c := exitCode(t, err); c != exitDeadline || !strings.HasSuffix(err.Error(), "--max-duration reached (swath resume "+shellOperand(dir)+" --max-duration 0 continues it without a deadline; a plain resume keeps the recorded one)") {
		t.Fatalf("exit %d (%v), want %d naming swath resume\n%s", c, err, exitDeadline, stuckEvidence(dir))
	}
	// The data pages take no time: the empty ones fill the run.
	if n := int64(deadline / s.pace); took != deadline || s.fresh.Load() != n {
		t.Fatalf("stopped after %s and %d fresh empty pages, want %s and %d", took, s.fresh.Load(), deadline, n)
	}
	var rep inventory.Report
	readJSON(t, report, &rep)
	var o outcome
	readJSON(t, filepath.Join(dir, errorName), &o)
	if rep.Attempt == nil || o.Attempt == nil || rep.Attempt.ID != o.Attempt.ID || rep.Outcome.Class != "deadline" ||
		rep.Outcome.ExitCode != exitDeadline || !rep.Outcome.Resumable || rep.Outcome.Unrecorded != "" || o.ExitCode != exitDeadline {
		t.Fatalf("report %+v %+v and error.json %+v disagree", rep.Attempt, rep.Outcome, o)
	}
	if _, err := os.Stat(filepath.Join(dir, dataset.ManifestName)); err == nil {
		t.Fatal("a manifest after the deadline")
	}
	kept, _ := filepath.Glob(filepath.Join(dir, dataset.DataDir, "*.parquet"))
	if len(kept) == 0 {
		t.Fatal("no part was published before the empty pages")
	}
	before := map[string][]byte{}
	for _, p := range kept {
		before[p], _ = os.ReadFile(p)
	}
	s.set("healthy")
	// As the advice says: --max-duration 0 lifts the recorded deadline.
	if err := resume(ctx, []string{dir, "--max-duration", "0"}, io.Discard); err != nil {
		t.Fatalf("resume: %v\n%s", err, stuckEvidence(dir))
	}
	sameParts(t, "resume", ref, dir)
	for p, b := range before {
		if got, _ := os.ReadFile(p); !bytes.Equal(got, b) {
			t.Fatalf("kept part %s changed", filepath.Base(p))
		}
	}
	if _, err := os.Stat(filepath.Join(dir, errorName)); !os.IsNotExist(err) {
		t.Fatal("error.json left after the resume completed")
	}
}

// TestDeadlineWithoutJournal: a run --max-duration stops that keeps no
// journal (a text file, a local tree's dataset) says to run it again, and
// the statistics do not count the text file it discarded as written.
// Before, they said "1 file · N written" and the error line stopped at
// "--max-duration reached".
func TestDeadlineWithoutJournal(t *testing.T) {
	stderr := captureStderr(t)
	t.Cleanup(func() { logs.Store(nil) })
	src := localSource(t)
	const advice = "swath: deadline: --max-duration reached (it cannot be resumed: run it again with a longer --max-duration, or without one)\n"
	file := filepath.Join(t.TempDir(), "rows.tsv")
	// The deadline has passed when the run starts. A 1ns timer alone may
	// not fire before two files are listed where the monotonic clock is
	// coarse (Windows CI, 2026-11-15: exit 0).
	passed, cancel := context.WithCancelCause(context.Background())
	cancel(errDeadline)
	for _, out := range []string{file, filepath.Join(t.TempDir(), "ds")} {
		stderr.Reset()
		code := conclude(run(passed, []string{src, "--max-duration", "1ns", "-o", out, "--stats", "--no-progress"}, io.Discard, false))
		got := stderr.String()
		if code != exitDeadline || !strings.HasSuffix(got, advice) || out == file && !strings.Contains(got, ", no file written\n") {
			t.Fatalf("-o %s: exit %d, stderr %q", out, code, got)
		}
	}
	if _, err := os.Stat(file); !os.IsNotExist(err) {
		t.Fatalf("the text file was kept: %v", err)
	}
}

// TestEndlessEmptyPagesAreStuck: with no --max-duration, a service that
// answers every request with an empty page and a fresh continuation token
// is stopped as stuck (exit 75, cause stuck_empty_chain, resumable) once
// the run of empty pages passes keyrange.EmptyChainLive and the stall
// timeout passes after it; before, every answered page kept the watchdog
// alive and the run went on forever (review R3, 2026-11-06). The watchdog
// stops it the stall timeout after its first tick past that bound.
func TestEndlessEmptyPagesAreStuck(t *testing.T) {
	synctest.Test(t, testEndlessEmptyPagesAreStuck)
}

func testEndlessEmptyPagesAreStuck(t *testing.T) {
	const stall = 3 * time.Second
	stderr := captureStderr(t)
	s := inMemoryRowless(t)
	s.set("empty")
	dir := filepath.Join(t.TempDir(), "ds")
	report := filepath.Join(t.TempDir(), "report.json")
	// A guard only: the run used to go on until this.
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	start := time.Now()
	err := run(ctx, s.args(dir, "--no-progress", "--stall-timeout", stall.String(), "--report", report), io.Discard, false)
	took := time.Since(start)
	if c := exitCode(t, err); c != exitStuck {
		t.Fatalf("exit %d (%v) after %d fresh empty pages, want %d", c, err, s.fresh.Load(), exitStuck)
	}
	var rep inventory.Report
	readJSON(t, report, &rep)
	if rep.Outcome.Cause != stuckEmptyChain || !rep.Outcome.Resumable {
		t.Fatalf("outcome %+v, want cause %s, resumable\n%s", rep.Outcome, stuckEmptyChain, stuckEvidence(dir))
	}
	if warned := "no progress for 3s (" + stuckEmptyChain + "): stopping the run as stuck"; !strings.Contains(stderr.String(), warned) {
		t.Fatalf("stderr %q does not say %q", stderr.String(), warned)
	}
	want := stuckAfter(keyrange.EmptyChainLive*s.pace, stall)
	if n := int64(want / s.pace); took != want || s.fresh.Load() != n {
		t.Fatalf("stopped after %s and %d fresh empty pages, want %s and %d", took, s.fresh.Load(), want, n)
	}
}

// stuckAfter is how long after its start a run in a synctest bubble is
// stopped as stuck, its last progress made at last: the stall timeout after
// the first of the watchdog's ticks past last. The run is given
// --no-progress: a live display, which a terminal on stderr turns on, may
// tick the watchdog sooner (supervise).
func stuckAfter(last, stall time.Duration) time.Duration {
	tick := min(progressEvery, stall/4)
	return (last/tick+1)*tick + stall
}

// TestUnwritableReportAndStaleErrorJSON: an attempt that can write neither
// its report (the path a supervisor names is unwritable) nor error.json
// leaves the earlier attempt's error.json byte for byte; its exit code is
// its own (124, not the stale 75), and stderr names its attempt, in the
// report failure and in the outcome line, so a supervisor that accepts
// error.json only for the current attempt cannot accept the stale one
// (durability review). The first attempt's source hangs from its first
// request, so its 1 s stall timeout always stops it as stuck; the second
// must reach its 2 s deadline, so its stall timeout is 10 minutes: at 1 s,
// a recovery slower than that on a loaded runner would stop it as stuck.
func TestUnwritableReportAndStaleErrorJSON(t *testing.T) {
	stderr := captureStderr(t)
	s := newRowlessService(t)
	ctx := context.Background()
	dir := filepath.Join(t.TempDir(), "ds")
	s.set("hung")
	if c := exitCode(t, run(ctx, s.args(dir, "--stall-timeout", "1s"), io.Discard, false)); c != exitStuck {
		t.Fatalf("first attempt: exit %d", c)
	}
	var old outcome
	stale := readJSON(t, filepath.Join(dir, errorName), &old)
	if old.Attempt == nil || old.ExitCode != exitStuck {
		t.Fatalf("first attempt: error.json %+v", old)
	}
	// error.json cannot be replaced, nor the report written (its
	// destination passes the check before the run; the write fails at the
	// end).
	report := filepath.Join(t.TempDir(), "report.json")
	defer faults.SetIO(func(op, name string, b []byte) (int, error) {
		if base := filepath.Base(name); op == "write" && (strings.HasPrefix(base, "."+errorName+".") || strings.HasPrefix(base, ".report.json.")) {
			return 0, errors.New("injected: cannot be written")
		}
		return 0, nil
	})()
	s.set("empty")
	stderr.Reset()
	err := resume(ctx, []string{dir, "-v", "--stall-timeout", "10m", "--max-duration", "2s", "--report", report}, io.Discard)
	conclude(err) // -v: the outcome line
	if c := exitCode(t, err); c != exitDeadline {
		t.Fatalf("second attempt: exit %d (%v), want %d", c, err, exitDeadline)
	}
	if b, _ := os.ReadFile(filepath.Join(dir, errorName)); !bytes.Equal(b, stale) {
		t.Fatalf("error.json changed: %q", b)
	}
	if _, err := os.Stat(report); err == nil {
		t.Fatal("the report was written")
	}
	m := regexp.MustCompile(`the report of attempt ([0-9a-f]+) is not written`).FindStringSubmatch(stderr.String())
	if m == nil || m[1] == old.Attempt.ID {
		t.Fatalf("stderr does not name the current attempt: %q", stderr.String())
	}
	var cur outcome
	for line := range strings.Lines(stderr.String()) {
		if j, ok := strings.CutPrefix(line, "swath: outcome: "); ok {
			json.Unmarshal([]byte(j), &cur)
		}
	}
	if cur.Attempt == nil || cur.Attempt.ID != m[1] || cur.ExitCode != exitDeadline {
		t.Fatalf("the outcome line %+v is not the current attempt %s", cur, m[1])
	}
	// The supervisor's check: error.json stands for this attempt only if
	// it names it.
	if old.Attempt.ID == m[1] {
		t.Fatal("the stale error.json names the current attempt")
	}
}

// testGrace is the shutdown grace the forced-exit tests give the process
// (SWATH_TEST_GRACE). Each holds its run at a hang point that never
// returns, so the grace fires whatever its length; a short one spares the
// test the 15 s of shutdownGrace.
const testGrace = 2 * time.Second

// deadlineAt is a context for one run in this process that ends as its
// --max-duration would, the first time the run reaches crash point point: a
// run it stops with exitDeadline did reach it. The run cannot complete
// first, as one stopped by a timer can on a fast machine, nor be stopped
// before it has the state the test needs, as on a slow one.
func deadlineAt(t *testing.T, point string) context.Context {
	t.Helper()
	ctx, cancel := context.WithCancelCause(context.Background())
	t.Cleanup(func() { cancel(nil) })
	t.Cleanup(faults.Set(func(p string) error {
		if p == point {
			cancel(errDeadline)
		}
		return nil
	}))
	return ctx
}

// graceEnv is a forced-exit test's environment: the process hangs at hang
// (SWATH_TEST_HANG_AT, "point:n") and its shutdown grace is testGrace.
func graceEnv(hang string) []string {
	return append(os.Environ(), "SWATH_TEST_HANG_AT="+hang, "SWATH_TEST_GRACE="+testGrace.String())
}

// TestDeadlineExitsAfterGrace: a run whose journal sync never returns (a
// goroutine blocked on I/O that no context reaches) cannot outlive
// --max-duration: the grace after the deadline the process exits 124,
// as it exits after a signal (before, only a signal had the forced exit and
// the process hung).
func TestDeadlineExitsAfterGrace(t *testing.T) {
	if testing.Short() {
		t.Skip("builds the binary")
	}
	bin := buildSwath(t)
	t.Parallel()
	s := newRowlessService(t)
	var stderr bytes.Buffer
	dir := filepath.Join(t.TempDir(), "ds")
	const deadline, hang = 5 * time.Second, "journal-sync:1" // the sync hangs well before the deadline
	cmd := exec.Command(bin, append([]string{"list"}, s.args(dir, "--max-duration", deadline.String())...)...)
	cmd.Env = graceEnv(hang)
	cmd.Stderr = &stderr
	start := time.Now()
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- cmd.Wait() }()
	var err error
	select {
	case err = <-done:
	case <-time.After(deadline + testGrace + forcedAllowance + 10*time.Second):
		cmd.Process.Kill()
		<-done
		t.Fatalf("still running %s after the start: %s", time.Since(start), stderr.String())
	}
	if !strings.Contains(stderr.String(), hangMarker(hang)) {
		t.Fatalf("the journal sync never hung: %s", stderr.String())
	}
	ee, ok := err.(*exec.ExitError)
	if !ok || ee.ExitCode() != exitDeadline {
		t.Fatalf("exit %v, want %d: %s", err, exitDeadline, stderr.String())
	}
	if d := time.Since(start); d < deadline+testGrace || !strings.Contains(stderr.String(), "still stopping (--max-duration)") {
		t.Fatalf("exited after %s without the forced exit: %s", d, stderr.String())
	}
	var o outcome
	if b, err := os.ReadFile(filepath.Join(dir, errorName)); err != nil || json.Unmarshal(b, &o) != nil {
		t.Fatalf("error.json after the forced exit: %v %q; stderr: %s", err, b, stderr.String())
	}
	if o.Class != "deadline" || o.ExitCode != exitDeadline {
		t.Fatalf("error.json after the forced exit: %+v", o)
	}
}

// failOutcomeWrites fails every write of error.json's temporary file
// until the returned restore.
func failOutcomeWrites() (restore func()) {
	return faults.SetIO(func(op, name string, b []byte) (int, error) {
		if op == "write" && strings.HasPrefix(filepath.Base(name), "."+errorName+".") {
			return 0, errors.New("injected: error.json cannot be written")
		}
		return 0, nil
	})
}
