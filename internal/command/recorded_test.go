// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package command

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"path/filepath"
	"strings"
	"testing"

	"github.com/varveio/swath/internal/dataset"
	"github.com/varveio/swath/internal/inventory"
	"github.com/varveio/swath/internal/source/s3/s3test"
)

// TestResumeRefusesRemovedFlag: a journal whose recorded command names a
// flag this build no longer has (an earlier build's: --probe,
// --seed-descent, --memory before --sort-buffer, the prefixed GCS and Azure
// store flags before the shared --endpoint-url and --request-timeout) is
// refused on resume as a usage error naming it, and the interrupted run is left resumable by the build
// that started it: before the first release no build promises to resume
// another's runs.
func TestResumeRefusesRemovedFlag(t *testing.T) {
	captureStderr(t)
	url := s3test.Bucket(t, s3test.Keys(3000, 7))
	ctx := context.Background()
	for _, removed := range []string{"--probe", "--seed-descent=false", "--memory=1MiB", "--gcs-endpoint=http://127.0.0.1:1/storage/v1/",
		"--azblob-request-timeout=5s", "--endpoint=http://127.0.0.1:1", "--limiter=false", "--report-format=json"} {
		t.Run(removed, func(t *testing.T) {
			dir := filepath.Join(t.TempDir(), "ds")
			args := []string{"s3://bkt", "--endpoint-url", url, "--anonymous", "--workers", "2", "--part-size", "4KiB", "-o", dir}
			// The command an earlier build recorded (canonical: the flags,
			// then SOURCE): the same run with a flag since removed.
			recorded := []string{"diag", "list", "--endpoint-url=" + url, removed, "--anonymous", "--workers=2", "--part-size=4KiB", "--output=" + dir, "s3://bkt"}
			err := runWith(deadlineAt(t, "recorded"), command{diag: true}, args, io.Discard, recorded, false, nil)
			if c := exitCode(t, err); c != exitDeadline {
				t.Fatalf("first attempt: exit %d", c)
			}
			err = resume(ctx, []string{dir}, io.Discard)
			var u usageError
			if !errors.As(err, &u) || !strings.Contains(err.Error(), strings.SplitN(removed, "=", 2)[0]+", which this build does not take") {
				t.Fatalf("resume: %v, want a usage refusal naming %s", err, removed)
			}
			if dataset.Committed(dir) || !dataset.Resumable(dir) {
				t.Fatal("the refused resume changed the interrupted run")
			}
		})
	}
}

// TestResumeRenamedFlag: a journal that recorded a renamed flag
// (--row-budget, now --sort-buffer) resumes with the recorded value under
// the new name, and a --sort-buffer given to swath resume wins over it.
func TestResumeRenamedFlag(t *testing.T) {
	captureStderr(t)
	url := s3test.Bucket(t, s3test.Keys(3000, 7))
	ctx := context.Background()
	for name, tc := range map[string]struct {
		override []string
		want     int64
	}{
		"recorded":   {nil, 3 << 20},
		"overridden": {[]string{"--sort-buffer", "5MiB"}, 5 << 20},
	} {
		t.Run(name, func(t *testing.T) {
			dir := filepath.Join(t.TempDir(), "ds")
			args := []string{"s3://bkt", "--endpoint-url", url, "--anonymous", "--workers", "2", "--part-size", "4KiB", "--sort-buffer", "3MiB", "-o", dir}
			// The command a build before the rename recorded.
			recorded := []string{"diag", "list", "--endpoint-url=" + url, "--anonymous", "--workers=2", "--part-size=4KiB", "--row-budget=3MiB", "--output=" + dir, "s3://bkt"}
			err := runWith(deadlineAt(t, "recorded"), command{diag: true}, args, io.Discard, recorded, false, nil)
			if c := exitCode(t, err); c != exitDeadline {
				t.Fatalf("first attempt: exit %d", c)
			}
			var out bytes.Buffer
			if err := resume(ctx, append([]string{dir, "--report", "-"}, tc.override...), &out); err != nil {
				t.Fatalf("resume: %v", err)
			}
			var r struct {
				Invocation struct {
					SortBufferBytes int64 `json:"sort_buffer_bytes"`
				}
				Diagnostics struct {
					SortBuffer struct {
						Reason string `json:"reason"`
					} `json:"sort_buffer"`
				}
			}
			if err := json.Unmarshal(out.Bytes(), &r); err != nil || r.Invocation.SortBufferBytes != tc.want || r.Diagnostics.SortBuffer.Reason != inventory.BudgetExplicit {
				t.Fatalf("report: %v %+v %+v, want %d bytes, explicit", err, r.Invocation, r.Diagnostics, tc.want)
			}
			if !dataset.Committed(dir) {
				t.Fatal("not committed")
			}
		})
	}
}

// TestResumeRecordedGrammar: a journal recorded by an earlier version, whose
// grammar was wider, resumes: 0s for an option that a bare 0 turns off is off,
// and a value refused now is refused by name until the resume gives another.
func TestResumeRecordedGrammar(t *testing.T) {
	captureStderr(t)
	url := s3test.Bucket(t, s3test.Keys(3000, 7))
	interrupted := func(options ...string) string {
		dir := filepath.Join(t.TempDir(), "ds")
		args := []string{"s3://bkt", "--endpoint-url", url, "--anonymous", "--workers", "2", "--part-size", "4KiB", "-o", dir}
		recorded := append([]string{"list", "--endpoint-url=" + url, "--anonymous", "--workers=2", "--part-size=4KiB", "--output=" + dir}, options...)
		if c := exitCode(t, runWith(deadlineAt(t, "recorded"), command{}, args, io.Discard, append(recorded, "s3://bkt"), false, nil)); c != exitDeadline {
			t.Fatalf("first attempt: exit %d", c)
		}
		return dir
	}
	dir := interrupted("--part-interval=0s", "--max-duration=0ms", "--stall-timeout=0h0m", "--spill-wait-timeout=0")
	if err := resume(context.Background(), []string{dir}, io.Discard); err != nil || !dataset.Committed(dir) {
		t.Fatalf("resume: %v", err)
	}
	dir = interrupted("--stall-timeout=.5h", "--sort-buffer=.5G")
	if err := resume(context.Background(), []string{dir, "--stall-timeout", "30m"}, io.Discard); err == nil || !strings.Contains(err.Error(), `--sort-buffer ".5G"`) {
		t.Fatalf("resume: %v, want --sort-buffer refused", err)
	}
	if err := resume(context.Background(), []string{dir, "--stall-timeout", "30m", "--sort-buffer", "0.5G"}, io.Discard); err != nil || !dataset.Committed(dir) {
		t.Fatalf("resume: %v", err)
	}
	for in, want := range map[string]string{"--max-duration=10s": "--max-duration=10s", "--min-size=0": "--min-size=0", "--request-timeout=0s": "--request-timeout=0s"} {
		if got := renameRecorded([]string{in}); got[0] != want {
			t.Errorf("%s: %s, want %s", in, got[0], want)
		}
	}
}

// TestResumeTakesDiagnosticDiskFlags: a swath list run resumes with the
// diagnostic disk overrides (--spill-reserve, --spill-compress), and the
// report states the reserve in effect.
func TestResumeTakesDiagnosticDiskFlags(t *testing.T) {
	captureStderr(t)
	url := s3test.Bucket(t, s3test.Keys(3000, 7))
	ctx := context.Background()
	dir := filepath.Join(t.TempDir(), "ds")
	args := []string{"s3://bkt", "--endpoint-url", url, "--anonymous", "--workers", "2", "--part-size", "4KiB", "-o", dir}
	if c := exitCode(t, run(deadlineAt(t, "recorded"), args, io.Discard, false)); c != exitDeadline {
		t.Fatalf("first attempt: exit %d", c)
	}
	var out bytes.Buffer
	if err := resume(ctx, []string{dir, "--spill-reserve", "3MiB", "--spill-compress", "--report", "-"}, &out); err != nil {
		t.Fatalf("resume: %v", err)
	}
	var r struct {
		Diagnostics struct {
			Resources struct {
				Spill *struct {
					ReserveBytes int64 `json:"reserve_bytes"`
				}
			}
		}
	}
	if err := json.Unmarshal(out.Bytes(), &r); err != nil || r.Diagnostics.Resources.Spill == nil || r.Diagnostics.Resources.Spill.ReserveBytes != 3<<20 {
		t.Fatalf("report: %v %s", err, out.String())
	}
	if !dataset.Committed(dir) {
		t.Fatal("not committed")
	}
}
