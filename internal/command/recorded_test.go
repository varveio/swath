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
	"slices"
	"strings"
	"testing"

	"github.com/varveio/swath/internal/dataset"
	"github.com/varveio/swath/internal/filter"
	"github.com/varveio/swath/internal/inventory"
	"github.com/varveio/swath/internal/source/s3/s3test"
	"github.com/varveio/swath/internal/units"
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

// TestResumeRecordedGrammar: swath 0.6.0 read more forms of a size, a duration
// and a time, and recorded them as typed. A run interrupted with any of them
// resumes, with the filters its journal has.
func TestResumeRecordedGrammar(t *testing.T) {
	captureStderr(t)
	url := s3test.Bucket(t, s3test.Keys(3000, 7))
	durations := []string{"+5m", ".5h", "1.h", "0s", "+0", "0.4ns", "0d", "0h0m", "1.5h.5m"}
	forms := []struct {
		flag   string
		values []string
	}{
		{"--part-size", []string{" 4K ", "4K\n", "4  K", "4\tKiB", "4.K", "4\u212a", "4096 "}},
		{"--sort-buffer", []string{".5G", "512.M", " 64M ", "64M\n", "64  M", "64\tMiB", "65536\u212a"}},
		{"--spill-budget", []string{".5G", "0 ", "1  G"}},
		{"--max-duration", durations}, {"--stall-timeout", durations}, {"--spill-wait-timeout", durations}, {"--part-interval", durations[:8]},
		{"--request-timeout", []string{"0", "0s", "+30s", ".5m"}},
		{"--progress-interval", []string{"0", "0s", "+5s", ".5m"}},
		// The filters, whose text is of the run's identity.
		{"--min-size", []string{".0K", "0.K", " 0K", "0  K", "0\tK", "0K\n", "0\u212a"}},
		{"--max-size", []string{".5G", "1  G", " 5000 ", "1\u212a", "9.K"}},
		{"--modified-since", []string{"2016-01-01 12:00:00Z", "2016-01-01   12:00:00Z", "2016-01-01T12:00:00+24:00", "2016-01-01T12:00:00.1234567890Z", " 2016-01-01T12:00:00Z ", "0000-01-01T00:00:00Z"}},
		{"--modified-until", []string{"2096-12-01 12:00:00Z", "2096-12-01   12:00:00Z", "2096-12-01T12:00:00+24:00", "2096-12-01T12:00:00.1234567890Z", " 2096-12-01T12:00:00Z "}},
	}
	for n := range durations { // the nth form of every flag at once
		dir := filepath.Join(t.TempDir(), "ds")
		args := []string{"s3://bkt", "--endpoint-url", url, "--anonymous", "--workers", "2", "--part-size", "4KiB", "-o", dir}
		recorded := []string{"list", "--endpoint-url=" + url, "--anonymous", "--workers=2", "--output=" + dir}
		if n >= len(forms[0].values) {
			recorded = append(recorded, "--part-size=4KiB")
		}
		var filters []string
		for _, f := range forms {
			if n >= len(f.values) {
				continue
			}
			a := f.flag + "=" + f.values[n]
			recorded = append(recorded, a)
			if strings.HasPrefix(f.flag, "--modified-") || f.flag == "--min-size" || f.flag == "--max-size" {
				args = append(args, a)
				text := f.values[n]
				if at, err := units.RecordedTime(text); err == nil && f.flag[2:4] == "mo" {
					text = at.Start.Format("2006-01-02T15:04:05.000000Z")
				}
				filters = append(filters, strings.ReplaceAll(f.flag[2:], "-", "_")+"="+text)
			}
		}
		if c := exitCode(t, runWith(deadlineAt(t, "recorded"), command{resumed: true}, args, io.Discard, append(recorded, "s3://bkt"), false, nil)); c != exitDeadline {
			t.Fatalf("%q: first attempt: exit %d", recorded, c)
		}
		if err := resume(context.Background(), []string{dir}, io.Discard); err != nil || !dataset.Committed(dir) {
			t.Errorf("%q: resume: %v", recorded, err)
			continue
		}
		var m dataset.Manifest
		readJSON(t, filepath.Join(dir, dataset.ManifestName), &m)
		if got := filter.Texts(m.Coverage.Filters); !slices.Equal(slices.Sorted(slices.Values(got)), slices.Sorted(slices.Values(filters))) {
			t.Errorf("filters %q, want %q", got, filters)
		}
	}
	// What this version is given is read by its own grammar.
	if err := run(context.Background(), []string{"s3://bkt", "--endpoint-url", url, "--anonymous", "--min-size", ".5K"}, io.Discard, false); err == nil || !strings.Contains(err.Error(), `--min-size ".5K"`) {
		t.Errorf("--min-size .5K: %v, want it refused", err)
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
