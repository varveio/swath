// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package command

import (
	"bytes"
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/varveio/swath/internal/faults"
	"github.com/varveio/swath/internal/inventory"
	"github.com/varveio/swath/internal/source/hdfs"
	"github.com/varveio/swath/internal/source/hdfs/hdfstest"
	"github.com/varveio/swath/internal/source/s3/s3test"
	"github.com/varveio/swath/internal/source/vercel"
	"github.com/varveio/swath/internal/source/vercel/verceltest"
)

// TestFlagsOfAnotherSource: a flag of a group the source's provider does not
// name, and --seed-from where the source is not on the range engine, is a
// usage error, whatever its value, on a new run and on a resume: exit 2 and
// a report, before the source is opened. S3's folder walk owns the engine's
// flags, and refuses them itself.
func TestFlagsOfAnotherSource(t *testing.T) {
	t.Setenv(hdfs.TokenEnv, "")
	t.Setenv(hdfs.UserEnv, "alice")
	t.Setenv(vercel.TokenEnv, verceltest.Token)
	blobs := verceltest.New(map[string]verceltest.Blob{"a": {ETag: "e"}, "b/c": {ETag: "e"}, "d": {ETag: "e"}, "e": {ETag: "e"}})
	vercel.CommandHTTPClient = blobs.Client()
	t.Cleanup(func() { vercel.CommandHTTPClient = nil })
	ns := hdfstest.New()
	ns.Add("/a", "/b/", "/b/c", "/d")
	dir := t.TempDir()
	seed := filepath.Join(dir, "seed.cuts")
	if err := os.WriteFile(seed, []byte("b\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	trace := "--trace=" + filepath.Join(dir, "trace")
	seedFrom := "--seed-from=" + seed

	// ended runs swath with a report and returns the report's outcome and
	// what stderr says.
	ended := func(t *testing.T, args ...string) (inventory.Outcome, string) {
		t.Helper()
		stderr := captureStderr(t)
		report := filepath.Join(t.TempDir(), "report.json")
		code := conclude(dispatch(context.Background(), append(args, "--report", report), io.Discard))
		var r inventory.Report
		readJSON(t, report, &r)
		if r.Outcome.ExitCode != code {
			t.Errorf("exit %d, the report says %d", code, r.Outcome.ExitCode)
		}
		return r.Outcome, stderr.String()
	}
	const stores, paged = "Azure Blob and GCS and S3", "Azure Blob and GCS and S3 and Vercel Blob"
	usage := func(t *testing.T, flag, owners, title string, args ...string) {
		t.Helper()
		name, _, _ := strings.Cut(flag, "=")
		o, stderr := ended(t, args...)
		want := "swath: " + name + " applies to " + owners + " sources, not to " + title + " sources\nSee 'swath diag list --help'.\n"
		if o.Class != inventory.ClassUsage || o.ExitCode != exitUsage || o.Cause != "" || o.Resumable || stderr != want {
			t.Errorf("%+v\n got %q\nwant %q", o, stderr, want)
		}
	}

	refused := []string{"--no-seed", trace, "--all-versions", "--all-versions=false", seedFrom, "--seed-from=",
		"--anonymous", "--anonymous=false", "--no-anonymous", "--endpoint-url=http://127.0.0.1:1", "--endpoint-url="}
	for _, c := range []struct {
		title string
		src   []string
	}{
		{"Vercel Blob", []string{"vercel://" + verceltest.Store}},
		{"HDFS", []string{"hdfs://ns1/", "--hdfs-namenode=" + ns.NameNode(t, 0).URL}},
	} {
		for _, flag := range refused {
			t.Run(c.title+"/"+flag, func(t *testing.T) {
				usage(t, flag, stores, c.title, append([]string{"diag", "list", flag, "-o", filepath.Join(t.TempDir(), "ds")}, c.src...)...)
			})
		}
		t.Run(c.title+"/--page-size=2", func(t *testing.T) {
			args := append([]string{"diag", "list", "--page-size=2", "-o", filepath.Join(t.TempDir(), "ds")}, c.src...)
			if c.title == "HDFS" { // the NameNode sets a page's size
				usage(t, "--page-size", paged, c.title, args...)
			} else if o, stderr := ended(t, args...); o.ExitCode != exitOK {
				t.Errorf("%+v\n%s", o, stderr)
			}
		})
		// A refused resume leaves the interrupted run as it was, to be
		// resumed without the flag.
		t.Run(c.title+"/resume", func(t *testing.T) {
			captureStderr(t)
			ds := filepath.Join(t.TempDir(), "ds")
			restore := faults.Set(func(p string) error {
				if p == "recorded" {
					return faults.ErrCrash
				}
				return nil
			})
			err := run(context.Background(), append([]string{"--workers", "1", "--part-max-rows", "2", "--part-interval", "0", "-o", ds}, c.src...), io.Discard, false)
			restore()
			if !errors.Is(err, faults.ErrCrash) {
				t.Fatal(err)
			}
			before, err := os.ReadFile(filepath.Join(ds, errorName))
			if err != nil {
				t.Fatal(err)
			}
			for _, flag := range []string{seedFrom, "--seed-from=", trace, "--no-anonymous"} {
				usage(t, flag, stores, c.title, "resume", ds, flag)
			}
			if after, err := os.ReadFile(filepath.Join(ds, errorName)); err != nil || !bytes.Equal(before, after) {
				t.Errorf("%s: %v\n%s\nwas\n%s", errorName, err, after, before)
			}
			if o, stderr := ended(t, "resume", ds); o.ExitCode != exitOK {
				t.Errorf("a resume without the flag: %+v\n%s", o, stderr)
			}
		})
	}
	t.Run("Local", func(t *testing.T) {
		for _, flag := range []string{seedFrom, "--seed-from="} {
			usage(t, flag, stores, "Local", "diag", "list", localSource(t), flag)
		}
	})

	t.Run("S3 folder walk", func(t *testing.T) {
		s3test.NoCredentials(t)
		for _, c := range []struct{ flag, cause, want string }{
			{"--sequential", "unsupported", "swath: --sequential is an option of the listing by key ranges, and --s3-listing tree walks folders: give --s3-listing range to list by key ranges\n"},
			{"--all-versions", "unsupported", "swath: --all-versions lists with ListObjectVersions, by key ranges, and --s3-listing tree walks folders, which lists current objects only (--s3-listing range lists versions, at the risk of missing keys where the store does not list in byte order)\n"},
			{seedFrom, "", "swath: unusable prior: " + strings.Replace(seedFrom, "=", " ", 1) + ": a folder-by-folder listing (--s3-listing tree, the default on Cloudflare R2) takes no prior: --s3-listing range lists by key ranges, which a prior seeds\n"},
		} {
			o, stderr := ended(t, "diag", "list", "s3://bkt", "--anonymous", "--s3-listing=tree", "--endpoint-url=http://127.0.0.1:1", c.flag, "-o", filepath.Join(t.TempDir(), "ds"))
			if o.Class != inventory.ClassRefused || o.ExitCode != exitUsage || o.Cause != c.cause || stderr != c.want {
				t.Errorf("%s: %+v\n got %q\nwant %q", c.flag, o, stderr, c.want)
			}
		}
	})
}

// TestForeignFlagReportDestination: a command line with another source's flag
// and a report that may not be written where it says is refused for the
// report, which is not written: not over the --trace file, nor on stdout
// where it carries rows.
func TestForeignFlagReportDestination(t *testing.T) {
	captureStderr(t)
	file := filepath.Join(t.TempDir(), "run.jsonl")
	if err := os.WriteFile(file, []byte("keep"), 0o644); err != nil {
		t.Fatal(err)
	}
	for _, c := range []struct {
		args []string
		want string
	}{
		{[]string{"diag", "list", "vercel://store_test", "--trace", file, "--report", file}, "is also --report's"},
		{[]string{"diag", "list", "gs://bkt", "--s3-region", "r", "--trace", file, "--report", file}, "is also --report's"},
		{[]string{"list", "vercel://store_test", "--anonymous", "--report", "-"}, errReportStdout.Error()},
		{[]string{"du", "vercel://store_test", "--anonymous", "--report", "-"}, errReportStdout.Error()},
		{[]string{"list", "gs://bkt", "--s3-region", "r", "--report", "-"}, errReportStdout.Error()},
	} {
		var stdout bytes.Buffer
		err := dispatch(context.Background(), c.args, &stdout)
		if exitOf(err) != exitUsage || !strings.Contains(err.Error(), c.want) {
			t.Errorf("%q: exit %d: %v, want %q", c.args, exitOf(err), err, c.want)
		}
		if stdout.Len() > 0 {
			t.Errorf("%q: stdout %q", c.args, stdout.String())
		}
		if b, err := os.ReadFile(file); err != nil || string(b) != "keep" {
			t.Fatalf("%q: the file holds %q (%v)", c.args, b, err)
		}
	}
	// Where stdout carries no rows, the report of the refusal goes there.
	var stdout bytes.Buffer
	err := dispatch(context.Background(), []string{"list", "vercel://store_test", "--anonymous", "-o", filepath.Join(t.TempDir(), "ds"), "--report", "-"}, &stdout)
	if exitOf(err) != exitUsage || !strings.Contains(stdout.String(), "--anonymous applies to") {
		t.Errorf("exit %d: %v, stdout %q", exitOf(err), err, stdout.String())
	}
}

// TestSaveFlagsLeaveSeedOut: the command swath du offers for saving its
// listing repeats the source's flags, not --seed-from, which changes no row.
func TestSaveFlagsLeaveSeedOut(t *testing.T) {
	o, _, err := parseList([]string{"s3://bkt", "--anonymous", "--seed-from", "prior", "--request-rate", "5"}, io.Discard, command{count: true, du: true})
	if want := []string{"--anonymous", "--request-rate=5"}; err != nil || !slices.Equal(o.saveFlags, want) {
		t.Fatalf("%q, %v; want %q", o.saveFlags, err, want)
	}
}
