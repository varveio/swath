// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package cli

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/spf13/pflag"
	seekparquet "github.com/varveio/seekparquet/go"

	"github.com/varveio/swath/internal/faults"
	"github.com/varveio/swath/internal/inventory"
	"github.com/varveio/swath/internal/source/s3"
	"github.com/varveio/swath/internal/source/s3/s3test"
	"github.com/varveio/swath/reader"
)

// resumeKeys are a bucket whose parts of 100 rows end inside folders, at
// folder ends, on folder markers and among the root's own keys: folders of
// one to eleven keys two levels down, markers, keys that are prefixes of
// folders.
func resumeKeys() []string {
	keys := slices.Clone(treeKeys)
	for f := range 30 {
		for s := range 5 {
			dir := fmt.Sprintf("f%02d/s%d/", f, s)
			if (f+s)%4 == 0 {
				keys = append(keys, dir)
			}
			for k := range (f*5+s)%11 + 1 {
				keys = append(keys, fmt.Sprintf("%sk%03d", dir, k))
			}
		}
		keys = append(keys, fmt.Sprintf("f%02d", f), fmt.Sprintf("f%02d/top", f))
	}
	slices.Sort(keys)
	return slices.Compact(keys)
}

// treeResumeConfig is a dataset run of the folder walk over the fake at u
// into out: parts of 100 rows, one encoder and a small reorder budget, so
// that parts are published while folders are still being listed.
func treeResumeConfig(u, out string, resume bool) inventory.Config {
	return inventory.Config{
		Source: inventory.SourceConfig{URI: "s3://bkt", Options: &s3.Options{Endpoint: u, PathStyle: true, Anonymous: true, Region: "us-east-1", Listing: s3.ListingTree}},
		Output: inventory.OutputConfig{Dir: out, Resume: resume},
		Limits: inventory.Limits{PartMaxRows: 100, Workers: 4, RowBudget: 128 << 10, Encoders: 1, Spill: inventory.SpillLimits{Off: true}, PartInterval: -1},
	}
}

// datasetKeys are the keys of the committed dataset in dir, in order.
func datasetKeys(t *testing.T, dir string) []string {
	t.Helper()
	ctx := context.Background()
	d, err := reader.OpenDir(ctx, dir, seekparquet.OpenOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	plan, err := d.SeekParquet().Plan(ctx, []seekparquet.Selection{{}}, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	var keys []string
	if err := plan.Scan(ctx, nil, func(b *seekparquet.Batch) error {
		for i := range b.Len() {
			keys = append(keys, string(b.Key(i)))
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	return keys
}

// sameParts fails unless got holds ref's part files, byte for byte, and no
// other.
func sameParts(t *testing.T, ref, got string) {
	t.Helper()
	parts, _ := filepath.Glob(filepath.Join(ref, "data", "*.parquet"))
	more, _ := filepath.Glob(filepath.Join(got, "data", "*.parquet"))
	if len(parts) < 5 || len(more) != len(parts) {
		t.Fatalf("%d parts, the uninterrupted run has %d (want several)", len(more), len(parts))
	}
	for _, p := range parts {
		a, _ := os.ReadFile(p)
		b, err := os.ReadFile(filepath.Join(got, "data", filepath.Base(p)))
		if err != nil || !bytes.Equal(a, b) {
			t.Fatalf("%s differs from the uninterrupted run's (%v)", filepath.Base(p), err)
		}
	}
}

// TestTreeDatasetResumes: a stopped dataset run of the folder walk resumes
// (checkResumes), its schema the flat listing's, and no request of any run
// has a start-after (R2 does not list in the keys' byte order) or repeats a
// folder: each is read by one request.
func TestTreeDatasetResumes(t *testing.T) {
	s3test.NoCredentials(t)
	keys := resumeKeys()
	f := s3test.NewR2(keys)
	u := s3test.Serve(t, f)
	ref := checkResumes(t, keys, resumeRuns{
		config:   func(out string, resume bool) inventory.Config { return treeResumeConfig(u, out, resume) },
		requests: f.Log, next: "continuation-token",
	})
	d, err := reader.OpenDir(context.Background(), ref, seekparquet.OpenOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	if id := string(d.Metadata().SchemaID); id != s3.Schema.Info.ID {
		t.Fatalf("schema %s", id)
	}
	for _, q := range f.Log() {
		if q.Has("start-after") || q.Has("continuation-token") {
			t.Fatalf("request %v: a folder walk sends no start-after, and each folder here is one page", q)
		}
	}
}

// TestTreeResumeFollowsJournal: a resume whose command names no listing
// (as the recorded command of a run on Cloudflare R2 names none: the
// folder walk is the default there) walks folders when the journal's
// identity records the folder walk, on an endpoint where a new run would
// list by key ranges, and completes the dataset; a journal of a range
// listing still resumes by key ranges.
func TestTreeResumeFollowsJournal(t *testing.T) {
	s3test.NoCredentials(t)
	t.Setenv("AWS_ENDPOINT_URL", "")
	t.Setenv("AWS_ENDPOINT_URL_S3", "")
	// A store that lists in byte order, which both listings read (it
	// groups no folder marker as S3 does: none here).
	keys := slices.DeleteFunc(resumeKeys(), func(k string) bool { return strings.HasSuffix(k, "/") })
	u := s3test.Serve(t, s3test.Handler(s3test.Backend(t, keys)))
	flagged := func(args ...string) any {
		fs := pflag.NewFlagSet("t", pflag.ContinueOnError)
		o := factory(t, "s3://bkt").RegisterFlags(fs, false)
		if err := fs.Parse(append([]string{"--anonymous", "--s3-region", "us-east-1", "--endpoint-url", u}, args...)); err != nil {
			t.Fatal(err)
		}
		return o
	}
	for _, listing := range []string{"tree", "range"} {
		t.Run(listing, func(t *testing.T) {
			out := filepath.Join(t.TempDir(), "ds")
			var recorded atomic.Int64
			restore := faults.Set(func(p string) error {
				if p == "recorded" && recorded.Add(1) == 3 {
					return faults.ErrCrash
				}
				return nil
			})
			cfg := treeResumeConfig(u, out, false)
			cfg.Source.Options = flagged("--s3-listing", listing)
			_, err := inventory.Run(context.Background(), cfg)
			restore()
			if !errors.Is(err, faults.ErrCrash) {
				t.Fatalf("crash not injected: %v", err)
			}
			cfg = treeResumeConfig(u, out, true)
			cfg.Source.Options = flagged()
			sum, err := inventory.Run(context.Background(), cfg)
			if err != nil {
				t.Fatalf("resume: %v", err)
			}
			if got := sum.Source.Stats.(*s3.Stats).Listing; got != listing {
				t.Fatalf("the resume of a %s listing listed by %q", listing, got)
			}
			if got := datasetKeys(t, out); !slices.Equal(got, keys) || sum.Output.PartsRetained != 3 {
				t.Fatalf("%d keys after the resume, want %d; %d parts retained", len(got), len(keys), sum.Output.PartsRetained)
			}
		})
	}
}
