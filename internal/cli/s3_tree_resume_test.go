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

// TestTreeDatasetResumes: a dataset run of the folder walk keeps a journal,
// and a run stopped part way is continued by a resume to the dataset of an
// uninterrupted run: the bucket's keys once each in byte order, every
// part byte for byte. The run is stopped by an injected crash (no cleanup,
// as a kill) at each crash point on its path, at its 1st, 2nd and 5th
// occurrence, and by a cancellation once three parts are recorded. The
// resume lists only what follows the last published key: it fetches the
// bucket's rows less those it retained, and reads again only the folders
// on that key's path. A resume of the finished dataset finds it complete.
func TestTreeDatasetResumes(t *testing.T) {
	s3test.NoCredentials(t)
	keys := resumeKeys()
	u := s3test.Serve(t, s3test.NewR2(keys))
	ref := filepath.Join(t.TempDir(), "ref")
	var warned []string
	cfg := treeResumeConfig(u, ref, false)
	cfg.Warn = func(code, msg string) { warned = append(warned, code+": "+msg) }
	if _, err := inventory.Run(context.Background(), cfg); err != nil {
		t.Fatal(err)
	}
	if len(warned) != 0 {
		t.Fatalf("warned %q: a folder walk asked for by name has nothing to tell", warned)
	}
	if got := datasetKeys(t, ref); !slices.Equal(got, keys) {
		t.Fatalf("the uninterrupted run holds %d keys, want %d", len(got), len(keys))
	}
	d, err := reader.OpenDir(context.Background(), ref, seekparquet.OpenOptions{})
	if err != nil {
		t.Fatal(err)
	}
	id := string(d.Metadata().SchemaID)
	d.Close()
	if id != s3.Schema.Info.ID {
		t.Fatalf("schema %s", id)
	}
	if _, err := inventory.Run(context.Background(), treeResumeConfig(u, ref, true)); !errors.Is(err, inventory.ErrComplete) {
		t.Fatalf("resume of the finished dataset: %v", err)
	}

	// The points a folder walk's journaled run crosses: each one's first
	// occurrence must be reached. The others are the range engine's.
	onPath := []string{"response-read", "encoding", "part-closed", "journal-append", "journal-sync", "recorded", "rename", "renamed-unsynced", "renamed", "published", "manifest"}
	resumed := 0
	for _, point := range faults.Points {
		for _, nth := range []int64{1, 2, 5} {
			t.Run(fmt.Sprintf("%s#%d", point, nth), func(t *testing.T) {
				out := filepath.Join(t.TempDir(), "ds")
				var seen atomic.Int64
				restore := faults.Set(func(p string) error {
					if p == point && seen.Add(1) == nth {
						return faults.ErrCrash
					}
					return nil
				})
				_, err := inventory.Run(context.Background(), treeResumeConfig(u, out, false))
				restore()
				if seen.Load() < nth {
					if err != nil {
						t.Fatal(err)
					}
					if nth == 1 && slices.Contains(onPath, point) {
						t.Fatalf("%s never reached: the folder walk's run no longer crosses it", point)
					}
					t.Skipf("%s reached %d times only", point, seen.Load())
				}
				if !errors.Is(err, faults.ErrCrash) {
					t.Fatalf("crash not injected: %v", err)
				}
				sum, err := inventory.Run(context.Background(), treeResumeConfig(u, out, true))
				if point == "manifest" {
					if !errors.Is(err, inventory.ErrComplete) {
						t.Fatalf("resume after the manifest: %v", err)
					}
				} else if err != nil {
					t.Fatalf("resume: %v", err)
				}
				if got := datasetKeys(t, out); !slices.Equal(got, keys) {
					t.Fatalf("%d keys after the resume, want %d:\n got %q\nwant %q", len(got), len(keys), got, keys)
				}
				sameParts(t, ref, out)
				if err == nil && !sum.Outcome.Complete {
					t.Fatalf("the resumed run's coverage is not complete: %+v", sum.Outcome)
				}
				if kept := sum.Output.RowsRetained; kept > 0 {
					resumed++
					if sum.Output.RowsFetched != int64(len(keys))-kept {
						t.Fatalf("the resume kept %d rows and fetched %d of %d: it lists only what follows the last published key", kept, sum.Output.RowsFetched, len(keys))
					}
				}
			})
		}
	}
	if resumed < 8 {
		t.Fatalf("%d resumes kept published parts: the matrix no longer stops runs after a part is published", resumed)
	}

	// A run stopped once its last part is recorded, before its manifest: the
	// resume lists nothing again, and commits the dataset complete, as the
	// walk that reached the end of the scope left it.
	for _, point := range []string{"recorded", "published"} {
		t.Run("last "+point, func(t *testing.T) {
			var total atomic.Int64
			restore := faults.Set(func(p string) error {
				if p == point {
					total.Add(1)
				}
				return nil
			})
			_, err := inventory.Run(context.Background(), treeResumeConfig(u, filepath.Join(t.TempDir(), "count"), false))
			restore()
			if err != nil || total.Load() == 0 {
				t.Fatalf("%d %s in an uninterrupted run: %v", total.Load(), point, err)
			}
			out := filepath.Join(t.TempDir(), "ds")
			var seen atomic.Int64
			restore = faults.Set(func(p string) error {
				if p == point && seen.Add(1) == total.Load() {
					return faults.ErrCrash
				}
				return nil
			})
			_, err = inventory.Run(context.Background(), treeResumeConfig(u, out, false))
			restore()
			if !errors.Is(err, faults.ErrCrash) {
				t.Fatalf("crash not injected: %v", err)
			}
			sum, err := inventory.Run(context.Background(), treeResumeConfig(u, out, true))
			if err != nil {
				t.Fatalf("resume: %v", err)
			}
			if !sum.Outcome.Complete || sum.Output.RowsFetched != 0 {
				t.Fatalf("the resume after the last part: complete %v, %d rows fetched, want complete and none", sum.Outcome.Complete, sum.Output.RowsFetched)
			}
			if got := datasetKeys(t, out); !slices.Equal(got, keys) {
				t.Fatalf("%d keys after the resume, want %d", len(got), len(keys))
			}
			sameParts(t, ref, out)
		})
	}

	t.Run("cancelled", func(t *testing.T) {
		f := s3test.NewR2(keys)
		u := s3test.Serve(t, f)
		out := filepath.Join(t.TempDir(), "ds")
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		var recorded atomic.Int64
		restore := faults.Set(func(p string) error {
			if p == "recorded" && recorded.Add(1) == 3 {
				cancel()
			}
			return nil
		})
		_, err := inventory.Run(ctx, treeResumeConfig(u, out, false))
		restore()
		if !errors.Is(err, context.Canceled) || recorded.Load() < 3 {
			t.Fatalf("the run was not cancelled after its third part (%d recorded): %v", recorded.Load(), err)
		}
		before := len(f.Log())
		sum, err := inventory.Run(context.Background(), treeResumeConfig(u, out, true))
		if err != nil {
			t.Fatalf("resume: %v", err)
		}
		if got := datasetKeys(t, out); !slices.Equal(got, keys) {
			t.Fatalf("%d keys after the resume, want %d", len(got), len(keys))
		}
		sameParts(t, ref, out)
		kept := sum.Output.RowsRetained
		if sum.Output.PartsRetained < 3 || kept != 100*int64(sum.Output.PartsRetained) || sum.Output.RowsFetched != int64(len(keys))-kept {
			t.Fatalf("the resume kept %d parts (%d rows) and fetched %d of %d rows", sum.Output.PartsRetained, kept, sum.Output.RowsFetched, len(keys))
		}
		// The last published key, and the folders the resume listed: its
		// path, read again, and folders after it.
		last, path := keys[kept-1], 0
		for _, q := range f.Log()[before:] {
			switch p := q.Get("prefix"); {
			case q.Has("start-after"):
				t.Fatalf("request %v: a resumed folder walk sends no start-after", q)
			case strings.HasPrefix(last, p):
				path++
			case p < last:
				t.Fatalf("the resume after %+q listed folder %+q, wholly before it", last, p)
			}
		}
		if want := strings.Count(last, "/") + 1; path != want {
			t.Fatalf("the resume after %+q listed %d folders of its path, want %d", last, path, want)
		}
	})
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
