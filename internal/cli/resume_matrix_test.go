// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package cli

import (
	"context"
	"errors"
	"fmt"
	"net/url"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/varveio/swath/internal/faults"
	"github.com/varveio/swath/internal/inventory"
)

// resumeRuns are the dataset runs of one store's folder walk.
type resumeRuns struct {
	// config is a run into out, as treeResumeConfig's: parts of 100 rows.
	config func(out string, resume bool) inventory.Config
	// requests are the queries of every listing request so far, each naming
	// its folder as "prefix".
	requests func() []url.Values
	// next is the query parameter that continues a folder's listing.
	next string
}

// crashAt runs cfg with a crash (no cleanup, as a kill) at point's nth
// occurrence (0: none), and returns how often the point was reached.
func crashAt(cfg inventory.Config, point string, nth int64) (int64, error) {
	var seen atomic.Int64
	defer faults.Set(func(p string) error {
		if p == point && seen.Add(1) == nth {
			return faults.ErrCrash
		}
		return nil
	})()
	_, err := inventory.Run(context.Background(), cfg)
	return seen.Load(), err
}

// checkResumes: a dataset run of a folder walk keeps a journal, and a run
// stopped part way is continued by a resume to the dataset of an
// uninterrupted run, whose directory it returns: keys once each in byte
// order, every part byte for byte. The run is stopped by an injected crash
// at each crash point on its path, at its 1st, 2nd and 5th occurrence, by a
// crash once its last part is recorded or published, and by a cancellation
// once three parts are recorded. The resume lists only what follows the
// last published key: it fetches the store's rows less those it retained,
// lists again only the folders on that key's path and no folder wholly
// before it, each from its first page. A resume of the finished dataset
// finds it complete. No run warns.
func checkResumes(t *testing.T, keys []string, r resumeRuns) string {
	ref := filepath.Join(t.TempDir(), "ref")
	var warned []string
	cfg := r.config(ref, false)
	cfg.Warn = func(code, msg string) { warned = append(warned, code+": "+msg) }
	if _, err := inventory.Run(context.Background(), cfg); err != nil {
		t.Fatal(err)
	}
	if len(warned) != 0 {
		t.Fatalf("warned %q", warned)
	}
	if got := datasetKeys(t, ref); !slices.Equal(got, keys) {
		t.Fatalf("the uninterrupted run holds %d keys, want %d", len(got), len(keys))
	}
	if _, err := inventory.Run(context.Background(), r.config(ref, true)); !errors.Is(err, inventory.ErrComplete) {
		t.Fatalf("resume of the finished dataset: %v", err)
	}

	// resume continues the run in out and returns its report and requests.
	resume := func(t *testing.T, out string, finished bool) (inventory.Report, []url.Values) {
		t.Helper()
		before := len(r.requests())
		sum, err := inventory.Run(context.Background(), r.config(out, true))
		if finished && !errors.Is(err, inventory.ErrComplete) || !finished && err != nil {
			t.Fatalf("resume: %v", err)
		}
		if got := datasetKeys(t, out); !slices.Equal(got, keys) {
			t.Fatalf("%d keys after the resume, want %d:\n got %q\nwant %q", len(got), len(keys), got, keys)
		}
		sameParts(t, ref, out)
		if !finished && !sum.Outcome.Complete {
			t.Fatalf("the resumed run's coverage is not complete: %+v", sum.Outcome)
		}
		if kept := sum.Output.RowsRetained; kept > 0 && sum.Output.RowsFetched != int64(len(keys))-kept {
			t.Fatalf("the resume kept %d rows and fetched %d of %d: it lists only what follows the last published key", kept, sum.Output.RowsFetched, len(keys))
		}
		return sum, r.requests()[before:]
	}

	// The points a folder walk's journaled run crosses: each one's first
	// occurrence must be reached. The others are the range engine's.
	onPath := []string{"response-read", "encoding", "part-closed", "journal-append", "journal-sync", "recorded", "rename", "renamed-unsynced", "renamed", "published", "manifest"}
	resumed := 0
	for _, point := range faults.Points {
		for _, nth := range []int64{1, 2, 5} {
			t.Run(fmt.Sprintf("%s#%d", point, nth), func(t *testing.T) {
				out := filepath.Join(t.TempDir(), "ds")
				seen, err := crashAt(r.config(out, false), point, nth)
				if seen < nth {
					if err != nil {
						t.Fatal(err)
					}
					if nth == 1 && slices.Contains(onPath, point) {
						t.Fatalf("%s never reached: the folder walk's run no longer crosses it", point)
					}
					t.Skipf("%s reached %d times only", point, seen)
				}
				if !errors.Is(err, faults.ErrCrash) {
					t.Fatalf("crash not injected: %v", err)
				}
				if sum, _ := resume(t, out, point == "manifest"); sum.Output.RowsRetained > 0 {
					resumed++
				}
			})
		}
	}
	if resumed < 8 {
		t.Fatalf("%d resumes kept published parts: the matrix no longer stops runs after a part is published", resumed)
	}

	// A run stopped once its last part is recorded, before its manifest: the
	// resume lists nothing again (no request), and commits the dataset
	// complete, as the walk that reached the end of the scope left it.
	for _, point := range []string{"recorded", "published"} {
		t.Run("last "+point, func(t *testing.T) {
			total, err := crashAt(r.config(filepath.Join(t.TempDir(), "count"), false), point, 0)
			if err != nil || total == 0 {
				t.Fatalf("%d %s in an uninterrupted run: %v", total, point, err)
			}
			out := filepath.Join(t.TempDir(), "ds")
			if _, err := crashAt(r.config(out, false), point, total); !errors.Is(err, faults.ErrCrash) {
				t.Fatalf("crash not injected: %v", err)
			}
			if sum, asked := resume(t, out, false); sum.Output.RowsFetched != 0 || len(asked) != 0 {
				t.Fatalf("the resume after the last part: %d rows fetched, requests %v, want none", sum.Output.RowsFetched, asked)
			}
		})
	}

	t.Run("cancelled", func(t *testing.T) {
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
		_, err := inventory.Run(ctx, r.config(out, false))
		restore()
		if !errors.Is(err, context.Canceled) || recorded.Load() < 3 {
			t.Fatalf("the run was not cancelled after its third part (%d recorded): %v", recorded.Load(), err)
		}
		sum, asked := resume(t, out, false)
		kept := sum.Output.RowsRetained
		if sum.Output.PartsRetained < 3 || kept != 100*int64(sum.Output.PartsRetained) {
			t.Fatalf("the resume kept %d parts of %d rows", sum.Output.PartsRetained, kept)
		}
		// The last published key, and the folders the resume listed: its
		// path, read again, and folders after it.
		last, path := keys[kept-1], 0
		first := map[string]bool{}
		for _, q := range asked {
			folder := q.Get("prefix")
			if !q.Has(r.next) {
				first[folder] = true
			} else if !first[folder] {
				t.Fatalf("the resume asked for folder %+q at %q before its first page: no continuation outlives a run", folder, q.Get(r.next))
			}
			switch {
			case strings.HasPrefix(last, folder):
				if !q.Has(r.next) {
					path++
				}
			case folder < last:
				t.Fatalf("the resume after %+q listed folder %+q, wholly before it", last, folder)
			}
		}
		if want := strings.Count(last, "/") + 1; path != want {
			t.Fatalf("the resume after %+q listed %d folders of its path, want %d", last, path, want)
		}
	})
	return ref
}
