// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package cli

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/varveio/swath/internal/faults"
	"github.com/varveio/swath/internal/inventory"
	"github.com/varveio/swath/internal/source/vercel"
)

// vercelStore is a fake Vercel Blob store answering the folded list API
// from keys: each folder's direct blobs and virtual folders in reverse
// byte order (the walk relies on no order), pages of limit entries chained
// by a cursor. It records the folder and cursor of every request.
type vercelStore struct {
	keys  []string
	limit int

	mu  sync.Mutex
	log [][2]string // prefix, cursor
}

func (s *vercelStore) requests() [][2]string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.log)
}

func (s *vercelStore) RoundTrip(r *http.Request) (*http.Response, error) {
	q := r.URL.Query()
	prefix, cursor := q.Get("prefix"), q.Get("cursor")
	s.mu.Lock()
	s.log = append(s.log, [2]string{prefix, cursor})
	s.mu.Unlock()
	folder := map[string]bool{}
	for _, k := range s.keys {
		if rel, ok := strings.CutPrefix(k, prefix); ok {
			if i := strings.IndexByte(rel, '/'); i >= 0 {
				folder[prefix+rel[:i+1]] = true
			} else {
				folder[k] = false
			}
		}
	}
	names := slices.Sorted(func(yield func(string) bool) {
		for n := range folder {
			if !yield(n) {
				return
			}
		}
	})
	slices.Reverse(names)
	at := 0
	if cursor != "" {
		var err error
		if at, err = strconv.Atoi(cursor); err != nil || at <= 0 || at >= len(names) {
			return nil, fmt.Errorf("a cursor %q outside folder %q", cursor, prefix)
		}
	}
	end := min(at+s.limit, len(names))
	type blob struct {
		Pathname   string `json:"pathname"`
		Size       int64  `json:"size"`
		UploadedAt string `json:"uploadedAt"`
		ETag       string `json:"etag"`
	}
	page := struct {
		Blobs   []blob   `json:"blobs"`
		Folders []string `json:"folders"`
		HasMore bool     `json:"hasMore"`
		Cursor  string   `json:"cursor,omitempty"`
	}{Blobs: []blob{}, Folders: []string{}, HasMore: end < len(names)}
	if page.HasMore {
		page.Cursor = strconv.Itoa(end)
	}
	for _, n := range names[at:end] {
		if folder[n] {
			page.Folders = append(page.Folders, n)
		} else {
			page.Blobs = append(page.Blobs, blob{n, int64(len(n)), "2026-01-01T00:00:00Z", `"` + n + `"`})
		}
	}
	b, err := json.Marshal(page)
	if err != nil {
		return nil, err
	}
	return &http.Response{StatusCode: http.StatusOK, Header: http.Header{"Content-Type": {"application/json"}},
		Body: io.NopCloser(bytes.NewReader(b)), ContentLength: int64(len(b)), Request: r}, nil
}

// vercelResumeConfig is a dataset run of the store s into out, as
// treeResumeConfig's of a bucket: parts of 100 rows, one encoder and a
// small reorder budget.
func vercelResumeConfig(s *vercelStore, out string, resume bool) inventory.Config {
	cfg := treeResumeConfig("", out, resume)
	cfg.Source = inventory.SourceConfig{URI: "vercel://store_test", Options: &vercel.Options{
		Token: "vercel_blob_rw_test_secret", PageSize: s.limit, HTTPClient: &http.Client{Transport: s}}}
	return cfg
}

// TestVercelDatasetResumes: a dataset run of a Vercel Blob store keeps a
// journal, and a run stopped part way is continued by a resume to the
// dataset of an uninterrupted run: the store's keys once each in byte
// order, every part byte for byte. The run is stopped by an injected crash
// (no cleanup, as a kill) at each crash point on its path, at its 1st, 2nd
// and 5th occurrence, by a crash once its last part is recorded or
// published, and by a cancellation once three parts are recorded. The
// resume lists only what follows the last published key: it fetches the
// store's rows less those it retained, lists again only the folders on
// that key's path and no folder wholly before it, each folder from its
// first page. A resume of the finished dataset finds it complete. Neither
// run warns that it cannot be resumed.
func TestVercelDatasetResumes(t *testing.T) {
	keys := resumeKeys()
	store := func() *vercelStore { return &vercelStore{keys: keys, limit: 7} }
	ref := filepath.Join(t.TempDir(), "ref")
	var warned []string
	cfg := vercelResumeConfig(store(), ref, false)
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
	if _, err := inventory.Run(context.Background(), vercelResumeConfig(store(), ref, true)); !errors.Is(err, inventory.ErrComplete) {
		t.Fatalf("resume of the finished dataset: %v", err)
	}

	// The points the folder walk's journaled run crosses: each one's first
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
				_, err := inventory.Run(context.Background(), vercelResumeConfig(store(), out, false))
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
				sum, err := inventory.Run(context.Background(), vercelResumeConfig(store(), out, true))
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

	// A run stopped once its last part is recorded, before its manifest:
	// the resume lists nothing again (no request), and commits the dataset
	// complete, as the walk that reached the end of the scope left it.
	for _, point := range []string{"recorded", "published"} {
		t.Run("last "+point, func(t *testing.T) {
			var total atomic.Int64
			restore := faults.Set(func(p string) error {
				if p == point {
					total.Add(1)
				}
				return nil
			})
			_, err := inventory.Run(context.Background(), vercelResumeConfig(store(), filepath.Join(t.TempDir(), "count"), false))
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
			_, err = inventory.Run(context.Background(), vercelResumeConfig(store(), out, false))
			restore()
			if !errors.Is(err, faults.ErrCrash) {
				t.Fatalf("crash not injected: %v", err)
			}
			s := store()
			sum, err := inventory.Run(context.Background(), vercelResumeConfig(s, out, true))
			if err != nil {
				t.Fatalf("resume: %v", err)
			}
			if !sum.Outcome.Complete || sum.Output.RowsFetched != 0 || len(s.requests()) != 0 {
				t.Fatalf("the resume after the last part: complete %v, %d rows fetched, %d requests, want complete and none", sum.Outcome.Complete, sum.Output.RowsFetched, len(s.requests()))
			}
			if got := datasetKeys(t, out); !slices.Equal(got, keys) {
				t.Fatalf("%d keys after the resume, want %d", len(got), len(keys))
			}
			sameParts(t, ref, out)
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
		_, err := inventory.Run(ctx, vercelResumeConfig(store(), out, false))
		restore()
		if !errors.Is(err, context.Canceled) || recorded.Load() < 3 {
			t.Fatalf("the run was not cancelled after its third part (%d recorded): %v", recorded.Load(), err)
		}
		s := store()
		sum, err := inventory.Run(context.Background(), vercelResumeConfig(s, out, true))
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
		// path, read again, and folders after it, each from its first page.
		last, path := keys[kept-1], 0
		first := map[string]bool{}
		for _, q := range s.requests() {
			p, cursor := q[0], q[1]
			if cursor == "" {
				first[p] = true
			} else if !first[p] {
				t.Fatalf("the resume asked for folder %+q at cursor %q before its first page: no cursor outlives a run", p, cursor)
			}
			switch {
			case strings.HasPrefix(last, p):
				if cursor == "" {
					path++
				}
			case p < last:
				t.Fatalf("the resume after %+q listed folder %+q, wholly before it", last, p)
			}
		}
		if want := strings.Count(last, "/") + 1; path != want {
			t.Fatalf("the resume after %+q listed %d folders of its path, want %d", last, path, want)
		}
	})
}
