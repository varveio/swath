// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package command

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/varveio/swath/internal/faults"
	"github.com/varveio/swath/internal/inventory"
	"github.com/varveio/swath/internal/shapes/shaperun"
	"github.com/varveio/swath/internal/source/s3/s3test"
	"github.com/varveio/swath/internal/source/vercel"
	"github.com/varveio/swath/internal/source/vercel/verceltest"
)

// TestTreeRunInterruptedResumes: a dataset run of a folder walk that stops
// part way (here at --max-duration, while a late folder's page is held at
// the fake and the parts before it are published) is resumable: its outcome
// says so, and swath resume of the directory, replaying the recorded
// command, continues it after its last published key to exactly the dataset
// of an uninterrupted run: every key once, in byte order, each part byte for
// byte. The resume keeps the published parts, fetches only the rows after
// them and lists no folder wholly before the last of them.
func TestTreeRunInterruptedResumes(t *testing.T) {
	for _, c := range []struct {
		name    string
		markers bool // whether the store holds folder markers
		// last is the last key of the parts published before the late folder.
		last string
		// serve serves keys, hook called with each request before its
		// answer, and returns the run's arguments and the folders asked for
		// so far.
		serve func(t *testing.T, keys []string, hook func(*http.Request)) (args []string, sent func() []string)
		// resume prepares the resume and returns its extra arguments.
		resume func(t *testing.T) []string
	}{
		// The command names no listing (the folder walk is the default for
		// --s3-compat r2), so the recorded command names none either: the
		// resume walks folders because the journal's identity says the run
		// did.
		{"Cloudflare R2", true, "f23/s3/k004", func(t *testing.T, keys []string, hook func(*http.Request)) ([]string, func() []string) {
			s3test.NoCredentials(t)
			f := s3test.NewR2(keys)
			f.Hook = hook
			return []string{"s3://" + s3test.Name, "--endpoint-url", s3test.Serve(t, f), "--anonymous", "--s3-region", "us-east-1", "--s3-compat", "r2"}, func() []string {
				var folders []string
				for _, q := range f.Log() {
					folders = append(folders, q.Get("prefix"))
				}
				return folders
			}
		}, func(*testing.T) []string { return nil }},
		// The fake lists every level in reverse byte order. The resume takes
		// the token from another variable than the run did. It goes on after
		// an object, f23, whose folder f23/ and sibling f23.bak follow it.
		{"Vercel Blob", false, "f23", func(t *testing.T, keys []string, hook func(*http.Request)) ([]string, func() []string) {
			at := time.Date(2026, 11, 1, 0, 0, 0, 0, time.UTC)
			blobs := make(map[string]verceltest.Blob, len(keys))
			for i, k := range keys {
				blobs[k] = verceltest.Blob{Size: int64(i + 1), UploadedAt: at, ETag: fmt.Sprintf(`"e%d"`, i)}
			}
			f := verceltest.New(blobs)
			f.Answer(func(r *http.Request) (*http.Response, error) {
				hook(r)
				return nil, r.Context().Err()
			})
			t.Setenv(vercel.TokenEnv, verceltest.Token)
			vercel.CommandHTTPClient = f.Client()
			t.Cleanup(func() { vercel.CommandHTTPClient = nil })
			return []string{"vercel://" + verceltest.Store}, f.Sent
		}, func(t *testing.T) []string {
			t.Setenv(vercel.TokenEnv, "")
			t.Setenv("MEDIA_READ_WRITE_TOKEN", verceltest.Token)
			return []string{"--vercel-token-env", "MEDIA_READ_WRITE_TOKEN"}
		}},
	} {
		t.Run(c.name, func(t *testing.T) {
			var keys []string
			for f := range 30 {
				for s := range 4 {
					dir := fmt.Sprintf("f%02d/s%d/", f, s)
					if c.markers && (f+s)%3 == 0 {
						keys = append(keys, dir) // a folder marker
					}
					for k := range (f*4+s)%9 + 1 {
						keys = append(keys, fmt.Sprintf("%sk%03d", dir, k))
					}
				}
				keys = append(keys, fmt.Sprintf("f%02d", f), fmt.Sprintf("f%02d.bak", f))
			}
			slices.Sort(keys)
			const late = "f25/"
			var hold atomic.Bool
			held := make(chan struct{})
			var once sync.Once
			store, sent := c.serve(t, keys, func(r *http.Request) {
				if hold.Load() && r.URL.Query().Get("prefix") == late {
					once.Do(func() { close(held) })
					<-r.Context().Done()
				}
			})
			args := func(dir string) []string {
				return append(slices.Clone(store), "--part-max-rows", "50", "--part-interval", "0", "--encoders", "1", "--workers", "4", "-o", dir)
			}
			stderr := captureStderr(t)
			var out bytes.Buffer
			ref := filepath.Join(t.TempDir(), "ref")
			if err := run(context.Background(), args(ref), &out, false); err != nil {
				t.Fatalf("the uninterrupted run: %v\n%s", err, stderr)
			}
			if got, err := shaperun.DatasetKeys(ref); err != nil || !slices.Equal(got, keys) {
				t.Fatalf("the uninterrupted run holds %d keys, want %d (%v)", len(got), len(keys), err)
			}
			if strings.Contains(stderr.String(), "swath resume cannot continue it") {
				t.Fatalf("the run says it cannot be resumed:\n%s", stderr)
			}

			dir := filepath.Join(t.TempDir(), "ds")
			hold.Store(true)
			// The deadline passes with that folder's request held and every whole
			// part before it published.
			ctx, stop := context.WithCancelCause(context.Background())
			defer stop(nil)
			before, _ := slices.BinarySearch(keys, late)
			var published atomic.Int64
			restore := faults.Set(func(p string) error {
				if p == "renamed" && published.Add(1) == int64(before/50) {
					select {
					case <-held:
						stop(errDeadline)
					case <-time.After(time.Minute): // a guard
						return fmt.Errorf("the walk never asked for %s", late)
					}
				}
				return nil
			})
			err := run(ctx, args(dir), &out, false)
			restore()
			hold.Store(false)
			if exitOf(err) != exitDeadline || !strings.Contains(err.Error(), "swath resume") {
				t.Fatalf("exit %d: %v\n%s", exitOf(err), err, stderr)
			}
			var o outcome
			if b := readJSON(t, filepath.Join(dir, errorName), &o); !o.Resumable {
				t.Fatalf("outcome %s: want resumable", b)
			}
			extra, asked := c.resume(t), len(sent())
			report := filepath.Join(t.TempDir(), "resume.json")
			if err := resume(context.Background(), append([]string{dir, "--report", report}, extra...), &out); err != nil {
				t.Fatalf("resume: exit %d: %v\n%s", exitOf(err), err, stderr)
			}
			if got, err := shaperun.DatasetKeys(dir); err != nil || !slices.Equal(got, keys) {
				t.Fatalf("%d keys after the resume, want %d (%v):\n got %q\nwant %q", len(got), len(keys), err, got, keys)
			}
			parts, _ := filepath.Glob(filepath.Join(ref, "data", "*.parquet"))
			got, _ := filepath.Glob(filepath.Join(dir, "data", "*.parquet"))
			if len(parts) < 5 || len(got) != len(parts) {
				t.Fatalf("%d parts, the uninterrupted run has %d", len(got), len(parts))
			}
			for _, p := range parts {
				a, _ := os.ReadFile(p)
				b, err := os.ReadFile(filepath.Join(dir, "data", filepath.Base(p)))
				if err != nil || !bytes.Equal(a, b) {
					t.Fatalf("%s differs from the uninterrupted run's (%v)", filepath.Base(p), err)
				}
			}
			// The held folder's keys were never published by the first run, and
			// every part before them was: the resume kept those parts and fetched
			// the rest only, and listed no folder wholly before the last kept key.
			var rep inventory.Report
			readJSON(t, report, &rep)
			if st, _ := rep.Source.Stats.(map[string]any); st["listing"] != "tree" {
				t.Fatalf("the resume listed by %v, want the folder walk", st["listing"])
			}
			if kept := rep.Output.RowsRetained; rep.Output.PartsRetained < 1 || kept > int64(before) || kept < int64(before)-50 || rep.Output.RowsFetched != int64(len(keys))-kept {
				t.Fatalf("the resume kept %d parts (%d rows; %d keys precede %s) and fetched %d of %d rows", rep.Output.PartsRetained, kept, before, late, rep.Output.RowsFetched, len(keys))
			}
			last := keys[rep.Output.RowsRetained-1]
			if last != c.last {
				t.Fatalf("the resume goes on after %q, want %q", last, c.last)
			}
			for _, folder := range sent()[asked:] {
				if !strings.HasPrefix(last, folder) && folder < last {
					t.Fatalf("the resume listed folder %q, wholly before the last kept key %q", folder, last)
				}
			}
		})
	}
}

// TestR2RangeOnlyInDiag: --s3-listing range on Cloudflare R2 is refused
// by swath list (exit 2, before any request, pointing to swath diag) and
// listed, with its warning, by swath diag list.
func TestR2RangeOnlyInDiag(t *testing.T) {
	s3test.NoCredentials(t)
	keys := []string{"a/1", "a/2", "b"}
	f := s3test.NewR2(keys)
	u := s3test.Serve(t, f)
	args := func() []string {
		return []string{"s3://" + s3test.Name, "--endpoint-url", u, "--anonymous", "--s3-region", "us-east-1", "--s3-compat", "r2",
			"--s3-listing", "range", "-o", filepath.Join(t.TempDir(), "rows.tsv")}
	}
	captureStderr(t)
	err := run(context.Background(), args(), io.Discard, false)
	if exitOf(err) != exitUsage || !strings.Contains(err.Error(), "swath diag list --s3-listing range") || len(f.Log()) != 0 {
		t.Fatalf("swath list: exit %d: %v, %d requests: want the refusal before any request", exitOf(err), err, len(f.Log()))
	}
	if err := run(context.Background(), args(), io.Discard, true); err != nil {
		t.Fatalf("swath diag list: %v", err)
	}
}
