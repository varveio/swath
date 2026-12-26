// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package command

import (
	"bytes"
	"context"
	"fmt"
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
	"github.com/varveio/swath/internal/shapes"
	"github.com/varveio/swath/internal/source/vercel"
	"github.com/varveio/swath/internal/source/vercel/verceltest"
)

// TestVercelRunInterruptedResumes: a Vercel Blob dataset run that stops
// part way (at --max-duration, while a late folder's answer is held at
// the fake and the parts before it are published) is resumable, and
// swath resume of the directory, replaying the recorded command, continues
// it after its last published key to exactly the dataset of an
// uninterrupted run: every key once, in byte order, each part byte for
// byte. The resume keeps the published parts and fetches only the rows
// after them. It takes the token from another variable than the run did. The fake answers through vercel.CommandHTTPClient, as the
// command refuses --endpoint-url for Vercel Blob; it lists every level in
// reverse byte order.
func TestVercelRunInterruptedResumes(t *testing.T) {
	var keys []string
	for f := range 30 {
		for s := range 4 {
			dir := fmt.Sprintf("f%02d/s%d/", f, s)
			for k := range (f*4+s)%9 + 1 {
				keys = append(keys, fmt.Sprintf("%sk%03d", dir, k))
			}
		}
		keys = append(keys, fmt.Sprintf("f%02d", f), fmt.Sprintf("f%02d.bak", f))
	}
	slices.Sort(keys)
	at := time.Date(2026, 11, 1, 0, 0, 0, 0, time.UTC)
	blobs := make(map[string]verceltest.Blob, len(keys))
	for i, k := range keys {
		blobs[k] = verceltest.Blob{Size: int64(i + 1), UploadedAt: at, ETag: fmt.Sprintf(`"e%d"`, i)}
	}
	f := verceltest.New(blobs)
	const late = "f25/"
	var hold atomic.Bool
	held := make(chan struct{})
	var once sync.Once
	f.Answer(func(r *http.Request) (*http.Response, error) {
		if hold.Load() && r.URL.Query().Get("prefix") == late {
			once.Do(func() { close(held) })
			<-r.Context().Done()
			return nil, r.Context().Err()
		}
		return nil, nil
	})
	t.Setenv(vercel.TokenEnv, verceltest.Token)
	vercel.CommandHTTPClient = f.Client()
	t.Cleanup(func() { vercel.CommandHTTPClient = nil })

	args := func(dir string, extra ...string) []string {
		return append([]string{"vercel://" + verceltest.Store,
			"--part-max-rows", "50", "--part-interval", "0", "--encoders", "1", "--workers", "4", "-o", dir}, extra...)
	}
	stderr := captureStderr(t)
	var out bytes.Buffer
	ref := filepath.Join(t.TempDir(), "ref")
	if err := run(context.Background(), args(ref), &out, false); err != nil {
		t.Fatalf("the uninterrupted run: %v\n%s", err, stderr)
	}
	if got, err := shapes.DatasetKeys(ref); err != nil || !slices.Equal(got, keys) {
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
			<-held
			stop(errDeadline)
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

	t.Setenv(vercel.TokenEnv, "")
	t.Setenv("MEDIA_READ_WRITE_TOKEN", verceltest.Token)
	sent := len(f.Sent())
	report := filepath.Join(t.TempDir(), "resume.json")
	if err := resume(context.Background(), []string{dir, "--vercel-token-env", "MEDIA_READ_WRITE_TOKEN", "--report", report}, &out); err != nil {
		t.Fatalf("resume: exit %d: %v\n%s", exitOf(err), err, stderr)
	}
	if got, err := shapes.DatasetKeys(dir); err != nil || !slices.Equal(got, keys) {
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
	if kept := rep.Output.RowsRetained; rep.Output.PartsRetained < 1 || kept > int64(before) || kept < int64(before)-50 || rep.Output.RowsFetched != int64(len(keys))-kept {
		t.Fatalf("the resume kept %d parts (%d rows; %d keys precede %s) and fetched %d of %d rows", rep.Output.PartsRetained, kept, before, late, rep.Output.RowsFetched, len(keys))
	}
	last := keys[rep.Output.RowsRetained-1]
	for _, prefix := range f.Sent()[sent:] {
		if !strings.HasPrefix(last, prefix) && prefix < last {
			t.Fatalf("the resume listed folder %q, wholly before the last kept key %q", prefix, last)
		}
	}
}
