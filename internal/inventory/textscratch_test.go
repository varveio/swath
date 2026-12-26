// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package inventory

import (
	"context"
	"errors"
	"io/fs"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/varveio/swath/internal/faults"
	"github.com/varveio/swath/internal/source/keyrange"
	"github.com/varveio/swath/internal/source/s3/s3test"
	"github.com/varveio/swath/internal/source/scalefake"
	"github.com/varveio/swath/internal/textout"
)

// scratchShape is small enough to list in a second and large enough that
// a 128 KiB row budget held behind a slow first range spills.
var scratchShape = scalefake.Shape{Keys: 40_000, Fanout: []int{20}, KeyLen: 60, Seed: 3}

// spillingRun is textRun with the held requests answered once the run
// spills. fault, if not nil, is the run's faults.IOFault.
func spillingRun(ctx context.Context, t *testing.T, out textout.Config, encoders int, fault faults.IOFault) (Report, error) {
	t.Helper()
	spilled := make(chan struct{})
	var once sync.Once
	defer faults.SetIO(func(op, name string, b []byte) (int, error) {
		if spillWrite(op, name) {
			once.Do(func() { close(spilled) })
		}
		if fault == nil {
			return 0, nil
		}
		return fault(op, name, b)
	})()
	return textRun(ctx, t, out, encoders, spilled)
}

// textRun lists scratchShape to the text file out under ctx, the requests
// for the first 1,000 keys, after the seed's one, held until release closes
// (a minute at most: the run is then stopped).
func textRun(ctx context.Context, t *testing.T, out textout.Config, encoders int, release <-chan struct{}) (Report, error) {
	t.Helper()
	ctx, cancel := context.WithTimeout(ctx, time.Minute)
	defer cancel()
	ks, err := scalefake.New(scratchShape)
	if err != nil {
		t.Fatal(err)
	}
	h := scalefake.NewServer(ks, scalefake.Options{})
	var requests atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if requests.Add(1) > 1 && below(r, ks.Key(1000)) {
			select {
			case <-release:
			case <-r.Context().Done():
				return
			}
		}
		h.ServeHTTP(w, r)
	}))
	defer srv.Close()
	return Run(ctx, Config{
		Source:  SourceConfig{URI: "s3://bkt", Options: &S3Config{Endpoint: srv.URL, PathStyle: true, Anonymous: true, Policy: keyrange.Policy{}}},
		Output:  OutputConfig{Text: &out},
		Attempt: &Attempt{ID: "0123456789abcdef0123456789abcdef"},
		Limits:  Limits{Workers: 16, Encoders: encoders, RowBudget: MinRowBudget}})
}

// spillWrite reports whether op is a write to the file name of a text run's
// spill (SCRATCH/spill/spill-*/FILE).
func spillWrite(op, name string) bool {
	return op == "write" && filepath.Base(filepath.Dir(filepath.Dir(name))) == "spill"
}

// zstdTSV is a .tsv.zst file at out.
func zstdTSV(out string) textout.Config {
	return textout.Config{Path: out, Format: textout.TSV, Compression: textout.Zstd}
}

// entries is the names in dir.
func entries(t *testing.T, dir string) []string {
	t.Helper()
	ents, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	var names []string
	for _, e := range ents {
		names = append(names, e.Name())
	}
	return names
}

// TestTextSpillBesideOutput: a named text output spills in a directory of
// its own beside the file (named for it and the attempt), on its
// filesystem, never under TMPDIR; the report says where; the directory is
// gone once the run has succeeded, and the output's directory holds the
// file alone.
func TestTextSpillBesideOutput(t *testing.T) {
	s3test.NoCredentials(t)
	withMemory(t, memoryLimits{physical: 2 << 20}) // an encoder allowance of the minimum, 128 KiB
	tmp, dir := t.TempDir(), t.TempDir()
	t.Setenv("TMPDIR", tmp)
	out := filepath.Join(dir, "keys.tsv.zst")
	sum, err := spillingRun(context.Background(), t, zstdTSV(out), 0, nil)
	if err != nil {
		t.Fatal(err)
	}
	sp := sum.Resources.Spill
	if sp == nil || sp.Rows == 0 {
		t.Fatalf("nothing spilled: the test proves nothing: %+v", sp)
	}
	if want := filepath.Join(dir, ".keys.tsv.zst.swath-01234567-"); !strings.HasPrefix(sp.Dir, want) || filepath.Base(sp.Dir) != "spill" {
		t.Fatalf("spill dir %s, want %s*/spill", sp.Dir, want)
	}
	if got := entries(t, dir); len(got) != 1 || got[0] != "keys.tsv.zst" {
		t.Fatalf("output directory holds %v, want the file alone", got)
	}
	if got := entries(t, tmp); len(got) != 0 {
		t.Fatalf("TMPDIR holds %v", got)
	}
	c, why := sum.Text.Compressor, JobsAllowance
	if runtime.GOMAXPROCS(0) == 1 {
		why = JobsCores // both bind; the cores are named first
	}
	if c == nil || c.Jobs != 1 || c.JobsReason != why || c.BytesOut != sum.Output.Text.Bytes || c.BytesIn <= c.BytesOut {
		t.Fatalf("compressor %+v (bytes %d): a 128 KiB allowance admits one job", c, sum.Output.Text.Bytes)
	}
	if sum.Text.SinkWaitNs <= 0 {
		t.Fatalf("no sink wait: %+v", sum.Output.Text)
	}
}

// TestTextScratchGoneAfterFailure: a run cancelled while its spill is
// live removes its scratch directory and its temporary, and leaves the
// destination as it was.
func TestTextScratchGoneAfterFailure(t *testing.T) {
	s3test.NoCredentials(t)
	dir := t.TempDir()
	t.Setenv("TMPDIR", t.TempDir())
	out := filepath.Join(dir, "keys.tsv.zst")
	if err := os.WriteFile(out, []byte("old"), 0o644); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	_, err := spillingRun(ctx, t, zstdTSV(out), 0, func(op, name string, _ []byte) (int, error) {
		if spillWrite(op, name) {
			cancel()
		}
		return 0, nil
	})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("err %v, want the cancellation at the first write of a spill file", err)
	}
	if got := entries(t, dir); len(got) != 1 || got[0] != "keys.tsv.zst" {
		t.Fatalf("output directory holds %v after a failure", got)
	}
	if b, _ := os.ReadFile(out); string(b) != "old" {
		t.Fatalf("destination replaced on failure: %q", b)
	}
}

// TestTextScratchPerAttempt: two attempts at once, on sibling outputs and
// on the same one, each own a scratch directory of their own; each run
// succeeds and leaves nothing beside its file. Neither goes on until both
// have spilled.
func TestTextScratchPerAttempt(t *testing.T) {
	s3test.NoCredentials(t)
	dir := t.TempDir()
	att := &Attempt{ID: "0123456789abcdef0123456789abcdef"}
	a, err := textScratch(filepath.Join(dir, "a.tsv"), att)
	if err != nil {
		t.Fatal(err)
	}
	b, err := textScratch(filepath.Join(dir, "a.tsv"), att)
	if err != nil {
		t.Fatal(err)
	}
	if a == b || filepath.Dir(a) != dir {
		t.Fatalf("one output's attempts share %s and %s", a, b)
	}
	os.Remove(a)
	os.Remove(b)
	both := make(chan struct{})
	var mu sync.Mutex
	spilled := map[string]bool{} // by scratch directory
	defer faults.SetIO(func(op, name string, _ []byte) (int, error) {
		if spillWrite(op, name) {
			mu.Lock()
			defer mu.Unlock()
			scratch := filepath.Dir(filepath.Dir(filepath.Dir(name)))
			if !spilled[scratch] {
				spilled[scratch] = true
				if len(spilled) == 2 {
					close(both)
				}
			}
		}
		return 0, nil
	})()
	var wg sync.WaitGroup
	sums := make([]Report, 2)
	errs := make([]error, 2)
	for i, name := range []string{"a.tsv.zst", "b.tsv.zst"} {
		wg.Go(func() {
			sums[i], errs[i] = textRun(context.Background(), t, zstdTSV(filepath.Join(dir, name)), 0, both)
		})
	}
	wg.Wait()
	for i := range sums {
		if errs[i] != nil {
			t.Fatal(errs[i])
		}
		if sums[i].Output.Text.Rows != scratchShape.Keys {
			t.Fatalf("run %d wrote %d rows", i, sums[i].Output.Text.Rows)
		}
	}
	if sums[0].Resources.Spill.Dir == sums[1].Resources.Spill.Dir {
		t.Fatalf("two attempts shared %s", sums[0].Resources.Spill.Dir)
	}
	if got := entries(t, dir); len(got) != 2 {
		t.Fatalf("output directory holds %v", got)
	}
}

// TestTextScratchFailureNamesTheOutput: a scratch directory that cannot
// be made fails naming the output and its directory, or the temporary
// directory for the stream, never the scratch directory, whose name the
// user never gave.
func TestTextScratchFailureNamesTheOutput(t *testing.T) {
	att := &Attempt{ID: "0123456789abcdef0123456789abcdef"}
	gone := filepath.Join(t.TempDir(), "gone")
	_, err := textScratch(filepath.Join(gone, "out.tsv"), att)
	if want := "text output: write out.tsv in " + gone + ": "; err == nil || !strings.HasPrefix(err.Error(), want) || !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("missing directory: %v, want %q and the cause", err, want)
	}
	// The stream's names the temporary directory, which os.TempDir reads
	// from TMPDIR on Unix and TMP or TEMP on Windows, without naming
	// either.
	for _, v := range []string{"TMPDIR", "TMP", "TEMP"} {
		t.Setenv(v, gone)
	}
	_, err = textScratch("", att)
	if want := "text output: spill directory in the temporary directory " + gone + ": "; err == nil || !strings.HasPrefix(err.Error(), want) || !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("stream: %v, want %q and the cause", err, want)
	}
	if runtime.GOOS == "windows" {
		return // no mode bits
	}
	if os.Geteuid() != 0 { // root writes anyway
		ro := t.TempDir()
		if err := os.Chmod(ro, 0o555); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { os.Chmod(ro, 0o755) })
		_, err := textScratch(filepath.Join(ro, "out.tsv"), att)
		if want := "text output: write out.tsv in " + ro + ": permission denied"; err == nil || err.Error() != want || !errors.Is(err, fs.ErrPermission) {
			t.Errorf("read-only directory: %v, want %q", err, want)
		}
	}
}
