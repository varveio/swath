// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package textout

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"

	"github.com/klauspost/compress/gzip"
	"github.com/klauspost/compress/zstd"

	"github.com/varveio/swath/internal/faults"
	"github.com/varveio/swath/internal/schema"
)

// writeConcurrently hands segs to k from workers goroutines at once, each
// batch a copy that is overwritten once Write returns, as a provider's page
// is reused: a sink that kept a row past its Write writes the overwritten
// key. It returns the first error.
func writeConcurrently(k *Sink[obj], segs [][]schema.Row[obj], workers int) error {
	next := make(chan []schema.Row[obj])
	errs := make(chan error, workers)
	var wg sync.WaitGroup
	for range workers {
		wg.Go(func() {
			for seg := range next {
				page := slices.Clone(seg)
				err := k.Write(context.Background(), [][]schema.Row[obj]{page})
				for i := range page {
					page[i] = schema.Row[obj]{Key: "overwritten"}
				}
				if err != nil {
					errs <- err
					for range next { // drain: the others stop at their next Write
					}
					return
				}
			}
		})
	}
	for _, seg := range segs {
		next <- seg
	}
	close(next)
	wg.Wait()
	close(errs)
	return <-errs
}

// sortedLines is b's lines, header line apart, sorted.
func sortedLines(b []byte, header bool) (string, []string) {
	lines := strings.Split(strings.TrimSuffix(string(b), "\n"), "\n")
	h := ""
	if header {
		h, lines = lines[0], lines[1:]
	}
	slices.Sort(lines)
	return h, lines
}

// TestUnorderedWritesWholeLines: batches of 1 to 1,000 rows written by 16
// goroutines at once, each batch overwritten as soon as its Write returns,
// in every format, to the stream and to files plain, gzip and zstd with
// parallel jobs: the output holds the header once, first, and every row's
// line whole, once, exactly the lines the ordered sink writes for the same
// rows, in some order; Rows counts them, and Stats names the workers as
// the formatters. Under -race it also checks that the batches' writes do
// not race.
func TestUnorderedWritesWholeLines(t *testing.T) {
	var all []schema.Row[obj]
	for _, seg := range bigRows(40_000) {
		all = append(all, seg...)
	}
	all = append(all, schema.Row[obj]{Key: "zz/tab\there\nnl\\\x1b\x7fµ", Data: obj{size: 3}},
		schema.Row[obj]{Key: "zz/\xff\xfe", Data: obj{size: 4, owner: "o\xc3"}})
	var segs [][]schema.Row[obj] // uneven batches, as pages and filters leave them
	for i, n := 0, 1; i < len(all); i, n = i+n, n%1000+37 {
		segs = append(segs, all[i:min(len(all), i+n)])
	}
	dir := t.TempDir()
	const workers = 16
	for _, format := range []string{TSV, JSONL, Table} {
		header := format != JSONL
		wantHead, want := sortedLines(emit(t, Config{Format: format}, [][][]schema.Row[obj]{{all}}), header)
		for _, comp := range []string{"", None, Gzip, Zstd} {
			cfg := Config{Format: format, Compression: comp, Jobs: 4, Formatters: workers, Unordered: true}
			var buf bytes.Buffer
			if comp == "" {
				cfg.Stdout = &buf
			} else {
				cfg.Path = filepath.Join(dir, fmt.Sprintf("rows-%s.%s", format, comp))
			}
			o, err := Open(cfg)
			if err != nil {
				t.Fatal(err)
			}
			k, err := NewSink(o, testSchema)
			if err != nil {
				t.Fatal(err)
			}
			if err := writeConcurrently(k, segs, workers); err != nil {
				t.Fatal(err)
			}
			if err := o.Commit(context.Background(), int64(len(all))); err != nil {
				t.Fatal(err)
			}
			got := buf.Bytes()
			if cfg.Path != "" {
				got = decompressed(t, comp, must(os.ReadFile(cfg.Path)))
			}
			head, lines := sortedLines(got, header)
			if head != wantHead || !slices.Equal(lines, want) {
				t.Fatalf("%s %q: %d lines under %q, want the ordered sink's %d under %q", format, comp, len(lines), head, len(want), wantHead)
			}
			if o.Rows() != int64(len(all)) {
				t.Fatalf("%s %q: %d rows counted, want %d", format, comp, o.Rows(), len(all))
			}
			if st := o.Stats(); format != Table && st.Formatters != workers || format == Table && st.Formatters != 1 {
				t.Fatalf("%s %q: %d formatters", format, comp, st.Formatters)
			}
		}
	}
}

func decompressed(t *testing.T, comp string, b []byte) []byte {
	t.Helper()
	switch comp {
	case Gzip:
		r, err := gzip.NewReader(bytes.NewReader(b))
		if err != nil {
			t.Fatal(err)
		}
		return must(io.ReadAll(r))
	case Zstd:
		d, _ := zstd.NewReader(nil)
		defer d.Close()
		return must(d.DecodeAll(b, nil))
	}
	return b
}

// TestUnorderedFailure: a stream that fails mid-way fails a Write of one
// of the concurrent writers with its error, and every later Write too. A
// .zst file whose disk fails behind parallel jobs fails a Write or the
// commit with the disk's error, tells Fail, keeps it after Abort, joins
// the compressor's goroutines (the bubble would not end) and leaves the
// previous file in place.
func TestUnorderedFailure(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		segs := bigRows(100_000)
		o, err := Open(Config{Format: TSV, Stdout: &failWriter{limit: 1 << 20}, Formatters: 8, Unordered: true})
		if err != nil {
			t.Fatal(err)
		}
		k, _ := NewSink(o, testSchema)
		if err := writeConcurrently(k, segs, 8); !errors.Is(err, errDisk) {
			t.Fatalf("stream: %v, want the writer's error", err)
		}
		if err := k.Write(context.Background(), segs[:1]); !errors.Is(err, errDisk) {
			t.Fatalf("a Write after the failure: %v", err)
		}
		o.Abort()

		dir := t.TempDir()
		path := filepath.Join(dir, "keep.tsv.zst")
		if err := os.WriteFile(path, []byte("old"), 0o644); err != nil {
			t.Fatal(err)
		}
		var writes atomic.Int64
		defer faults.SetIO(func(op, name string, b []byte) (int, error) {
			if op == "write" && strings.Contains(name, "keep.tsv.zst") && writes.Add(1) > 2 {
				return 0, errDisk
			}
			return 0, nil
		})()
		failed := make(chan error, 1)
		o, err = Open(Config{Format: TSV, Path: path, Compression: Zstd, Jobs: 4, Formatters: 8, Unordered: true, Fail: func(err error) { failed <- err }})
		if err != nil {
			t.Fatal(err)
		}
		k, _ = NewSink(o, testSchema)
		err = writeConcurrently(k, segs, 8)
		if err == nil {
			err = o.Commit(context.Background(), 100_000)
		}
		o.Abort()
		// The disk's error reaches the run three ways: a Write, the commit,
		// and Fail at once from the compressor's flusher (the run's cancel).
		if !errors.Is(err, errDisk) || !errors.Is(o.Failed(), errDisk) || !errors.Is(<-failed, errDisk) {
			t.Fatalf("a file whose writes fail: %v, Failed %v", err, o.Failed())
		}
		if got, _ := os.ReadFile(path); string(got) != "old" {
			t.Fatalf("destination replaced: %d bytes", len(got))
		}
	})
}

// stallWriter is a stream whose first write signals entered and waits for
// release; it counts the bytes written after that first write.
type stallWriter struct {
	entered, release chan struct{}
	first            atomic.Bool
	after            atomic.Int64
}

func (w *stallWriter) Write(p []byte) (int, error) {
	if w.first.CompareAndSwap(false, true) {
		close(w.entered)
		<-w.release
		return len(p), nil
	}
	w.after.Add(int64(len(p)))
	return len(p), nil
}

// TestUnorderedStopDropsWaitingBatches: one batch holds the output's lock,
// its stream's flush stalled, while 64 others are formatted and wait for
// it; the run stops, then the stream goes on. The first batch's write
// completes; the 64 return the stop's cause and write nothing, where
// before they all wrote once the lock was theirs.
func TestUnorderedStopDropsWaitingBatches(t *testing.T) {
	const waiting = 64
	var formatted atomic.Int64
	allFormatted := make(chan struct{})
	s := *testSchema
	s.Columns = append(slices.Clone(s.Columns), schema.Column[obj]{Spec: schema.Spec{Name: "seen", Type: schema.Int64},
		Int: func(*obj) (int64, bool) {
			if formatted.Add(1) == waiting+1 { // each batch is one row: the first's, then the 64 waiting
				close(allFormatted)
			}
			return 0, true
		}})
	w := &stallWriter{entered: make(chan struct{}), release: make(chan struct{})}
	o, err := Open(Config{Format: TSV, Stdout: w, Formatters: waiting, Unordered: true})
	if err != nil {
		t.Fatal(err)
	}
	k, err := NewSink(o, &s)
	if err != nil {
		t.Fatal(err)
	}
	stop := errors.New("stopped")
	ctx, cancel := context.WithCancelCause(context.Background())
	defer cancel(nil)
	row := func(i int) [][]schema.Row[obj] { return [][]schema.Row[obj]{{{Key: fmt.Sprintf("k%03d", i)}}} }
	first := make(chan error, 1)
	go func() { first <- k.Write(ctx, row(0)) }()
	<-w.entered // the first batch holds the lock, flushing
	errs := make(chan error, waiting)
	for i := range waiting {
		go func() { errs <- k.Write(ctx, row(i+1)) }()
	}
	<-allFormatted // every waiting batch is past its first check
	cancel(stop)
	close(w.release)
	if err := <-first; err != nil {
		t.Fatalf("the batch under way: %v", err)
	}
	for range waiting {
		if err := <-errs; !errors.Is(err, stop) {
			t.Fatalf("a waiting batch: %v, want the stop's cause", err)
		}
	}
	if n := w.after.Load(); n != 0 || o.Rows() != 1 {
		t.Fatalf("%d bytes written after the stop, %d rows counted; want 0 and the first batch's 1", n, o.Rows())
	}
	o.Abort()
}
