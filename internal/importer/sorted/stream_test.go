// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package sorted

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"

	"github.com/parquet-go/parquet-go"

	"github.com/varveio/swath/internal/importer"
	"github.com/varveio/swath/internal/importer/importertest"
	"github.com/varveio/swath/internal/schema"
	"github.com/varveio/swath/objfile"
)

// from is a test's payload: the file its row was read from.
type from int64

type row = schema.Row[from]

var fromSchema = schema.Schema[from]{
	Info:    schema.Info{ID: "test/from/v1", Name: "test", Groups: true},
	Columns: []schema.Column[from]{{Spec: schema.Spec{Name: "file", Type: schema.Int64}, Int: func(f *from) (int64, bool) { return int64(*f), true }}},
	Bytes:   func(*from) int64 { return 8 },
	Heap:    func(*from) int64 { return 0 },
}

// newEncoder is an encoder of rows in key order, a key's as they come.
func newEncoder(t *testing.T) *Encoder[from] {
	return &Encoder[from]{Out: importer.Output{Dir: t.TempDir()}, Schema: &fromSchema, PartSize: 1 << 20, Order: func(emit func([]row) error) Order[from] {
		last := ""
		return Order[from]{Flush: func() error { return nil }, Add: func(rows []row) error {
			for _, r := range rows {
				if r.Key < last {
					return &importer.OrderError{Prev: last, Key: r.Key}
				}
				last = r.Key
			}
			return emit(rows)
		}}
	}}
}

// input is a file of the keys given, a batch each; "" is a batch of which
// no row is kept, "!" a failure to read, and "@" to close.
type input struct {
	file int
	keys []string
	open *atomic.Int64
	fail error // of Close
}

var errRead = errors.New("the disk is on fire")

func (in *input) Read() ([]row, error) {
	if len(in.keys) == 0 {
		return nil, io.EOF
	}
	k := in.keys[0]
	switch in.keys = in.keys[1:]; k {
	case "":
		return nil, nil
	case "!":
		return nil, errRead
	case "@":
		in.fail = errRead
		return nil, nil
	}
	return []row{{Key: k, Data: from(in.file)}}, nil
}

func (in *input) Close() error { in.open.Add(-1); return in.fail }

// TestStream: files are put in order whatever their spans say of them, each
// repair counted; what cannot be leaves no run, and no file open.
func TestStream(t *testing.T) {
	many := make([]string, maxMerge+1)
	wide := make([]string, len(many))
	for i := range many {
		many[i], wide[i] = fmt.Sprintf("a%03d z%03d", i, i), "az"
	}
	const unread = -1
	for name, c := range map[string]struct {
		files []string // the keys of each
		spans []string // a first and a last key each; nil: not known
		want  string   // key:file, in order; one for a run
		stats StreamStats
		err   string
	}{
		"apart":                     {files: []string{"c d", "a b"}, spans: []string{"cd", "ab"}, want: "a:1 b:1 | c:0 d:0", stats: StreamStats{Files: 2, Runs: 2}},
		"apart, not known":          {files: []string{"c d", "a b"}, want: "a:1 b:1 | c:0 d:0", stats: StreamStats{Files: 2, Runs: 2, FooterOverlaps: unread}},
		"overlapping":               {files: []string{"a c e", "b c d", "x"}, spans: []string{"ae", "bd", "xx"}, want: "a:0 b:1 c:0 c:1 d:1 e:0 | x:2", stats: StreamStats{Files: 3, Runs: 2, Clusters: 1, MergedRuns: 2, FooterOverlaps: 2}},
		"overlapping, not known":    {files: []string{"a c e", "b c d", "x"}, want: "a:0 b:1 c:0 c:1 d:1 e:0 | x:2", stats: StreamStats{Files: 3, Runs: 2, Clusters: 1, MergedRuns: 2, FooterOverlaps: unread}},
		"overlapping in pairs":      {files: []string{"a c", "x", "b", "y"}, spans: []string{"ac", "xy", "bb", "yy"}, want: "a:0 b:2 c:0 | x:1 y:3", stats: StreamStats{Files: 4, Runs: 2, Clusters: 2, MergedRuns: 4, FooterOverlaps: 4}},
		"spans that are wrong":      {files: []string{"a c", "b d", "e g", "f h"}, spans: []string{"ac", "bd", "ee", "ff"}, want: "a:0 b:1 c:0 d:1 | e:2 f:3 g:2 h:3", stats: StreamStats{Files: 4, Runs: 2, Clusters: 2, MergedRuns: 4, FooterOverlaps: 2}},
		"wrong after a merge":       {files: []string{"a c", "b d", "d e"}, spans: []string{"ac", "bd", "ee"}, want: "a:0 b:1 c:0 d:1 d:2 e:2", stats: StreamStats{Files: 3, Runs: 1, Clusters: 2, MergedRuns: 5, FooterOverlaps: 2}},
		"spans wider than kept":     {files: []string{" a ", "  b", " "}, spans: []string{"az", "az", "az"}, want: "a:0 b:1", stats: StreamStats{Files: 3, Runs: 1, Clusters: 1, MergedRuns: 3, FooterOverlaps: 3}},
		"one not sorted":            {files: []string{"b a", "c"}, want: "a:0 b:0 | c:1", stats: StreamStats{Files: 2, Runs: 2, SortedInMemory: 1, FooterOverlaps: unread}},
		"one of several, unsorted":  {files: []string{"a e", "d b", "c f"}, spans: []string{"ae", "bd", "cf"}, want: "a:0 b:1 c:2 d:1 e:0 f:2", stats: StreamStats{Files: 3, Runs: 1, SortedInMemory: 3, Clusters: 1, MergedRuns: 3, FooterOverlaps: 3}},
		"two not sorted, not known": {files: []string{"e a", "d b", "c f"}, want: "a:0 b:1 c:2 d:1 e:0 f:2", stats: StreamStats{Files: 3, Runs: 1, SortedInMemory: 3, Clusters: 1, MergedRuns: 3, FooterOverlaps: unread}},
		"too many":                  {files: many, err: "103 files overlap one another (at most 102 are merged)"},
		"too many, known":           {files: many, spans: wide, err: "statistics show 103 files overlapping", stats: StreamStats{Files: 103, FooterOverlaps: 103}},
		"all not sorted":            {files: []string{"b a", "d c", "f e", "h g"}, spans: []string{"ah", "ah", "ah", "ah"}, want: "a:0 b:0 c:1 d:1 e:2 f:2 g:3 h:3", stats: StreamStats{Files: 4, Runs: 1, SortedInMemory: 4, Clusters: 1, MergedRuns: 4, FooterOverlaps: 4}},
		"a failure to close":        {files: []string{"a @"}, err: "f0: the disk is on fire"},
		"a failure":                 {files: []string{"a c", "b !", "d"}, spans: []string{"ac", "bb", "dd"}, err: "f0 and 1 files merged with it: the disk is on fire"},
	} {
		t.Run(name, func(t *testing.T) {
			var open atomic.Int64
			times := make([]atomic.Int64, len(c.files))
			fetch, copies := remote(t, c.files)
			files := Files[from]{Files: copies, Workers: 2, From: fetch, Open: func(_ context.Context, i int) (Input[from], error) {
				if open.Add(1) > maxMerge {
					t.Error("too many files open")
				}
				if times[i].Add(1) > 4 { // merged, then sorted; alone, then with those it overlaps
					t.Errorf("file %d read %d times", i, times[i].Load())
				}
				b, err := os.ReadFile(copies[i].Path)
				return &input{file: i, keys: strings.Split(string(b), " "), open: &open}, err
			}}
			for _, s := range c.spans {
				files.Footers = append(files.Footers, Footer{Min: s[:1], Max: s[1:], Known: true})
			}
			e := newEncoder(t)
			runs, st, err := e.byStream(context.Background(), files)
			if n := open.Load(); n != 0 {
				t.Errorf("%d files left open", n)
			}
			for _, f := range copies {
				if f.Path != "" {
					t.Errorf("%s: its copy is left at %s", f.Key, f.Path)
				}
			}
			if c.err != "" {
				if c.stats != (StreamStats{}) && *st != c.stats {
					t.Errorf("%+v, want %+v", *st, c.stats)
				}
				var fb *importer.FallbackError
				if err == nil || !strings.Contains(err.Error(), c.err) || errors.As(err, &fb) != strings.HasPrefix(name, "too many") {
					t.Errorf("%v, want %q", err, c.err)
				}
				if left, err := os.ReadDir(e.Out.Dir); err != nil || len(left) != 0 {
					t.Errorf("left behind: %v, %v", left, err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if *st != c.stats {
				t.Errorf("%+v, want %+v", *st, c.stats)
			}
			if left, err := os.ReadDir(e.Out.Dir); err != nil || len(left) != len(runs) {
				t.Errorf("%d runs, in %v (%v)", len(runs), left, err)
			}
			if got := readRuns(t, runs); got != c.want {
				t.Errorf("%s, want %s", got, c.want)
			}
		})
	}
}

// remote is a Fetcher of files of the contents given, and the files.
func remote(t *testing.T, contents []string) (*importer.Fetcher, []importer.File) {
	t.Helper()
	bucket, files := importertest.Bucket{}, make([]importer.File, len(contents))
	for i, c := range contents {
		files[i].Key = fmt.Sprintf("f%d", i)
		bucket[files[i].Key] = []byte(c)
	}
	f, err := importer.NewFetcher("gs://reports", bucket, files, t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	return f, files
}

// gate is a bucket whose opens are counted, and held until it is opened.
type gate struct {
	importertest.Bucket
	opens atomic.Int64
	open  chan struct{}
}

func (g *gate) Open(ctx context.Context, name string) (objfile.Object, error) {
	g.opens.Add(1)
	<-g.open
	return g.Bucket.Open(ctx, name)
}

// TestCopiesMerged: files to merge are copied at once.
func TestCopiesMerged(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		g := &gate{Bucket: importertest.Bucket{"f0": []byte("a c"), "f1": []byte("b d")}, open: make(chan struct{})}
		copies := []importer.File{{Key: "f0"}, {Key: "f1"}}
		fetch, err := importer.NewFetcher("gs://reports", g, copies, t.TempDir())
		if err != nil {
			t.Fatal(err)
		}
		var open atomic.Int64
		files := Files[from]{Files: copies, Workers: 1, From: fetch, Open: func(_ context.Context, i int) (Input[from], error) {
			b, err := os.ReadFile(copies[i].Path)
			open.Add(1)
			return &input{file: i, keys: strings.Split(string(b), " "), open: &open}, err
		}, Footers: []Footer{{Min: "a", Max: "c", Known: true}, {Min: "b", Max: "d", Known: true}}}
		go func() {
			synctest.Wait()
			if n := g.opens.Load(); n != 2 {
				t.Errorf("%d files copied at once, want 2", n)
			}
			close(g.open)
		}()
		runs, _, err := newEncoder(t).byStream(t.Context(), files)
		if err != nil {
			t.Fatal(err)
		}
		if got := readRuns(t, runs); got != "a:0 b:1 c:0 d:1" {
			t.Error(got)
		}
	})
}

// TestCopies: of files that do not overlap, only those read are on disk.
func TestCopies(t *testing.T) {
	contents := make([]string, 20)
	for i := range contents {
		contents[i] = string(rune('a' + i))
	}
	fetch, copies := remote(t, contents)
	var open atomic.Int64
	files := Files[from]{Files: copies, Workers: 2, From: fetch, Open: func(_ context.Context, i int) (Input[from], error) {
		left, err := os.ReadDir(filepath.Dir(copies[i].Path))
		if len(left) > 2 {
			t.Errorf("%d copies, two files read at once", len(left))
		}
		open.Add(1)
		return &input{file: i, keys: contents[i : i+1], open: &open}, err
	}}
	runs, _, err := newEncoder(t).byStream(t.Context(), files)
	if err != nil || len(runs) != len(contents) {
		t.Errorf("%d runs, %v; want 20", len(runs), err)
	}
	files.Open = func(context.Context, int) (Input[from], error) { return nil, errRead }
	if _, _, err := newEncoder(t).byStream(t.Context(), files); !errors.Is(err, errRead) {
		t.Error(err)
	}
	for _, f := range copies {
		if f.Path != "" {
			t.Errorf("%s could not be read: its copy is left", f.Key)
		}
	}
}

// readRuns are the runs' rows as they were written.
func readRuns(t *testing.T, runs []*Run) string {
	t.Helper()
	var out []string
	for _, r := range runs {
		var rows []string
		for _, p := range r.Parts {
			rd, err := OpenParquet(p.Path, func(leaf parquet.LeafColumn) (Setter[row], error) {
				if leaf.ColumnIndex == 0 {
					return func(r *row, v parquet.Value, ar *Arena) error { r.Key = ar.Str(v.ByteArray()); return nil }, nil
				}
				return func(r *row, v parquet.Value, _ *Arena) error { r.Data = from(v.Int64()); return nil }, nil
			}, func(r *row) (*row, error) { return r, nil })
			if err != nil {
				t.Fatal(err)
			}
			for {
				b, err := rd.Read()
				if errors.Is(err, io.EOF) {
					break
				}
				if err != nil {
					t.Fatal(err)
				}
				for _, r := range b {
					rows = append(rows, fmt.Sprintf("%s:%d", r.Key, r.Data))
				}
			}
			if err := rd.Close(); err != nil {
				t.Fatal(err)
			}
		}
		out = append(out, strings.Join(rows, " "))
	}
	return strings.Join(out, " | ")
}

// held is an input each of whose reads waits to be let go.
type held struct {
	input
	hold func()
}

func (h *held) Read() ([]row, error) { h.hold(); return h.input.Read() }

// TestReadsBounded: Workers files are opened or read at once, whether merged,
// alone or again to be sorted; and as many of one merge.
func TestReadsBounded(t *testing.T) {
	const abc = "a a a b b b c c c"
	for name, tc := range map[string]struct {
		keys         []string
		runs, sorted int
	}{
		// The merge starts when d ends, while the last file is read, and then
		// read again.
		"every way": {[]string{abc, abc, abc, "d", "f g h i e"}, 3, 1},
		"one merge": {[]string{abc, abc, abc}, 1, 0},
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				var open, opens, reads atomic.Int64
				letGo := make(chan struct{})
				hold := func(n *atomic.Int64) { n.Add(1); <-letGo }
				files := Files[from]{Files: make([]importer.File, len(tc.keys)), Workers: 2, Open: func(_ context.Context, i int) (Input[from], error) {
					hold(&opens)
					open.Add(1)
					return &held{input{file: i, keys: strings.Fields(tc.keys[i]), open: &open}, func() { hold(&reads) }}, nil
				}, Footers: []Footer{
					{Min: "a", Max: "c", Known: true}, {Min: "a", Max: "c", Known: true}, {Min: "a", Max: "c", Known: true},
					{Min: "d", Max: "d", Known: true}, {Min: "e", Max: "i", Known: true},
				}[:len(tc.keys)]}
				var st *StreamStats
				var err error
				e := newEncoder(t)
				go func() { _, st, err = e.byStream(t.Context(), files) }()
				// Until nothing waits, let all go that wait once no more can come.
				var most, mostReads int64
				for synctest.Wait(); opens.Load()+reads.Load() > 0; synctest.Wait() {
					r := reads.Swap(0)
					n := opens.Swap(0) + r
					most, mostReads = max(most, n), max(mostReads, r)
					for range n {
						letGo <- struct{}{}
					}
				}
				if err != nil || st == nil || st.Runs != tc.runs || st.SortedInMemory != tc.sorted || most != 2 || mostReads != 2 {
					t.Errorf("%+v, %d files opened or read at once, %d read, %v; want %d runs, 2 and 2", st, most, mostReads, err, tc.runs)
				}
			})
		})
	}
}

// TestStreamCanceled: a conversion canceled while every file is being read
// stops with its cause before it reads on, though the reads have kept no
// row, and closes its files; one file read alone, and two merged.
func TestStreamCanceled(t *testing.T) {
	for n := 1; n <= 2; n++ {
		t.Run(fmt.Sprintf("%d files", n), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				cause := errors.New("stop")
				ctx, cancel := context.WithCancelCause(t.Context())
				var open, reads atomic.Int64
				letGo := make(chan struct{})
				files := Files[from]{Files: []importer.File{{Key: "f0"}, {Key: "f1"}}[:n], Workers: 2, Open: func(_ context.Context, i int) (Input[from], error) {
					open.Add(1)
					return &held{input{file: i, keys: []string{"", "!"}, open: &open}, func() { reads.Add(1); <-letGo }}, nil
				}, Footers: []Footer{{Min: "a", Max: "b", Known: true}, {Min: "a", Max: "b", Known: true}}[:n]}
				var err error
				e := newEncoder(t)
				go func() { _, _, err = e.byStream(ctx, files) }()
				synctest.Wait()
				if got := reads.Load(); got != int64(n) {
					t.Errorf("%d reads held, want %d", got, n)
				}
				cancel(cause)
				synctest.Wait()
				close(letGo)
				synctest.Wait()
				if !errors.Is(err, cause) || open.Load() != 0 || reads.Load() != int64(n) {
					t.Errorf("%v, %d open, read %d times; want %v, 0 and %d", err, open.Load(), reads.Load(), cause, n)
				}
			})
		})
	}
}

// TestSortBounded: rows out of order past what is sorted in memory, by their
// number or their bytes, end the stream path, and no more of them are read.
func TestSortBounded(t *testing.T) {
	var open atomic.Int64
	for name, c := range map[string]struct {
		file func() Input[from]
		heap int64 // of each row
		want string
	}{
		"rows":  {func() Input[from] { return &descending{rows: make([]row, 1<<20)} }, 0, "f0: rows out of order, more than the 5000000 sorted in memory"},
		"bytes": {func() Input[from] { return &input{keys: []string{"b", "a", "c", "!"}, open: &open} }, DuckBudget / 3, "f0: rows out of order, more than the 4 GiB sorted in memory"},
	} {
		t.Run(name, func(t *testing.T) {
			s := fromSchema
			s.Heap = func(*from) int64 { return c.heap }
			e := newEncoder(t)
			e.Schema = &s
			_, _, err := e.byStream(t.Context(), Files[from]{Files: []importer.File{{Key: "f0"}}, Workers: 1, Open: func(context.Context, int) (Input[from], error) {
				return c.file(), nil
			}})
			var fb *importer.FallbackError
			if !errors.As(err, &fb) || fb.Reason != c.want {
				t.Errorf("%v, want %q", err, c.want)
			}
		})
	}
}

// descending is a file of the keys b, a, a..., past repairRows, that then
// cannot be read.
type descending struct {
	rows []row
	read int
}

func (d *descending) Read() ([]row, error) {
	for i := range d.rows {
		d.rows[i].Key = "a"
	}
	if d.read == 0 {
		d.rows[0].Key = "b"
	}
	if d.read++; d.read > 8 {
		return nil, errRead
	}
	return d.rows, nil
}

func (d *descending) Close() error { return nil }

// TestOverlapping: runs sorted by first key group where one starts at or
// before the furthest last key before it (touching included, a long run
// holding later ones in its group); a run alone is no group.
func TestOverlapping(t *testing.T) {
	for _, c := range []struct {
		runs []string // a first and a last key each
		want [][]int
	}{
		{nil, nil},
		{[]string{"ab", "cd"}, nil},
		{[]string{"ac", "cd"}, [][]int{{0, 1}}},                // touching: they share c
		{[]string{"ay", "bc", "de", "zz"}, [][]int{{0, 1, 2}}}, // a's y holds the group open
		{[]string{"ab", "ac", "de", "ef"}, [][]int{{0, 1}, {2, 3}}},
	} {
		var runs []*Run
		for _, r := range c.runs {
			runs = append(runs, &Run{Min: r[:1], Max: r[1:]})
		}
		if got := overlapping(runs); fmt.Sprint(got) != fmt.Sprint(c.want) {
			t.Errorf("%v: %v, want %v", c.runs, got, c.want)
		}
	}
}
