// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package command

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/varveio/swath/internal/dataset"
	"github.com/varveio/swath/internal/filter"
	"github.com/varveio/swath/internal/inventory"
	"github.com/varveio/swath/internal/journal"
	"github.com/varveio/swath/internal/source/keyrange/keyrangetest"
	"github.com/varveio/swath/internal/source/s3/s3test"
)

// TestFiltersThroughTheCommand: the filters drop rows before the order
// stage; repeated includes add up and an exclude vetoes; the manifest's
// coverage.filters names them, the report counts the dropped rows, includes sharing a
// literal prefix narrow the listed prefix (the report says whether and
// why not), and a resume keeps the filters (they are part of the
// identity: another value is not accepted), a relative time as the time
// the run recorded.
func TestFiltersThroughTheCommand(t *testing.T) {
	src, keys := textBucket(t, 3000)
	var want []string
	for _, k := range keys {
		if (strings.HasPrefix(k, "d01/") || strings.HasPrefix(k, "d02/")) && !strings.Contains(k, "/sub1/") {
			want = append(want, k)
		}
	}
	if len(want) == 0 {
		t.Fatal("no keys to keep")
	}
	var out bytes.Buffer
	args := append(src, "--include", "d01/**", "--include-regex", "^d02/", "--exclude", "*/sub1/*", "--format", "tsv")
	if err := run(context.Background(), args, &out, false); err != nil {
		t.Fatal(err)
	}
	var got []string
	for _, l := range strings.Split(strings.TrimSpace(out.String()), "\n")[1:] {
		got = append(got, strings.SplitN(l, "\t", 2)[0])
	}
	if !slices.Equal(got, want) {
		t.Fatalf("%d rows, want %d", len(got), len(want))
	}
	dir := filepath.Join(t.TempDir(), "ds")
	report := filepath.Join(t.TempDir(), "r.json")
	if err := run(context.Background(), append(src, "-o", dir, "--exclude-regex", "sub1", "--min-size", "1", "--report", report), io.Discard, false); err != nil {
		t.Fatal(err)
	}
	var m dataset.Manifest
	readJSON(t, filepath.Join(dir, dataset.ManifestName), &m)
	if got := filter.Texts(m.Coverage.Filters); !slices.Equal(got, []string{"exclude_regex=sub1", "min_size=1"}) {
		t.Fatalf("coverage.filters %q", m.Coverage.Filters)
	}
	type rep struct {
		Output struct {
			RowsEmitted  int64 `json:"rows_emitted"`
			RowsFiltered int64 `json:"rows_filtered"`
		}
		Invocation struct {
			Source, Narrowing string
			Argv              []string
		}
	}
	var r rep
	readJSON(t, report, &r)
	if r.Output.RowsEmitted+r.Output.RowsFiltered != int64(len(keys)) || r.Output.RowsFiltered == 0 || r.Invocation.Narrowing != "" {
		t.Fatalf("rows %+v of %d", r, len(keys))
	}
	r0 := r.Output.RowsEmitted
	for _, tc := range []struct {
		include        []string
		source, reason string
	}{
		{[]string{"--include-regex", "^d01/", "--include", "d01/sub2/*"}, "s3://bkt/d01/", filter.Narrowed},
		{[]string{"--include", "d01/*/*", "--include", "*.x"}, "s3://bkt", filter.NarrowUnanchored},
		{[]string{"--include", "d01/*", "--include", "e/*"}, "s3://bkt", filter.NarrowNoLonger},
		{[]string{"--include", "**/x"}, "s3://bkt", filter.NarrowNoLonger},
	} {
		r = rep{}
		if err := runCount(context.Background(), append(append(src, "--report", report), tc.include...), io.Discard); err != nil {
			t.Fatal(err)
		}
		readJSON(t, report, &r)
		if r.Invocation.Source != tc.source || r.Invocation.Narrowing != tc.reason {
			t.Fatalf("%v: %+v", tc.include, r.Invocation)
		}
	}
	var u usageError
	if err := dispatch(context.Background(), []string{"resume", dir, "--exclude", "x"}, io.Discard); !errors.As(err, &u) {
		t.Fatalf("a filter given to resume: %v", err)
	}
	// An interrupted filtered run resumes with its filters: the same rows,
	// and the relative time as the run recorded it.
	crashed := filepath.Join(t.TempDir(), "ds")
	before := time.Now().Add(-100000 * 24 * time.Hour).Truncate(time.Second)
	crashRun(t, append(src, "-o", crashed, "--exclude-regex", "sub1", "--min-size", "1", "--modified-since", "100000d", "--part-size", "4KiB", "--part-interval", "0", "--workers", "2"), 2)
	st, err := journal.Read(crashed)
	if err != nil {
		t.Fatal(err)
	}
	var since string
	for _, a := range st.Header.Argv {
		if v, ok := strings.CutPrefix(a, "--modified-since="); ok {
			since = v
		}
	}
	if at, err := time.Parse(time.RFC3339, since); err != nil || at.Before(before) || at.After(before.Add(time.Minute)) {
		t.Fatalf("recorded --modified-since %q (%v), want about %v", since, err, before)
	}
	if err := dispatch(context.Background(), []string{"resume", crashed}, io.Discard); err != nil {
		t.Fatal(err)
	}
	var m2 dataset.Manifest
	readJSON(t, filepath.Join(crashed, dataset.ManifestName), &m2)
	var rows int64
	for _, p := range m2.Parts {
		rows += p.Rows
	}
	sinceAt, _ := time.Parse(time.RFC3339, since)
	wantFilters := append(filter.Texts(m.Coverage.Filters), "modified_since="+sinceAt.UTC().Format("2006-01-02T15:04:05.000000Z"))
	if rows != r0 || !slices.Equal(filter.Texts(m2.Coverage.Filters), wantFilters) {
		t.Fatalf("resumed: %d rows (want %d), filters %q", rows, r0, m2.Coverage.Filters)
	}
}

// TestFilterRefusals: a malformed or empty pattern, and a filter on a
// column the source does not read, are usage errors before the run (the
// latter: sizes and times at a local tree's names tier, storage classes on
// a local tree; at the stat tier they run).
func TestFilterRefusals(t *testing.T) {
	root := t.TempDir()
	if err := os.WriteFile(filepath.Join(root, "f"), []byte("x"), 0o644); err != nil {
		t.Fatal(err)
	}
	var u usageError
	for _, f := range [][]string{{"--metadata", "names", "--min-size", "1"}, {"--metadata", "names", "--max-size", "1M"},
		{"--metadata", "names", "--modified-since", "7d"}, {"--metadata", "names", "--modified-until", "2026-01-01"}, {"--storage-class", "STANDARD"},
		{"--include", "a**b"}, {"--include", `\.parquet$`}, {"--exclude", "^tmp/"}, {"--exclude", ""}, {"--include", "{a,{b}}"}, {"--include-regex", "(a)\\1"}} {
		if err := runDu(context.Background(), append([]string{root, "--no-stats"}, f...), io.Discard); !errors.As(err, &u) {
			t.Errorf("%v: %v", f, err)
		}
	}
	var out bytes.Buffer
	if err := runDu(context.Background(), []string{root, "--no-stats", "--format", "tsv", "--min-size", "1", "--include", "f"}, &out); err != nil || !strings.Contains(out.String(), "\t1\t") {
		t.Fatalf("%v %q", err, out.String())
	}
}

// TestMultiPrefixThroughTheCommand: includes under several folders of a
// store that lists their shared prefix run as one listing of it, after one
// small request; on a store that refuses it, each folder is listed on its
// own, with the same rows. A refused folder fails the run by name, a resume
// asks the shared prefix again, and the listings that cannot list folders
// apart say how the includes narrowed them.
func TestMultiPrefixThroughTheCommand(t *testing.T) {
	s3test.NoCredentials(t)
	keys := []string{"raw/2025/"} // a folder's marker; nothing is under raw/2026/
	for i := range 120 {
		keys = append(keys, fmt.Sprintf("raw/2025/s%d/obj-%04d", i%3, i), fmt.Sprintf("raw/2027/s%d/obj-%04d", i%3, i),
			fmt.Sprintf("raw/2024/ignored-%03d", i), fmt.Sprintf("raw/20255/gap-%03d", i), fmt.Sprintf("raw/2025/skip/drop-%d", i))
	}
	store := s3test.Handler(s3test.Backend(t, keys)) // one, for one last_modified per object
	var mu sync.Mutex
	var probes []string // the prefixes asked for whole, for one key: a listing's own requests start after a key
	open := s3test.Serve(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if q := r.URL.Query(); q.Get("max-keys") == "1" && !q.Has("start-after") {
			mu.Lock()
			probes = append(probes, q.Get("prefix"))
			mu.Unlock()
		}
		store.ServeHTTP(w, r)
	}))
	folders := []string{"raw/2025/", "raw/2026/", "raw/2027/"}
	policy := keyrangetest.NewRestricted(folders...)
	restricted := s3test.Serve(t, policy.Handler(store))
	// refusedOnce: the shared prefix, and it alone, was refused since the
	// last call.
	stderr := captureStderr(t)
	refusedOnce := func(t *testing.T) {
		t.Helper()
		if refused := policy.Refused(); !slices.Equal(refused, []string{"raw/202"}) {
			t.Errorf("refused %q, want raw/202 once", refused)
		}
	}
	filters := []string{"include=raw/2025/", "include=raw/2025/**", "include=raw/2026/**", "include=raw/2027/**", "exclude=**/skip/*"}
	args := func(endpoint string, more ...string) []string {
		a := []string{"s3://bkt", "--endpoint-url", endpoint, "--anonymous"}
		for _, f := range filters {
			name, value, _ := strings.Cut(f, "=")
			a = append(a, "--"+name, value)
		}
		return append(a, more...)
	}
	rows := func(t *testing.T, args []string) string {
		t.Helper()
		var out bytes.Buffer
		if err := run(context.Background(), append(args, "--format", "tsv"), &out, true); err != nil {
			t.Fatal(err)
		}
		return out.String()
	}
	readReport := func(t *testing.T, path string) (r inventory.Report, counters map[string]json.RawMessage) {
		t.Helper()
		readJSON(t, path, &r)
		var c struct {
			Diagnostics struct {
				Source struct {
					Stats struct {
						Counters struct{ Values map[string]json.RawMessage }
					}
				}
			}
		}
		readJSON(t, path, &c)
		return r, c.Diagnostics.Source.Stats.Counters.Values
	}
	// parts: the dataset's options, in parts of so many rows.
	parts := func(dir, rows string) []string {
		return []string{"-o", dir, "--part-size", "4KiB", "--part-interval", "0", "--part-max-rows", rows}
	}

	want := rows(t, args(open, "--sequential"))
	var wantKeys []string
	for _, l := range strings.Split(strings.TrimSpace(want), "\n")[1:] {
		wantKeys = append(wantKeys, strings.SplitN(l, "\t", 2)[0])
	}
	if len(wantKeys) != 241 || wantKeys[0] != "raw/2025/" || wantKeys[121] != "raw/2027/s0/obj-0000" || strings.Contains(want, "/skip/") {
		t.Fatalf("the sequential listing has %d rows: %q", len(wantKeys), wantKeys)
	}

	t.Run("ordinary bucket", func(t *testing.T) {
		probed := func(prefix string) (n int) {
			mu.Lock()
			defer mu.Unlock()
			for _, p := range probes {
				if p == prefix {
					n++
				}
			}
			return n
		}
		rows(t, []string{"s3://bkt", "--endpoint-url", open, "--anonymous", "--include", "raw/2025/**"})
		if n := probed("raw/2025/"); n != 0 {
			t.Errorf("%d requests ask whether the one folder is listed, want 0", n)
		}
		path := filepath.Join(t.TempDir(), "report.json")
		if got := rows(t, args(open, "--report", path)); got != want {
			t.Error("the rows differ from the sequential listing's")
		}
		if n := probed("raw/202"); n != 1 {
			t.Errorf("%d requests ask whether raw/202 is listed, want 1", n)
		}
		r, counters := readReport(t, path)
		if inv := r.Invocation; inv.Source != "s3://bkt/raw/202" || inv.Narrowing != filter.Narrowed || inv.NarrowedPrefixes != nil {
			t.Errorf("invocation %+v", inv)
		}
		if _, split := counters["narrowed.prefixes"]; split || string(counters["narrowed.probes"]) != "1" {
			t.Errorf("counters %s, want narrowed.probes without narrowed.prefixes", counters["narrowed.probes"])
		}
	})

	t.Run("refused shared prefix", func(t *testing.T) {
		stderr.Reset()
		if got := rows(t, args(restricted)); got != want {
			t.Error("the rows differ from the sequential listing's")
		}
		refusedOnce(t)
		if want := "swath: warning: no key starts with \"raw/2026/\"\n"; stderr.String() != want {
			t.Errorf("stderr %q, want %q", stderr, want)
		}
	})

	t.Run("folders with no keys", func(t *testing.T) {
		stderr.Reset()
		rows(t, []string{"s3://bkt", "--endpoint-url", s3test.Serve(t, keyrangetest.NewRestricted("none/a/", "none/b/", "none/c/", "none/d/").Handler(store)), "--anonymous",
			"--include", "none/a/**", "--include", "none/b/**", "--include", "none/c/**", "--include", "none/d/**"})
		if want := "swath: warning: no key starts with \"none/a/\", \"none/b/\", \"none/c/\", nor with 1 other\n"; stderr.String() != want {
			t.Errorf("stderr %q, want %q", stderr, want)
		}
	})

	t.Run("dataset, and a run seeded from it", func(t *testing.T) {
		dir, path := filepath.Join(t.TempDir(), "ds"), filepath.Join(t.TempDir(), "report.json")
		if err := run(context.Background(), args(restricted, append(parts(dir, "50"), "--report", path)...), io.Discard, true); err != nil {
			t.Fatal(err)
		}
		refusedOnce(t)
		var m dataset.Manifest
		readJSON(t, filepath.Join(dir, dataset.ManifestName), &m)
		if m.Source.URI != "s3://bkt/raw/202" || m.Scope.Prefix != "raw/202" || !slices.Equal(filter.Texts(m.Coverage.Filters), filters) {
			t.Errorf("manifest source %q, scope %+v, filters %q", m.Source.URI, m.Scope, filter.Texts(m.Coverage.Filters))
		}
		r, counters := readReport(t, path)
		if inv := r.Invocation; inv.Source != "s3://bkt/raw/202" || inv.Narrowing != filter.NarrowPrefixes || !slices.Equal(inv.NarrowedPrefixes, folders) {
			t.Errorf("invocation %+v", inv)
		}
		if string(counters["narrowed.probes"]) != "1" || string(counters["narrowed.prefixes"]) != "3" {
			t.Errorf("counters %s", counters)
		}
		if got := r.Output.EmptyPrefixes; !slices.Equal(got, []string{"raw/2026/"}) {
			t.Errorf("empty prefixes %q, want raw/2026/", got)
		}
		stderr.Reset()
		if got := rows(t, args(restricted, "--seed-from", dir, "--report", path)); got != want {
			t.Error("--seed-from: the rows differ from the sequential listing's")
		}
		if want := "--seed-from " + dir + " is not used: the store refuses to list s3://bkt/raw/202,"; !strings.Contains(stderr.String(), want) {
			t.Errorf("stderr %q, want %q", stderr, want)
		}
		if r, _ := readReport(t, path); r.Invocation.Prior != nil {
			t.Errorf("the report claims the prior %+v", r.Invocation.Prior)
		}
		refusedOnce(t)
	})

	for _, c := range []struct{ name, rows, last string }{
		{"resume inside a folder", "50", wantKeys[49]},
		{"resume at a folder's end", "121", wantKeys[120]}, // before raw/2026/, which holds nothing
	} {
		t.Run(c.name, func(t *testing.T) {
			dir := filepath.Join(t.TempDir(), "ds")
			crashRun(t, args(restricted, parts(dir, c.rows)...), 1)
			refusedOnce(t)
			if st, err := journal.Read(dir); err != nil || st.Last() == nil || string(st.Last().Part.MaxKey) != c.last {
				t.Fatalf("journal %+v (%v), want its last key %q", st, err, c.last)
			}
			if err := dispatch(context.Background(), []string{"resume", dir}, io.Discard); err != nil {
				t.Fatal(err)
			}
			refusedOnce(t)
			if got := datasetKeys(t, dir); !slices.Equal(got, wantKeys) {
				t.Errorf("%d keys, want %d", len(got), len(wantKeys))
			}
		})
	}

	t.Run("a refused folder", func(t *testing.T) {
		endpoint := s3test.Serve(t, keyrangetest.NewRestricted(folders[:2]...).Handler(store))
		dir, path := filepath.Join(t.TempDir(), "ds"), filepath.Join(t.TempDir(), "report.json")
		err := run(context.Background(), args(endpoint, "-o", dir, "--report", path), io.Discard, false)
		if err == nil || !strings.Contains(err.Error(), "raw/2027/") {
			t.Errorf("error %v, want one naming raw/2027/", err)
		}
		if _, err := os.Stat(filepath.Join(dir, dataset.ManifestName)); !errors.Is(err, os.ErrNotExist) {
			t.Errorf("the failed run committed a manifest: %v", err)
		}
		if r, _ := readReport(t, path); r.Outcome.Complete {
			t.Error("the failed run reports a complete listing")
		}
	})

	// Credentials good for no folder: the first refusal stops the run, each
	// worker, and the drain, which lists beside them, having asked for one
	// folder at most.
	t.Run("every folder refused", func(t *testing.T) {
		const workers = 2
		none := keyrangetest.NewRestricted()
		a := []string{"s3://bkt", "--endpoint-url", s3test.Serve(t, none.Handler(store)), "--anonymous", "--workers", strconv.Itoa(workers), "--format", "tsv"}
		for i := range 100 {
			a = append(a, "--include", fmt.Sprintf("raw/%03d/**", i))
		}
		if err := run(context.Background(), a, io.Discard, false); err == nil || !strings.Contains(err.Error(), "(prefix \"raw/0") {
			t.Errorf("error %v, want one naming a folder", err)
		}
		refused := none.Refused()
		if n := len(refused); refused[0] != "raw/0" || n < 2 || n > 1+workers+1 {
			t.Errorf("refused %q, want the shared prefix, then at most %d folders", refused, workers+1)
		}
	})

	// A probe that fails otherwise fails the run, whose report keeps what a
	// resume retained and whose trace is whole.
	t.Run("failed probe", func(t *testing.T) {
		var fail atomic.Bool
		endpoint := s3test.Serve(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if fail.Load() {
				w.WriteHeader(http.StatusUnauthorized)
				_, _ = w.Write([]byte(`<Error><Code>InvalidAccessKeyId</Code><Message>bad key</Message></Error>`))
				return
			}
			store.ServeHTTP(w, r)
		}))
		dir, path := filepath.Join(t.TempDir(), "ds"), filepath.Join(t.TempDir(), "report.json")
		crashRun(t, args(endpoint, parts(dir, "50")...), 1)
		fail.Store(true)
		if err := dispatch(context.Background(), []string{"resume", dir, "--report", path}, io.Discard); err == nil {
			t.Error("the resume succeeded")
		}
		if r, _ := readReport(t, path); r.Output.PartsRetained != 1 || r.Output.RowsRetained != 50 || r.Output.RowsDurable != 50 {
			t.Errorf("output %+v, want one part of 50 rows retained and durable", r.Output)
		}
		trace := filepath.Join(t.TempDir(), "trace.jsonl")
		if err := run(context.Background(), args(endpoint, "--format", "tsv", "--trace", trace), io.Discard, true); err == nil {
			t.Error("the traced run succeeded")
		}
		b, err := os.ReadFile(trace)
		if err != nil {
			t.Fatal(err)
		}
		lines := strings.Split(strings.TrimSpace(string(b)), "\n")
		if !strings.Contains(lines[0], `"event":"run_start"`) || !strings.Contains(lines[len(lines)-1], `"event":"run_end"`) {
			t.Errorf("trace %s", b)
		}
	})

	local := t.TempDir()
	for _, c := range []struct {
		name string
		args []string
		ok   bool
		why  string
		src  string
	}{
		{"sequential", args(restricted, "--sequential"), false, filter.Narrowed, "s3://bkt/raw/202"},
		{"folder walk", args(restricted, "--s3-listing", "tree"), false, filter.Narrowed, "s3://bkt/raw/202"},
		{"local, anchored", append([]string{local}, args("")[4:]...), true, filter.NarrowUnsupported, local},
		{"local, unanchored", []string{local, "--include", "*.gz"}, true, filter.NarrowUnanchored, local},
		{"local, nothing shared", []string{local, "--include", "a/**", "--include", "b/**"}, true, filter.NarrowNoLonger, local},
	} {
		t.Run(c.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "report.json")
			if err := run(context.Background(), append(c.args, "--format", "tsv", "--report", path), io.Discard, true); (err == nil) != c.ok {
				t.Errorf("error %v", err)
			}
			r, _ := readReport(t, path)
			if inv := r.Invocation; inv.Narrowing != c.why || inv.NarrowedPrefixes != nil || inv.Source != c.src {
				t.Errorf("invocation %+v, want narrowing %q of %q", inv, c.why, c.src)
			}
		})
	}
}

// TestStopDuringTheProbe: a run stopped while the store has not answered the
// request for the includes' shared prefix ends as one stopped later does, with
// what stopped it and, for the stall timeout, what the service answered. The
// stop is an interrupt once that request is held, the deadline while it is, or
// the stall timeout of a service that answers only throttles (3 s: a slower
// start would be stuck_no_rows, as in TestEndlessEmptyPagesAreStuck).
func TestStopDuringTheProbe(t *testing.T) {
	s3test.NoCredentials(t)
	for _, c := range []struct {
		name  string
		flag  []string
		class string
		want  string
	}{
		{"interrupt", nil, inventory.ClassInterrupted, "stopped by interrupt"},
		{"deadline", []string{"--max-duration", "2s"}, inventory.ClassDeadline, "deadline: --max-duration reached"},
		{"stall", []string{"--stall-timeout", "3s"}, inventory.ClassStuck, "stuck: no progress within the stall timeout (stuck_throttle)"},
	} {
		t.Run(c.name, func(t *testing.T) {
			captureStderr(t)
			ctx, cancel := context.WithCancelCause(context.Background())
			defer cancel(nil)
			var asked atomic.Bool
			endpoint := s3test.Serve(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				asked.Store(true)
				switch c.name {
				case "stall":
					w.WriteHeader(http.StatusServiceUnavailable)
					return
				case "interrupt":
					cancel(&signalError{os.Interrupt})
				}
				<-r.Context().Done()
			}))
			report := filepath.Join(t.TempDir(), "report.json")
			err := run(ctx, append([]string{"s3://bkt", "--endpoint-url", endpoint, "--anonymous",
				"--include", "a/1/**", "--include", "a/2/**", "-o", filepath.Join(t.TempDir(), "ds"), "--report", report}, c.flag...), io.Discard, false)
			if err == nil || !strings.HasPrefix(err.Error(), c.want) || !asked.Load() {
				t.Errorf("error %v (the store was asked: %v), want %q", err, asked.Load(), c.want)
			}
			var rep inventory.Report
			readJSON(t, report, &rep)
			if rep.Outcome.Class != c.class {
				t.Errorf("outcome %+v, want class %s", rep.Outcome, c.class)
			}
		})
	}
}
