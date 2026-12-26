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
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/parquet-go/parquet-go"

	"github.com/varveio/swath/internal/dataset"
	"github.com/varveio/swath/internal/filter"
	"github.com/varveio/swath/internal/inventory"
	"github.com/varveio/swath/internal/journal"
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

// TestMultiPrefixThroughTheCommand: an ordinary bucket with several anchored
// includes runs unchanged at the shared prefix; a prefix-restricted S3 bucket
// that refuses the shared prefix with access_denied switches after that one
// refused request to listing the disjoint prefixes independently. Rows match
// an unrestricted single-prefix listing, one refused prefix fails naming it,
// bad credentials fail promptly, resume and --seed-from stay within the
// allowed prefixes, and non-switching modes (sequential, tree, local) report
// why.
func TestMultiPrefixThroughTheCommand(t *testing.T) {
	s3test.NoCredentials(t)
	var keys []string
	for i := range 20 {
		keys = append(keys, fmt.Sprintf("raw/2024/ignored-%03d", i))
		keys = append(keys, fmt.Sprintf("raw/20255/gap-%03d", i))
		keys = append(keys, fmt.Sprintf("raw/2028/after-%03d", i))
	}
	keys = append(keys, "raw/2025/") // exact key equal to prefix
	for sub := range 3 {
		for i := range 40 {
			keys = append(keys, fmt.Sprintf("raw/2025/s%d/obj-%04d", sub, i))
			keys = append(keys, fmt.Sprintf("raw/2027/s%d/obj-%04d", sub, i))
		}
		keys = append(keys, fmt.Sprintf("raw/2025/skip/drop-%d", sub))
	}
	// raw/2026/ has zero keys (empty prefix among several).
	slices.Sort(keys)

	// One shared backend serves both the unrestricted oracle and the
	// prefix-restricted servers so every object's last_modified is identical.
	h := s3test.Handler(s3test.Backend(t, keys))
	serveRestricted := func(t *testing.T, allowed []string) (endpoint string, takeRefused func() []string) {
		t.Helper()
		var mu sync.Mutex
		var bad []string
		guarded := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Query().Get("list-type") == "2" {
				pref := r.URL.Query().Get("prefix")
				ok := false
				for _, a := range allowed {
					if strings.HasPrefix(pref, a) {
						ok = true
						break
					}
				}
				if !ok {
					mu.Lock()
					bad = append(bad, pref)
					mu.Unlock()
					w.Header().Set("Content-Type", "application/xml")
					w.WriteHeader(http.StatusForbidden)
					_, _ = w.Write([]byte(`<?xml version="1.0" encoding="UTF-8"?><Error><Code>AccessDenied</Code><Message>Access Denied</Message></Error>`))
					return
				}
			}
			h.ServeHTTP(w, r)
		})
		return s3test.Serve(t, guarded), func() []string {
			mu.Lock()
			defer mu.Unlock()
			out := slices.Clone(bad)
			bad = nil
			return out
		}
	}

	var openMu sync.Mutex
	var openProbes int
	openEP := s3test.Serve(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query()
		if q.Get("list-type") == "2" && q.Get("max-keys") == "1" && q.Get("start-after") == "" && q.Get("delimiter") == "" && q.Get("continuation-token") == "" {
			openMu.Lock()
			openProbes++
			openMu.Unlock()
		}
		h.ServeHTTP(w, r)
	}))
	takeOpenProbes := func() int {
		openMu.Lock()
		defer openMu.Unlock()
		n := openProbes
		openProbes = 0
		return n
	}
	restrictedEP, takeRefused := serveRestricted(t, []string{"raw/2025/", "raw/2026/", "raw/2027/"})
	// Explicitly include the directory marker "raw/2025/" (raw/2025/** alone
	// matches only keys beneath it) and exclude "**/skip/*" so raw/2025/skip/drop-*
	// is genuinely dropped: raw/2025/ selects exactly 121 rows ("raw/2025/" +
	// 120 objects), raw/2026/ selects 0, raw/2027/ selects 120 (total 241).
	includes := []string{
		"--include", "raw/2025/",
		"--include", "raw/2025/**",
		"--include", "raw/2026/**",
		"--include", "raw/2027/**",
		"--exclude", "**/skip/*",
	}
	wantFilters := []string{
		"include=raw/2025/",
		"include=raw/2025/**",
		"include=raw/2026/**",
		"include=raw/2027/**",
		"exclude=**/skip/*",
	}

	// Oracle: unrestricted server listed sequentially (single shared prefix).
	var oracleOut bytes.Buffer
	oracleArgs := append([]string{"s3://bkt", "--endpoint-url", openEP, "--anonymous", "--sequential", "--format", "tsv"}, includes...)
	if err := run(context.Background(), oracleArgs, &oracleOut, true); err != nil {
		t.Fatalf("oracle run: %v", err)
	}
	var oracleKeys []string
	for _, l := range strings.Split(strings.TrimSpace(oracleOut.String()), "\n")[1:] {
		oracleKeys = append(oracleKeys, strings.SplitN(l, "\t", 2)[0])
	}
	if len(oracleKeys) != 241 {
		t.Fatalf("oracle selected %d keys, want 241", len(oracleKeys))
	}
	if oracleKeys[0] != "raw/2025/" || oracleKeys[120] != "raw/2025/s2/obj-0039" || oracleKeys[121] != "raw/2027/s0/obj-0000" {
		t.Fatalf("unexpected oracle boundaries: [0]=%q [120]=%q [121]=%q", oracleKeys[0], oracleKeys[120], oracleKeys[121])
	}
	for _, k := range oracleKeys {
		if strings.Contains(k, "/skip/") {
			t.Fatalf("oracle kept excluded key %q", k)
		}
	}

	type multiRep struct {
		Invocation struct {
			Source           string   `json:"source"`
			Narrowing        string   `json:"narrowing"`
			NarrowedPrefixes []string `json:"narrowed_prefixes"`
		} `json:"invocation"`
		Output struct {
			PartsRetained int   `json:"parts_retained"`
			RowsRetained  int64 `json:"rows_retained"`
			RowsDurable   int64 `json:"rows_durable"`
		} `json:"output"`
		Outcome struct {
			Complete bool `json:"complete"`
		} `json:"outcome"`
		Diagnostics struct {
			Source struct {
				Stats struct {
					Counters struct {
						Features struct {
							NarrowedPrefixes bool `json:"narrowed_prefixes"`
						} `json:"features"`
						Values map[string]json.RawMessage `json:"values"`
					} `json:"counters"`
				} `json:"stats"`
			} `json:"source"`
		} `json:"diagnostics"`
	}

	// Ordinary (unrestricted) parallel run probes once (max-keys=1) and stays
	// at the shared prefix: reports narrowing=narrowed, no narrowed_prefixes,
	// exact TSV. A run without disjoint prefixes sends zero probes.
	_ = takeOpenProbes()
	if err := run(context.Background(), []string{"s3://bkt", "--endpoint-url", openEP, "--anonymous", "--workers", "4", "--include", "raw/2025/**", "--format", "tsv"}, io.Discard, false); err != nil {
		t.Fatalf("single-include open run: %v", err)
	}
	if n := takeOpenProbes(); n != 0 {
		t.Fatalf("single-include run sent %d max-keys=1 probes, want 0", n)
	}
	openRepPath := filepath.Join(t.TempDir(), "open.json")
	var openOut bytes.Buffer
	if err := run(context.Background(), append([]string{"s3://bkt", "--endpoint-url", openEP, "--anonymous", "--workers", "4", "--format", "tsv", "--report", openRepPath}, includes...), &openOut, false); err != nil {
		t.Fatalf("open parallel run: %v", err)
	}
	if n := takeOpenProbes(); n != 1 {
		t.Fatalf("multi-include open run sent %d max-keys=1 probes, want 1", n)
	}
	if openOut.String() != oracleOut.String() {
		t.Fatalf("open parallel TSV differs from oracle")
	}
	var openRep multiRep
	readJSON(t, openRepPath, &openRep)
	if openRep.Invocation.Source != "s3://bkt/raw/202" || openRep.Invocation.Narrowing != filter.Narrowed || len(openRep.Invocation.NarrowedPrefixes) != 0 {
		t.Fatalf("open invocation: %+v", openRep.Invocation)
	}
	if openRep.Diagnostics.Source.Stats.Counters.Features.NarrowedPrefixes {
		t.Fatal("open run enabled narrowed_prefixes feature")
	}

	// Parallel run against the restricted server: switches after exactly one
	// refused request ("raw/202"), rows byte-for-byte identical to oracle.
	var gotOut bytes.Buffer
	restrictedBase := []string{"s3://bkt", "--endpoint-url", restrictedEP, "--anonymous", "--workers", "4"}
	if err := run(context.Background(), append(append(slices.Clone(restrictedBase), includes...), "--format", "tsv"), &gotOut, false); err != nil {
		t.Fatalf("restricted TSV run: %v (refused: %q)", err, takeRefused())
	}
	if bad := takeRefused(); !slices.Equal(bad, []string{"raw/202"}) {
		t.Fatalf("restricted TSV refused prefixes = %q, want [raw/202]", bad)
	}
	if gotOut.String() != oracleOut.String() {
		t.Fatalf("restricted TSV output differs from unrestricted sequential oracle")
	}

	// Dataset run: check manifest scope/filters, report narrowing & counter.
	dir := filepath.Join(t.TempDir(), "ds")
	report := filepath.Join(t.TempDir(), "r.json")
	if err := run(context.Background(), append(append(slices.Clone(restrictedBase), includes...), "-o", dir, "--part-size", "4KiB", "--part-interval", "0", "--report", report), io.Discard, false); err != nil {
		t.Fatalf("restricted dataset run: %v (refused: %q)", err, takeRefused())
	}
	if bad := takeRefused(); !slices.Equal(bad, []string{"raw/202"}) {
		t.Fatalf("restricted dataset refused prefixes = %q, want [raw/202]", bad)
	}
	var m dataset.Manifest
	readJSON(t, filepath.Join(dir, dataset.ManifestName), &m)
	if m.Source.URI != "s3://bkt/raw/202" || m.Scope.Prefix != "raw/202" {
		t.Fatalf("manifest source=%q scope=%+v, want s3://bkt/raw/202", m.Source.URI, m.Scope)
	}
	if !slices.Equal(filter.Texts(m.Coverage.Filters), wantFilters) {
		t.Fatalf("manifest filters = %q, want %q", filter.Texts(m.Coverage.Filters), wantFilters)
	}
	var rep multiRep
	readJSON(t, report, &rep)
	wantPrefixes := []string{"raw/2025/", "raw/2026/", "raw/2027/"}
	if rep.Invocation.Source != "s3://bkt/raw/202" || rep.Invocation.Narrowing != filter.NarrowPrefixes || !slices.Equal(rep.Invocation.NarrowedPrefixes, wantPrefixes) {
		t.Fatalf("report invocation: %+v", rep.Invocation)
	}
	if !rep.Diagnostics.Source.Stats.Counters.Features.NarrowedPrefixes || string(rep.Diagnostics.Source.Stats.Counters.Values["narrowed.prefixes"]) != "3" {
		t.Fatalf("report counters: %+v", rep.Diagnostics.Source.Stats.Counters)
	}

	// --seed-from using that dataset switches after one refused shared request
	// and produces identical output.
	var seededOut bytes.Buffer
	if err := run(context.Background(), append(append(slices.Clone(restrictedBase), includes...), "--seed-from", dir, "--format", "tsv"), &seededOut, false); err != nil {
		t.Fatalf("restricted --seed-from run: %v (refused: %q)", err, takeRefused())
	}
	if bad := takeRefused(); !slices.Equal(bad, []string{"raw/202"}) {
		t.Fatalf("restricted --seed-from refused prefixes = %q, want [raw/202]", bad)
	}
	if seededOut.String() != oracleOut.String() {
		t.Fatalf("--seed-from output differs from oracle")
	}

	// readDatasetKeys decodes every Parquet part of dir and returns all keys in order.
	readDatasetKeys := func(t *testing.T, dsDir string, man dataset.Manifest) []string {
		t.Helper()
		type keyRow struct {
			Key string `parquet:"key"`
		}
		var out []string
		for _, p := range man.Parts {
			rows, err := parquet.ReadFile[keyRow](filepath.Join(dsDir, filepath.FromSlash(p.Path)))
			if err != nil {
				t.Fatalf("read parquet %s: %v", p.Path, err)
			}
			for _, r := range rows {
				out = append(out, r.Key)
			}
		}
		return out
	}

	// Crash and resume on the restricted server: mid-prefix (50 rows) and at
	// the exact end of raw/2025/ (121 rows: "raw/2025/" + 120 non-skipped
	// objects, right before empty raw/2026/ and raw/2027/). Verify the exact
	// journal K before resuming, exactly 1 refused request per attempt, exact
	// decoded Parquet keys against the oracle, and coverage.filters.
	for _, tc := range []struct {
		name    string
		maxRows string
		wantK   string
	}{
		{"mid_prefix", "50", oracleKeys[49]},
		{"end_of_prefix", "121", "raw/2025/s2/obj-0039"},
	} {
		crashed := filepath.Join(t.TempDir(), "crashed-"+tc.name)
		crashRun(t, append(append(slices.Clone(restrictedBase), includes...), "-o", crashed, "--part-size", "4KiB", "--part-max-rows", tc.maxRows, "--part-interval", "0"), 1)
		if bad := takeRefused(); !slices.Equal(bad, []string{"raw/202"}) {
			t.Fatalf("%s crashed attempt refused = %q, want [raw/202]", tc.name, bad)
		}
		st, err := journal.Read(crashed)
		if err != nil {
			t.Fatalf("%s journal.Read: %v", tc.name, err)
		}
		if st.Last() == nil || string(st.Last().Part.MaxKey) != tc.wantK {
			t.Fatalf("%s journal K = %v, want %q", tc.name, st.Last(), tc.wantK)
		}
		if err := dispatch(context.Background(), []string{"resume", crashed}, io.Discard); err != nil {
			t.Fatalf("%s resume on restricted server: %v (refused: %q)", tc.name, err, takeRefused())
		}
		if bad := takeRefused(); !slices.Equal(bad, []string{"raw/202"}) {
			t.Fatalf("%s resumed attempt refused = %q, want [raw/202]", tc.name, bad)
		}
		var mResumed dataset.Manifest
		readJSON(t, filepath.Join(crashed, dataset.ManifestName), &mResumed)
		if !slices.Equal(filter.Texts(mResumed.Coverage.Filters), wantFilters) {
			t.Fatalf("%s resumed filters = %q, want %q", tc.name, filter.Texts(mResumed.Coverage.Filters), wantFilters)
		}
		if gotKeys := readDatasetKeys(t, crashed, mResumed); !slices.Equal(gotKeys, oracleKeys) {
			t.Fatalf("%s resumed decoded keys (%d) differ from oracle (%d)", tc.name, len(gotKeys), len(oracleKeys))
		}
	}

	// One of several prefixes refused: run fails, names the prefix, and does not commit.
	deniedEP, _ := serveRestricted(t, []string{"raw/2025/", "raw/2026/"})
	deniedDir := filepath.Join(t.TempDir(), "denied")
	deniedRep := filepath.Join(t.TempDir(), "denied.json")
	err := run(context.Background(), append([]string{"s3://bkt", "--endpoint-url", deniedEP, "--anonymous", "--workers", "4", "-o", deniedDir, "--report", deniedRep}, includes...), io.Discard, false)
	if err == nil {
		t.Fatal("run succeeded despite raw/2027/ being refused")
	}
	if !strings.Contains(err.Error(), "raw/2027/") {
		t.Fatalf("error %q does not name refused prefix raw/2027/", err.Error())
	}
	if _, statErr := os.Stat(filepath.Join(deniedDir, dataset.ManifestName)); !errors.Is(statErr, os.ErrNotExist) {
		t.Fatalf("refused run committed a manifest: %v", statErr)
	}
	var dRep multiRep
	readJSON(t, deniedRep, &dRep)
	if dRep.Outcome.Complete {
		t.Fatal("refused run reported complete=true")
	}

	// Bad credentials (everything refused): probe fails into multi-prefix,
	// then the first refused prefix fails the run promptly.
	allDeniedEP, takeAllDenied := serveRestricted(t, nil)
	if err := run(context.Background(), append([]string{"s3://bkt", "--endpoint-url", allDeniedEP, "--anonymous", "--workers", "4", "--format", "tsv"}, includes...), io.Discard, false); err == nil {
		t.Fatal("run succeeded when every prefix was refused")
	}
	if bad := takeAllDenied(); len(bad) < 2 || bad[0] != "raw/202" || len(bad) > 4 {
		t.Fatalf("all-denied requests = %q, want raw/202 first and prompt failure", bad)
	}

	// Failed probe on a resumed run keeps retained/durable output accounting
	// and writes a valid trace (run_start before run_end).
	var failProbeMu sync.Mutex
	failProbe := false
	flakyEP := s3test.Serve(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		failProbeMu.Lock()
		fail := failProbe
		failProbeMu.Unlock()
		if fail {
			w.Header().Set("Content-Type", "application/xml")
			w.WriteHeader(http.StatusUnauthorized)
			_, _ = w.Write([]byte(`<?xml version="1.0" encoding="UTF-8"?><Error><Code>InvalidAccessKeyId</Code><Message>bad key</Message></Error>`))
			return
		}
		h.ServeHTTP(w, r)
	}))
	flakyDir := filepath.Join(t.TempDir(), "flaky-resume")
	crashRun(t, append([]string{"s3://bkt", "--endpoint-url", flakyEP, "--anonymous", "--workers", "4", "-o", flakyDir, "--part-size", "4KiB", "--part-max-rows", "50", "--part-interval", "0"}, includes...), 1)
	failProbeMu.Lock()
	failProbe = true
	failProbeMu.Unlock()
	failRepPath := filepath.Join(t.TempDir(), "flaky-fail.json")
	if err := dispatch(context.Background(), []string{"resume", flakyDir, "--report", failRepPath}, io.Discard); err == nil {
		t.Fatal("resume succeeded despite HTTP 401 on probe")
	}
	var failRep multiRep
	readJSON(t, failRepPath, &failRep)
	if failRep.Output.PartsRetained != 1 || failRep.Output.RowsRetained != 50 || failRep.Output.RowsDurable != 50 {
		t.Fatalf("failed probe resume output = %+v, want PartsRetained=1 RowsRetained=50 RowsDurable=50", failRep.Output)
	}
	tracePath := filepath.Join(t.TempDir(), "probe-fail.jsonl")
	if err := run(context.Background(), append([]string{"s3://bkt", "--endpoint-url", flakyEP, "--anonymous", "--workers", "4", "--format", "tsv", "--trace", tracePath}, includes...), io.Discard, true); err == nil {
		t.Fatal("traced run succeeded despite HTTP 401 on probe")
	}
	tb, err := os.ReadFile(tracePath)
	if err != nil {
		t.Fatalf("read trace: %v", err)
	}
	tlines := strings.Split(strings.TrimSpace(string(tb)), "\n")
	if len(tlines) < 2 || !strings.Contains(tlines[0], `"event":"run_start"`) || !strings.Contains(tlines[len(tlines)-1], `"event":"run_end"`) {
		t.Fatalf("failed probe trace invalid (%d lines): %s", len(tlines), string(tb))
	}

	// Non-switching modes keep today's narrowing reason.
	localRoot := t.TempDir()
	for _, rel := range []string{"raw/2025/a", "raw/2026/b"} {
		p := filepath.Join(localRoot, filepath.FromSlash(rel))
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, []byte("x"), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	for _, tc := range []struct {
		name    string
		args    []string
		diag    bool
		wantErr bool
		wantWhy string
		wantSrc string
	}{
		{"sequential", append([]string{"s3://bkt", "--endpoint-url", restrictedEP, "--anonymous", "--sequential"}, includes...), true, true, filter.Narrowed, "s3://bkt/raw/202"},
		{"s3 tree", append([]string{"s3://bkt", "--endpoint-url", restrictedEP, "--anonymous", "--s3-listing", "tree"}, includes...), false, true, filter.Narrowed, "s3://bkt/raw/202"},
		{"local anchored", append([]string{localRoot}, includes...), false, false, filter.NarrowUnsupported, localRoot},
		{"local unanchored", []string{localRoot, "--include", "*.gz"}, false, false, filter.NarrowUnanchored, localRoot},
		{"local no longer", []string{localRoot, "--include", "a/**", "--include", "b/**"}, false, false, filter.NarrowNoLonger, localRoot},
	} {
		fbRep := filepath.Join(t.TempDir(), tc.name+".json")
		err := run(context.Background(), append(tc.args, "--format", "tsv", "--report", fbRep), io.Discard, tc.diag)
		if (err != nil) != tc.wantErr {
			t.Fatalf("%s fallback err=%v, wantErr=%v", tc.name, err, tc.wantErr)
		}
		var r multiRep
		readJSON(t, fbRep, &r)
		if r.Invocation.Narrowing != tc.wantWhy || len(r.Invocation.NarrowedPrefixes) != 0 || r.Invocation.Source != tc.wantSrc {
			t.Fatalf("%s fallback invocation %+v, want narrowing=%q source=%q", tc.name, r.Invocation, tc.wantWhy, tc.wantSrc)
		}
	}
}

// TestStopDuringTheProbe: a run stopped while the store has not answered the
// request for the includes' shared prefix ends as one stopped later does, with
// what stopped it and, for the stall timeout, what the service answered. The
// stop is an interrupt or a deadline once that request is held, or the stall
// timeout of a service that answers only throttles (3 s: a slower start would
// be stuck_no_rows, as in TestEndlessEmptyPagesAreStuck).
func TestStopDuringTheProbe(t *testing.T) {
	s3test.NoCredentials(t)
	for _, c := range []struct {
		name  string
		stop  error // nil: the stall timeout
		class string
		want  string
	}{
		{"interrupt", &signalError{os.Interrupt}, inventory.ClassInterrupted, "stopped by interrupt"},
		{"deadline", errDeadline, inventory.ClassDeadline, "deadline: --max-duration reached"},
		{"stall", nil, inventory.ClassStuck, "stuck: no progress within the stall timeout (stuck_throttle)"},
	} {
		t.Run(c.name, func(t *testing.T) {
			captureStderr(t)
			ctx, cancel := context.WithCancelCause(context.Background())
			defer cancel(nil)
			endpoint := s3test.Serve(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if c.stop == nil {
					w.WriteHeader(http.StatusServiceUnavailable)
					return
				}
				cancel(c.stop)
				<-r.Context().Done()
			}))
			report := filepath.Join(t.TempDir(), "report.json")
			err := run(ctx, []string{"s3://bkt", "--endpoint-url", endpoint, "--anonymous", "--stall-timeout", "3s",
				"--include", "a/1/**", "--include", "a/2/**", "-o", filepath.Join(t.TempDir(), "ds"), "--report", report}, io.Discard, false)
			if err == nil || !strings.HasPrefix(err.Error(), c.want) {
				t.Errorf("error %v, want %q", err, c.want)
			}
			var rep inventory.Report
			readJSON(t, report, &rep)
			if rep.Outcome.Class != c.class {
				t.Errorf("outcome %+v, want class %s", rep.Outcome, c.class)
			}
		})
	}
}
