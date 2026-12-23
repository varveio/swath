// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package command

import (
	"bufio"
	"bytes"
	"compress/gzip"
	"context"
	"crypto/md5"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/klauspost/compress/zstd"

	"github.com/varveio/swath/internal/faults"
	"github.com/varveio/swath/internal/source/gcs/gcstest"
	"github.com/varveio/swath/internal/source/s3/s3test"
)

func textBucket(t *testing.T, n int) (args []string, keys []string) {
	t.Helper()
	keys = gcstest.Keys(n)
	slices.Sort(keys)
	return []string{"s3://bkt", "--endpoint-url", s3test.Bucket(t, keys), "--anonymous"}, keys
}

// TestTextOutput: rows on stdout by default (TSV off a terminal, the
// header first, keys sorted), a .jsonl.gz file published whole, -o -,
// no summary line on a stdout that carries rows, and a text destination
// that swath resume refuses.
func TestTextOutput(t *testing.T) {
	src, keys := textBucket(t, 2500)
	var out bytes.Buffer
	if err := run(context.Background(), src, &out, false); err != nil {
		t.Fatal(err)
	}
	lines := strings.Split(strings.TrimSuffix(out.String(), "\n"), "\n")
	const header = "key\tsize\tlast_modified\tetag\tstorage_class\towner_id\towner_display_name\tchecksum_algorithm\tchecksum_type"
	if lines[0] != header || len(lines) != len(keys)+1 {
		t.Fatalf("%d lines, first %q", len(lines), lines[0])
	}
	for i, k := range keys {
		if f := strings.Split(lines[i+1], "\t"); f[0] != k || f[1] != strconv.Itoa(len(k)) {
			t.Fatalf("row %d: %q", i, lines[i+1])
		}
	}
	out.Reset()
	// The ETag as the dataset stores it: the body's MD5, its quotes removed.
	etag := fmt.Sprintf(`"%x"`, md5.Sum([]byte(keys[0])))
	if err := run(context.Background(), append(src, "-o", "-", "--format", "jsonl"), &out, false); err != nil ||
		!strings.HasPrefix(out.String(), `{"key":"`+keys[0]+`","size":`) || !strings.Contains(out.String(), `Z","etag":`+etag+`,"storage_class":`) {
		t.Fatalf("%v %.200s", err, out.String())
	}
	file := filepath.Join(t.TempDir(), "list.jsonl.gz")
	out.Reset()
	if err := run(context.Background(), append(src, "-o", file), &out, false); err != nil {
		t.Fatal(err)
	}
	if out.Len() != 0 {
		t.Fatalf("summary %q", out.String())
	}
	raw, _ := os.ReadFile(file)
	if len(raw) < 2 || raw[0] != 0x1f || raw[1] != 0x8b {
		t.Fatal("not gzip")
	}
	err := dispatch(context.Background(), []string{"resume", file}, io.Discard)
	if exitCode(t, err) != exitUsage || !strings.Contains(err.Error(), "not resumable") {
		t.Fatalf("resume of a text file: %v", err)
	}
	var u usageError
	if err := run(context.Background(), append(src, "--report", "-"), &out, false); !errors.As(err, &u) {
		t.Fatalf("json report on a stdout of rows: %v", err)
	}
}

// TestClosedReaderExitsZero: a reader that closes the stream ends the run
// with exit 0, the listing cancelled early, and the report says so.
func TestClosedReaderExitsZero(t *testing.T) {
	src, keys := textBucket(t, 20000)
	r, w, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	go func() {
		br := bufio.NewReader(r)
		for range 3 {
			_, _ = br.ReadString('\n')
		}
		r.Close()
	}()
	report := filepath.Join(t.TempDir(), "r.json")
	err = run(context.Background(), append(src, "--report", report, "--workers", "2"), w, false)
	w.Close()
	if err != nil {
		t.Fatalf("closed reader: %v", err)
	}
	var rep struct {
		Outcome struct {
			Status     string
			StopReason string `json:"stop_reason"`
			Complete   bool
			Class      string
			ExitCode   int `json:"exit_code"`
		}
		Output struct{ Text struct{ Rows int64 } }
	}
	readJSON(t, report, &rep)
	// The command did what it was asked (class ok, exit 0); the output is
	// not complete.
	if rep.Outcome.Status != "stopped" || rep.Outcome.Class != "ok" || rep.Outcome.ExitCode != 0 || rep.Outcome.Complete || rep.Outcome.StopReason != "downstream_closed" || rep.Output.Text.Rows >= int64(len(keys)) {
		t.Fatalf("report %+v", rep)
	}
}

// TestPipedToHeadExitsZero: swath list ... | head -n 3 as a real process,
// its stdout (fd 1) a pipe whose reader closes after three lines. The next
// write fails with EPIPE, which the Go runtime turns into a fatal SIGPIPE
// on fd 1 unless the process ignores the signal (Main): the process exits
// 0 with no stack trace, and its report says the reader closed the stream.
// TestClosedReaderExitsZero runs the command in process, on a pipe that is
// not fd 1, so it never meets the runtime's rule.
func TestPipedToHeadExitsZero(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("SIGPIPE is a Unix signal: a closed pipe on Windows is TestClosedReaderExitsZero's")
	}
	if testing.Short() {
		t.Skip("builds the binary")
	}
	bin := filepath.Join(t.TempDir(), "swath")
	if out, err := exec.Command("go", "build", "-o", bin, swathMain).CombinedOutput(); err != nil {
		t.Fatalf("build: %v\n%s", err, out)
	}
	src, keys := textBucket(t, 20000) // about 2 MB of rows, past any pipe buffer
	report := filepath.Join(t.TempDir(), "report.json")
	cmd := exec.Command(bin, append(append([]string{"list"}, src...), "--report", report, "--workers", "2")...)
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	br := bufio.NewReader(stdout)
	for range 3 {
		if _, err := br.ReadString('\n'); err != nil {
			t.Fatal(err)
		}
	}
	stdout.Close() // head exits
	if err := cmd.Wait(); err != nil {
		t.Fatalf("swath list | head: %v (a SIGPIPE death is signal: broken pipe)\n%s", err, stderr.String())
	}
	if s := stderr.String(); strings.Contains(s, "goroutine ") || strings.Contains(s, "panic") {
		t.Fatalf("stderr holds a stack trace:\n%s", s)
	}
	var rep struct {
		Outcome struct {
			Status     string
			StopReason string `json:"stop_reason"`
			ExitCode   int    `json:"exit_code"`
		}
		Output struct{ Text struct{ Rows int64 } }
	}
	readJSON(t, report, &rep)
	if rep.Outcome.Status != "stopped" || rep.Outcome.ExitCode != 0 || rep.Outcome.StopReason != "downstream_closed" || rep.Output.Text.Rows >= int64(len(keys)) {
		t.Fatalf("report %+v", rep)
	}
}

// TestPercentRootIsLiteral: a '%' in an s3:// or gs:// root is a byte of
// the prefix, never an escape: s3://bkt/web/https%3A%2F/ lists the keys
// that begin with exactly those bytes, not the ones under the decoded
// web/https:/ nor under a twice-encoded form.
func TestPercentRootIsLiteral(t *testing.T) {
	keys := []string{"web/https%3A%2F/a", "web/https%3A%2F/b%20c", "web/https%3A%2Fx", "web/https:/a", "web/https://b", "web/https%253A%252F/a"}
	slices.Sort(keys)
	const want = "key\nweb/https%3A%2F/a\nweb/https%3A%2F/b%20c\n"
	for _, src := range [][]string{
		{"s3://bkt/web/https%3A%2F/", "--anonymous", "--endpoint-url", s3test.Bucket(t, keys)},
		{"gs://bkt/web/https%3A%2F/", "--anonymous", "--endpoint-url", gcstest.Bucket(t, keys, 0)},
	} {
		for _, workers := range []string{"1", "4"} {
			var out bytes.Buffer
			if err := run(context.Background(), append(slices.Clone(src), "--workers", workers, "--columns", "key"), &out, false); err != nil || out.String() != want {
				t.Errorf("%s, %s workers: %v\n%s", src[0], workers, err, out.String())
			}
		}
	}
}

// TestColumns: --columns prints the named columns in the order given, in
// TSV and JSONL, and on a terminal's stdout TSV rather than the table; a
// name the schema lacks is a usage error listing the source's columns,
// before any request; the table and a dataset refuse it.
func TestColumns(t *testing.T) {
	keys := []string{"a", "bb"}
	h := s3test.Handler(s3test.Backend(t, keys))
	src := []string{"s3://bkt", "--anonymous", "--endpoint-url", s3test.Serve(t, h)}
	var out bytes.Buffer
	if err := run(context.Background(), append(src, "--columns", "size,key"), &out, false); err != nil || out.String() != "size\tkey\n1\ta\n2\tbb\n" {
		t.Fatalf("tsv: %v %q", err, out.String())
	}
	out.Reset()
	if err := run(context.Background(), append(src, "--columns=key", "--columns", "size", "--format", "jsonl"), &out, false); err != nil ||
		out.String() != `{"key":"a","size":1}`+"\n"+`{"key":"bb","size":2}`+"\n" {
		t.Fatalf("jsonl: %v %q", err, out.String())
	}
	terminal := stdoutTerminal
	stdoutTerminal = func() bool { return true }
	t.Cleanup(func() { stdoutTerminal = terminal })
	out.Reset()
	if err := run(context.Background(), append(src, "--columns", "key"), &out, false); err != nil || out.String() != "key\na\nbb\n" {
		t.Fatalf("on a terminal: %v %q", err, out.String())
	}
	// The refused run gets a server of its own to count on: a request that a
	// run above sent and abandoned can still reach that run's server.
	var requests atomic.Int64
	unasked := []string{"s3://bkt", "--anonymous", "--endpoint-url", s3test.Serve(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		h.ServeHTTP(w, r)
	}))}
	err := run(context.Background(), append(unasked, "--columns", "key,Size", "--no-stats"), &out, false)
	if exitCode(t, err) != exitUsage || !strings.Contains(err.Error(), `--columns: no column "Size" in swath/s3-objects/v1 (its columns: key, size, last_modified, etag`) {
		t.Fatalf("unknown column: %v", err)
	}
	if n := requests.Load(); n != 0 {
		t.Fatalf("an unknown column sent %d requests", n)
	}
	var u usageError
	for _, args := range [][]string{{"--columns", "key", "--format", "table"}, {"--columns", "key", "-o", filepath.Join(t.TempDir(), "ds")}} {
		if err := run(context.Background(), append(src, args...), &out, false); !errors.As(err, &u) || !strings.HasPrefix(err.Error(), "--columns: ") {
			t.Errorf("%q: %v", args, err)
		}
	}
}

// TestLocalTextEndToEnd: a local tree prints as text rows, to stdout and to a
// .tsv or .jsonl file, under the local schema's names; with --metadata
// names the fields it does not read are null in TSV and JSONL and "-" in
// the table, whose times are local, its heading naming the zone;
// --no-header leaves out TSV's header line. A run with -o prints nothing on
// stdout.
func TestLocalTextEndToEnd(t *testing.T) {
	root, _ := depthTree(t)
	var out bytes.Buffer
	if err := run(context.Background(), []string{root, "--no-stats"}, &out, false); err != nil {
		t.Fatal(err)
	}
	lines := strings.Split(strings.TrimSuffix(out.String(), "\n"), "\n")
	if !strings.HasPrefix(lines[0], "key\tsize\tlast_modified\tkind\t") || len(lines) != 9 || !strings.HasPrefix(lines[1], "a/\t") ||
		!strings.HasPrefix(lines[3], "a/b/f\t5\t2026-01-02T04:04:05.000000Z\tfile\t") {
		t.Fatalf("stdout %q", lines)
	}
	dir := t.TempDir()
	for _, name := range []string{"rows.tsv", "rows.jsonl"} {
		out.Reset()
		file := filepath.Join(dir, name)
		if err := run(context.Background(), []string{root, "-o", file, "--no-stats"}, &out, false); err != nil || out.Len() != 0 {
			t.Fatalf("%s: %v, stdout %q", name, err, out.String())
		}
		b, _ := os.ReadFile(file)
		if want := map[string]string{"rows.tsv": "key\tsize\t", "rows.jsonl": `{"key":"a/","key_base64":null,"size":`}[name]; !strings.HasPrefix(string(b), want) || strings.Count(string(b), "\n") < 8 {
			t.Fatalf("%s: %.120q", name, b)
		}
	}
	// A text file is always replaced; --overwrite asks for just that, and
	// is accepted for a file as for stdout.
	stale := filepath.Join(dir, "rows.tsv")
	if err := os.WriteFile(stale, []byte("stale\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	for _, o := range []string{stale, "-"} {
		out.Reset()
		if err := run(context.Background(), []string{root, "-o", o, "--overwrite", "--no-stats"}, &out, false); err != nil {
			t.Fatalf("-o %s --overwrite: %v", o, err)
		}
	}
	if b, _ := os.ReadFile(stale); !strings.HasPrefix(string(b), "key\tsize\t") || !strings.HasPrefix(out.String(), "key\tsize\t") {
		t.Fatalf("--overwrite: file %.40q, stdout %.40q", b, out.String())
	}
	for format, want := range map[string]string{
		"tsv":   "a/b/f\t\\N\t\\N\tfile\t",
		"jsonl": `{"key":"a/b/f","key_base64":null,"size":null,"last_modified":null,"kind":"file",`,
		"table": "                    file     a/b/f\n", // no time ("-", padded); kind as wide as symlink, the widest usual kind
	} {
		out.Reset()
		if err := run(context.Background(), []string{root, "--metadata", "names", "--format", format, "--no-stats"}, &out, false); err != nil || !strings.Contains(out.String(), want) {
			t.Errorf("%s names: %v\n%s", format, err, out.String())
		}
	}
	out.Reset()
	zone, _ := time.Now().Zone()
	local := time.Date(2026, 1, 2, 4, 4, 5, 0, time.UTC).Local().Format(time.DateTime)
	if err := run(context.Background(), []string{root, "--format", "table", "--no-stats"}, &out, false); err != nil ||
		!strings.HasPrefix(out.String(), "    size  last_modified ("+zone+")") || !strings.Contains(out.String(), "     5 B  "+local+"  file     a/b/f\n") {
		t.Fatalf("table: %v\n%s", err, out.String())
	}
	out.Reset()
	if err := run(context.Background(), []string{root, "--no-header", "--columns", "key,size", "--no-stats"}, &out, false); err != nil || !strings.HasPrefix(out.String(), "a/\t") {
		t.Fatalf("--no-header: %v %q", err, out.String())
	}
	file := filepath.Join(dir, "plain.tsv")
	if err := run(context.Background(), []string{root, "-o", file, "--no-header", "--no-stats"}, &out, false); err != nil {
		t.Fatal(err)
	}
	if b, _ := os.ReadFile(file); !strings.HasPrefix(string(b), "a/\t") || strings.Count(string(b), "\n") != 8 {
		t.Fatalf("--no-header file: %q", b)
	}
	out.Reset()
	if err := run(context.Background(), []string{root, "-o", filepath.Join(dir, "ds"), "--stats"}, &out, false); err != nil || out.Len() != 0 {
		t.Fatalf("dataset: %v, stdout %q", err, out.String())
	}
}

// TestTextOutputInsideTree: a text file written inside the tree it lists
// is left out of it, as a dataset directory is: the file itself (a
// previous run's, on a repeat), its temporary and the attempt's scratch
// (its spill), whatever the format and compression and wherever in the
// tree it is written. The rows are the tree's as a run to stdout lists it.
func TestTextOutputInsideTree(t *testing.T) {
	keysOf := func(name string, b []byte) []string {
		var r io.Reader = bytes.NewReader(b)
		switch {
		case strings.HasSuffix(name, ".gz"):
			zr, err := gzip.NewReader(r)
			if err != nil {
				t.Fatal(err)
			}
			r = zr
		case strings.HasSuffix(name, ".zst"):
			zr, err := zstd.NewReader(r)
			if err != nil {
				t.Fatal(err)
			}
			defer zr.Close()
			r = zr
		}
		var keys []string
		sc := bufio.NewScanner(r)
		for sc.Scan() {
			if strings.Contains(name, ".jsonl") {
				var row struct{ Key string }
				if err := json.Unmarshal(sc.Bytes(), &row); err != nil {
					t.Fatal(err)
				}
				keys = append(keys, row.Key)
			} else if k, _, _ := strings.Cut(sc.Text(), "\t"); k != "key" {
				keys = append(keys, k)
			}
		}
		return keys
	}
	for _, name := range []string{"rows.tsv", "rows.jsonl", "rows.jsonl.gz", "rows.tsv.zst", "c/rows.tsv"} {
		root, _ := depthTree(t)
		var want bytes.Buffer
		if err := run(context.Background(), []string{root, "--no-stats"}, &want, false); err != nil {
			t.Fatal(err)
		}
		file := filepath.Join(root, name)
		for attempt := 1; attempt <= 2; attempt++ {
			if err := run(context.Background(), []string{root, "-o", file, "--no-stats"}, io.Discard, false); err != nil {
				t.Fatalf("%s, run %d: %v", name, attempt, err)
			}
			b, err := os.ReadFile(file)
			if err != nil {
				t.Fatal(err)
			}
			if got := keysOf(name, b); !slices.Equal(got, keysOf("want.tsv", want.Bytes())) {
				t.Fatalf("%s, run %d: listed %q, want the tree's %q", name, attempt, got, keysOf("want.tsv", want.Bytes()))
			}
		}
	}
	// To stdout with the temporary directory in the tree: the attempt's
	// scratch there (its spill) is left out and removed after; the
	// temporary directory itself is listed.
	root, _ := depthTree(t)
	var want, got bytes.Buffer
	if err := run(context.Background(), []string{root, "--no-stats"}, &want, false); err != nil {
		t.Fatal(err)
	}
	tmp := filepath.Join(root, "c")
	for _, v := range []string{"TMPDIR", "TMP", "TEMP"} {
		t.Setenv(v, tmp)
	}
	if err := run(context.Background(), []string{root, "--no-stats"}, &got, false); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(keysOf("got.tsv", got.Bytes()), keysOf("want.tsv", want.Bytes())) {
		t.Fatalf("stdout with TMPDIR in the tree: listed %q, want the tree's %q", keysOf("got.tsv", got.Bytes()), keysOf("want.tsv", want.Bytes()))
	}
	if ents, err := os.ReadDir(tmp); err != nil || len(ents) != 1 || ents[0].Name() != "h" {
		t.Fatalf("TMPDIR after the run: %v %v", ents, err)
	}
}

// TestNoProgressAmongRows: with stdout a terminal that carries rows, the
// automatic progress line and -v's appended records stay off, and
// --progress is refused (a line drawn there would break the rows); swath
// du, whose table comes after its listing, draws the line meanwhile. Where
// a record is expected the fake holds its answers until one is on stderr,
// so a slow runner cannot end the run first; where none is, it holds them
// past the first progress samples (2 s apart).
func TestNoProgressAmongRows(t *testing.T) {
	h := s3test.Handler(s3test.Backend(t, []string{"a", "b"}))
	stdout, stderr := stdoutTerminal, stderrTerminal
	stdoutTerminal, stderrTerminal = func() bool { return true }, func() (bool, int) { return true, 120 }
	t.Cleanup(func() { stdoutTerminal, stderrTerminal = stdout, stderr })
	const record = "listing · "
	for _, tc := range []struct {
		extra []string
		du    bool
		drawn bool
	}{{nil, false, false}, {[]string{"-v"}, false, false}, {nil, true, true}} {
		errs := captureSyncStderr(t)
		hold := func() {
			if !tc.drawn {
				time.Sleep(3 * time.Second)
				return
			}
			for end := time.Now().Add(time.Minute); !strings.Contains(errs.String(), record) && time.Now().Before(end); {
				time.Sleep(10 * time.Millisecond)
			}
		}
		endpoint := s3test.Serve(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { hold(); h.ServeHTTP(w, r) }))
		args := append([]string{"s3://bkt", "--anonymous", "--no-stats", "--color", "never", "--endpoint-url", endpoint}, tc.extra...)
		var out bytes.Buffer
		cmd, want := run, "  a\n"
		if tc.du {
			cmd, want = func(ctx context.Context, args []string, w io.Writer, _ bool) error { return runDu(ctx, args, w) }, "2"
		}
		if err := cmd(context.Background(), args, &out, false); err != nil {
			t.Fatal(err)
		}
		if drawn := strings.Contains(errs.String(), record); drawn != tc.drawn || !strings.Contains(out.String(), want) {
			t.Errorf("%v (du %v): stderr %q, stdout %q", tc.extra, tc.du, errs.String(), out.String())
		}
	}
	for _, extra := range [][]string{{"--progress"}, {"-v", "--progress"}, {"--progress-interval", "2s"}} {
		err := run(context.Background(), append([]string{"s3://bkt", "--anonymous"}, extra...), io.Discard, false)
		if exitOf(err) != exitUsage || !strings.Contains(err.Error(), "--progress: the rows go to this terminal") {
			t.Errorf("%v with rows on the terminal: %v", extra, err)
		}
	}
	if _, _, err := parseList(context.Background(), []string{"s3://bkt", "--progress", "-o", filepath.Join(t.TempDir(), "rows.tsv")}, io.Discard, command{}); err != nil {
		t.Errorf("--progress with rows to a file: %v", err)
	}
}

func TestResolveOutput(t *testing.T) {
	for i, tc := range []struct {
		o             options
		tty           bool
		format, path  string
		comp, failure string
	}{
		{o: options{}, format: "tsv"},
		{o: options{}, tty: true, format: "table"},
		{o: options{out: "-", format: "jsonl"}, format: "jsonl"},
		{o: options{format: "table"}, format: "table"},
		{o: options{out: "x.parquet.tsv"}, format: "tsv", path: "x.parquet.tsv"},
		{o: options{out: "x.parquet.jsonl.zst"}, format: "jsonl", path: "x.parquet.jsonl.zst", comp: "zstd"},
		{o: options{out: "x.TSV.zst"}, format: "tsv", path: "x.TSV.zst", comp: "zstd"},
		{o: options{out: "x.jsonl.gz"}, format: "jsonl", path: "x.jsonl.gz", comp: "gzip"},
		{o: options{out: "x.jsonl"}, format: "jsonl", path: "x.jsonl"},
		{o: options{out: "ds"}},
		{o: options{out: "ds", format: "tsv"}, failure: "is a dataset directory"},
		{o: options{out: "x.tsv", format: "tsv"}, format: "tsv", path: "x.tsv"},
		{o: options{out: "x.tsv", format: "jsonl"}, failure: "names tsv"},
		{o: options{format: "parquet"}, failure: "want auto, table, tsv or jsonl"},
		{o: options{countOnly: true}},
		{o: options{noHeader: true}, tty: true, format: "tsv"},
		{o: options{noHeader: true, out: "x.tsv.gz"}, format: "tsv", path: "x.tsv.gz", comp: "gzip"},
		{o: options{noHeader: true, format: "jsonl"}, failure: "--no-header leaves out TSV's header line: not with JSONL"},
		{o: options{noHeader: true, format: "table"}, failure: "not with the table"},
		{o: options{noHeader: true, out: "x.jsonl"}, failure: "not with JSONL"},
		{o: options{noHeader: true, out: "ds"}, failure: "--no-header: -o ds is a dataset directory"},
		{o: options{noSort: true}, tty: true, format: "table"},
		{o: options{noSort: true, out: "x.jsonl.zst"}, format: "jsonl", path: "x.jsonl.zst", comp: "zstd"},
		{o: options{noSort: true, out: "ds"}, failure: "--no-sort: -o ds is a dataset, whose parts are sorted"},
		{o: options{noSort: true, out: "ds/"}, failure: "--no-sort: -o ds/ is a dataset"},
	} {
		c, err := resolveOutput(&tc.o, tc.tty)
		switch {
		case tc.failure != "":
			if err == nil || !strings.Contains(err.Error(), tc.failure) {
				t.Errorf("%d: %v, want %q", i, err, tc.failure)
			}
		case err != nil:
			t.Errorf("%d: %v", i, err)
		case tc.format == "" && c != nil:
			t.Errorf("%d: text %+v, want the dataset", i, c)
		case tc.format != "" && (c == nil || c.Format != tc.format || c.Path != tc.path || c.Compression != tc.comp || c.NoHeader != tc.o.noHeader || c.Unordered != tc.o.noSort):
			t.Errorf("%d: %+v", i, c)
		}
	}
}

// TestEmptyPrefixWarns: a live listing of an object-store prefix that
// holds no key exits 0 and says so, as swath du --from-dataset does; a
// prefix with keys does not.
func TestEmptyPrefixWarns(t *testing.T) {
	endpoint := s3test.Serve(t, s3test.Handler(s3test.Backend(t, []string{"a", "b/c"})))
	for _, c := range []struct {
		root string
		warn bool
	}{{"s3://bkt/zzz/", true}, {"s3://bkt/b/", false}} {
		for _, du := range []bool{false, true} {
			errs := captureSyncStderr(t)
			args := []string{c.root, "--anonymous", "--no-stats", "--endpoint-url", endpoint}
			var err error
			if du {
				err = runDu(context.Background(), args, io.Discard)
			} else {
				err = run(context.Background(), args, io.Discard, false)
			}
			if warned := strings.Contains(errs.String(), `swath: warning: no key starts with "zzz/"`); err != nil || warned != c.warn {
				t.Errorf("%s (du %v): %v, stderr %q", c.root, du, err, errs.String())
			}
		}
	}
}

// TestNoSort: --no-sort writes the rows as the listing hands them on, to
// stdout and to a .jsonl.zst file: the header first, then every key of the
// bucket once with its size, in whatever order; the report says the run
// did not order (features.order false, no spill, no drain), counts the rows
// written and names the listing's workers as the formatters. A run stopped
// while it writes its file publishes none and leaves no temporary. Every
// combination it does not keep is refused before listing (exit 2): a
// dataset, local or in a bucket, the sort's options (the counted plan's
// included), swath du, swath diag
// count, and a resume.
func TestNoSort(t *testing.T) {
	src, keys := textBucket(t, 20000)
	dir := t.TempDir()
	report := filepath.Join(dir, "r.json")
	var out bytes.Buffer
	if err := run(context.Background(), append(src, "--no-sort", "--workers", "16", "--columns", "key,size", "--report", report), &out, false); err != nil {
		t.Fatal(err)
	}
	lines := strings.Split(strings.TrimSuffix(out.String(), "\n"), "\n")
	if lines[0] != "key\tsize" {
		t.Fatalf("header %q", lines[0])
	}
	rows := slices.Sorted(slices.Values(lines[1:]))
	want := make([]string, len(keys))
	for i, k := range keys {
		want[i] = k + "\t" + strconv.Itoa(len(k))
	}
	if !slices.Equal(rows, want) {
		t.Fatalf("%d rows, want the bucket's %d, each once", len(rows), len(want))
	}
	var rep struct {
		Output      struct{ Text struct{ Rows int64 } }
		Diagnostics struct {
			Text      struct{ Formatters int }
			Resources struct {
				Features map[string]bool
				Drain    json.RawMessage
			}
		}
	}
	readJSON(t, report, &rep)
	res := rep.Diagnostics.Resources
	if rep.Output.Text.Rows != int64(len(keys)) || rep.Diagnostics.Text.Formatters != 16 || res.Features["order"] || res.Features["spill"] || res.Drain != nil {
		t.Fatalf("report %+v", rep)
	}

	file := filepath.Join(dir, "rows.jsonl.zst")
	if err := run(context.Background(), append(src, "--no-sort", "--columns", "key", "-o", file), io.Discard, false); err != nil {
		t.Fatal(err)
	}
	raw, err := os.ReadFile(file)
	if err != nil {
		t.Fatal(err)
	}
	zr, err := zstd.NewReader(bytes.NewReader(raw))
	if err != nil {
		t.Fatal(err)
	}
	var got []string
	for sc := bufio.NewScanner(zr); sc.Scan(); {
		var r struct{ Key string }
		if err := json.Unmarshal(sc.Bytes(), &r); err != nil {
			t.Fatalf("line %q: %v", sc.Text(), err)
		}
		got = append(got, r.Key)
	}
	zr.Close()
	if slices.Sort(got); !slices.Equal(got, keys) {
		t.Fatalf("%d keys in the file, want the bucket's %d, each once", len(got), len(keys))
	}

	// Stopped (as SIGINT does) while it writes the pending file: the
	// stop wins, whether listing is still under way or the commit's final
	// flush is.
	stopped := filepath.Join(t.TempDir(), "stopped.tsv")
	ctx, cancel := context.WithCancelCause(context.Background())
	defer cancel(nil)
	var writes atomic.Int64
	restore := faults.SetIO(func(op, name string, _ []byte) (int, error) {
		if op == "write" && strings.HasPrefix(filepath.Base(name), ".stopped.tsv.") {
			writes.Add(1)
			cancel(&signalError{syscall.SIGINT})
		}
		return 0, nil
	})
	err = run(ctx, append(src, "--no-sort", "-o", stopped), io.Discard, false)
	restore()
	if exitOf(err) != exitInterrupted || writes.Load() == 0 {
		t.Fatalf("stopped while writing: %v after %d writes, want exit %d after one", err, writes.Load(), exitInterrupted)
	}
	if ents, _ := os.ReadDir(filepath.Dir(stopped)); len(ents) != 0 {
		t.Fatalf("a stopped run left %v", ents)
	}

	for _, c := range []struct {
		cmd    func(context.Context, []string, io.Writer) error
		args   []string
		refuse string
	}{
		{nil, []string{"-o", filepath.Join(dir, "ds")}, "--no-sort: -o " + filepath.Join(dir, "ds") + " is a dataset, whose parts are sorted"},
		{nil, []string{"-o", "s3://out/p/", "--work-dir", filepath.Join(dir, "w")}, "--no-sort: -o s3://out/p/ is a dataset"},
		{nil, []string{"--sort-buffer", "64MiB"}, "--sort-buffer shapes the sort, and --no-sort holds no row to sort"},
		{nil, []string{"-o", file, "--spill-budget", "1GiB"}, "--spill-budget shapes the sort"},
		{nil, []string{"--spill-wait-timeout", "1m"}, "--spill-wait-timeout shapes the sort"},
		{func(ctx context.Context, a []string, w io.Writer) error { return run(ctx, a, w, true) }, []string{"--no-spill"}, "--no-spill shapes the sort"},
		{func(ctx context.Context, a []string, w io.Writer) error { return run(ctx, a, w, true) }, []string{"--seed-from-tile-pages", "333"}, "--seed-from-tile-pages shapes the sort"},
		{func(ctx context.Context, a []string, w io.Writer) error { return run(ctx, a, w, true) }, []string{"--seed-from-window-rows", "1000"}, "--seed-from-window-rows shapes the sort"},
		{runDu, nil, "--no-sort has no meaning for swath du"},
		{runCount, nil, "--no-sort has no meaning for swath diag count"},
	} {
		cmd := c.cmd
		if cmd == nil {
			cmd = func(ctx context.Context, a []string, w io.Writer) error { return run(ctx, a, w, false) }
		}
		err := cmd(context.Background(), append(append(slices.Clone(src), "--no-sort"), c.args...), io.Discard)
		if exitOf(err) != exitUsage || !strings.Contains(err.Error(), c.refuse) {
			t.Errorf("%q: %v, want %q", c.args, err, c.refuse)
		}
	}
	if err := dispatch(context.Background(), []string{"resume", file, "--no-sort"}, io.Discard); exitOf(err) != exitUsage || !strings.Contains(err.Error(), "--no-sort is fixed for the run") {
		t.Errorf("resume --no-sort: %v", err)
	}
}
