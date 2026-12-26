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
	"io/fs"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"runtime/pprof"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	seekparquet "github.com/varveio/seekparquet/go"

	"github.com/varveio/swath/docs"
	"github.com/varveio/swath/internal/inventory"
	"github.com/varveio/swath/internal/journal"
	"github.com/varveio/swath/internal/jsontime"
	"github.com/varveio/swath/internal/porttest"
	"github.com/varveio/swath/internal/registry"
	"github.com/varveio/swath/internal/source"
	"github.com/varveio/swath/internal/source/gcs/gcstest"
	"github.com/varveio/swath/internal/source/objhttp"
	"github.com/varveio/swath/internal/totals"
	"github.com/varveio/swath/reader"
)

// syncBuffer is stderr for a test whose run writes it from several
// goroutines (the display, the request log, a signal).
type syncBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (s *syncBuffer) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.Write(p)
}

func (s *syncBuffer) String() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.String()
}

// watchedBuffer is a syncBuffer that closes seen once what it holds matches
// want.
type watchedBuffer struct {
	syncBuffer
	want *regexp.Regexp
	seen chan struct{}
	once sync.Once
}

func watchFor(want string) *watchedBuffer {
	return &watchedBuffer{want: regexp.MustCompile(want), seen: make(chan struct{})}
}

func (w *watchedBuffer) Write(p []byte) (int, error) {
	n, err := w.syncBuffer.Write(p)
	if w.want.MatchString(w.String()) {
		w.once.Do(func() { close(w.seen) })
	}
	return n, err
}

// watchStderr is captureSyncStderr for a test that waits for want there.
func watchStderr(t *testing.T, want string) *watchedBuffer {
	captureSyncStderr(t)
	w := watchFor(want)
	errOut = w
	return w
}

func captureSyncStderr(t *testing.T) *syncBuffer {
	b := &syncBuffer{}
	errOut = b
	t.Cleanup(func() { errOut = os.Stderr; logs.Store(nil) })
	return b
}

// errConnRefused is a refused connection's innermost error, the same text
// on every platform.
var errConnRefused = errors.New("connection refused")

// TestDocsLogEvents pins --log-format json: each event once, as
// docs/reference/log-events.md shows it (UPDATE=1 rewrites the block).
func TestDocsLogEvents(t *testing.T) {
	stderr := captureSyncStderr(t)
	at := time.Date(2026, 11, 10, 12, 0, 0, 0, time.UTC)
	logClock = func() time.Time { return at }
	t.Cleanup(func() { logClock = time.Now })
	setLog(termOptions{verbose: 3, logFormat: logJSON}, "5f0c2a9e4b1d4c3a8e7f6a5b4c3d2e1f")
	logRun(func() string { return "0d4e8f6a2b1c4d3e9f8a7b6c5d4e3f2a" })
	l := elog()
	l.start("listing", startFields{"s3://bucket/logs/", modeRows, "-"})
	objectBytes := int64(1_234_567_890)
	l.progress(inventory.ProgressSnapshot{ProgressVersion: inventory.ProgressVersion, AttemptID: "5f0c2a9e4b1d4c3a8e7f6a5b4c3d2e1f", State: inventory.StateListing, Rows: 120000, Advance: 120000, Answered: 121, Frontier: 121, Requests: 122, Retries: 1, Inflight: 8, Limit: 64,
		ObjectBytes: &objectBytes, StartedAt: jsontime.Of(at.Add(-time.Minute)), AsOf: jsontime.Of(at), DurationMs: 60000, PartAgeMs: 60000},
		"listing · 120,000 objects · 1.15 GiB · 1m00s elapsed · 2,000 keys/s (avg 2,000) · 8 in flight · 122 API calls")
	w := newFailureWatch("S3", 10*time.Minute)
	refused := source.Exchange{Method: http.MethodGet, URL: &url.URL{Scheme: "http", Host: "127.0.0.1:9", Path: "/bucket"}, Err: errConnRefused}
	for i := range 14 {
		w.exchange(refused, at.Add(time.Duration(i)*time.Second))
	}
	sas, _ := url.Parse("https://acct.blob.core.windows.net/c?restype=container&comp=list&prefix=logs%2F&marker=TOKEN&sv=2022-11-02&sig=SECRET")
	l.request(source.Exchange{Method: http.MethodGet, URL: sas, Status: http.StatusOK, Latency: 42 * time.Millisecond})
	l.retry(source.Failed{Attempt: 2, Retry: true, Wait: 400 * time.Millisecond,
		Status: 503, Code: "SlowDown", Class: string(objhttp.ClassThrottle), Cause: errors.New("503 SlowDown: Please reduce your request rate."), URL: sas})
	src, complete, stop, unreadable, listed := "s3://bucket/logs/", true, "end_of_scope", int64(0), jsontime.Of(at.Add(-50*time.Hour))
	l.dataset(provenance{Path: "logs-inventory", Source: &src, SchemaID: "swath/s3-objects/v1", ListingStartedAt: &listed, ListingFinishedAt: &listed,
		Complete: &complete, StopReason: &stop, Unreadable: &unreadable, Filters: []reader.Filter{}, Exclusions: []string{}}, at)
	l.read("logs-inventory", registry.DatasetRead{Rows: 120000, Columns: []string{"size", "last_modified"}, Scan: seekparquet.ReadStats{PartsOpened: 2, SourceReads: 9, SourceBytes: 1048576}},
		totals.Options{Primary: totals.Size, Reason: totals.ReasonObjectStore})
	t.Chdir(t.TempDir())
	j, err := journal.Create("inventory", journal.Identity{Tool: "swath"}, nil)
	if err != nil {
		t.Fatal(err)
	}
	j.Close()
	sw, since := &spillWatch{dir: "inventory"}, at.Add(-spillPressureFor)
	if sw.check(pressured(since, 0), since) != nil || sw.check(pressured(since, 9800*120), at) != nil {
		t.Fatal("the spill watch stopped the run")
	}
	o := outcome{Class: inventory.ClassStuck, ExitCode: exitStuck, Resumable: true, Cause: stuckNoRows, Message: errStuck.Error() + " (" + stuckNoRows + ")"}
	if c := conclude(&exitError{error: errors.New(o.Message), code: o.ExitCode, out: o}); c != exitStuck {
		t.Fatalf("exit %d", c)
	}
	got := stderr.String()
	if strings.Contains(got, "SECRET") || strings.Contains(got, "TOKEN") || strings.Contains(got, "\x1b") {
		t.Fatalf("a credential or an escape on stderr: %s", got)
	}
	events := map[string]bool{}
	for line := range strings.Lines(got) {
		var e map[string]any
		if err := json.Unmarshal([]byte(line), &e); err != nil {
			t.Fatalf("not one JSON object: %q", line)
		}
		events[fmt.Sprint(e["event"])] = true
		if e["event"] == evWarning && e["code"] == nil {
			t.Fatalf("a warning without a code: %s", line)
		}
	}
	for _, e := range []string{evStart, evProgress, evWarning, evRequest, evRetry, evDataset, evRead, evSpillPressure, evOutcome} {
		if !events[e] {
			t.Fatalf("no %s event in %s", e, got)
		}
	}
	docBlock(t, "reference/log-events.md", "events", "json", got)
}

// TestDocsWarningCodes: docs/reference/log-events.md names every warning
// code, the command's and the pipeline's.
func TestDocsWarningCodes(t *testing.T) {
	b, err := os.ReadFile(docs.Path(t, "reference/log-events.md"))
	if err != nil {
		t.Fatal(err)
	}
	for _, c := range append(slices.Clone(warningCodes), source.WarningCodes...) {
		if !bytes.Contains(b, []byte("`"+c+"`")) {
			t.Errorf("warning code %s is not in docs/reference/log-events.md", c)
		}
	}
}

// TestFailureWatch: one cause failing every request warns once it has
// lasted persistFor, then at most once per persistEvery; an answer ends
// it, and a new failure starts over; the end of a run names the cause
// outstanding: at once while no request was ever answered, after
// persistFor once one was.
func TestFailureWatch(t *testing.T) {
	stderr := captureSyncStderr(t)
	setLog(termOptions{logFormat: logText}, "")
	w := newFailureWatch("S3", 10*time.Minute)
	at := time.Unix(1_000_000, 0)
	u := &url.URL{Scheme: "http", Host: "127.0.0.1:9", Path: "/b"}
	refused := source.Exchange{Method: http.MethodGet, URL: u, Err: &net.OpError{Op: "dial", Net: "tcp", Err: os.NewSyscallError("connect", errConnRefused)}}
	fail := func(d time.Duration) { w.exchange(refused, at.Add(d)) }
	for d := time.Duration(0); d < persistFor; d += time.Second {
		fail(d)
	}
	if stderr.String() != "" || !strings.HasPrefix(w.outstanding(at.Add(persistFor-time.Millisecond)), "S3 127.0.0.1:9: connection refused (") {
		t.Fatalf("warned before %s, or no cause outstanding with nothing answered: %q", persistFor, stderr.String())
	}
	fail(persistFor)
	if want := "swath: warning: S3 127.0.0.1:9: connection refused (retrying; 11 attempts; the run stops as stuck after 10m0s without progress)\n"; stderr.String() != want {
		t.Fatalf("stderr %q, want %q", stderr.String(), want)
	}
	for d := persistFor; d < persistFor+persistEvery; d += time.Second {
		fail(d)
	}
	if n := strings.Count(stderr.String(), "\n"); n != 1 || w.warnings.Load() != 1 {
		t.Fatalf("%d warnings within %s: %q", n, persistEvery, stderr.String())
	}
	fail(persistFor + persistEvery)
	if w.warnings.Load() != 2 {
		t.Fatalf("no repeat after %s: %q", persistEvery, stderr.String())
	}
	if o := w.outstanding(at.Add(persistFor + persistEvery)); !strings.HasPrefix(o, "S3 127.0.0.1:9: connection refused (") {
		t.Fatalf("outstanding %q", o)
	}
	// An answer ends the failure; a 404 is an answer that does not.
	end := at.Add(2 * persistEvery)
	w.exchange(source.Exchange{URL: u, Status: http.StatusNotFound}, end)
	if w.outstanding(end) == "" {
		t.Fatal("a 404 ended the failure")
	}
	w.exchange(source.Exchange{URL: u, Status: http.StatusOK}, end)
	if o := w.outstanding(end); o != "" {
		t.Fatalf("outstanding after an answer: %q", o)
	}
	w.exchange(source.Exchange{URL: u, Status: http.StatusServiceUnavailable}, end)
	if o := w.outstanding(end); o != "" {
		t.Fatalf("a new failure after an answer outstanding at once: %q", o)
	}
	for d := time.Duration(0); d <= persistFor; d += time.Second {
		w.exchange(source.Exchange{URL: u, Status: http.StatusServiceUnavailable}, end.Add(d))
	}
	if w.warnings.Load() != 3 || !strings.HasSuffix(stderr.String(), "S3 127.0.0.1:9: 503 Service Unavailable (retrying; 12 attempts; the run stops as stuck after 10m0s without progress)\n") {
		t.Fatalf("a new failure after an answer: %q", stderr.String())
	}
	// -q: no warnings.
	setLog(termOptions{quiet: 1, logFormat: logText}, "")
	n := len(stderr.String())
	for d := time.Duration(0); d <= persistFor; d += time.Second {
		w.exchange(source.Exchange{URL: &url.URL{Host: "other:1"}, Status: http.StatusBadGateway}, end.Add(d))
	}
	if len(stderr.String()) != n {
		t.Fatalf("-q printed %q", stderr.String()[n:])
	}
}

// TestPersistentFailureRun (D2): a GCS endpoint that cuts every
// connection warns without -v while the run retries, the run ends stuck
// with its statistics, its error naming the cause, and the report counts
// the warnings. (A cut connection is not a wrong address: the unreachable
// fail-fast does not apply; TestUnreachableEndpoint has refused ones.)
func TestPersistentFailureRun(t *testing.T) {
	stderr := captureSyncStderr(t)
	persistFor = 300 * time.Millisecond
	t.Cleanup(func() { persistFor = 10 * time.Second })
	srv := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { panic(http.ErrAbortHandler) }))
	t.Cleanup(srv.Close)
	host := srv.Listener.Addr().String()
	var err error
	dir := filepath.Join(t.TempDir(), "ds")
	report := filepath.Join(t.TempDir(), "report.json")
	err = run(context.Background(), []string{"gs://bkt", "--endpoint-url", "http://" + host + gcstest.Path, "--anonymous", "--stall-timeout", "2s",
		"--report", report, "-o", dir}, io.Discard, false)
	if exitCode(t, err) != exitStuck {
		t.Fatalf("exit %v", err)
	}
	// The cause in the platform's words (EOF, a reset).
	warning := regexp.MustCompile(`(?m)^swath: warning: GCS ` + regexp.QuoteMeta(host) + `: ([^(]+) \(retrying; \d+ attempts; the run stops as stuck after 2s without progress\)$`)
	s := stderr.String()
	m := warning.FindAllStringSubmatch(s, -1)
	if len(m) != 1 || !strings.Contains(s, "stopped: no progress within --stall-timeout") {
		t.Fatalf("stderr %q", s)
	}
	if !strings.Contains(err.Error(), "every request was failing: GCS "+host+": "+m[0][1]+" (") {
		t.Fatalf("the final error does not name the cause %q: %v", m[0][1], err)
	}
	var rep inventory.Report
	readJSON(t, report, &rep)
	if rep.Requests == nil || rep.Requests.FailureWarnings != 1 {
		t.Fatalf("report requests %+v", rep.Requests)
	}
}

// flakyGCS is a GCS endpoint whose first listing request answers 503.
func flakyGCS(t *testing.T) string {
	var n atomic.Int64
	h := gcstest.Handler(gcstest.Keys(3), 0)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if n.Add(1) == 1 {
			http.Error(w, `{"error":{"code":503,"message":"backend"}}`, http.StatusServiceUnavailable)
			return
		}
		h.ServeHTTP(w, r)
	}))
	t.Cleanup(srv.Close)
	return srv.URL + gcstest.Path
}

// TestVerbosity (G2): by default no start line and no request log; -v the
// start line saying where the rows go; -vv each failed request and retry
// with its cause, not the answered ones; -vvv every request.
func TestVerbosity(t *testing.T) {
	stderr := captureSyncStderr(t)
	start := regexp.MustCompile(`(?m)^swath: listing gs://bkt to stdout \(attempt [0-9a-f]{8}\)$`)
	failed := regexp.MustCompile(`(?m)^swath: request GET 127\.0\.0\.1:\d+/storage/v1/b/bkt/o\?\S*: 503 \(`)
	retry := regexp.MustCompile(`(?m)^swath: attempt 1 \S+/storage/v1/b/bkt/o\S* failed \(\w+\): .*; retrying in `)
	answered := regexp.MustCompile(`(?m)^swath: request GET 127\.0\.0\.1:\d+/storage/v1/b/bkt/o\?\S*: 200 \(`)
	for _, c := range []struct {
		flag                           string
		start, failed, retry, answered bool
	}{
		{"", false, false, false, false},
		{"-v", true, false, false, false},
		{"-vv", true, true, true, false},
		{"-vvv", true, true, true, true},
	} {
		args := []string{"gs://bkt", "--endpoint-url", flakyGCS(t), "--anonymous", "--workers", "1", "--no-progress", "--no-stats"}
		if c.flag != "" {
			args = append(args, c.flag)
		}
		stderr.mu.Lock()
		stderr.b.Reset()
		stderr.mu.Unlock()
		var out bytes.Buffer
		if err := run(context.Background(), args, &out, false); err != nil {
			t.Fatalf("%q: %v", c.flag, err)
		}
		s := stderr.String()
		if start.MatchString(s) != c.start || failed.MatchString(s) != c.failed || retry.MatchString(s) != c.retry || answered.MatchString(s) != c.answered {
			t.Fatalf("%q: stderr\n%s", c.flag, s)
		}
	}
	// A dataset run's start line names the directory.
	dir := filepath.Join(t.TempDir(), "ds")
	if err := run(context.Background(), []string{"gs://bkt", "--endpoint-url", flakyGCS(t), "--anonymous", "-v", "--no-stats", "-o", dir}, io.Discard, false); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(stderr.String(), "swath: listing gs://bkt to "+dir+" (attempt ") {
		t.Fatalf("stderr %s", stderr)
	}
}

// TestRequestPathRedacted: the request log shows a listing's own query
// parameters and redacts every other value (an Azure SAS, a continuation
// token).
func TestRequestPathRedacted(t *testing.T) {
	u, _ := url.Parse("https://acct.blob.core.windows.net/c?restype=container&comp=list&prefix=a%2Fb&marker=TOKEN&sv=2022-11-02&sig=SECRET&se=2030")
	want := "/c?comp=list&[redacted]&prefix=a%2Fb&restype=container&[redacted]&[redacted]&[redacted]"
	if got := requestPath(u); got != want {
		t.Fatalf("got  %s\nwant %s", got, want)
	}
	if got := requestPath(&url.URL{Path: "/b"}); got != "/b" {
		t.Fatalf("no query: %s", got)
	}
	// A malformed SAS is all name: nothing of it shows.
	if got := requestPath(&url.URL{Path: "/c", RawQuery: "comp=list&zTESTSECRET"}); got != "/c?comp=list&[redacted]" {
		t.Fatalf("malformed SAS: %s", got)
	}
}

// TestOneLineFailures (D1, D4): a refusal and a failure before any
// listing request was answered print the error line alone on stderr
// (an output inside the root advised without --overwrite, which it refuses),
// with no statistics, a verdict, outcome line or internal prefix; -v adds
// the outcome line, --log-format json prints only events. The report is
// written either way.
func TestOneLineFailures(t *testing.T) {
	t.Setenv("GOOGLE_APPLICATION_CREDENTIALS", "") // --anonymous warns of the developer's
	stderr := captureSyncStderr(t)
	ctx := context.Background()
	src := t.TempDir()
	os.WriteFile(filepath.Join(src, "f"), []byte("x"), 0o644)
	full := t.TempDir()
	os.WriteFile(filepath.Join(full, "other"), nil, 0o644)
	// An output inside the root: --overwrite is refused there too, so
	// neither refusal advises it.
	inTree := filepath.Join(src, "inv")
	os.Mkdir(inTree, 0o755)
	os.WriteFile(filepath.Join(inTree, "other"), nil, 0o644)
	const inTreeAdvice = "cannot replace an output inside the listed root (write the dataset to a new directory outside the listed root)\n"
	// An interrupted run inside the root: resumed, never --overwrite.
	inTreeRun := filepath.Join(src, "run")
	if j, err := journal.Create(inTreeRun, journal.Identity{Tool: "swath"}, nil); err != nil {
		t.Fatal(err)
	} else {
		j.Close()
	}
	missing := filepath.Join(t.TempDir(), "nosuchdir")
	nobucket := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, `{"error":{"code":404,"message":"The specified bucket does not exist."}}`, http.StatusNotFound)
	}))
	t.Cleanup(nobucket.Close)
	_, serr := os.Stat(missing)
	var pe *fs.PathError
	if !errors.As(serr, &pe) {
		t.Fatal(serr)
	}
	notFound := pe.Err.Error() // the platform's words
	// A dataset run.
	dataset := func(args ...string) []string { return append([]string{"list"}, args...) }
	for _, c := range []struct {
		name string
		args []string
		line string // the whole of stderr; "" checks one line
	}{
		{"not empty", dataset(src, "-o", full), "swath: " + full + ": output directory is not empty (use --overwrite to replace a previous dataset)\n"},
		{"not empty, inside the root", dataset(src, "-o", inTree), "swath: -o: " + inTree + ": output directory is not empty, and " + inTreeAdvice},
		{"overwrite inside the root", dataset(src, "-o", inTree, "--overwrite"), "swath: -o: " + inTree + ": " + inTreeAdvice},
		{"interrupted run inside the root", dataset(src, "-o", inTreeRun), "swath: -o: " + inTreeRun + ": output directory is not empty, and cannot replace an output inside the listed root: it holds an interrupted run (swath resume DIR continues it; a new dataset goes to a new directory outside the listed root)\n"},
		{"no such directory", []string{"du", missing}, "swath: " + missing + ": " + notFound + "\n"},
		{"no such directory, a dataset", dataset(missing, "-o", filepath.Join(t.TempDir(), "ds")), "swath: " + missing + ": " + notFound + "\n"},
		{"no such bucket", dataset("gs://bkt", "--endpoint-url", nobucket.URL+gcstest.Path, "--anonymous", "-o", filepath.Join(t.TempDir(), "ds")), ""},
	} {
		for _, mode := range []string{"", "-v", "--log-format=json"} {
			stderr.mu.Lock()
			stderr.b.Reset()
			stderr.mu.Unlock()
			report := filepath.Join(t.TempDir(), "report.json")
			args := append(append([]string{}, c.args...), "--report", report)
			if mode != "" {
				args = append(args, mode)
			}
			code := conclude(dispatch(ctx, args, io.Discard))
			var rep inventory.Report
			readJSON(t, report, &rep)
			if code == exitOK || rep.Outcome.ExitCode != code {
				t.Fatalf("%s %s: exit %d, report %+v", c.name, mode, code, rep.Outcome)
			}
			s := stderr.String()
			switch mode {
			case "":
				if (c.line != "" && s != c.line) || strings.Count(s, "\n") != 1 || !strings.HasPrefix(s, "swath: ") {
					t.Fatalf("%s: stderr %q, want %q", c.name, s, c.line)
				}
			case "-v":
				if !strings.Contains(s, "swath: outcome: {") || (c.line != "" && !strings.HasSuffix(s, c.line)) || strings.Contains(s, "\n  failed") || strings.Contains(s, "\n  refused") {
					t.Fatalf("%s -v: stderr %q", c.name, s)
				}
			default:
				for line := range strings.Lines(s) {
					var e map[string]any
					if json.Unmarshal([]byte(line), &e) != nil {
						t.Fatalf("%s json: not an event: %q", c.name, line)
					}
				}
				if !strings.Contains(s, `"event":"outcome"`) || !strings.Contains(s, fmt.Sprintf(`"exit_code":%d`, code)) {
					t.Fatalf("%s json: stderr %q", c.name, s)
				}
			}
			for _, bad := range []string{"prepare output", "root: ", "0 entries", "peak RSS"} {
				// "the listed root: it holds an interrupted run" is the refusal's
				// own wording, not an internal prefix.
				if strings.Contains(strings.ReplaceAll(s, "listed root: ", ""), bad) {
					t.Fatalf("%s %s: %q on stderr: %q", c.name, mode, bad, s)
				}
			}
		}
	}
	// --log-format before the command word, and a usage error under it.
	stderr.mu.Lock()
	stderr.b.Reset()
	stderr.mu.Unlock()
	if code := conclude(dispatch(ctx, []string{"--log-format", "json", "list"}, io.Discard)); code != exitUsage ||
		!strings.Contains(stderr.String(), `"event":"outcome","msg":"missing SOURCE","class":"usage","exit_code":2`) {
		t.Fatalf("exit %d, stderr %q", code, stderr.String())
	}
	if err := dispatch(ctx, []string{"list", src, "--log-format", "xml"}, io.Discard); !strings.Contains(fmt.Sprint(err), `--log-format "xml": want text or json`) {
		t.Fatalf("--log-format xml: %v", err)
	}
}

// TestJSONProgress: under --log-format json a run's progress records are
// events, whatever the terminal, and no statistics block is printed.
func TestJSONProgress(t *testing.T) {
	stderr := captureSyncStderr(t)
	was := stderrTerminal
	stderrTerminal = func() (bool, int) { return true, 120 }
	t.Cleanup(func() { stderrTerminal = was })
	src := t.TempDir()
	os.WriteFile(filepath.Join(src, "f"), []byte("x"), 0o644)
	if code := conclude(dispatch(context.Background(), []string{"--log-format=json", "du", src, "--progress-interval", "1s", "--stats"}, io.Discard)); code != exitOK {
		t.Fatalf("exit %d: %s", code, stderr)
	}
	s := stderr.String()
	for line := range strings.Lines(s) {
		var e map[string]any
		if json.Unmarshal([]byte(line), &e) != nil || strings.Contains(line, "\x1b") || strings.Contains(line, "\r") {
			t.Fatalf("not an event: %q", line)
		}
	}
	if !strings.Contains(s, `"event":"outcome","attempt_id":"`) || !strings.Contains(s, `"class":"ok","exit_code":0`) {
		t.Fatalf("stderr %q", s)
	}
}

// blockedWriter is a stderr nobody drains: every write, counted, blocks
// until release closes.
type blockedWriter struct {
	writes  atomic.Int64
	release chan struct{}
}

func (b *blockedWriter) Write(p []byte) (int, error) {
	b.writes.Add(1)
	<-b.release
	return len(p), nil
}

// bubbleGoroutines is how many goroutines are in a synctest bubble.
func bubbleGoroutines(t *testing.T) int {
	t.Helper()
	var stacks bytes.Buffer
	if err := pprof.Lookup("goroutine").WriteTo(&stacks, 2); err != nil {
		t.Fatal(err)
	}
	return len(regexp.MustCompile(`(?m)^goroutine .*synctest bubble`).FindAll(stacks.Bytes(), -1))
}

// TestBlockedStderrBounded: a stderr that does not drain holds bounded
// work. Thousands of request events from many goroutines leave one goroutine,
// its write under way, and the queue's lines, the rest dropped and counted; only the
// events sent before the first wait ends wait (diagWait, together), and the
// outcome line still gets its bounded attempt (two waits: before and after
// the kept lines ahead of it are shed). The bubble ends only once every
// goroutine the lines started has.
func TestBlockedStderrBounded(t *testing.T) {
	synctest.Test(t, testBlockedStderrBounded)
}

func testBlockedStderrBounded(t *testing.T) {
	b := &blockedWriter{release: make(chan struct{})}
	errOut = b
	t.Cleanup(func() { close(b.release); errOut = os.Stderr; logs.Store(nil) })
	setLog(termOptions{logFormat: logJSON, verbose: 3}, "a")
	base := dropped.Load()
	before := bubbleGoroutines(t)
	start := time.Now()
	var wg sync.WaitGroup
	const workers, each = 64, 100
	for range workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range each {
				elog().request(source.Exchange{Method: "GET", Status: 200, URL: &url.URL{Host: "h", Path: "/b"}})
			}
		}()
	}
	wg.Wait()
	if d := time.Since(start); d != diagWait {
		t.Errorf("%d events took %s, want one diagWait", workers*each, d)
	}
	if n := b.writes.Load(); n != 1 {
		t.Errorf("%d writes under way, want one", n)
	}
	synctest.Wait()
	if n := bubbleGoroutines(t) - before; before == 0 || n != 1 {
		t.Errorf("%d goroutines more than the %d before hold the lines, want one", n, before)
	}
	if n := dropped.Load() - base; n != workers*each-diagQueue-1 {
		t.Errorf("%d dropped of %d, want all but the queue's %d and the one being written", n, workers*each, diagQueue)
	}
	start = time.Now()
	conclude(errors.New("boom"))
	// Its wait, then one more once the kept lines ahead of it are shed;
	// not one per kept line (diagQueue of them).
	if d := time.Since(start); d != 2*diagWait {
		t.Errorf("the outcome line waited %s, want two diagWaits", d)
	}
}

// TestNeverAnsweredRunNamesCause (D2): a run that ends at its deadline
// with no request ever answered names the last failure's cause however
// short it was (before the persistent-failure warning is due), in its
// error line, in the JSON outcome's message and in the report's error.
func TestNeverAnsweredRunNamesCause(t *testing.T) {
	stderr := captureSyncStderr(t)
	host := porttest.Refused(t)
	report := filepath.Join(t.TempDir(), "report.json")
	err := dispatch(context.Background(), []string{"list", "gs://bkt", "--endpoint-url", "http://" + host + gcstest.Path, "--anonymous", "--max-duration", "1s",
		"--log-format", "json", "--report", report, "--columns", "key"}, io.Discard)
	if code := conclude(err); code != exitDeadline || !strings.Contains(err.Error(), "every request was failing: GCS "+host+": ") {
		t.Fatalf("exit %d: %v", code, err)
	}
	var ev struct {
		Msg string `json:"msg"`
	}
	lines := strings.Split(strings.TrimSpace(stderr.String()), "\n")
	if json.Unmarshal([]byte(lines[len(lines)-1]), &ev) != nil || !strings.Contains(ev.Msg, "every request was failing: GCS "+host) {
		t.Fatalf("outcome event %q", lines[len(lines)-1])
	}
	var rep inventory.Report
	readJSON(t, report, &rep)
	if !strings.Contains(rep.Outcome.Error, "every request was failing") {
		t.Fatalf("report error %q", rep.Outcome.Error)
	}
}

// slowReader is a stderr drained at about 1,000 bytes every 20 ms.
type slowReader struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (s *slowReader) Write(p []byte) (int, error) {
	for off := 0; off < len(p); off += 1000 {
		time.Sleep(20 * time.Millisecond)
		s.mu.Lock()
		s.b.Write(p[off:min(off+1000, len(p))])
		s.mu.Unlock()
	}
	return len(p), nil
}

// TestOutcomeBeforeBacklog: with a backlog of request events a slow
// reader cannot drain within the outcome's wait, the outcome goes before
// the queued events (which are dropped, counted) and is written by the
// time the command concludes: the last line the reader received.
func TestOutcomeBeforeBacklog(t *testing.T) {
	synctest.Test(t, testOutcomeBeforeBacklog)
}

func testOutcomeBeforeBacklog(t *testing.T) {
	r := &slowReader{}
	errOut = r
	t.Cleanup(func() { errOut = os.Stderr; logs.Store(nil) })
	setLog(termOptions{logFormat: logJSON, verbose: 3}, "a")
	base := dropped.Load()
	var wg sync.WaitGroup
	for range 64 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 100 {
				elog().request(source.Exchange{Method: "GET", Status: 200, URL: &url.URL{Host: "h", Path: "/" + strings.Repeat("p", 200)}})
			}
		}()
	}
	wg.Wait()
	conclude(&exitError{error: errDeadline, code: exitDeadline, out: outcome{Class: inventory.ClassDeadline, ExitCode: exitDeadline, Message: errDeadline.Error()}})
	r.mu.Lock()
	got := r.b.String()
	r.mu.Unlock()
	lines := strings.Split(strings.TrimSuffix(got, "\n"), "\n")
	var ev map[string]any
	if json.Unmarshal([]byte(lines[len(lines)-1]), &ev) != nil || ev["event"] != evOutcome || dropped.Load() == base {
		t.Fatalf("last line %q of %d, %d dropped", lines[len(lines)-1], len(lines), dropped.Load()-base)
	}
}

// TestStatusRecordsStayDisposable: with a redrawn progress line on an
// undrained stderr, status records (SIGUSR1) stay disposable through the
// progress-line coordinator, and warnings, kept, are bounded too: 1,200
// of each leave at most diagQueue of each class queued.
func TestStatusRecordsStayDisposable(t *testing.T) {
	b := &blockedWriter{release: make(chan struct{})}
	coord := &stderrCoord{w: b, line: "listing ..."}
	errOut = coord
	t.Cleanup(func() { close(b.release); errOut = os.Stderr; logs.Store(nil) })
	setLog(termOptions{}, "a")
	tt := &termUI{began: time.Now()}
	for range 1200 {
		tt.status(inventory.ProgressSnapshot{Rows: 1})
		elog().warn("test", "a warning")
	}
	diagMu.Lock()
	defer diagMu.Unlock()
	k := diagSinks[io.Writer(b)]
	n := map[lineClass]int{}
	for _, l := range k.queue {
		n[l.class]++
	}
	if n[disposable] > diagQueue || n[kept] > diagQueue {
		t.Fatalf("queued %d disposable, %d kept lines", n[disposable], n[kept])
	}
}
