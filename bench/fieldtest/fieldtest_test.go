// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"bytes"
	"context"
	"crypto/md5"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"maps"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/johannesboyne/gofakes3"
	"golang.org/x/text/unicode/norm"

	"github.com/varveio/swath/objfile"
)

// binaryDir holds the command under check, for the package's tests.
var binaryDir string

func TestMain(m *testing.M) {
	if strings.HasPrefix(filepath.Base(os.Args[0]), stubName) {
		os.Exit(stub(os.Args[1:]))
	}
	if strings.HasPrefix(filepath.Base(os.Args[0]), selfName) {
		main()
	}
	var err error
	if binaryDir, err = os.MkdirTemp("", "fieldtest-swath-"); err != nil {
		panic(err)
	}
	code := m.Run()
	os.RemoveAll(binaryDir)
	os.Exit(code)
}

// swathBinary builds the command, once.
var swathBinary = sync.OnceValues(func() (string, error) {
	bin := filepath.Join(binaryDir, "swath")
	if runtime.GOOS == "windows" {
		bin += ".exe" // os/exec runs a file there only by an executable extension
	}
	if out, err := exec.Command("go", "build", "-o", bin, "github.com/varveio/swath/cmd/swath").CombinedOutput(); err != nil {
		return "", fmt.Errorf("build: %v\n%s", err, out)
	}
	return bin, nil
})

func swathFor(t *testing.T) string {
	t.Helper()
	if testing.Short() {
		t.Skip("builds the binary")
	}
	bin, err := swathBinary()
	if err != nil {
		t.Fatal(err)
	}
	return bin
}

// The names under which the test's own binary is stub, and the command.
const (
	stubName = "stub-swath"
	selfName = "self-fieldtest"
)

// The variables that stub tells of: the SDK's switch, and one of the test's.
const (
	ignoreEndpoints = "AWS_IGNORE_CONFIGURED_ENDPOINT_URLS"
	stubMark        = "FIELDTEST_STUB_MARK"
	stubHang        = "FIELDTEST_STUB_HANG" // the URL that its version asks first
)

// stub stands in for swath: this test's own binary under another name. Its
// version is "stub"; any other run claims success after a thousand requests,
// and its log tells of none of them but only of what two variables hold.
func stub(args []string) int {
	if args[0] == "version" {
		if url := os.Getenv(stubHang); url != "" {
			http.Get(url) // which is not answered
		}
		fmt.Println("stub")
		return 0
	}
	fmt.Fprintf(os.Stderr, "%s=%s %s=%s\n", ignoreEndpoints, os.Getenv(ignoreEndpoints), stubMark, os.Getenv(stubMark))
	report := args[slices.Index(args, "--report")+1]
	if err := os.WriteFile(report, []byte(`{"outcome":{"class":"ok","complete":true,"stop_reason":"end_of_scope"},"requests":{"http_attempts":1000,"log_dropped":1000}}`), 0o644); err != nil {
		return 1
	}
	return 0
}

func stubSwath(t *testing.T) string {
	t.Helper()
	return testBinary(t, stubName)
}

// testBinary is a path at which the test's binary runs under the name.
func testBinary(t *testing.T, name string) string {
	t.Helper()
	self, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	b, err := os.ReadFile(self)
	if err != nil {
		t.Fatal(err)
	}
	bin := filepath.Join(t.TempDir(), name+".exe")
	if err := os.WriteFile(bin, b, 0o755); err != nil {
		t.Fatal(err)
	}
	t.Setenv("GORACE", "atexit_sleep_ms=0") // a binary built with -race else sleeps a second as it ends
	return bin
}

func runOf(t *testing.T, r *report, name string) run {
	t.Helper()
	for _, c := range r.Runs {
		if c.Case == name {
			return c
		}
	}
	t.Fatalf("the report has no run %q: %+v", name, r.Runs)
	return run{}
}

// anyTime holds every time a store may show.
func anyTime() window { return window{to: time.Now().Add(clockSkew)} }

// A fill of each kind of store writes its corpus and nothing else, one
// create-only request an object; a second one keeps every object as it is; a
// check with swath then passes every case, held to the time the fill
// prints, and writes nothing.
func TestFillAndCheck(t *testing.T) {
	bin := swathFor(t)
	for _, tc := range []struct {
		kind, denied string
		objects      int
		put          string // the method that creates an object
		serve        func(*testing.T) *provider
	}{
		{"aws", `refused with exit 1, cause "access_denied"`, 3113, http.MethodPut, serveAWS},
		{"gcs", "refused with exit 1", 3010, http.MethodPost, serveGCS},
		{"azure", "refused with exit ", 3010, http.MethodPut, serveAzure},
	} {
		t.Run(tc.kind, func(t *testing.T) {
			p := tc.serve(t)
			objects := p.site.objects()
			var out bytes.Buffer
			if err := fill(context.Background(), p.site, &out); err != nil {
				t.Fatal(err)
			}
			if sent := p.sent(); len(objects) != tc.objects || !maps.Equal(sent, map[string]int{tc.put: tc.objects}) {
				t.Errorf("a fill of %d objects sent %v, want %d %s", len(objects), sent, tc.objects, tc.put)
			}
			want := map[string]string{}
			for _, o := range objects {
				want[o.key] = string(o.body())
			}
			if !maps.Equal(p.contents(), want) {
				t.Error("the store does not hold the corpus, byte for byte")
			}
			_, filled, _ := strings.Cut(out.String(), "-filled ")
			when, err := parseWindow(strings.TrimSpace(filled))
			if err != nil || !strings.Contains(out.String(), fmt.Sprintf("%d objects written, 0 there already, 0 retries", tc.objects)) {
				t.Fatalf("the fill printed %q (%v)", out.String(), err)
			}

			out.Reset()
			if err := fill(context.Background(), p.site, &out); err != nil || !strings.Contains(out.String(), fmt.Sprintf("0 objects written, %d there already", tc.objects)) {
				t.Errorf("a second fill: %v\n%s\nwant every object kept", err, out.String())
			}
			p.sent()

			dir := t.TempDir()
			r, err := check(context.Background(), p.site, bin, dir, when)
			if err != nil {
				t.Fatal(err)
			}
			for method := range p.sent() {
				if method != http.MethodGet && method != http.MethodHead {
					t.Errorf("the check sent a %s", method)
				}
			}
			var cases []string
			for _, c := range r.Runs {
				cases = append(cases, c.Case)
				if c.Verdict != pass || c.Requests == 0 {
					t.Errorf("%s: %s after %d requests: %s", c.Case, c.Verdict, c.Requests, c.Reason)
				}
				if !strings.HasPrefix(c.Case, "list-") {
					continue
				}
				without := 0
				if tc.kind == "azure" {
					without = (tc.objects + noMD5 - 1) / noMD5
				}
				if c.Rows != tc.objects || c.NoMD5 != without {
					t.Errorf("%s: %d rows, %d without an MD5; want %d and %d", c.Case, c.Rows, c.NoMD5, tc.objects, without)
				}
			}
			if want := []string{"list-w1", "list-w64", "du", "anonymous"}; !slices.Equal(cases, want) {
				t.Errorf("the check ran %q, want %q", cases, want)
			}
			if c := runOf(t, r, "anonymous"); !strings.HasPrefix(c.Reason, tc.denied) {
				t.Errorf("anonymous: %s, want %s", c.Reason, tc.denied)
			}
			if r.Verdict != pass || r.Requests == 0 || r.Requests > r.Cap || r.Swath == "" || len(r.Binary) != 64 || r.Filled != when.String() {
				t.Errorf("report %+v: want a pass within the cap that names the binary and the times", r)
			}
			if _, err := os.Stat(filepath.Join(dir, "report.json")); err != nil {
				t.Error(err)
			}
			if tc.kind == "aws" {
				damaged(t, filepath.Join(dir, "list-w1"), p.site.store)
			}
		})
	}
}

// damaged changes one byte of a dataset's first part, which readDataset must
// then refuse.
func damaged(t *testing.T, dir string, s store) {
	t.Helper()
	parts, err := filepath.Glob(filepath.Join(dir, "data", "*.parquet"))
	if err != nil || len(parts) == 0 {
		t.Fatalf("the dataset has no parts (%v)", err)
	}
	b, err := os.ReadFile(parts[0])
	if err != nil {
		t.Fatal(err)
	}
	b[len(b)/2] ^= 0xFF
	if err := os.WriteFile(parts[0], b, 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := readDataset(context.Background(), dir, s); err == nil || !strings.Contains(err.Error(), "the dataset is not valid") {
		t.Errorf("a dataset with a damaged part: %v; want it not valid", err)
	}
}

// A store that does not hold the corpus fails the check, with each
// difference named.
func TestCheckFindsDifferences(t *testing.T) {
	bin := swathFor(t)
	s, st := serve(t, "aws")
	stock(t, s, st)
	checked := func(t *testing.T, ctx context.Context, st site) (*report, string) {
		t.Helper()
		dir := t.TempDir()
		r, err := check(ctx, st, bin, dir, anyTime())
		if err != nil {
			t.Fatal(err)
		}
		return r, dir
	}
	testPublic(t, s, st, checked)
	testCheckBudget(t, s, st, checked)

	// The last: the missing object is not put back.
	t.Run("changed", func(t *testing.T) {
		var some []object // one for each difference
		for _, o := range st.objects() {
			if o.suite == "core" && o.size > 0 {
				some = append(some, o)
			}
		}
		size, content, modified, missing := some[0], some[1], some[2], some[3].key
		extra := missing + "-extra"
		s.remove(t, missing)
		s.add(t, extra, "")
		s.relist(func(page []*gofakes3.Content) {
			for _, c := range page {
				switch c.Key {
				case size.key:
					c.Size++
				case content.key:
					c.ETag = `"0123"`
				case modified.key:
					c.LastModified = gofakes3.NewContentTime(time.Now().Add(24 * time.Hour))
				}
			}
		})
		r, _ := checked(t, context.Background(), st)
		if r.Verdict != fail || !strings.HasPrefix(r.Reason, "list-w1: 5 differences, the first: ") {
			t.Errorf("verdict %s (%s), want a failure that begins with list-w1's five differences", r.Verdict, r.Reason)
		}
		for _, name := range []string{"list-w1", "list-w64"} {
			c := runOf(t, r, name)
			if c.Verdict != fail || c.differences == nil || c.Count != 5 {
				t.Errorf("%s: %s, %s; want five differences", name, c.Verdict, c.Reason)
				continue
			}
			for _, want := range []string{
				fmt.Sprintf("%q has size %d, want %d", size.key, size.size+1, size.size),
				fmt.Sprintf(`%q has MD5 "0123", want`, content.key),
				fmt.Sprintf("%q was modified", modified.key),
				fmt.Sprintf("%q is missing", missing),
				fmt.Sprintf("%q is extra", extra),
			} {
				if !slices.ContainsFunc(c.Sample, func(s string) bool { return strings.Contains(s, want) }) {
					t.Errorf("%s: %q does not say: %s", name, c.Sample, want)
				}
			}
		}
		// The object taken for one with no bytes leaves the count as it was.
		sample := strings.Join(runOf(t, r, "du").Sample, "\n")
		if c := runOf(t, r, "du"); c.Verdict != fail || !strings.Contains(sample, `row 1 ("r1/"): size is `) || !strings.Contains(sample, `row 1 ("r1/"): max_last_modified is `) {
			t.Errorf("du: %s, %s; want it to fail for the root's time and size", c.Verdict, sample)
		}
		if c := runOf(t, r, "anonymous"); c.Verdict != pass {
			t.Errorf("anonymous: %s (%s)", c.Verdict, c.Reason)
		}
	})
}

type checkFunc func(t *testing.T, ctx context.Context, st site) (*report, string)

// testPublic: a corpus anyone may list fails the negative case, and only
// that.
func testPublic(t *testing.T, s *fakeStore, st site, checked checkFunc) {
	t.Run("public", func(t *testing.T) {
		s.hook(func(_ int, _ http.ResponseWriter, r *http.Request) bool {
			r.Header.Set("Authorization", "any")
			return false
		})
		defer s.hook(nil)
		r, _ := checked(t, context.Background(), st)
		for _, c := range r.Runs {
			if want := map[bool]string{true: fail, false: pass}[c.Case == "anonymous"]; c.Verdict != want {
				t.Errorf("%s: %s (%s), want %s", c.Case, c.Verdict, c.Reason, want)
			}
		}
		if c := runOf(t, r, "anonymous"); r.Verdict != fail || !strings.Contains(c.Reason, `want exit 1, cause "access_denied"`) {
			t.Errorf("verdict %s (%s), want the anonymous case to fail for its exit", r.Verdict, c.Reason)
		}
		// So it does on a store that no cause is known of.
		st.denied = ""
		k := &checker{site: st, bin: swathFor(t), dir: t.TempDir(), report: report{Cap: st.caps.checkRequests}}
		if c := k.anonymous(context.Background()); c.Verdict != fail || !strings.Contains(c.Reason, "exit 0, cause \"\": want it refused") {
			t.Errorf("anonymous, any cause: %s (%s), want it to fail for exit 0", c.Verdict, c.Reason)
		}
	})
}

// testCheckBudget: the request cap ends the check as incomplete, in the run
// that passes it, and no run follows.
func testCheckBudget(t *testing.T, s *fakeStore, st site, checked checkFunc) {
	st.caps.checkRequests = 2 // the corpus is four pages
	t.Run("budget", func(t *testing.T) {
		// The request after the one that passes the cap is held: the run ends
		// only by being killed.
		var sent atomic.Int64
		s.hook(func(_ int, w http.ResponseWriter, r *http.Request) bool {
			switch n := sent.Add(1); {
			case n <= 3:
				return false
			case n == 4:
				<-r.Context().Done()
			default:
				refuse(w, http.StatusForbidden, "AccessDenied")
			}
			return true
		})
		defer s.hook(nil)
		r, dir := checked(t, context.Background(), st)
		if r.Verdict != incomplete || len(r.Runs) != 1 || r.Runs[0].Case != "list-w1" || !strings.Contains(r.Reason, errCap.Error()) {
			t.Errorf("report %+v: want an incomplete check that stopped in list-w1 at the cap", r)
		}
		if _, err := os.Stat(filepath.Join(dir, "list-w1.report.json")); !errors.Is(err, fs.ErrNotExist) {
			t.Errorf("swath came to its report (%v): it was not killed at the cap", err)
		}
		// One worker has one request in flight when it is killed.
		if n := sent.Load(); n < 3 || n > 4 {
			t.Errorf("the store saw %d requests of a check capped at 2, want 3 or 4", n)
		}
	})
	// A log that cannot be written does not end the counting.
	t.Run("budget with a full disk", func(t *testing.T) {
		if _, err := os.Stat("/dev/full"); err != nil {
			t.Skip("no /dev/full")
		}
		var sent atomic.Int64
		s.hook(func(_ int, _ http.ResponseWriter, r *http.Request) bool {
			if sent.Add(1) <= 3 {
				return false
			}
			<-r.Context().Done()
			return true
		})
		defer s.hook(nil)
		bin, err := swathBinary()
		if err != nil {
			t.Fatal(err)
		}
		k := &checker{site: st, bin: bin, dir: t.TempDir(), report: report{Cap: 2}}
		if err := os.Symlink("/dev/full", filepath.Join(k.dir, "list-w1.log")); err != nil {
			t.Fatal(err)
		}
		if r := k.list(context.Background(), 1); r.Verdict != incomplete || !strings.Contains(r.Reason, errCap.Error()) {
			t.Errorf("%s (%s), want incomplete at the cap", r.Verdict, r.Reason)
		}
		if _, err := os.Stat(filepath.Join(k.dir, "list-w1.report.json")); !errors.Is(err, fs.ErrNotExist) {
			t.Errorf("swath came to its report (%v): it was not killed at the cap", err)
		}
		// Within the cap, the run is not taken for a whole one either.
		s.hook(nil)
		k.report = report{Cap: 1000}
		if r := k.list(context.Background(), 1); r.Verdict != incomplete || !strings.Contains(r.Reason, "swath's log is lost") {
			t.Errorf("%s (%s), want incomplete for the lost log", r.Verdict, r.Reason)
		}
	})
	// A signal ends the run it finds, and the check with it.
	t.Run("interrupted", func(t *testing.T) {
		st := st
		st.caps.checkRequests = defaultCaps.checkRequests
		ctx, cancel := context.WithCancelCause(context.Background())
		s.hook(func(_ int, _ http.ResponseWriter, r *http.Request) bool {
			cancel(errors.New("a signal"))
			<-r.Context().Done()
			return true
		})
		defer s.hook(nil)
		r, _ := checked(t, ctx, st)
		if r.Verdict != incomplete || len(r.Runs) != 1 || r.Reason != "list-w1: a signal" {
			t.Errorf("report %+v: want an incomplete check that the signal ended in list-w1", r)
		}
	})
}

// capFrom has the time cap run, for real, only from the first call of start:
// a test calls it where it holds the work, so that no slow machine spends the
// cap before. start reports whether a cap was asked for by then; without one,
// the test must end the held work itself. The cap is the real one again at
// the test's end.
func capFrom(t *testing.T) (start func() bool) {
	real := withTimeCap
	t.Cleanup(func() { withTimeCap = real })
	var capped atomic.Bool
	started := make(chan struct{})
	withTimeCap = func(ctx context.Context, limit time.Duration, why error) (context.Context, context.CancelFunc) {
		capped.Store(true)
		ctx, cancel := context.WithCancelCause(ctx)
		go func() {
			select {
			case <-started:
			case <-ctx.Done():
				return
			}
			running, stop := real(ctx, limit, why)
			defer stop()
			<-running.Done()
			cancel(context.Cause(running))
		}()
		return ctx, func() { cancel(nil) }
	}
	var once sync.Once
	return func() bool {
		once.Do(func() { close(started) })
		return capped.Load()
	}
}

// Whatever ends a fill, it says so, sends nothing over a cap and writes over
// nothing; the same command then goes on, and the store holds the corpus.
func TestFillStops(t *testing.T) {
	aws, err := lookup("aws")
	if err != nil {
		t.Fatal(err)
	}
	st, err := siteAt("s3://bkt/r1", aws)
	if err != nil {
		t.Fatal(err)
	}
	key := st.objects()[1500].key
	// hold keeps a request until the client gives it up.
	hold := func(r *http.Request) bool {
		io.Copy(io.Discard, r.Body) // the server sees the client leave only then
		<-r.Context().Done()
		return true
	}
	for _, tc := range []struct {
		name     string
		site     func(*site)
		store    func(*testing.T, *fakeStore, context.CancelFunc)
		want     string
		requests int  // the most the store may see, if above 0; -1: none
		stuck    bool // an object that is not the corpus's: the next fill stops too
	}{
		{name: "refused", want: fmt.Sprintf("write %q:", key), store: func(_ *testing.T, s *fakeStore, _ context.CancelFunc) {
			s.before = func(_ int, w http.ResponseWriter, r *http.Request) bool {
				if keyOf(r) != key {
					return false
				}
				refuse(w, 400, "InvalidObjectName")
				return true
			}
		}},
		{name: "another object at a key", want: "another object stands there", stuck: true, store: func(t *testing.T, s *fakeStore, _ context.CancelFunc) {
			s.add(t, key, "not the corpus's")
		}},
		{name: "a larger object at a key", want: "larger than the read's limit", stuck: true, store: func(t *testing.T, s *fakeStore, _ context.CancelFunc) {
			s.add(t, key, strings.Repeat("x", maxSize+1))
		}},
		{name: "no permission to read", want: "an object stands there, and could not be read to compare it", store: func(t *testing.T, s *fakeStore, _ context.CancelFunc) {
			i := slices.IndexFunc(st.objects(), func(o object) bool { return o.key == key })
			s.add(t, key, string(st.objects()[i].body()))
			s.before = func(_ int, w http.ResponseWriter, r *http.Request) bool {
				if r.Method == http.MethodPut {
					return false
				}
				refuse(w, http.StatusForbidden, "AccessDenied")
				return true
			}
		}},
		// One writer sends a write and its one retry.
		{name: "retries spent", want: "the fill's retries are spent: 1, the last after", requests: 2,
			site: func(st *site) { st.caps.fillRetries, st.caps.fillWorkers = 1, 1 }, store: func(_ *testing.T, s *fakeStore, _ context.CancelFunc) {
				s.before = func(_ int, w http.ResponseWriter, _ *http.Request) bool { refuse(w, 503, "SlowDown"); return true }
			}},
		{name: "byte cap", want: "over the cap of 1000", site: func(st *site) { st.caps.fillBytes = 1000 }, requests: -1},
		{name: "interrupted", want: "context canceled", store: func(_ *testing.T, s *fakeStore, cancel context.CancelFunc) {
			s.before = func(n int, _ http.ResponseWriter, _ *http.Request) bool {
				if n == 100 {
					cancel()
				}
				return false
			}
		}},
		// Every request is held until the cap, which starts to run at the first.
		{name: "time cap", want: "the fill took longer than 10ms", requests: defaultCaps.fillWorkers,
			site: func(st *site) { st.caps.fillTime = 10 * time.Millisecond }, store: func(t *testing.T, s *fakeStore, cancel context.CancelFunc) {
				start := capFrom(t)
				s.before = func(_ int, _ http.ResponseWriter, r *http.Request) bool {
					if !start() {
						cancel()
					}
					return hold(r)
				}
			}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s, st := serve(t, "aws")
			intact := st
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			if tc.site != nil {
				tc.site(&st)
			}
			if tc.store != nil {
				tc.store(t, s, cancel)
			}
			ctx, stop := st.timed(ctx, "fill")
			defer stop()
			var out bytes.Buffer
			if err := fill(ctx, st, &out); err == nil || !strings.Contains(err.Error(), tc.want) || out.Len() > 0 {
				t.Fatalf("fill: %v\n%s\nwant only an error with %q", err, out.String(), tc.want)
			}
			if n := s.seen(); tc.requests != 0 && n > max(tc.requests, 0) {
				t.Errorf("the store saw %d requests, want at most %d", n, max(tc.requests, 0))
			}
			s.hook(nil)
			want := map[string]string{}
			for _, o := range intact.objects() {
				want[o.key] = string(o.body())
			}
			err := fill(context.Background(), intact, &out)
			if tc.stuck {
				if held := s.contents(t)[key]; err == nil || !strings.Contains(err.Error(), tc.want) || held == want[key] {
					t.Errorf("the next fill: %v; want it stopped, and the object as it was", err)
				}
				return
			}
			if err != nil || !maps.Equal(s.contents(t), want) {
				t.Errorf("the next fill: %v; want it to leave the whole corpus", err)
			}
		})
	}
}

// A write that landed though its answer was a failure is sent again, finds
// the object, and is taken for done.
func TestFillLostAnswer(t *testing.T) {
	s, st := serve(t, "aws")
	key := st.objects()[7].key
	var sent atomic.Int64
	s.hook(func(_ int, w http.ResponseWriter, r *http.Request) bool {
		if keyOf(r) != key || r.Method != http.MethodPut || sent.Add(1) > 1 {
			return false
		}
		s.handler.ServeHTTP(httptest.NewRecorder(), r)
		refuse(w, 500, "InternalError")
		return true
	})
	var out bytes.Buffer
	if err := fill(context.Background(), st, &out); err != nil || sent.Load() != 2 || !strings.Contains(out.String(), "3112 objects written, 1 there already, 1 retries") {
		t.Errorf("fill: %v after %d sends\n%s", err, sent.Load(), out.String())
	}
}

// compare tells each kind of difference, and holds the rows in the order
// they came: a row out of place is told even when every row is there.
func TestCompare(t *testing.T) {
	at := time.Date(2026, 12, 30, 0, 0, 0, 0, time.UTC)
	when := window{at, at.Add(time.Hour)}
	want := []row{{key: "a", size: 1, md5: "ma"}, {key: "b", size: 2, md5: "mb"}, {key: "c", size: 3, md5: "mc"}, {key: "d", size: 4, md5: "md"}}
	listed := slices.Clone(want)
	for i := range listed {
		listed[i].modified = at.Add(time.Duration(i) * 20 * time.Minute) // both ends of the window are in it
	}
	with := func(edit func([]row) []row) []row { return edit(slices.Clone(listed)) }
	for _, tc := range []struct {
		name string
		got  []row
		want []string
	}{
		{"equal", listed, nil},
		{"missing", with(func(r []row) []row { return slices.Delete(r, 1, 2) }), []string{`"b" is missing`}},
		{"extra", with(func(r []row) []row { return append(r, row{key: "e"}) }), []string{`row 5: "e" is extra`}},
		{"repeated", with(func(r []row) []row { return slices.Insert(r, 1, r[0]) }), []string{`row 2: "a" is repeated`}},
		{"out of order", with(func(r []row) []row { r[1], r[2] = r[2], r[1]; return r }), []string{`row 3: "b" is out of order: it follows "c"`}},
		{"size", with(func(r []row) []row { r[0].size = 9; return r }), []string{`"a" has size 9, want 1`}},
		{"content", with(func(r []row) []row { r[0].md5 = "x"; return r }), []string{`"a" has MD5 "x", want "ma"`}},
		{"no MD5", with(func(r []row) []row { r[0].md5 = ""; return r }), []string{`"a" has MD5 "", want "ma"`}},
		{"early", with(func(r []row) []row { r[0].modified = at.Add(-time.Microsecond); return r }), []string{`"a" was modified 2026-12-29T23:59:59.999999Z, not within 2026-12-30T00:00:00Z/2026-12-30T01:00:00Z`}},
		{"late", with(func(r []row) []row { r[3].modified = when.to.Add(time.Microsecond); return r }), []string{`"d" was modified 2026-12-30T01:00:00.000001Z, not within 2026-12-30T00:00:00Z/2026-12-30T01:00:00Z`}},
	} {
		if d := compare(want, tc.got, when); d.Count != len(tc.want) || !slices.Equal(d.Sample, tc.want) {
			t.Errorf("%s: %d differences %q, want %q", tc.name, d.Count, d.Sample, tc.want)
		}
	}
	// Any time up to now is no time at all, and none that is to come.
	for _, at := range []time.Time{{}, time.UnixMicro(0), time.Now().Add(time.Hour)} {
		if anyTime().holds(at) {
			t.Errorf("%s passes for the time of a write", at)
		}
	}
	// Every difference is counted, and the first ones told.
	if d := compare(want, nil, when); d.Count != 4 {
		t.Errorf("%d differences of an empty listing, want 4", d.Count)
	}
	if d := compare(make([]row, 0), slices.Repeat([]row{{key: "x"}}, maxDifferences+5), when); d.Count != maxDifferences+5 || len(d.Sample) != maxDifferences {
		t.Errorf("%d differences, %d told; want %d and %d", d.Count, len(d.Sample), maxDifferences+5, maxDifferences)
	}
}

// A window reads back as it is written, and nothing else is one.
func TestParseWindow(t *testing.T) {
	const s = "2026-12-30T00:00:00Z/2026-12-30T00:10:00Z"
	if w, err := parseWindow(s); err != nil || w.String() != s {
		t.Errorf("%s reads as %s, %v", s, w, err)
	}
	for _, s := range []string{"2026-12-30T00:00:00Z", "/", "today/tomorrow", "2026-12-30T00:10:00Z/2026-12-30T00:00:00Z"} {
		if _, err := parseWindow(s); err == nil {
			t.Errorf("%q was read", s)
		}
	}
}

// The totals swath du is to print: every prefix to duDepth, in byte order,
// each with all that is under it.
func TestTotals(t *testing.T) {
	got := totals("r1/", []row{
		{key: "r1/cases/m/"},
		{key: "r1/cases/m/a/deep", size: 5},
		{key: "r1/core/x", size: 7},
		{key: "r1/top", size: 1},
	})
	want := []total{
		{"total", 0, "r1/", 4, 13, 0, nil, 4, "size", "name", false},
		{"prefix", 1, "r1/cases/", 2, 5, 0, nil, 2, "size", "name", false},
		{"prefix", 2, "r1/cases/m/", 2, 5, 0, nil, 2, "size", "name", false},
		{"prefix", 1, "r1/core/", 1, 7, 0, nil, 1, "size", "name", false},
	}
	if !slices.Equal(got, want) {
		t.Errorf("totals\n%+v\nwant\n%+v", got, want)
	}
}

// A total is held to every field swath du documents for a bucket, and an
// unknown figure (null) is not a zero one.
func TestCompareTotals(t *testing.T) {
	at := time.Date(2026, 12, 30, 0, 0, 0, 0, time.UTC)
	when := window{at, at.Add(time.Second)}
	want := totals("r1/", []row{{key: "r1/a/"}})
	const printed = `{"row_type":"total","depth":0,"prefix":"r1/","objects":1,"size":0,"size_missing":0,"allocated_bytes":null,"allocated_bytes_missing":1,"max_last_modified":"2026-12-30T00:00:00Z","primary":"size","sort":"name","links_once":false}
{"row_type":"prefix","depth":1,"prefix":"r1/a/","objects":1,"size":0,"size_missing":0,"allocated_bytes":null,"allocated_bytes_missing":1,"max_last_modified":"2026-12-30T00:00:00.000Z","primary":"size","sort":"name","links_once":false}
`
	second := strings.Index(printed, "\n") + 1
	for _, tc := range []struct{ name, old, new, want string }{
		{"equal", "", "", ""},
		{"null size", `"size":0`, `"size":null`, `row 1 ("r1/"): size is <nil>, want 0`},
		{"no size", `"size":0,`, ``, `row 1 ("r1/"): size is <nil>, want 0`},
		{"row type", `"total"`, `"prefix"`, `row 1 ("r1/"): row_type is prefix, want total`},
		{"allocated", `"allocated_bytes":null`, `"allocated_bytes":0`, `row 1 ("r1/"): allocated_bytes is 0, want <nil>`},
		{"no allocated", `"allocated_bytes":null,`, ``, `row 1 ("r1/"): allocated_bytes is <nil>, want <nil>`},
		{"primary", `"primary":"size"`, `"primary":"allocated_bytes"`, `row 1 ("r1/"): primary is allocated_bytes, want size`},
		{"sort", `"sort":"name"`, `"sort":"size"`, `row 1 ("r1/"): sort is size, want name`},
		{"links", `"links_once":false`, `"links_once":true`, `row 1 ("r1/"): links_once is true, want false`},
		{"late", `00:00Z`, `00:02Z`, `row 1 ("r1/"): max_last_modified is 2026-12-30T00:00:02Z, not within 2026-12-30T00:00:00Z/2026-12-30T00:00:01Z`},
		{"no time", `"2026-12-30T00:00:00Z"`, `null`, `row 1 ("r1/"): max_last_modified is <nil>, not within 2026-12-30T00:00:00Z/2026-12-30T00:00:01Z`},
		{"missing", printed[second:], ``, `"r1/a/" is missing`},
		{"extra", printed[:second], printed[:second] + printed[second:], `row 3: "r1/a/" is extra`},
	} {
		_, d, err := compareTotals(want, []byte(strings.Replace(printed, tc.old, tc.new, 1)), when)
		if err != nil {
			t.Errorf("%s: %v", tc.name, err)
		}
		if tc.want == "" && d.Count != 0 || tc.want != "" && (d.Count != 1 || d.Sample[0] != tc.want) {
			t.Errorf("%s: %d differences %q, want %q", tc.name, d.Count, d.Sample, tc.want)
		}
	}
	if _, _, err := compareTotals(want, []byte(`{"depth":`), when); err == nil {
		t.Error("a torn row was read")
	}
}

// swath's own report has the last word on its requests: its log may drop
// lines, and then nothing kills the run at the cap.
func TestCheckTrustsTheReportsCount(t *testing.T) {
	_, st := serve(t, "aws")
	st.caps.checkRequests = 999
	r, err := check(context.Background(), st, stubSwath(t), t.TempDir(), anyTime())
	if err != nil {
		t.Fatal(err)
	}
	if r.Verdict != incomplete || len(r.Runs) != 1 || r.Runs[0].Requests != 1000 || !strings.Contains(r.Reason, errCap.Error()) {
		t.Errorf("report %+v: want an incomplete check after the 1,000 requests of one run", r)
	}
}

// swath runs in the caller's environment, and is told the endpoint and the
// region of the options, or that the environment's endpoint is not meant.
func TestSwathIsToldWhereToList(t *testing.T) {
	bin := stubSwath(t)
	hostEnv(t)
	t.Setenv(stubMark, "inherited")
	for _, tc := range []struct {
		kind, where, endpoint, region string
		args                          []string // where to list, as swath is told
		ignore                        string
	}{
		{"aws", "s3://bkt/r1/", "http://127.0.0.1:1", "eu-west-1", []string{"--endpoint-url", "http://127.0.0.1:1", "--s3-region", "eu-west-1"}, ""},
		{"aws", "s3://bkt/r1/", "", "", nil, "true"},
		{"r2", "s3://bkt/r1/", "http://127.0.0.1:1", "", []string{"--endpoint-url", "http://127.0.0.1:1", "--s3-region", "auto"}, ""},
		{"gcs", "gs://bkt/r1/", "", "", nil, "true"},
		{"azure", "az://acct/bkt/r1/", "http://127.0.0.1:1", "", []string{"--endpoint-url", "http://127.0.0.1:1"}, ""},
	} {
		st := siteOf(t, tc.kind, tc.where, tc.endpoint, tc.region)
		st.caps.checkRequests = 999 // which the stub's first run passes
		dir := t.TempDir()
		r, err := check(context.Background(), st, bin, dir, anyTime())
		if err != nil {
			t.Fatal(err)
		}
		args := r.Runs[0].Args
		if got := args[slices.Index(args, "--max-duration")+2:]; args[1] != tc.where || !slices.Equal(got, tc.args) {
			t.Errorf("%s at %q: swath ran with %q", tc.kind, tc.endpoint, args)
		}
		log, err := os.ReadFile(filepath.Join(dir, "list-w1.log"))
		if want := fmt.Sprintf("%s=%s %s=inherited\n", ignoreEndpoints, tc.ignore, stubMark); err != nil || string(log) != want {
			t.Errorf("%s at %q: the stub told of %q (%v), want %q", tc.kind, tc.endpoint, log, err, want)
		}
		if r.Store != tc.kind || r.Source != tc.where || r.Endpoint != tc.endpoint || r.Region != st.region {
			t.Errorf("the report does not say what was listed: %+v", r)
		}
	}
}

// Nothing runs once a run would have none of the cap left, or the check is
// over: neither says anything of swath.
func TestCheckStartsNothing(t *testing.T) {
	bin := stubSwath(t)
	s, st := serve(t, "aws")
	canceled, cancel := context.WithCancelCause(context.Background())
	cancel(errors.New("the check is over"))
	for _, tc := range []struct {
		name string
		ctx  context.Context
		sent int64 // of a cap of 10
		want string
	}{
		{"nothing left", context.Background(), 10, "none is left of 10"},
		{"canceled", canceled, 0, "the check is over"},
	} {
		k := &checker{site: st, bin: bin, dir: t.TempDir(), report: report{Cap: 10, Requests: tc.sent}}
		for name, f := range map[string]func(context.Context) run{"list": func(ctx context.Context) run { return k.list(ctx, 64) }, "du": k.du, "anonymous": k.anonymous} {
			if r := f(tc.ctx); r.Verdict != incomplete || !strings.Contains(r.Reason, tc.want) {
				t.Errorf("%s, %s: %s (%s), want incomplete: %s", tc.name, name, r.Verdict, r.Reason, tc.want)
			}
		}
		if left, err := filepath.Glob(filepath.Join(k.dir, "*.report.json")); err != nil || len(left) > 0 {
			t.Errorf("%s: a run came to its report: %q (%v)", tc.name, left, err)
		}
	}
	if requests := s.seen(); requests != 0 {
		t.Errorf("the store saw %d requests, want none", requests)
	}
}

// awsDigest is the whole corpus's under r1/.
const awsDigest = "a700b244e01d491cbceb660d92bc48ddf7a23183a16b7be99f4b74e7de48c471"

// The corpus is what the buckets filled so far hold: a change to a suite, a
// shape or the derivation of a size makes another corpus. Change these digests
// only for a change that is worth new fills.
func TestCorpusPinned(t *testing.T) {
	const core = "b01f0814beba3281aaf5cf5c4e7784842f0f2f98ec50f0c9ef7ff8dec87e5474"
	for _, tc := range []struct {
		where, kind string
		objects     int
		bytes       int64
		digest      string
	}{
		{"s3://bkt/r1", "aws", 3113, 5738698, awsDigest},
		{"s3://bkt/r1", "r2", 3010, 5576354, core},
		{"gs://bkt/r1", "gcs", 3010, 5576354, core},
		{"az://acct/bkt/r1", "azure", 3010, 5576354, core},
	} {
		k, err := lookup(tc.kind)
		if err != nil {
			t.Fatal(err)
		}
		st, err := siteAt(tc.where, k)
		if err != nil {
			t.Fatal(err)
		}
		objects := st.objects()
		empty := 0
		for i, o := range objects {
			if o.size == 0 {
				empty++
			}
			if i > 0 && objects[i-1].key >= o.key {
				t.Fatalf("%s: %q follows %q", tc.kind, o.key, objects[i-1].key)
			}
			if !strings.HasPrefix(o.key, "r1/"+o.suite+"/") || len(o.key) > maxKey || o.size > maxSize || strings.HasSuffix(o.key, "/") && o.size != 0 || int64(len(o.body())) != o.size {
				t.Errorf("%s: object %+v is not of its suite, or too long, too large, or a marker with a body", tc.kind, o)
			}
		}
		if len(objects) != tc.objects || size(objects) != tc.bytes || st.digest() != tc.digest {
			t.Errorf("%s: %d objects, %d bytes, digest %s; want %d, %d, %s", tc.kind, len(objects), size(objects), st.digest(), tc.objects, tc.bytes, tc.digest)
		}
		if empty < len(objects)/15 || empty > len(objects)/6 {
			t.Errorf("%s: %d empty objects of %d, want about one in ten", tc.kind, empty, len(objects))
		}
	}
	// The longest keys are S3's limit to the byte, whatever the prefix, and
	// the longest prefix leaves them all apart: corpus panics otherwise.
	for _, prefix := range []string{"r1/", strings.Repeat("p", maxPrefix-1) + "/"} {
		longest, atLimit := 0, 0
		for _, o := range corpus(prefix) {
			if longest = max(longest, len(o.key)); len(o.key) >= maxKey-1 {
				atLimit++
			}
			if o.suite == "cases/long-segments" && len(o.key)-strings.LastIndex(o.key, "/")-1 < maxKey/2 {
				t.Errorf("prefix of %d bytes: the last segment of %q is not most of it", len(prefix), o.key)
			}
		}
		if longest != maxKey || atLimit != 12 {
			t.Errorf("prefix of %d bytes: the longest key is %d bytes and %d are at the limit, want %d and 12", len(prefix), longest, atLimit, maxKey)
		}
	}
}

// plan -keys tells another program's test the whole corpus, each object as a
// line of JSON whatever its key holds: what the lines say has the pinned
// digest, and their MD5s are those of what a fill writes.
func TestPlanKeys(t *testing.T) {
	var out, errs bytes.Buffer
	if code := command(context.Background(), []string{"plan", "s3://bkt/r1", "-store", "aws", "-keys"}, &out, &errs); code != 0 {
		t.Fatalf("exit %d\n%s", code, errs.String())
	}
	h := sha256.New()
	for line := range strings.Lines(out.String()) {
		var o struct {
			Key  string
			Size int64
			MD5  string
		}
		if err := json.Unmarshal([]byte(line), &o); err != nil {
			t.Fatalf("%q: %v", line, err)
		}
		fmt.Fprintf(h, "%q %d\n", o.Key, o.Size)
		if sum := md5.Sum(corpusObject("", o.Key).body()); o.MD5 != hex.EncodeToString(sum[:]) {
			t.Errorf("%q has MD5 %s, want %x", o.Key, o.MD5, sum)
		}
	}
	if got := hex.EncodeToString(h.Sum(nil)); got != awsDigest {
		t.Errorf("the lines are a corpus of digest %s, want %s", got, awsDigest)
	}
}

// The core suite is portable: none of its keys is one that a store the tool
// knows documents as refused, renamed or ordered another way.
func TestCoreIsPortable(t *testing.T) {
	for _, k := range coreKeys("r1/core/") {
		if err := objfile.CheckPath(k); err != nil {
			t.Error(err)
		}
		for s := range strings.SplitSeq(k, "/") {
			if strings.HasSuffix(s, ".") { // Azure
				t.Errorf("%q has a segment that ends in a dot", k)
			}
		}
		if !norm.NFC.IsNormalString(k) { // R2
			t.Errorf("%q is not in NFC", k)
		}
		if strings.ContainsFunc(k, func(r rune) bool { return r >= 0xE000 && r <= 0xFFFF }) { // Azure lists by UTF-16
			t.Errorf("%q has a character that UTF-16 sorts elsewhere", k)
		}
	}
}

// The kinds of store are a closed list, and each is whole.
func TestStores(t *testing.T) {
	const kinds = "the kinds are aws, r2, gcs, azure"
	for kind, want := range map[string]string{"prod": `no kind of store "prod": ` + kinds, "": "-store names the kind of store: " + kinds} {
		if _, err := lookup(kind); err == nil || err.Error() != want {
			t.Errorf("lookup(%q): %v, want %s", kind, err, want)
		}
	}
	for _, k := range stores {
		c := k.caps
		if c.fillBytes < 1 || c.fillWorkers < 1 || c.fillRetries < 1 || c.fillTime <= 0 || c.checkRequests < 1 || c.checkTime <= 0 {
			t.Errorf("%s lacks a cap: %+v", k.kind, c)
		}
		for name := range k.without {
			if !slices.ContainsFunc(suites, func(s suite) bool { return s.name == name }) {
				t.Errorf("%s is without %q, which is no suite", k.kind, name)
			}
		}
	}
}

// The bucket and the prefix are the argument's, and the prefix can neither be
// the bucket's root nor one that a store may treat apart.
func TestSiteAt(t *testing.T) {
	long := strings.Repeat("p", maxPrefix-1)
	for _, tc := range []struct{ kind, where, source, want string }{
		{"aws", "s3://bkt/r1", "s3://bkt/r1/", ""},
		{"aws", "s3://my.bucket-1/a/b_c/d=1.2/", "s3://my.bucket-1/a/b_c/d=1.2/", ""},
		{"r2", "s3://bkt/r1", "s3://bkt/r1/", ""},
		{"gcs", "gs://bkt/r1", "gs://bkt/r1/", ""},
		{"azure", "az://acct/c/r1", "az://acct/c/r1/", ""},
		{"aws", "s3://bkt/" + long, "s3://bkt/" + long + "/", ""},
		{"aws", "s3://bkt/" + long + "p", "", "the prefix is 257 bytes with its '/', over the 256"},
		{"aws", "s3://bkt", "", "has no prefix"},
		{"aws", "s3://bkt/", "", "has no prefix"},
		{"azure", "az://acct/c", "", "has no prefix"},
		{"aws", "s3://bkt//", "", "prefix is not a path"},
		{"aws", "s3://bkt/a//b", "", "prefix is not a path"},
		{"aws", "s3://bkt/../b", "", "prefix is not a path"},
		{"aws", "s3://bkt/a*", "", `the prefix has a "*"`},
		{"aws", "s3://bkt/a b", "", `the prefix has a " "`},
		{"aws", "s3://bkt/é", "", `the prefix has a "é"`},
		{"aws", "s3:///r1", "", "no valid bucket"},
		{"aws", "s3://user:hidden@bkt/r1", "", "no valid bucket"},
		{"aws", "s3://bkt/r1?signature=hidden", "", "has a query"},
		{"aws", "https://user:hidden@bkt.test/r1", "", "want s3://BUCKET"},
		{"aws", "bkt/r1", "", "want s3://BUCKET"},
		{"aws", "gs://bkt/r1", "", "a store of kind aws has s3:// sources, not gs://"},
		{"gcs", "s3://bkt/r1", "", "a store of kind gcs has gs:// sources, not s3://"},
	} {
		k, err := lookup(tc.kind)
		if err != nil {
			t.Fatal(err)
		}
		st, err := siteAt(tc.where, k)
		if tc.want == "" && (err != nil || st.source() != tc.source || st.kind != tc.kind) {
			t.Errorf("%s: %s, %v; want %s", tc.where, st.source(), err, tc.source)
		}
		if tc.want != "" && (err == nil || !strings.Contains(err.Error(), tc.want) || strings.Contains(err.Error(), "hidden")) {
			t.Errorf("%s: %v; want an error with %q that repeats nothing hidden", tc.where, err, tc.want)
		}
	}
}

// The options say how a store is reached. The endpoint is printed and
// reported, so it may hold nothing secret.
func TestReach(t *testing.T) {
	for _, tc := range []struct{ kind, endpoint, region, want string }{
		{"aws", "", "", ""},
		{"aws", "http://127.0.0.1:9000", "eu-west-1", ""},
		{"aws", "https://given.test/s3", "", ""},
		{"r2", "", "", "a store of kind r2 needs its -endpoint-url"},
		{"gcs", "", "eu-west-1", "-s3-region has no effect on a store of kind gcs"},
		{"aws", "localhost:9000", "", "the endpoint is not http[s]://HOST[:PORT]"},
		{"aws", "https://given.test/?hidden", "", "without a user, a query or a fragment"},
		{"aws", "https://given.test/#hidden", "", "without a user, a query or a fragment"},
		{"aws", "https://u:hidden@given.test", "", "without a user, a query or a fragment"},
	} {
		k, err := lookup(tc.kind)
		if err != nil {
			t.Fatal(err)
		}
		st := site{store: k}
		err = st.reach(tc.endpoint, tc.region)
		if tc.want == "" && (err != nil || st.endpoint != tc.endpoint || st.region != tc.region) {
			t.Errorf("%+v: endpoint %q, region %q, %v", tc, st.endpoint, st.region, err)
		}
		if tc.want != "" && (err == nil || !strings.Contains(err.Error(), tc.want) || strings.Contains(err.Error(), "hidden")) {
			t.Errorf("%+v: %v; want an error with %q that repeats nothing hidden", tc, err, tc.want)
		}
	}
}

// useCaps changes the caps of a kind for the test, and returns them.
func useCaps(t *testing.T, kind string) *caps {
	t.Helper()
	old := stores
	stores = slices.Clone(stores)
	t.Cleanup(func() { stores = old })
	for i := range stores {
		if stores[i].kind == kind {
			return &stores[i].caps
		}
	}
	t.Fatalf("no kind %q", kind)
	return nil
}

// The fill and swath ask the same store in the same region with the same
// credentials: where the options say, whatever endpoint the environment has,
// and in the environment's region without an option.
func TestBothSidesAskOneStore(t *testing.T) {
	bin := swathFor(t)
	s, st := serve(t, "aws")
	var strays atomic.Int64
	stray := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		strays.Add(1)
		refuse(w, http.StatusForbidden, "AccessDenied")
	}))
	t.Cleanup(stray.Close)
	t.Setenv("AWS_ENDPOINT_URL", stray.URL)
	t.Setenv("AWS_REGION", "eu-west-1")
	t.Setenv("AWS_SESSION_TOKEN", "token")
	var mu sync.Mutex
	signed := map[string]int{} // requests by who signed them, for which region
	s.hook(func(_ int, _ http.ResponseWriter, r *http.Request) bool {
		if _, scope, ok := strings.Cut(r.Header.Get("Authorization"), "Credential="); ok {
			f := strings.SplitN(scope, "/", 4) // key, date, region
			mu.Lock()
			signed[f[0]+" "+f[2]+" "+r.Header.Get("X-Amz-Security-Token")]++
			mu.Unlock()
		}
		return false
	})
	st.region = ""
	if err := fill(context.Background(), st, io.Discard); err != nil {
		t.Fatal(err)
	}
	k := &checker{site: st, bin: bin, dir: t.TempDir(), want: expected(st.objects()), when: anyTime(), report: report{Cap: st.caps.checkRequests}}
	if r := k.list(context.Background(), 64); r.Verdict != pass {
		t.Errorf("list-w64: %s (%s)", r.Verdict, r.Reason)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(signed) != 1 || signed[testKey+" eu-west-1 token"] <= len(st.objects()) || strays.Load() != 0 {
		t.Errorf("requests by signer: %v, and %d to another store; want one signer and none", signed, strays.Load())
	}
}

// Without -endpoint-url a fill goes to the provider's own host, whatever
// endpoint the environment names. A proxy tells which host is asked for, and
// lets nothing out.
func TestFillIgnoresTheEnvironmentsEndpoint(t *testing.T) {
	for _, tc := range []struct {
		kind  string
		serve func(*testing.T) *provider // for the credentials in the environment
		host  string
	}{
		{"aws", serveAWS, "bkt.s3.eu-west-1.amazonaws.com:443"},
		{"gcs", serveGCS, "storage.googleapis.com:443"},
		{"azure", serveAzure, "acct.blob.core.windows.net:443"},
	} {
		t.Run(tc.kind, func(t *testing.T) {
			bin := testBinary(t, selfName)
			source := tc.serve(t).site.source()
			asked := make(chan string, 1)
			proxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				select {
				case asked <- r.Method + " " + r.Host:
				default:
				}
				w.WriteHeader(http.StatusForbidden)
			}))
			t.Cleanup(proxy.Close)
			for _, name := range []string{"AWS_ENDPOINT_URL", "STORAGE_EMULATOR_HOST"} {
				t.Setenv(name, proxy.URL+"/stray") // asked with another method
			}
			for _, name := range []string{"HTTPS_PROXY", "https_proxy"} {
				t.Setenv(name, proxy.URL)
			}
			for _, name := range []string{"NO_PROXY", "no_proxy"} {
				t.Setenv(name, "")
			}
			t.Setenv("AWS_REGION", "eu-west-1")
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			cmd := exec.CommandContext(ctx, bin, "fill", source, "-store", tc.kind)
			var out bytes.Buffer
			cmd.Stdout, cmd.Stderr = &out, &out
			if err := cmd.Start(); err != nil {
				t.Fatal(err)
			}
			ended := make(chan struct{})
			go func() { cmd.Wait(); close(ended) }()
			var got string
			select {
			case got = <-asked:
				cancel() // it would try again
				<-ended
			case <-ended:
			}
			if got != "CONNECT "+tc.host {
				t.Errorf("the fill first asked %q, want %q\n%s", got, "CONNECT "+tc.host, out.String())
			}
		})
	}
}

// The command end to end, on a store of kind r2: the exit status tells a
// refusal (2) from a fill that stopped or a check that failed (1).
func TestCommand(t *testing.T) {
	bin := swathFor(t)
	s, st := serve(t, "r2")
	limits := useCaps(t, "r2")
	// Relative paths are taken from here, the environment's too, and a check
	// without -out makes its directory in temp.
	t.Chdir(t.TempDir())
	if err := os.WriteFile("credentials", []byte("[default]\naws_access_key_id = "+testKey+"\naws_secret_access_key = secret\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("AWS_SHARED_CREDENTIALS_FILE", "credentials")
	for _, name := range []string{"AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY"} {
		os.Unsetenv(name) // serve's, which it puts back
	}
	temp := t.TempDir()
	for _, name := range []string{"TMPDIR", "TMP", "TEMP"} {
		t.Setenv(name, temp)
	}
	run := func(args ...string) (int, string) {
		t.Helper()
		var out bytes.Buffer
		code := command(context.Background(), args, &out, &out)
		return code, out.String()
	}
	const where = "s3://bkt/r1"
	at := []string{where, "-store", "r2", "-endpoint-url", st.endpoint}
	with := func(command string, more ...string) []string {
		return slices.Concat([]string{command}, at, more)
	}
	inUse := t.TempDir()
	if err := os.WriteFile(filepath.Join(inUse, "file"), nil, 0o644); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name string
		args []string
		code int
		want string
	}{
		{"no command", nil, 2, "usage: fieldtest plan SOURCE"},
		{"unknown command", with("empty"), 2, "usage: fieldtest plan SOURCE"},
		{"no source", []string{"plan", "-store", "r2"}, 2, "want one SOURCE, got 0"},
		{"two sources", []string{"plan", where, "s3://bkt/r2", "-store", "r2"}, 2, "want one SOURCE, got 2"},
		{"no prefix", []string{"fill", "s3://bkt/", "-store", "r2"}, 2, "has no prefix"},
		{"no kind", []string{"fill", where}, 2, "-store names the kind of store: the kinds are aws"},
		{"plan takes no endpoint", with("plan"), 2, "flag provided but not defined: -endpoint-url"},
		{"no endpoint", []string{"fill", where, "-store", "r2"}, 2, "needs its -endpoint-url"},
		{"check without a binary", with("check"), 2, "-swath names the binary"},
		{"check of no time", with("check", "-swath", bin, "-filled", "today"), 2, "-filled is not FROM/TO"},
		{"check into a directory in use", with("check", "-swath", bin, "-out", inUse), 2, "is not empty"},
		{"plan", []string{"plan", where, "-store", "r2"}, 0, "objects kept   3010, 5576354 bytes"},
		{"fill, options first", []string{"fill", "--store", "r2", "--endpoint-url", st.endpoint, where}, 0, "s3://bkt/r1/: 3010 objects written, 0 there already"},
		{"check", with("check", "-swath", bin, "-out", "out"), 0, "s3://bkt/r1/: pass, "},
		{"check of another time", with("check", "-swath", bin, "-out", "out2", "-filled", "2001-01-01T00:00:00Z/2001-01-02T00:00:00Z"), 1, "not within 2001-01-01T00:00:00Z/2001-01-02T00:00:00Z"},
	} {
		before := s.seen()
		code, out := run(tc.args...)
		if code != tc.code || !strings.Contains(out, tc.want) {
			t.Fatalf("%s: exit %d\n%s\nwant exit %d and %q", tc.name, code, out, tc.code, tc.want)
		}
		if after := s.seen(); (tc.code == 2 || tc.name == "plan") && after != before {
			t.Errorf("%s: the store saw %d requests, want none", tc.name, after-before)
		}
		if left, err := os.ReadDir(temp); err != nil || len(left) > 0 {
			t.Errorf("%s: left %v in the temporary directory (%v)", tc.name, left, err)
		}
	}

	// The report of this check cannot be written, as a directory takes its name
	// while the check runs: a pass is then not taken for one, and a failure is.
	unreported := func(dir string) (int, string) {
		t.Helper()
		s.hook(func(_ int, _ http.ResponseWriter, r *http.Request) bool {
			// Once swath runs: a request that an earlier check's swath left
			// behind may still come, before this check has looked at dir.
			if _, err := os.Stat(filepath.Join(dir, "list-w1.log")); err == nil {
				if err := os.MkdirAll(filepath.Join(dir, "report.json"), 0o755); err != nil {
					t.Error(err)
				}
			}
			return false
		})
		defer s.hook(nil)
		return run(with("check", "-swath", bin, "-out", dir)...)
	}
	if code, out := unreported("pass"); code != 2 || !strings.Contains(out, "s3://bkt/r1/: pass, ") || !strings.Contains(out, "the report could not be written") {
		t.Errorf("a check without its report: exit %d, want exit 2\n%s", code, out)
	}

	// A failed check is exit 1, an incomplete one exit 2, a stopped fill 1.
	// The cap is enough for the first case, whose failure stands though the next
	// is cut short.
	s.add(t, "r1/core/extra", "")
	limits.checkRequests = 100
	if code, out := run(with("check", "-swath", bin)...); code != 1 || !strings.Contains(out, `"r1/core/extra" is extra`) || !strings.Contains(out, "s3://bkt/r1/: fail, ") || !strings.Contains(out, "the report is in "+filepath.Join(temp, "swath-fieldtest-check-")) {
		t.Errorf("a check of a changed store: exit %d\n%s", code, out)
	}
	if code, out := unreported("fail"); code != 1 || !strings.Contains(out, `"r1/core/extra" is extra`) || !strings.Contains(out, "the report could not be written") {
		t.Errorf("a failure without its report: exit %d\n%s", code, out)
	}
	limits.checkRequests = 3
	if code, out := run(with("check", "-swath", bin)...); code != 2 || !strings.Contains(out, "s3://bkt/r1/: incomplete, ") {
		t.Errorf("a check past its cap: exit %d\n%s", code, out)
	}
	limits.fillBytes = 1
	if code, out := run(with("fill")...); code != 1 || !strings.Contains(out, "over the cap of 1") {
		t.Errorf("a fill past its cap: exit %d\n%s", code, out)
	}
}

// The time cap holds from the start: over the lookup of a fill's credentials,
// and over the version of a check's binary. One that never answers ends at the
// cap, before the store is asked.
func TestTimeCapHoldsFromTheStart(t *testing.T) {
	bin := stubSwath(t)
	for _, tc := range []struct {
		name string
		env  string // the variable that leads to the server that never answers
		args []string
		code int
		want string
	}{
		{"credentials", "AWS_CONTAINER_CREDENTIALS_FULL_URI", []string{"fill"}, 1, "the fill took longer than 10ms"},
		{"version", stubHang, []string{"check", "-swath", bin}, 2, "version: the check took longer than 10ms"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s, st := serve(t, "aws")
			limits := useCaps(t, "aws")
			limits.checkTime, limits.fillTime = 10*time.Millisecond, 10*time.Millisecond
			// The cap runs from when the server is asked. If there is none by
			// then, the test ends the command itself.
			ctx, cancel := context.WithCancelCause(context.Background())
			defer cancel(nil)
			start := capFrom(t)
			over := make(chan struct{})
			hang := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
				if !start() {
					cancel(errors.New("no time cap holds"))
				}
				select {
				case <-r.Context().Done():
				case <-over: // the SDK gives up a lookup, but does not end its request
				}
			}))
			defer hang.Close()
			defer close(over)
			if tc.env != stubHang {
				os.Unsetenv("AWS_ACCESS_KEY_ID") // serve's, which it puts back
				os.Unsetenv("AWS_SECRET_ACCESS_KEY")
			}
			t.Setenv(tc.env, hang.URL)
			var out bytes.Buffer
			code := command(ctx, append(tc.args, "s3://bkt/r1", "-store", "aws", "-endpoint-url", st.endpoint), &out, &out)
			if requests := s.seen(); code != tc.code || !strings.Contains(out.String(), tc.want) || requests != 0 {
				t.Errorf("exit %d after %d requests\n%s\nwant exit %d and %q", code, requests, out.String(), tc.code, tc.want)
			}
		})
	}
}

// The check holds swath to a corpus and a reading of its own, so the command
// links nothing of swath's that lists a store, orders keys or writes a
// dataset: only the object files, the key generator and the public reader (whose
// listing package is types alone).
func TestIndependent(t *testing.T) {
	out, err := exec.Command("go", "list", "-deps", ".").Output()
	if err != nil {
		t.Fatal(err)
	}
	const mod = "github.com/varveio/swath/"
	allowed := []string{mod + "bench/fieldtest", mod + "internal/shapes", mod + "objfile", mod + "reader", mod + "reader/listing"}
	seen := map[string]bool{}
	for _, d := range strings.Fields(string(out)) {
		if !strings.HasPrefix(d, mod) {
			continue
		}
		seen[d] = true
		if !slices.Contains(allowed, d) && !strings.HasPrefix(d, mod+"objfile/") {
			t.Errorf("fieldtest links %s", d)
		}
	}
	for _, d := range allowed {
		if !seen[d] {
			t.Errorf("fieldtest no longer links %s, which this test allows", d)
		}
	}
}
