// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"maps"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/johannesboyne/gofakes3"
)

var testCredentials = credentials{id: "AKIDTEST", secret: "secret"}

// binaryDir holds the command under check, for the package's tests.
var binaryDir string

func TestMain(m *testing.M) {
	if strings.HasPrefix(filepath.Base(os.Args[0]), stubName) {
		os.Exit(stub(os.Args[1:]))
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

const stubName = "stub-swath"

// stub stands in for swath: this test's own binary under another name. Its
// version is the names of its environment's variables; any other run claims
// success after a thousand requests, none of which its log tells of.
func stub(args []string) int {
	if args[0] == "version" {
		var names []string
		for _, kv := range os.Environ() {
			name, _, _ := strings.Cut(kv, "=")
			names = append(names, name)
		}
		fmt.Println(strings.Join(names, " "))
		return 0
	}
	report := args[slices.Index(args, "--report")+1]
	if err := os.WriteFile(report, []byte(`{"outcome":{"class":"ok","complete":true,"stop_reason":"end_of_scope"},"requests":{"http_attempts":1000,"log_dropped":1000}}`), 0o644); err != nil {
		return 1
	}
	return 0
}

// stubSwath is a path at which the test's binary runs as stub.
func stubSwath(t *testing.T) string {
	t.Helper()
	self, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	b, err := os.ReadFile(self)
	if err != nil {
		t.Fatal(err)
	}
	bin := filepath.Join(t.TempDir(), stubName+".exe")
	if err := os.WriteFile(bin, b, 0o755); err != nil {
		t.Fatal(err)
	}
	return bin
}

// recorded is a record of the target's corpus as a fill would write it, with
// no store behind it.
func recorded(t *testing.T, tg target) (string, []row) {
	t.Helper()
	accept, refused := tg.objects()
	h, rows := tg.header(), make([]row, len(accept))
	h.Accepted, h.Refused = len(accept), len(refused)
	for i, o := range accept {
		rows[i] = row{o.key, o.size, "e", standard, time.Date(2026, 12, 30, 0, 0, i, 0, time.UTC)}
	}
	record := filepath.Join(t.TempDir(), "record.jsonl")
	if err := writeRecord(record, h, rows); err != nil {
		t.Fatal(err)
	}
	return record, rows
}

// filled is a store with the corpus of the returned target in it, and the
// fill's record.
func filled(t *testing.T) (*fakeStore, target, string) {
	t.Helper()
	s, tg := serve(t)
	record := filepath.Join(t.TempDir(), "record.jsonl")
	if err := fill(context.Background(), tg, testCredentials, record, io.Discard); err != nil {
		t.Fatal(err)
	}
	return s, tg, record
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

// A fill writes what the target accepts, each object once and as STANDARD,
// has the rest refused, and records what the store then lists; a check of
// that store with swath passes every case and writes nothing. It holds for
// a store that takes every key of the corpus and for one that refuses some.
func TestFillAndCheck(t *testing.T) {
	bin := swathFor(t)
	for _, tc := range []struct {
		name  string
		picky bool
	}{{"every key taken", false}, {"some refused", true}} {
		t.Run(tc.name, func(t *testing.T) {
			s, tg := serve(t)
			if s.picky = tc.picky; !tc.picky {
				tg.refuses, tg.without = nil, nil
			}
			accept, refuse := tg.objects()
			if (len(refuse) > 0) != tc.picky {
				t.Fatalf("%d keys are to be refused: this arm tests something else", len(refuse))
			}
			// One arm's bucket must belong to an account, the other's to anyone.
			c := testCredentials
			if tg.owned = !tc.picky; tg.owned {
				c.account = "123456789012"
			}
			var owned atomic.Int64 // requests that name the account
			s.hook(func(_ int, _ http.ResponseWriter, r *http.Request) bool {
				switch r.Header.Get("X-Amz-Expected-Bucket-Owner") {
				case "":
				case c.account:
					owned.Add(1)
				default:
					t.Errorf("%s names another owner", r.URL)
				}
				return false
			})
			record := filepath.Join(t.TempDir(), "record.jsonl")
			var out bytes.Buffer
			if err := fill(context.Background(), tg, c, record, &out); err != nil {
				t.Fatalf("%v\n%s", err, out.String())
			}
			_, sent := s.count(t)
			if writes, lists := tg.fillRequests(); sent != writes+lists {
				t.Errorf("the fill sent %d requests, planned were %d writes and %d lists", sent, writes, lists)
			}
			if want := map[bool]int{true: sent}[tg.owned]; owned.Load() != int64(want) {
				t.Errorf("%d of the fill's %d requests name the bucket's owner, want %d", owned.Load(), sent, want)
			}
			owned.Store(0)
			if objects, _ := s.count(t); objects != len(accept) {
				t.Errorf("the store holds %d objects, want %d", objects, len(accept))
			}
			for _, o := range accept {
				got, err := s.HeadObject(tg.bucket, o.key)
				if err != nil {
					t.Fatalf("%q: %v", o.key, err)
				}
				class, upload := got.Metadata["X-Amz-Storage-Class"], got.Metadata[uploadMark] != ""
				if got.Size != o.size || class != standard || upload != o.multipart {
					t.Errorf("%q is stored with %d bytes, class %q, an upload: %t; want %d, STANDARD, %t", o.key, got.Size, class, upload, o.size, o.multipart)
				}
			}
			want, _, err := readRecord(record, tg)
			if err != nil {
				t.Fatal(err)
			}
			for i, o := range accept {
				if strings.HasSuffix(want[i].etag, "-1") != o.multipart {
					t.Errorf("the record has ETag %q for %q, an upload: %t", want[i].etag, o.key, o.multipart)
				}
			}

			s.hook(func(_ int, _ http.ResponseWriter, r *http.Request) bool {
				if r.Method != http.MethodGet {
					t.Errorf("the check sent %s %s", r.Method, r.URL)
				}
				if r.Header.Get("X-Amz-Expected-Bucket-Owner") != "" {
					owned.Add(1)
				}
				return false
			})
			dir := t.TempDir()
			r, err := check(context.Background(), tg, c, bin, record, dir, true)
			if err != nil {
				t.Fatal(err)
			}
			var cases []string
			for _, c := range r.Runs {
				cases = append(cases, c.Case)
				if c.Verdict != pass || c.Requests == 0 {
					t.Errorf("%s: %s after %d requests: %s", c.Case, c.Verdict, c.Requests, c.Reason)
				}
				if (strings.HasPrefix(c.Case, "list-") || c.Case == "store") && c.Rows != len(accept) {
					t.Errorf("%s: %d rows, want %d", c.Case, c.Rows, len(accept))
				}
			}
			if want := []string{"store", "list-w1", "list-w64", "du", "anonymous"}; !slices.Equal(cases, want) {
				t.Errorf("the check ran %q, want %q", cases, want)
			}
			if want := map[bool]int64{true: r.Runs[0].Requests}[tg.owned]; owned.Load() != want {
				t.Errorf("%d requests of the check name the bucket's owner, want the %d of the independent listing", owned.Load(), want)
			}
			if r.Verdict != pass || r.Requests == 0 || r.Requests > r.Cap || r.Swath == "" || len(r.Binary) != 64 || len(r.Record) != 64 {
				t.Errorf("report %+v: want a pass within the cap that names the binary and the record", r)
			}
			if _, err := os.Stat(filepath.Join(dir, "report.json")); err != nil {
				t.Error(err)
			}
			if !tc.picky {
				damaged(t, filepath.Join(dir, "list-w1"))
			}
		})
	}
}

// damaged changes one byte of a dataset's first part, which readDataset must
// then refuse.
func damaged(t *testing.T, dir string) {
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
	if _, err := readDataset(context.Background(), dir); err == nil || !strings.Contains(err.Error(), "the dataset is not valid") {
		t.Errorf("a dataset with a damaged part: %v; want it not valid", err)
	}
}

// A store that no longer holds what the record tells of fails the check, in
// the independent listing and in swath's alike, with each difference named: a
// storage class other than STANDARD is one.
func TestCheckFindsDifferences(t *testing.T) {
	bin := swathFor(t)
	s, tg, record := filled(t)
	checked := func(t *testing.T, ctx context.Context, tg target, verifyStore bool) (*report, string) {
		t.Helper()
		dir := t.TempDir()
		r, err := check(ctx, tg, testCredentials, bin, record, dir, verifyStore)
		if err != nil {
			t.Fatal(err)
		}
		return r, dir
	}
	testReordered(t, s, tg, checked)
	testPublic(t, s, tg, checked)
	testCheckBudget(t, s, tg, checked)

	// The last: the missing object is not put back.
	t.Run("changed", func(t *testing.T) {
		var some []object // one for each difference
		for _, o := range accepted(tg) {
			if o.suite == "core" && o.size > 0 && !o.multipart {
				some = append(some, o)
			}
		}
		size, class, etag, modified, missing := some[0], some[1], some[2], some[3], some[4].key
		extra := missing + "-extra"
		s.remove(t, missing)
		s.add(t, extra)
		s.relist(func(page []*gofakes3.Content) {
			for _, c := range page {
				switch c.Key {
				case size.key:
					c.Size++
				case class.key:
					c.StorageClass = "GLACIER"
				case etag.key:
					c.ETag = `"0123"`
				case modified.key:
					c.LastModified = gofakes3.NewContentTime(c.LastModified.Add(24 * time.Hour))
				}
			}
		})
		r, _ := checked(t, context.Background(), tg, true)
		if r.Verdict != fail || !strings.HasPrefix(r.Reason, "store: 6 differences, the first: ") {
			t.Errorf("verdict %s (%s), want a failure that begins with the store's six differences", r.Verdict, r.Reason)
		}
		for _, name := range []string{"store", "list-w1", "list-w64"} {
			c := runOf(t, r, name)
			if c.Verdict != fail || c.differences == nil || c.Count != 6 {
				t.Errorf("%s: %s, %s; want six differences", name, c.Verdict, c.Reason)
				continue
			}
			for _, want := range []string{
				fmt.Sprintf("%q has size %d, want %d", size.key, size.size+1, size.size),
				fmt.Sprintf(`%q has storage class "GLACIER", want "STANDARD"`, class.key),
				fmt.Sprintf(`%q has ETag "0123", want`, etag.key),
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

type checkFunc func(t *testing.T, ctx context.Context, tg target, verifyStore bool) (*report, string)

// testReordered: a store that lists two keys in the other order fails, by
// name in the independent listing, which does not sort.
func testReordered(t *testing.T, s *fakeStore, tg target, checked checkFunc) {
	t.Run("reordered", func(t *testing.T) {
		s.relist(func(page []*gofakes3.Content) {
			if len(page) > 11 {
				page[10], page[11] = page[11], page[10]
			}
		})
		defer s.relist(nil)
		r, _ := checked(t, context.Background(), tg, true)
		c := runOf(t, r, "store")
		if c.Verdict != fail || c.Rows != len(accepted(tg)) || !strings.Contains(c.Reason, "is out of order: it follows") {
			t.Errorf("store: %s, %d rows (%s); want every row and the order to fail", c.Verdict, c.Rows, c.Reason)
		}
		if c := runOf(t, r, "list-w1"); c.Verdict != fail {
			t.Errorf("list-w1: %s (%s), want fail", c.Verdict, c.Reason)
		}
	})
}

func accepted(tg target) []object {
	accept, _ := tg.objects()
	return accept
}

// testPublic: a corpus anyone may list fails the negative case, and only
// that.
func testPublic(t *testing.T, s *fakeStore, tg target, checked checkFunc) {
	t.Run("public", func(t *testing.T) {
		s.hook(func(_ int, _ http.ResponseWriter, r *http.Request) bool {
			r.Header.Set("Authorization", "any")
			return false
		})
		defer s.hook(nil)
		r, _ := checked(t, context.Background(), tg, false)
		for _, c := range r.Runs {
			if want := map[bool]string{true: fail, false: pass}[c.Case == "anonymous"]; c.Verdict != want {
				t.Errorf("%s: %s (%s), want %s", c.Case, c.Verdict, c.Reason, want)
			}
		}
		if c := runOf(t, r, "anonymous"); r.Verdict != fail || !strings.Contains(c.Reason, `want exit 1, cause "access_denied"`) {
			t.Errorf("verdict %s (%s), want the anonymous case to fail for its exit", r.Verdict, c.Reason)
		}
	})
}

// testCheckBudget: the request cap ends the check as incomplete, in the run
// that passes it, and no run follows.
func testCheckBudget(t *testing.T, s *fakeStore, tg target, checked checkFunc) {
	tg.caps.checkRequests = 2 // the corpus is four pages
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
		r, dir := checked(t, context.Background(), tg, false)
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
		k := &checker{t: tg, c: testCredentials, bin: bin, dir: t.TempDir(), report: report{Cap: 2}}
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
		tg := tg
		tg.caps.checkRequests = s3Caps.checkRequests
		ctx, cancel := context.WithCancelCause(context.Background())
		s.hook(func(_ int, _ http.ResponseWriter, r *http.Request) bool {
			cancel(errors.New("a signal"))
			<-r.Context().Done()
			return true
		})
		defer s.hook(nil)
		r, _ := checked(t, ctx, tg, false)
		if r.Verdict != incomplete || len(r.Runs) != 1 || r.Reason != "list-w1: a signal" {
			t.Errorf("report %+v: want an incomplete check that the signal ended in list-w1", r)
		}
	})
	// The independent listing is capped before it sends.
	t.Run("budget of the store's listing", func(t *testing.T) {
		var sent atomic.Int64
		s.hook(func(int, http.ResponseWriter, *http.Request) bool { sent.Add(1); return false })
		defer s.hook(nil)
		r, _ := checked(t, context.Background(), tg, true)
		if r.Verdict != incomplete || len(r.Runs) != 1 || r.Runs[0].Case != "store" || !strings.Contains(r.Reason, errCap.Error()) || sent.Load() != 2 {
			t.Errorf("report %+v after %d requests: want an incomplete check that sent 2", r, sent.Load())
		}
	})
}

// Whatever a fill did not expect stops it, and a fill that stopped leaves no
// record: the prefix is then spent, and a second fill refuses it.
func TestFillStops(t *testing.T) {
	_, fake := serve(t)
	accept, _ := fake.objects()
	key := accept[len(accept)/2].key
	if accept[len(accept)/2].multipart {
		t.Fatalf("%q is an upload, which more than one request writes", key)
	}
	// hold keeps a request until the client gives it up.
	hold := func(r *http.Request) bool {
		io.Copy(io.Discard, r.Body) // the server sees the client leave only then
		<-r.Context().Done()
		return true
	}
	for _, tc := range []struct {
		name     string
		target   func(*target)
		store    func(*fakeStore, context.CancelFunc)
		want     string
		clean    bool // nothing landed: the prefix is as it was
		requests int  // the most the store may see, if above 0; -1: none
	}{
		{name: "unexpected refusal", want: fmt.Sprintf("write %q:", key), store: func(s *fakeStore, _ context.CancelFunc) {
			s.before = func(_ int, w http.ResponseWriter, r *http.Request) bool {
				if keyOf(r) != key {
					return false
				}
				refuse(w, 400, "InvalidObjectName")
				return true
			}
		}},
		{name: "refusal with another code", want: "was to refuse 400 SomethingElse", clean: true, target: func(tg *target) {
			tg.refuses["cases/dot-segments"] = refusal{400, "SomethingElse"}
		}},
		{name: "refusal with another status", want: "was to refuse 403 InvalidURI", clean: true, target: func(tg *target) {
			tg.refuses["cases/dot-segments"] = refusal{403, "InvalidURI"}
		}},
		{name: "unexpected acceptance", want: "which it was to refuse 400 Nope", target: func(tg *target) {
			tg.refuses["cases/markers"] = refusal{400, "Nope"}
		}},
		{name: "request cap", want: "the request cap is reached", target: func(tg *target) { tg.caps.fillRequests = 50 }, requests: 50},
		{name: "byte cap", want: "over the cap of 1000", target: func(tg *target) { tg.caps.fillBytes = 1000 }, clean: true, requests: -1},
		{name: "interrupted", want: "context canceled", store: func(s *fakeStore, cancel context.CancelFunc) {
			s.before = func(n int, _ http.ResponseWriter, _ *http.Request) bool {
				if n == 100 {
					cancel()
				}
				return false
			}
		}},
		// The first write of an accepted key lands, and only then does the
		// clock of the cap start; every other request is held until it is up.
		{name: "time cap", want: "the fill took longer than 10ms", target: func(tg *target) { tg.caps.fillTime = 10 * time.Millisecond }, store: func(s *fakeStore, _ context.CancelFunc) {
			landed := make(chan struct{})
			withTimeCap = func(ctx context.Context, limit time.Duration, why error) (context.Context, context.CancelFunc) {
				ctx, cancel := context.WithCancelCause(ctx)
				go func() {
					<-landed
					time.AfterFunc(limit, func() { cancel(why) })
				}()
				return ctx, func() { cancel(nil) }
			}
			var first atomic.Bool
			s.before = func(_ int, w http.ResponseWriter, r *http.Request) bool {
				key := keyOf(r)
				if i, ok := slices.BinarySearchFunc(accept, key, func(o object, key string) int { return strings.Compare(o.key, key) }); !ok || accept[i].multipart {
					return key != "" && ok && hold(r)
				}
				if !first.CompareAndSwap(false, true) {
					return hold(r)
				}
				s.handler.ServeHTTP(w, r)
				close(landed)
				return true
			}
		}},
		{name: "time cap before the first write", want: "the fill took longer than 10ms", clean: true, requests: 1,
			target: func(tg *target) { tg.caps.fillTime = 10 * time.Millisecond }, store: func(s *fakeStore, _ context.CancelFunc) {
				s.before = func(_ int, _ http.ResponseWriter, r *http.Request) bool { return hold(r) }
			}},
		{name: "no ETag", want: `with ETag ""`, store: func(s *fakeStore, _ context.CancelFunc) {
			s.before = func(_ int, w http.ResponseWriter, r *http.Request) bool {
				if keyOf(r) != key {
					return false
				}
				s.handler.ServeHTTP(w, r)
				w.Header().Del("ETag") // which nothing has sent yet: the answer has no body
				return true
			}
			s.listed = func(page []*gofakes3.Content) {
				for _, c := range page {
					if c.Key == key {
						c.ETag = ""
					}
				}
			}
		}},
		{name: "no time", want: "and time 0001-01-01", store: func(s *fakeStore, _ context.CancelFunc) {
			s.listed = func(page []*gofakes3.Content) {
				for _, c := range page {
					c.LastModified = gofakes3.ContentTime{}
				}
			}
		}},
		{name: "another storage class", want: "the store lists something else than was written", store: func(s *fakeStore, _ context.CancelFunc) {
			s.before = func(_ int, _ http.ResponseWriter, r *http.Request) bool {
				if keyOf(r) == key {
					r.Header.Set("X-Amz-Storage-Class", "STANDARD_IA")
				}
				return false
			}
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s, tg := serve(t)
			intact := tg
			defer func(old func(context.Context, time.Duration, error) (context.Context, context.CancelFunc)) {
				withTimeCap = old
			}(withTimeCap)
			real := withTimeCap
			tg.refuses = maps.Clone(tg.refuses)
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			if tc.target != nil {
				tc.target(&tg)
			}
			if tc.store != nil {
				tc.store(s, cancel)
			}
			record := filepath.Join(t.TempDir(), "record.jsonl")
			var out bytes.Buffer
			err := fill(ctx, tg, testCredentials, record, &out)
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("fill: %v\n%s\nwant an error with %q", err, out.String(), tc.want)
			}
			if _, err := os.Stat(record); !errors.Is(err, fs.ErrNotExist) {
				t.Errorf("the stopped fill left a record (%v)", err)
			}
			var before notBegun
			if errors.As(err, &before) != (tc.requests < 0) {
				t.Errorf("the fill says that it had not begun: %t", tc.requests >= 0)
			}
			if tc.name == "another storage class" && !strings.Contains(out.String(), fmt.Sprintf(`%q has storage class "STANDARD_IA", want "STANDARD"`, key)) {
				t.Errorf("the class is not told of:\n%s", out.String())
			}
			objects, requests := s.count(t)
			if want := max(tc.requests, 0); tc.requests != 0 && requests > want {
				t.Errorf("the store saw %d requests, want at most %d", requests, want)
			}
			if (objects == 0) != tc.clean {
				t.Fatalf("the store holds %d objects; want none: %t", objects, tc.clean)
			}
			if tc.clean {
				return
			}
			// The writes the stopped fill canceled may still land; the second
			// fill's requests are told by their credentials.
			withTimeCap = real
			again := credentials{id: "AKIDAGAIN", secret: "secret"}
			var sent atomic.Int64
			s.hook(func(_ int, _ http.ResponseWriter, r *http.Request) bool {
				if strings.Contains(r.Header.Get("Authorization"), again.id) {
					sent.Add(1)
				}
				return false
			})
			err = fill(context.Background(), intact, again, record, io.Discard)
			if err == nil || !strings.Contains(err.Error(), "already holds") || !strings.Contains(err.Error(), "revision r1 of target fake is spent") {
				t.Errorf("a second fill: %v; want it refused, as the prefix already holds keys", err)
			}
			if n := sent.Load(); n != 1 {
				t.Errorf("a second fill sent %d requests, want it to stop at its first", n)
			}
		})
	}
}

// A throttle is the one answer a fill sends a write again after, and only so
// many times.
func TestFillRetriesOnlyThrottles(t *testing.T) {
	for _, tc := range []struct {
		name   string
		status int
		code   string
		times  int  // the write is answered so
		sent   int  // times it is then sent
		filled bool // the fill then finishes
	}{
		{"503 once", 503, "SlowDown", 1, 2, true},
		{"429 once", 429, "TooManyRequests", 1, 2, true},
		{"503 for good", 503, "SlowDown", 1000, s3Caps.fillRetries + 1, false},
		{"another server error", 500, "InternalError", 1, 1, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s, tg := serve(t)
			accept, _ := tg.objects()
			key := accept[slices.IndexFunc(accept, func(o object) bool { return !o.multipart })].key
			var sent atomic.Int64
			s.hook(func(_ int, w http.ResponseWriter, r *http.Request) bool {
				if keyOf(r) != key || sent.Add(1) > int64(tc.times) {
					return false
				}
				refuse(w, tc.status, tc.code)
				return true
			})
			err := fill(context.Background(), tg, testCredentials, filepath.Join(t.TempDir(), "record.jsonl"), io.Discard)
			if n := sent.Load(); n != int64(tc.sent) {
				t.Errorf("the write was sent %d times, want %d", n, tc.sent)
			}
			if tc.filled && err != nil || !tc.filled && (err == nil || !strings.Contains(err.Error(), fmt.Sprintf("write %q:", key))) {
				t.Errorf("fill: %v; want it to finish: %t", err, tc.filled)
			}
		})
	}
}

// Writes are create-only: when a write lands and its answer is a throttle all
// the same, the write that follows finds the object there and stops the fill.
func TestFillNeverOverwrites(t *testing.T) {
	for _, multipart := range []bool{false, true} {
		t.Run(fmt.Sprintf("multipart=%t", multipart), func(t *testing.T) {
			s, tg := serve(t)
			accept, _ := tg.objects()
			key := accept[slices.IndexFunc(accept, func(o object) bool { return o.multipart == multipart })].key
			var once sync.Once
			s.hook(func(_ int, w http.ResponseWriter, r *http.Request) (answered bool) {
				// Of an upload, the request that makes the object.
				if keyOf(r) == key && (!multipart || r.Method == http.MethodPost && r.URL.Query().Has("uploadId")) {
					once.Do(func() {
						s.add(t, key)
						refuse(w, 503, "SlowDown")
						answered = true
					})
				}
				return answered
			})
			err := fill(context.Background(), tg, testCredentials, filepath.Join(t.TempDir(), "record.jsonl"), io.Discard)
			if err == nil || !strings.Contains(err.Error(), fmt.Sprintf("write %q:", key)) || !strings.Contains(err.Error(), "PreconditionFailed") {
				t.Errorf("fill: %v; want it stopped by the object at %q", err, key)
			}
			if o, err := s.HeadObject(tg.bucket, key); err != nil || o.Size != 0 {
				t.Errorf("%q was overwritten (%v)", key, err)
			}
		})
	}
}

// A throttled part has its upload aborted and written again. An upload that
// cannot be aborted stops the fill, whatever ended the upload, and is named.
func TestFillAbortsUploads(t *testing.T) {
	for _, tc := range []struct {
		name  string
		abort bool // the store takes it
		cap   bool // the request cap, not a throttle, ends the upload
		want  string
	}{
		{"throttled", true, false, ""},
		{"throttled, not aborted", false, false, "may still be in the bucket"},
		{"request cap", true, true, "1 past the cap of"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s, tg := serve(t)
			tg.caps.fillWorkers = 1
			accept, refused := tg.objects()
			i := slices.IndexFunc(accept, func(o object) bool { return o.multipart })
			if tc.cap {
				// The first list, the writes before, and the upload's first two.
				tg.caps.fillRequests = int64(1 + len(refused) + i + 2)
			}
			var parts, aborts atomic.Int64
			s.hook(func(_ int, w http.ResponseWriter, r *http.Request) bool {
				if keyOf(r) != accept[i].key {
					return false
				}
				switch {
				case r.URL.Query().Has("partNumber"):
					if parts.Add(1) == 1 && !tc.cap {
						refuse(w, 503, "SlowDown")
						return true
					}
				case r.Method == http.MethodDelete:
					if aborts.Add(1); !tc.abort {
						refuse(w, 503, "SlowDown")
						return true
					}
				}
				return false
			})
			err := fill(context.Background(), tg, testCredentials, filepath.Join(t.TempDir(), "record.jsonl"), io.Discard)
			if tc.want == "" && err != nil || tc.want != "" && (err == nil || !strings.Contains(err.Error(), tc.want)) {
				t.Errorf("fill: %v; want %q", err, tc.want)
			}
			if wantParts := map[bool]int64{true: 2, false: 1}[tc.want == ""]; aborts.Load() != 1 || parts.Load() != wantParts {
				t.Errorf("%d aborts and %d parts, want 1 and %d", aborts.Load(), parts.Load(), wantParts)
			}
			client, err := tg.client(context.Background(), testCredentials, 0)
			if err != nil {
				t.Fatal(err)
			}
			l, err := client.S3.ListMultipartUploads(context.Background(), &s3.ListMultipartUploadsInput{Bucket: &tg.bucket})
			if err != nil || (len(l.Uploads) > 0) == tc.abort {
				t.Errorf("the store holds the uploads %v (%v); want none: %t", l, err, tc.abort)
			}
		})
	}
}

// The prefix is empty only when the store says that nothing follows: an
// empty page may be truncated.
func TestFillFollowsEmptyPages(t *testing.T) {
	s, tg := serve(t)
	s.add(t, tg.prefix()+"left")
	s.hook(func(n int, w http.ResponseWriter, _ *http.Request) bool {
		if n == 1 {
			// gofakes3's token of a page that ends before every key.
			io.WriteString(w, `<ListBucketResult><EncodingType>url</EncodingType><IsTruncated>true</IsTruncated><NextContinuationToken>`+base64.URLEncoding.EncodeToString([]byte("a"))+`</NextContinuationToken></ListBucketResult>`)
		}
		return n == 1
	})
	err := fill(context.Background(), tg, testCredentials, filepath.Join(t.TempDir(), "record.jsonl"), io.Discard)
	if objects, requests := s.count(t); err == nil || !strings.Contains(err.Error(), "already holds") || objects != 1 || requests != 2 {
		t.Errorf("fill: %v after %d requests, %d objects; want it refused at the second page", err, requests, objects)
	}
}

// A fill that cannot have a new record sends nothing: the revision has one,
// or no file can be made there.
func TestFillNeedsItsRecord(t *testing.T) {
	dir := t.TempDir()
	file := filepath.Join(dir, "record.jsonl")
	if err := os.WriteFile(file, nil, 0o644); err != nil {
		t.Fatal(err)
	}
	for name, tc := range map[string]struct{ record, want string }{
		"filled":            {file, "is filled"},
		"under a file":      {filepath.Join(file, "record.jsonl"), "the fill record could not be written"},
		"a name of no file": {filepath.Join(dir, strings.Repeat("x", 300)), "the fill record could not be written"},
	} {
		t.Run(name, func(t *testing.T) {
			s, tg := serve(t)
			err := fill(context.Background(), tg, testCredentials, tc.record, io.Discard)
			var before notBegun
			if _, requests := s.count(t); err == nil || !strings.Contains(err.Error(), tc.want) || requests != 0 || !errors.As(err, &before) {
				t.Errorf("fill: %v after %d requests; want it refused without one", err, requests)
			}
		})
	}
}

// A key the target refuses is asked for with one PutObject, whatever its
// object would be elsewhere.
func TestRefusedKeysAreNoUploads(t *testing.T) {
	_, tg := serve(t)
	tg.refuses = map[string]refusal{"core": {400, "Any"}}
	uploads := 0
	for _, o := range corpus(tg.revision) {
		if o.suite == "core" && o.multipart {
			uploads++
		}
	}
	_, refused := tg.objects()
	if uploads == 0 || len(refused) == 0 {
		t.Fatalf("%d uploads among %d keys: nothing is tested", uploads, len(refused))
	}
	for _, o := range refused {
		if o.multipart || o.write().Multipart {
			t.Errorf("%q is to be refused, and an upload", o.key)
		}
	}
}

// swath's schema holds a time to the microsecond, so a store's nanoseconds
// are neither recorded nor a difference; a microsecond is one.
func TestTimesAreMicroseconds(t *testing.T) {
	_, tg := serve(t)
	at := time.Date(2026, 12, 30, 0, 0, 1, 123456789, time.UTC)
	record, rows := recorded(t, tg)
	for i := range rows {
		rows[i].modified = at
	}
	h := tg.header()
	h.Accepted = len(rows)
	if err := writeRecord(record, h, rows); err != nil {
		t.Fatal(err)
	}
	got, _, err := readRecord(record, tg)
	if err != nil {
		t.Fatal(err)
	}
	if want := at.Truncate(time.Microsecond); !got[0].modified.Equal(want) {
		t.Errorf("the record has time %s, want %s", got[0].modified, want)
	}
	listed := func(at time.Time) []row { return []row{{key: "a", modified: at}} }
	if d := compare(listed(at), listed(at.Truncate(time.Microsecond))); d.Count != 0 {
		t.Errorf("nanoseconds are a difference: %q", d.Sample)
	}
	if d := compare(listed(at), listed(at.Add(time.Microsecond))); d.Count != 1 {
		t.Errorf("%d differences for a microsecond, want 1", d.Count)
	}
}

// A record of another store, another revision or another corpus is stale,
// and one that does not hold the corpus's rows is refused; a check then does
// not begin.
func TestStaleRecord(t *testing.T) {
	_, tg := serve(t)
	record, rows := recorded(t, tg)
	accept, _ := tg.objects()
	if got, _, err := readRecord(record, tg); err != nil || !slices.Equal(got, rows) {
		t.Fatalf("the record does not read back as it was written: %v", err)
	}
	for name, tc := range map[string]struct {
		edit func(*target)
		want string
	}{
		"revision": {func(tg *target) { tg.revision = "r2" }, `is stale: its revision is "r1", and target fake has "r2"`},
		"bucket":   {func(tg *target) { tg.bucket = "other" }, `is stale: its bucket is "bkt"`},
		"endpoint": {func(tg *target) { tg.endpoint = "http://127.0.0.1:1" }, "is stale: its endpoint is"},
		"region":   {func(tg *target) { tg.region = "eu-west-1" }, "is stale: its region is"},
		"target":   {func(tg *target) { tg.name = "aws" }, `is stale: its target is "fake"`},
		"corpus":   {func(tg *target) { tg.without = map[string]string{"cases/markers": ""} }, "is stale: its corpus is"},
		"expected answer": {func(tg *target) {
			tg.refuses = maps.Clone(tg.refuses)
			tg.refuses["cases/empty-segments"] = refusal{400, "Other"}
		}, "is stale: its corpus is"},
	} {
		t.Run(name, func(t *testing.T) {
			tg := tg
			tc.edit(&tg)
			if _, _, err := readRecord(record, tg); err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Errorf("readRecord: %v; want an error with %q", err, tc.want)
			}
			if _, err := check(context.Background(), tg, testCredentials, "no-binary", record, t.TempDir(), false); err == nil || !strings.Contains(err.Error(), "is stale") {
				t.Errorf("check: %v; want it not to begin", err)
			}
		})
	}

	b, err := os.ReadFile(record)
	if err != nil {
		t.Fatal(err)
	}
	lines := bytes.SplitAfter(b, []byte("\n"))
	line := func(fields ...any) []byte {
		b, err := json.Marshal(append(fields, "2026-12-30T00:00:00Z"))
		if err != nil {
			t.Fatal(err)
		}
		return append(b, '\n')
	}
	for name, tc := range map[string]struct {
		edit func([][]byte) [][]byte
		want string
	}{
		"a row less":   {func(l [][]byte) [][]byte { return l[:len(l)-2] }, fmt.Sprintf("holds %d objects and says %d", len(accept)-1, len(accept))},
		"a row gone":   {func(l [][]byte) [][]byte { return slices.Delete(l, 5, 6) }, "object 5 ("},
		"rows swapped": {func(l [][]byte) [][]byte { l[7], l[8] = l[8], l[7]; return l }, "object 7 ("},
		"another size": {func(l [][]byte) [][]byte {
			l[1] = line(accept[0].key, accept[0].size+1, "e")
			return l
		}, "object 1 ("},
		"no ETag": {func(l [][]byte) [][]byte {
			l[1] = line(accept[0].key, accept[0].size, "")
			return l
		}, "object 1 ("},
		"not JSON": {func(l [][]byte) [][]byte { l[3] = []byte("{\n"); return l }, "object 3: "},
		"empty":    {func([][]byte) [][]byte { return nil }, "EOF"},
	} {
		t.Run(name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "record.jsonl")
			if err := os.WriteFile(path, bytes.Join(tc.edit(slices.Clone(lines)), nil), 0o644); err != nil {
				t.Fatal(err)
			}
			if _, _, err := readRecord(path, tg); err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Errorf("readRecord: %v; want an error with %q", err, tc.want)
			}
		})
	}
	if _, _, err := readRecord(filepath.Join(t.TempDir(), "none.jsonl"), tg); err == nil || !strings.Contains(err.Error(), "no fill record") {
		t.Errorf("readRecord of no file: %v", err)
	}
}

// compare tells each kind of difference, and holds the rows in the order
// they came: a row out of place is told even when every row is there.
func TestCompare(t *testing.T) {
	at := time.Date(2026, 12, 30, 0, 0, 0, 0, time.UTC)
	want := []row{{"a", 1, "ea", standard, at}, {"b", 2, "eb", standard, at}, {"c", 3, "ec", standard, at}, {"d", 4, "ed", standard, at}}
	with := func(edit func([]row) []row) []row { return edit(slices.Clone(want)) }
	for _, tc := range []struct {
		name string
		got  []row
		want []string
	}{
		{"equal", want, nil},
		{"missing", with(func(r []row) []row { return slices.Delete(r, 1, 2) }), []string{`"b" is missing`}},
		{"missing last", want[:3], []string{`"d" is missing`}},
		{"extra", with(func(r []row) []row { return slices.Insert(r, 2, row{"bb", 9, "e", standard, at}) }), []string{`row 3: "bb" is extra`}},
		{"reordered", with(func(r []row) []row { r[1], r[2] = r[2], r[1]; return r }), []string{`row 3: "b" is out of order: it follows "c"`}},
		{"repeated", with(func(r []row) []row { return slices.Insert(r, 1, r[0]) }), []string{`row 2: "a" is repeated`}},
		{"size", with(func(r []row) []row { r[2].size = 30; return r }), []string{`"c" has size 30, want 3`}},
		{"ETag", with(func(r []row) []row { r[2].etag = "x"; return r }), []string{`"c" has ETag "x", want "ec"`}},
		{"class", with(func(r []row) []row { r[0].class = "STANDARD_IA"; return r }), []string{`"a" has storage class "STANDARD_IA", want "STANDARD"`}},
		{"modified", with(func(r []row) []row { r[3].modified = at.Add(time.Second); return r }), []string{`"d" was modified 2026-12-30 00:00:01 +0000 UTC, want 2026-12-30 00:00:00 +0000 UTC`}},
		{"empty", nil, []string{`"a" is missing`, `"b" is missing`, `"c" is missing`, `"d" is missing`}},
		{"several", with(func(r []row) []row { r[0].size, r[3].key = 0, "e"; return r }), []string{`"a" has size 0, want 1`, `row 4: "e" is extra`, `"d" is missing`}},
	} {
		d := compare(want, tc.got)
		if d.Count != len(tc.want) || !slices.Equal(d.Sample, tc.want) {
			t.Errorf("%s: %d differences %q, want %q", tc.name, d.Count, d.Sample, tc.want)
		}
	}
	// A time the fill did not learn is not compared.
	if d := compare([]row{{key: "a", class: standard}}, []row{{"a", 0, "", standard, at}}); d.Count != 0 {
		t.Errorf("a zero time was compared: %q", d.Sample)
	}
	// Every difference is counted; the first are described.
	if d := compare(make([]row, 0), slices.Repeat([]row{{key: "x"}}, 50)); d.Count != 50 || len(d.Sample) != maxDifferences {
		t.Errorf("%d differences, %d described; want 50 and %d", d.Count, len(d.Sample), maxDifferences)
	}
}

// The totals swath du is to print: every prefix to duDepth, in byte order,
// each with all that is under it.
func TestTotals(t *testing.T) {
	at := time.Date(2026, 12, 30, 0, 0, 0, 0, time.UTC)
	got := totals("r1/", []row{
		{key: "r1/cases/m/", modified: at},
		{key: "r1/cases/m/a/deep", size: 5, modified: at.Add(3 * time.Second)},
		{key: "r1/core/x", size: 7, modified: at.Add(time.Second)},
		{key: "r1/top", size: 1, modified: at},
	})
	want := []total{
		{"total", 0, "r1/", 4, 13, 0, nil, 4, at.Add(3 * time.Second), "size", "name", false},
		{"prefix", 1, "r1/cases/", 2, 5, 0, nil, 2, at.Add(3 * time.Second), "size", "name", false},
		{"prefix", 2, "r1/cases/m/", 2, 5, 0, nil, 2, at.Add(3 * time.Second), "size", "name", false},
		{"prefix", 1, "r1/core/", 1, 7, 0, nil, 1, at.Add(time.Second), "size", "name", false},
	}
	if !slices.Equal(got, want) {
		t.Errorf("totals\n%+v\nwant\n%+v", got, want)
	}
}

// A total is held to every field swath du documents for a bucket, and an
// unknown figure (null) is not a zero one.
func TestCompareTotals(t *testing.T) {
	at := time.Date(2026, 12, 30, 0, 0, 0, 0, time.UTC)
	want := totals("r1/", []row{{key: "r1/a/", modified: at}})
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
		{"time", `00:00Z`, `00:01Z`, `row 1 ("r1/"): max_last_modified is 2026-12-30T00:00:01Z, want 2026-12-30T00:00:00Z`},
		{"missing", printed[second:], ``, `"r1/a/" is missing`},
		{"extra", printed[:second], printed[:second] + printed[second:], `row 3: "r1/a/" is extra`},
	} {
		_, d, err := compareTotals(want, []byte(strings.Replace(printed, tc.old, tc.new, 1)))
		if err != nil {
			t.Errorf("%s: %v", tc.name, err)
		}
		if tc.want == "" && d.Count != 0 || tc.want != "" && (d.Count != 1 || d.Sample[0] != tc.want) {
			t.Errorf("%s: %d differences %q, want %q", tc.name, d.Count, d.Sample, tc.want)
		}
	}
	if _, _, err := compareTotals(want, []byte(`{"depth":`)); err == nil {
		t.Error("a torn row was read")
	}
}

// swath's own report has the last word on its requests: its log may drop
// lines, and then nothing kills the run at the cap. The runs also start with
// nothing of the host's environment, and of the credentials only what the
// run needs.
func TestCheckTrustsTheReportsCount(t *testing.T) {
	_, tg := serve(t)
	tg.caps.checkRequests = 999
	record, _ := recorded(t, tg)
	t.Setenv("AWS_SECRET_ACCESS_KEY", "secret")
	t.Setenv("AWS_SESSION_TOKEN", "token")
	r, err := check(context.Background(), tg, testCredentials, stubSwath(t), record, t.TempDir(), false)
	if err != nil {
		t.Fatal(err)
	}
	if r.Verdict != incomplete || len(r.Runs) != 1 || r.Runs[0].Requests != 1000 || !strings.Contains(r.Reason, errCap.Error()) {
		t.Errorf("report %+v: want an incomplete check after the 1,000 requests of one run", r)
	}
	names := strings.Fields(r.Swath) // the stub's environment
	if !slices.Contains(names, "AWS_CONFIG_FILE") || slices.ContainsFunc(names, func(n string) bool {
		return slices.Contains([]string{"AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY", "AWS_SESSION_TOKEN"}, n)
	}) {
		t.Errorf("swath version ran with %q; want a clean environment without credentials", names)
	}
}

// Nothing runs once a run would have none of the cap left, or the check is
// over: neither says anything of swath.
func TestCheckStartsNothing(t *testing.T) {
	bin := stubSwath(t)
	s, tg := serve(t)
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
		k := &checker{t: tg, c: testCredentials, bin: bin, dir: t.TempDir(), report: report{Cap: 10, Requests: tc.sent}}
		for name, f := range map[string]func(context.Context) run{"list": func(ctx context.Context) run { return k.list(ctx, 64) }, "du": k.du, "anonymous": k.anonymous, "store": k.store} {
			if r := f(tc.ctx); r.Verdict != incomplete || !strings.Contains(r.Reason, tc.want) {
				t.Errorf("%s, %s: %s (%s), want incomplete: %s", tc.name, name, r.Verdict, r.Reason, tc.want)
			}
		}
		if left, err := filepath.Glob(filepath.Join(k.dir, "*.report.json")); err != nil || len(left) > 0 {
			t.Errorf("%s: a run came to its report: %q (%v)", tc.name, left, err)
		}
	}
	if _, requests := s.count(t); requests != 0 {
		t.Errorf("the store saw %d requests, want none", requests)
	}
}

// The corpus is what the filled targets hold: a change to a suite, a shape or
// the derivation of a size makes another corpus, which every filled target
// needs a new revision for. Change these digests only with those revisions.
func TestCorpusPinned(t *testing.T) {
	_, fake := serve(t)
	aws, err := lookup("aws")
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		target         target
		accept, refuse int
		bytes          int64
		digest         string
	}{
		{aws, 3113, 0, 5738698, "a94badb78b56caf9cea7194e966a93d0d8dd6aa66e6021c0172670deaed410e2"},
		// Its suites, and the answers it is to give, are part of the digest.
		{fake, 3098, 9, 5713451, "a6287048f943303003c8aaf7eb4a8c9fb3a50ea867f57a09885de1b3603d6f35"},
	} {
		tg := tc.target
		accept, refuse := tg.objects()
		var bytes int64
		empty, multipart := 0, 0
		for i, o := range accept {
			if bytes += o.size; o.size == 0 {
				empty++
			}
			if o.multipart {
				multipart++
			}
			if i > 0 && accept[i-1].key >= o.key {
				t.Fatalf("%s: %q follows %q", tg.name, o.key, accept[i-1].key)
			}
			if !strings.HasPrefix(o.key, tg.prefix()+o.suite+"/") || len(o.key) > maxKey || o.size > 4096 || (strings.HasSuffix(o.key, "/") && o.size != 0) {
				t.Errorf("%s: object %+v is not of its suite, or too long, too large, or a marker with a body", tg.name, o)
			}
		}
		if len(accept) != tc.accept || len(refuse) != tc.refuse || bytes != tc.bytes || tg.digest() != tc.digest {
			t.Errorf("%s: %d accepted, %d refused, %d bytes, digest %s; want %d, %d, %d, %s", tg.name, len(accept), len(refuse), bytes, tg.digest(), tc.accept, tc.refuse, tc.bytes, tc.digest)
		}
		// About one in ten is empty and one in 250 an upload; both kinds are there.
		if empty < len(accept)/15 || empty > len(accept)/6 || multipart < 5 || multipart > 30 {
			t.Errorf("%s: %d empty objects and %d uploads of %d", tg.name, empty, multipart, len(accept))
		}
	}
	// The longest keys are S3's limit to the byte, the revision included.
	longest := 0
	for _, o := range corpus("r1") {
		longest = max(longest, len(o.key))
	}
	if longest != maxKey {
		t.Errorf("the longest key is %d bytes, want %d", longest, maxKey)
	}
}

// The targets are a closed list, and the credentials' environment must say
// which target and role it is for.
func TestTargetsAndRoles(t *testing.T) {
	if _, err := lookup("prod"); err == nil || !strings.Contains(err.Error(), "the targets are aws") {
		t.Errorf("lookup of an unknown target: %v", err)
	}
	for _, tg := range targets {
		if tg.revision == "" || strings.Contains(tg.revision, "/") {
			t.Errorf("target %s has revision %q: its prefix would be the bucket's root", tg.name, tg.revision)
		}
		c := tg.caps
		if c.fillRequests < 1 || c.fillBytes < 1 || c.fillWorkers < 1 || c.fillTime <= 0 || c.checkRequests < 1 || c.checkTime <= 0 {
			t.Errorf("target %s lacks a cap: %+v", tg.name, c)
		}
		if tg.bucket != "" && tg.region == "" {
			t.Errorf("target %s has a bucket and no region", tg.name)
		}
		for name := range tg.refuses {
			if !slices.ContainsFunc(suites, func(s suite) bool { return s.name == name }) {
				t.Errorf("target %s refuses %q, which is no suite", tg.name, name)
			}
		}
		for name := range tg.without {
			if _, both := tg.refuses[name]; both || !slices.ContainsFunc(suites, func(s suite) bool { return s.name == name }) {
				t.Errorf("target %s is without %q, which is no suite or one it refuses", tg.name, name)
			}
		}
	}
	env := func(kv ...string) {
		for _, name := range []string{"SWATH_FIELDTEST_TARGET", "SWATH_FIELDTEST_ROLE", "SWATH_FIELDTEST_ACCOUNT", "AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY"} {
			t.Setenv(name, "")
		}
		for i := 0; i < len(kv); i += 2 {
			t.Setenv(kv[i], kv[i+1])
		}
	}
	_, fake := serve(t)
	aws, _ := lookup("aws")
	owned := fake
	owned.owned = true
	for _, tc := range []struct {
		name string
		tg   target
		role string
		env  []string
		want string // "": the credentials are read
	}{
		{"the role's", fake, lister, []string{"SWATH_FIELDTEST_TARGET", "fake", "SWATH_FIELDTEST_ROLE", "lister", "AWS_ACCESS_KEY_ID", "id", "AWS_SECRET_ACCESS_KEY", "s", "SWATH_FIELDTEST_ACCOUNT", "1"}, ""},
		{"the role's, owned", owned, lister, []string{"SWATH_FIELDTEST_TARGET", "fake", "SWATH_FIELDTEST_ROLE", "lister", "AWS_ACCESS_KEY_ID", "id", "AWS_SECRET_ACCESS_KEY", "s", "SWATH_FIELDTEST_ACCOUNT", "1"}, ""},
		{"a filler's for a check", fake, lister, []string{"SWATH_FIELDTEST_TARGET", "fake", "SWATH_FIELDTEST_ROLE", "filler", "AWS_ACCESS_KEY_ID", "id", "AWS_SECRET_ACCESS_KEY", "s"}, `SWATH_FIELDTEST_ROLE is "filler", want "lister"`},
		{"a lister's for a fill", fake, filler, []string{"SWATH_FIELDTEST_TARGET", "fake", "SWATH_FIELDTEST_ROLE", "lister", "AWS_ACCESS_KEY_ID", "id", "AWS_SECRET_ACCESS_KEY", "s"}, `SWATH_FIELDTEST_ROLE is "lister", want "filler"`},
		{"another target's", fake, lister, []string{"SWATH_FIELDTEST_TARGET", "aws", "SWATH_FIELDTEST_ROLE", "lister", "AWS_ACCESS_KEY_ID", "id", "AWS_SECRET_ACCESS_KEY", "s"}, `SWATH_FIELDTEST_TARGET is "aws", want "fake"`},
		{"unmarked", fake, lister, []string{"AWS_ACCESS_KEY_ID", "id", "AWS_SECRET_ACCESS_KEY", "s"}, `SWATH_FIELDTEST_TARGET is "", want "fake"`},
		{"no secret", fake, lister, []string{"SWATH_FIELDTEST_TARGET", "fake", "SWATH_FIELDTEST_ROLE", "lister", "AWS_ACCESS_KEY_ID", "id"}, "are not both set"},
		{"no account", owned, lister, []string{"SWATH_FIELDTEST_TARGET", "fake", "SWATH_FIELDTEST_ROLE", "lister", "AWS_ACCESS_KEY_ID", "id", "AWS_SECRET_ACCESS_KEY", "s"}, "SWATH_FIELDTEST_ACCOUNT"},
		{"no bucket", aws, lister, []string{"SWATH_FIELDTEST_TARGET", "aws", "SWATH_FIELDTEST_ROLE", "lister", "AWS_ACCESS_KEY_ID", "id", "AWS_SECRET_ACCESS_KEY", "s", "SWATH_FIELDTEST_ACCOUNT", "1"}, "has no bucket yet"},
	} {
		env(tc.env...)
		c, err := tc.tg.credentialsFor(tc.role)
		switch {
		case tc.want == "" && (err != nil || c != credentials{"id", "s", map[bool]string{true: "1"}[tc.tg.owned]}):
			t.Errorf("%s: %+v, %v", tc.name, c.id, err)
		case tc.want != "" && (err == nil || !strings.Contains(err.Error(), tc.want)):
			t.Errorf("%s: %v; want an error with %q", tc.name, err, tc.want)
		}
	}
}

// Each of a target's environment templates gives its role exactly the
// variables credentialsFor asks for, and every one but the target and the
// role as a 1Password reference in the vault of the role's kind.
func TestEnvironmentTemplates(t *testing.T) {
	vaults := map[string]string{lister: "swath-stores-read", filler: "swath-stores-write"}
	var want []string
	for _, tg := range targets {
		if tg.bucket == "" {
			tg.bucket = "bkt" // as once it is provisioned
		}
		for role, vault := range vaults {
			name := tg.name + "-" + role + ".env.tpl"
			want = append(want, name)
			b, err := os.ReadFile(filepath.Join("env", name))
			if err != nil {
				t.Error(err)
				continue
			}
			reference := regexp.MustCompile(`^op://` + vault + `/` + tg.name + `/[a-z-]+$`)
			var vars []string
			for line := range strings.Lines(string(b)) {
				line = strings.TrimSpace(line)
				if line == "" || strings.HasPrefix(line, "#") {
					continue
				}
				k, v, _ := strings.Cut(line, "=")
				literal, ok := map[string]string{"SWATH_FIELDTEST_TARGET": tg.name, "SWATH_FIELDTEST_ROLE": role}[k]
				if !(ok && v == literal) && !reference.MatchString(v) {
					t.Errorf("%s: %s is neither the target, the role nor a reference in %s", name, k, vault)
				}
				vars = append(vars, k)
				t.Setenv(k, v)
			}
			if _, err := tg.credentialsFor(role); err != nil {
				t.Errorf("%s does not serve its role: %v", name, err)
			}
			for _, k := range vars {
				v := os.Getenv(k)
				t.Setenv(k, "")
				if _, err := tg.credentialsFor(role); err == nil {
					t.Errorf("%s names %s, which is not asked for", name, k)
				}
				t.Setenv(k, v)
			}
			for _, k := range vars {
				t.Setenv(k, "") // nothing is left for the next template
			}
		}
	}
	var got []string
	files, err := os.ReadDir("env")
	if err != nil {
		t.Fatal(err)
	}
	for _, f := range files {
		got = append(got, f.Name())
	}
	slices.Sort(want)
	if !slices.Equal(got, want) {
		t.Errorf("env holds %q, want %q", got, want)
	}
}

// The command end to end, on a target of the list: the exit status tells a
// refusal (2) from a fill that stopped or a check that failed (1).
func TestCommand(t *testing.T) {
	bin := swathFor(t)
	s, tg := serve(t)
	old := targets
	targets = append(slices.Clone(targets), tg)
	t.Cleanup(func() { targets = old })
	record := filepath.Join(t.TempDir(), "record.jsonl")
	// Relative paths are taken from here, and a check without -out makes its
	// directory in temp.
	t.Chdir(t.TempDir())
	temp := t.TempDir()
	for _, name := range []string{"TMPDIR", "TMP", "TEMP"} {
		t.Setenv(name, temp)
	}
	run := func(role string, args ...string) (int, string) {
		t.Helper()
		t.Setenv("SWATH_FIELDTEST_TARGET", "fake")
		t.Setenv("SWATH_FIELDTEST_ROLE", role)
		t.Setenv("AWS_ACCESS_KEY_ID", testCredentials.id)
		t.Setenv("AWS_SECRET_ACCESS_KEY", testCredentials.secret)
		// What else the host says of S3 reaches neither the tool nor swath.
		t.Setenv("AWS_SESSION_TOKEN", "another login's")
		t.Setenv("AWS_PROFILE", "no-such-profile")
		t.Setenv("AWS_ENDPOINT_URL", "http://127.0.0.1:1")
		var out bytes.Buffer
		code := command(context.Background(), args, &out, &out)
		return code, out.String()
	}
	for _, tc := range []struct {
		name string
		role string
		args []string
		code int
		want string
	}{
		{"no command", filler, nil, 2, "usage: fieldtest plan TARGET"},
		{"unknown command", filler, []string{"empty", "fake"}, 2, "usage: fieldtest plan TARGET"},
		{"unknown target", filler, []string{"fill", "prod"}, 2, `no target "prod"`},
		{"no flag names a store", filler, []string{"fill", "fake", "-endpoint", "http://127.0.0.1:1"}, 2, "flag provided but not defined: -endpoint"},
		{"a target without a bucket", filler, []string{"fill", "aws"}, 2, "has no bucket yet"},
		{"check before a fill", lister, []string{"check", "fake", "-swath", bin, "-record", record}, 2, "no fill record"},
		{"fill as a lister", lister, []string{"fill", "fake", "-record", record}, 2, `SWATH_FIELDTEST_ROLE is "lister", want "filler"`},
		{"plan", "", []string{"plan", "fake"}, 0, "objects kept   3098, one version each, 5713451 bytes, storage class STANDARD, 15 as one-part uploads"},
		{"fill", filler, []string{"fill", "fake", "-record", record}, 0, "fake: 3098 objects under bkt/r1/, 9 refused as expected"},
		{"check as a filler", filler, []string{"check", "fake", "-swath", bin, "-record", record}, 2, `SWATH_FIELDTEST_ROLE is "filler", want "lister"`},
		{"check without a binary", lister, []string{"check", "fake", "-record", record}, 2, "-swath names the binary"},
		{"check into a directory in use", lister, []string{"check", "fake", "-swath", bin, "-record", record, "-out", filepath.Dir(record)}, 2, "is not empty"},
		{"check", lister, []string{"check", "fake", "-swath", bin, "-record", record, "-out", "out"}, 0, "fake r1: pass, "},
		{"fill again", filler, []string{"fill", "fake", "-record", record}, 2, "is filled"},
		{"fill without the record", filler, []string{"fill", "fake", "-record", record + ".new"}, 1, "already holds"},
	} {
		_, before := s.count(t)
		code, out := run(tc.role, tc.args...)
		if code != tc.code || !strings.Contains(out, tc.want) {
			t.Fatalf("%s: exit %d\n%s\nwant exit %d and %q", tc.name, code, out, tc.code, tc.want)
		}
		if _, after := s.count(t); tc.code == 2 && after != before {
			t.Errorf("%s: refused, yet the store saw %d requests", tc.name, after-before)
		}
		if left, err := os.ReadDir(temp); err != nil || len(left) > 0 {
			t.Errorf("%s: left %v in the temporary directory (%v)", tc.name, left, err)
		}
	}

	// A failed check is exit 1, an incomplete one exit 2.
	s.add(t, "r1/core/extra")
	if code, out := run(lister, "check", "fake", "-swath", bin, "-record", record); code != 1 || !strings.Contains(out, `"r1/core/extra" is extra`) || !strings.Contains(out, "fake r1: fail, ") || !strings.Contains(out, "the report is in "+filepath.Join(temp, "swath-fieldtest-check-")) {
		t.Errorf("a check of a changed store: exit %d\n%s", code, out)
	}
	targets[len(targets)-1].caps.checkRequests = 3
	if code, out := run(lister, "check", "fake", "-swath", bin, "-record", record); code != 2 || !strings.Contains(out, "fake r1: incomplete, ") {
		t.Errorf("a check past its cap: exit %d\n%s", code, out)
	}
}

// The check holds swath to a listing and a reading of its own, so the
// command links nothing of swath's that lists a store, orders keys or writes
// a dataset: only the plain S3 access, the key generator and the public
// reader.
func TestIndependent(t *testing.T) {
	out, err := exec.Command("go", "list", "-deps", ".").Output()
	if err != nil {
		t.Fatal(err)
	}
	const mod = "github.com/varveio/swath/"
	allowed := []string{mod + "bench/fieldtest", mod + "internal/plains3", mod + "internal/shapes", mod + "reader"}
	var got []string
	for _, d := range strings.Fields(string(out)) {
		if strings.HasPrefix(d, mod) {
			got = append(got, d)
		}
	}
	slices.Sort(got)
	if !slices.Equal(got, allowed) {
		t.Errorf("fieldtest links these packages of the module:\n%s\nwant only\n%s", strings.Join(got, "\n"), strings.Join(allowed, "\n"))
	}
}
