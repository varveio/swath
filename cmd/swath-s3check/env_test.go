// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"bytes"
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	v4 "github.com/aws/aws-sdk-go-v2/aws/signer/v4"
)

// nowForTest is the time of the tests' runs: their prefix and receipts.
var nowForTest = time.Date(2026, 11, 29, 12, 0, 0, 0, time.UTC)

// testPatience is the tests' backoff: a write or a cleanup request is sent
// again a few times, with waits of milliseconds.
var testPatience = backoff{first: time.Millisecond, limit: 10 * time.Millisecond}

// canary is the access key id the tests sign with: it must never reach a
// receipt.
const canary = "AKIACANARY0000000000"

// env is a fake store with an unversioned bucket "bkt" and a versioned
// one "vbkt", a journal, and a runner over them: the setting of the fault
// tests.
type env struct {
	f      *fake
	stores map[string]*store
	j      *journal
	jpath  string
	r      *runner
	mk     func(name, bucket string) *store
}

func newEnv(t *testing.T, q quirks) *env {
	t.Helper()
	f := newFake(q, map[string]bool{"bkt": false, "vbkt": true})
	u, _ := url.Parse("http://s3.test") // served in memory (memTransport)
	creds := aws.CredentialsProviderFunc(func(context.Context) (aws.Credentials, error) {
		return aws.Credentials{AccessKeyID: canary, SecretAccessKey: "secret"}, nil
	})
	signer := v4.NewSigner(func(s *v4.SignerOptions) { s.DisableURIPathEscaping = true })
	mk := func(name, bucket string) *store {
		c := httpClient(5 * time.Second)
		c.Transport = memTransport{f}
		return &store{name: name, http: c, signer: signer, creds: creds, endpoint: u, region: "us-east-1", bucket: bucket}
	}
	e := &env{f: f, stores: map[string]*store{bucketStore: mk(bucketStore, "bkt"), versionsStore: mk(versionsStore, "vbkt")},
		jpath: filepath.Join(t.TempDir(), "run.journal"), mk: mk}
	const root = "swath-s3check/20261129T120000Z-beef/" // a run's prefix, as report.golden shows it
	jf, err := os.Create(e.jpath)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = jf.Close() }) // an open file keeps Windows from removing the temp dir
	if e.j, err = startJournal(unsynced{jf}, root, e.stores[bucketStore], e.stores[versionsStore]); err != nil {
		t.Fatal(err)
	}
	e.r = &runner{bucket: e.stores[bucketStore], vers: e.stores[versionsStore], root: root, j: e.j, scrub: scrubber(secretsOf(canary), nil), timeout: 5 * time.Second, patience: testPatience, cleanupPatience: testPatience}
	return e
}

// unsynced is a journal's file whose lines are written, not flushed to the
// disk: what the tests read back is the same, and a full catalog run
// appends thousands of lines (about 3 ms a sync on a shared disk, more on
// Windows). TestJournalSyncsEachLine and the end-to-end tests (newCLI) keep
// the run's own journal (createJournal), which syncs each line.
type unsynced struct{ journalFile }

func (unsynced) Sync() error { return nil }

// check runs one check of the catalog.
func (e *env) check(t *testing.T, id string) *result {
	t.Helper()
	for _, c := range catalog(1) {
		if c.id == id {
			return e.r.run(context.Background(), []check{c})[0]
		}
	}
	t.Fatalf("no check %s", id)
	return nil
}

// cleanup runs the journal's cleanup, as the command does at the end.
func (e *env) cleanup(t *testing.T) []string {
	t.Helper()
	es, err := readJournal(e.jpath)
	if err != nil {
		t.Fatal(err)
	}
	return cleanup(context.Background(), e.stores, es, e.r.patience)
}

// left is what the fake still holds: every version and marker.
func (e *env) left() []string {
	e.f.mu.Lock()
	defer e.f.mu.Unlock()
	var out []string
	for name, b := range e.f.buckets {
		for id, vs := range b.objs {
			for _, v := range vs {
				out = append(out, fmt.Sprintf("%s %q %s marker=%v", name, b.spelling[id], v.id, v.marker))
			}
		}
	}
	slices.Sort(out)
	return out
}

// assertNothingLeft: the cleanup either deleted everything, or names what
// it could not (it may not certify success while objects remain).
func (e *env) assertNothingLeft(t *testing.T, left []string) {
	t.Helper()
	if held := e.left(); len(held) > 0 {
		t.Errorf("the store still holds %v; the cleanup reported %v", held, left)
	}
	if len(left) > 0 {
		t.Errorf("cleanup left %v", left)
	}
}

// writer is a checkRun writing under the run's prefix of e, as a check does.
func (e *env) writer(dir string) *checkRun {
	return &checkRun{ctx: context.Background(), bucket: e.stores[bucketStore], vers: e.stores[versionsStore], prefix: e.r.root + dir + "/",
		res: &result{}, j: e.j, scrub: e.r.scrub, patience: e.r.patience}
}

// lostPut writes key to s with the answer lost: the journal holds the
// intent alone.
func (e *env) lostPut(t *testing.T, tt *checkRun, s *store, key string) {
	t.Helper()
	e.f.setDrop(func(r *http.Request, _ string) bool { return r.Method == http.MethodPut })
	defer e.f.setDrop(nil)
	if _, err := tt.put(s, key, []byte("lost"), nil); err == nil {
		t.Fatal("the dropped PUT answered")
	}
}

// assertHonest: whatever the cleanup could not delete, it names. It may
// report a key it did delete, never certify one it did not.
func (e *env) assertHonest(t *testing.T, left []string) {
	t.Helper()
	if held := e.left(); len(held) > 0 && len(left) == 0 {
		t.Errorf("the cleanup reported nothing left while the store holds %v", held)
	}
}

// renameVersionKeys answers versions listings with each C0 control 0x01
// in a key as U+FFFD (versitygw, 2026-11-29).
func renameVersionKeys(e *env) func(w http.ResponseWriter, r *http.Request, key string) bool {
	return func(w http.ResponseWriter, r *http.Request, key string) bool {
		if key != "" || !r.URL.Query().Has("versions") {
			return false
		}
		rec := e.f.serve(r, key)
		w.WriteHeader(rec.Code)
		w.Write(bytes.ReplaceAll(rec.Body.Bytes(), []byte("%01"), []byte("%EF%BF%BD")))
		return true
	}
}

// fakeRun is the whole catalog (the costly checks too) run against a
// fake with quirks q, and the fake after the cleanup.
type fakeRun struct {
	results map[string]*result
	order   []*result
	left    []string
	f       *fake
	root    string
}

// runOnFake runs the catalog against newEnv's fake with quirks q (without
// the versioned bucket unless versions), then the cleanup; each hook runs
// on the fake after the preflight.
func runOnFake(t *testing.T, q quirks, versions bool, hooks ...func(*fake)) fakeRun {
	t.Helper()
	e := newEnv(t, q)
	if !versions {
		delete(e.stores, versionsStore)
		e.r.vers = nil
	}
	ctx := context.Background()
	if err := e.r.preflight(ctx); err != nil {
		t.Fatal(err)
	}
	for _, h := range hooks {
		e.f.mu.Lock()
		h(e.f)
		e.f.mu.Unlock()
	}
	results := e.r.run(ctx, catalog(1))
	run := fakeRun{results: map[string]*result{}, order: results, left: e.cleanup(t), f: e.f, root: e.r.root}
	for _, res := range results {
		run.results[res.ID] = res
	}
	return run
}

// outcome is a result's verdict and, for a deviation, its severity.
func outcome(r *result) string {
	if r.Verdict == deviates {
		return string(r.Verdict) + " " + string(r.Severity)
	}
	return string(r.Verdict)
}

// cli is the command, run as main runs it, against a fake with an
// unversioned bucket "bkt": the setting of the end-to-end tests. The fake
// outlives each run, so a test can run the commands a run prints.
type cli struct {
	f        *fake
	endpoint string
}

func newCLI(t *testing.T) *cli { return newCLIOn(t, quirks{}, map[string]bool{"bkt": false}) }

// newCLIOn is newCLI's setting on a fake with quirks q and buckets (by
// name: whether each versions).
func newCLIOn(t *testing.T, q quirks, buckets map[string]bool) *cli {
	t.Helper()
	f := newFake(q, buckets)
	srv := httptest.NewServer(f)
	t.Cleanup(srv.Close)
	t.Setenv("AWS_ACCESS_KEY_ID", canary)
	t.Setenv("AWS_SECRET_ACCESS_KEY", "secret")
	t.Setenv("AWS_SESSION_TOKEN", "")
	t.Setenv("AWS_CONFIG_FILE", os.DevNull)
	t.Setenv("AWS_SHARED_CREDENTIALS_FILE", os.DevNull)
	t.Setenv("AWS_REGION", "")
	t.Setenv("AWS_DEFAULT_REGION", "")
	t.Setenv("AWS_CA_BUNDLE", "")
	return &cli{f: f, endpoint: srv.URL}
}

// run runs the command args (its name first) with --endpoint, --bucket
// and --timeout after them, and returns its exit status and what it
// printed (stdout, then stderr).
func (c *cli) run(args ...string) (int, string) {
	return c.exec(append(args, "--endpoint", c.endpoint, "--bucket", "bkt", "--timeout", "5s")...)
}

// exec runs the command line args as given: a printed command, word for
// word.
func (c *cli) exec(args ...string) (int, string) {
	var stdout, stderr bytes.Buffer
	code := run(args, &stdout, &stderr)
	return code, stdout.String() + stderr.String()
}

// held is how many keys the fake's bucket holds.
func (c *cli) held() int {
	c.f.mu.Lock()
	defer c.f.mu.Unlock()
	return len(c.f.buckets["bkt"].objs)
}

// printed is the command a run printed after label ("clean up with: "),
// as arguments to run (exec): what follows the program, read as the shell
// reads shellJoin's words (a Windows temporary path is quoted).
func printed(t *testing.T, out, label string) []string {
	t.Helper()
	for _, line := range strings.Split(out, "\n") {
		if cmd, ok := strings.CutPrefix(line, label); ok {
			args, ok := strings.CutPrefix(cmd, program()+" ")
			if !ok {
				t.Fatalf("%q does not run %s", cmd, program())
			}
			return shellWords(t, args)
		}
	}
	t.Fatalf("no %q in\n%s", label, out)
	return nil
}

// shellWords splits s into words as a POSIX shell does for what shellJoin
// writes: words apart at spaces, single quotes taken literally, and '\”
// a quote within a quoted word.
func shellWords(t *testing.T, s string) []string {
	t.Helper()
	var words []string
	var w strings.Builder
	in, quoted := false, false
	for i := 0; i < len(s); i++ {
		switch c := s[i]; {
		case in && c == '\'':
			in = false
		case in:
			w.WriteByte(c)
		case c == '\'':
			in, quoted = true, true
		case c == '\\' && i+1 < len(s):
			i++
			w.WriteByte(s[i])
		case c == ' ':
			if w.Len() > 0 || quoted {
				words = append(words, w.String())
			}
			w.Reset()
			quoted = false
		default:
			w.WriteByte(c)
		}
	}
	if in {
		t.Fatalf("unterminated quote in %q", s)
	}
	if w.Len() > 0 || quoted {
		words = append(words, w.String())
	}
	return words
}

// TestShellWordsReadsShellJoin: the tests read back every word shellJoin
// writes, Windows paths and quotes included.
func TestShellWordsReadsShellJoin(t *testing.T) {
	want := []string{"cleanup", `C:\Users\RUNNER~1\AppData\Local\Temp\T\001\run.journal`, "--", "-j", "it's here", "", "a'b'"}
	if got := shellWords(t, shellJoin(want)); !slices.Equal(got, want) {
		t.Errorf("shellWords(shellJoin(%q)) = %q", want, got)
	}
}

// texts is the text of each of res's findings, in order.
func texts(res *result) []string {
	out := make([]string, len(res.Findings))
	for i, f := range res.Findings {
		out[i] = f.Text
	}
	return out
}
