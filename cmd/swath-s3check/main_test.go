// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"reflect"
	"runtime"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"
)

// TestRunArgs: the command line goes through run, as main gives it: -h is
// usage and 0, a flag that does not exist is usage and 2, an argument that
// is not a flag is refused by name, and what a run prints goes to stdout,
// a failure to stderr.
func TestRunArgs(t *testing.T) {
	for _, c := range []struct {
		args         []string
		code         int
		stdout, errs string
	}{
		{[]string{"-h"}, 0, "", "usage: swath-s3check"},
		{[]string{"-no-such-flag"}, 2, "", "usage: swath-s3check"},
		{[]string{"-list"}, 0, "key-charset", ""},
		{[]string{"-run", "no-such-check"}, 2, "", `swath-s3check: no check "no-such-check"`},
		{[]string{"-list", "extra", "args"}, 2, "", `unexpected arguments ["extra" "args"]`},
	} {
		var stdout, stderr bytes.Buffer
		code := run(c.args, &stdout, &stderr)
		if code != c.code || !strings.Contains(stdout.String(), c.stdout) || !strings.Contains(stderr.String(), c.errs) ||
			c.stdout == "" && stdout.Len() > 0 || c.errs == "" && stderr.Len() > 0 {
			t.Errorf("%v: exit %d, stdout %q, stderr %q", c.args, code, stdout.String(), stderr.String())
		}
	}
}

// TestConflictingFlags: a flag that a mode would ignore is refused, before
// anything is read or sent: -report reads a receipt alone; -cleanup takes
// only where the stores are, so -fixture, -root, -keep or -receipt beside
// it would silently do nothing. One bucket given as both buckets is
// refused too.
func TestConflictingFlags(t *testing.T) {
	t.Chdir(t.TempDir()) // a flag that slipped through would write here
	store := []string{"-endpoint", "http://127.0.0.1:1", "-bucket", "b", "-anonymous"}
	for _, c := range []struct {
		args []string
		want string
	}{
		{[]string{"-report", "run.json", "-bucket", "b", "-v"}, "-report does not take -bucket -v"},
		{append([]string{"-cleanup", "j", "-fixture", "f.tsv", "-root", "r/"}, store...), "-cleanup does not take -fixture -root"},
		{append([]string{"-cleanup", "j", "-keep", "-receipt", "r.json"}, store...), "-cleanup does not take -keep -receipt"},
		{append([]string{"-versions-bucket", "b"}, store...), "-versions-bucket b is -bucket"},
	} {
		var stdout, stderr bytes.Buffer
		if code := run(c.args, &stdout, &stderr); code != 2 || !strings.Contains(stderr.String(), c.want) || stdout.Len() > 0 {
			t.Errorf("%v: exit %d, stdout %q, stderr %q; want 2 and %q", c.args, code, stdout.String(), stderr.String(), c.want)
		}
	}
}

// TestReceiptIsJournal: a receipt written over the journal would lose
// what the cleanup needs; the run refuses before it writes anything.
func TestReceiptIsJournal(t *testing.T) {
	p := filepath.Join(t.TempDir(), "run.journal")
	o := &options{endpoint: "http://127.0.0.1:1", region: "us-east-1", bucket: "b", prefix: "swath-s3check/", anonymous: true,
		receipt: p, journal: filepath.Join(filepath.Dir(p), ".", "run.journal"), timeout: time.Second}
	var out bytes.Buffer
	if code := o.main(&out, io.Discard); code != 2 {
		t.Errorf("exit %d, want 2", code)
	}
	if strings.Contains(out.String(), "journal "+o.journal) {
		t.Errorf("the run started: %s", out.String())
	}
}

// TestCleanupCommandQuoted: the printed command runs as printed.
func TestCleanupCommandQuoted(t *testing.T) {
	o := &options{endpoint: "http://localhost:9000", region: "us-east-1", bucket: "b", anonymous: true}
	got := o.cleanupCommand("run files/it's.journal")
	for _, want := range []string{"-anonymous", `'run files/it'\''s.journal'`} {
		if !strings.Contains(got, want) {
			t.Errorf("%s: no %s", got, want)
		}
	}
}

// TestCommandsRunTheProgram: the commands a run prints run the program as
// it was invoked (a release archive's binary, a build), quoted like the
// other words; a binary `go run` built is gone once it exits, so a run
// under `go run` prints a `go run` command.
func TestCommandsRunTheProgram(t *testing.T) {
	for arg0, want := range map[string]string{
		"/opt/swath/swath-s3check": "/opt/swath/swath-s3check",
		"swath-s3check":            "swath-s3check",
		"./my tools/swath-s3check": `'./my tools/swath-s3check'`,
		filepath.Join("/tmp", "go-build123", "b001", "exe", "swath-s3check"): goRun,
	} {
		if got := programAt(arg0); got != want {
			t.Errorf("invoked as %q: %q, want %q", arg0, got, want)
		}
	}
	if got, want := program(), shellJoin([]string{os.Args[0]}); got != want {
		t.Errorf("this test binary runs as %q, want %q", got, want)
	}
	o := &options{endpoint: "http://localhost:9000", region: "us-east-1", bucket: "b"}
	for _, cmd := range []string{o.cleanupCommand("j"), o.readOnlyCommand("j")} {
		if !strings.HasPrefix(cmd, program()+" -endpoint ") {
			t.Errorf("%q does not run %s", cmd, program())
		}
	}
}

// TestReadOnlyCommandKeepsSelection: the command printed after
// -plant-only judges the checks that planted, with the same corpus.
func TestReadOnlyCommandKeepsSelection(t *testing.T) {
	o := &options{endpoint: "https://e", region: "r", bucket: "b", only: "max-keys-cap,order-random", skip: "metadata", costly: true, seed: 7}
	got := o.readOnlyCommand("j")
	for _, want := range []string{"-run max-keys-cap,order-random", "-skip metadata", "-costly", "-seed 7"} {
		if !strings.Contains(got, want) {
			t.Errorf("%q lacks %q", got, want)
		}
	}
	if d := (&options{seed: defaultSeed}).readOnlyCommand("j"); strings.Contains(d, "-seed") || strings.Contains(d, "-costly") {
		t.Errorf("defaults are carried: %q", d)
	}
}

// TestEndpointUserinfoRefused: credentials in the endpoint URL would be
// printed in the commands the tool suggests; such an endpoint is refused.
func TestEndpointUserinfoRefused(t *testing.T) {
	o := &options{endpoint: "https://user:pass@example.com", region: "us-east-1", bucket: "b", anonymous: true}
	if _, _, err := o.stores(context.Background()); err == nil {
		t.Error("an endpoint with userinfo was accepted")
	}
}

// TestReceiptRecordsOptions: the receipt keeps what repeating the run
// needs: the seed, the addressing, unsigned requests, the mode, the
// endpoint's path; and whether the cleanup ran and the run finished.
func TestReceiptRecordsOptions(t *testing.T) {
	o := &options{endpoint: "https://s3.example.com/store/", region: "r", bucket: "b", seed: 7, virtualHost: true, anonymous: true, plantOnly: true, keep: true}
	rc := o.newReceipt(nowForTest, &runner{root: "swath-s3check/x/", j: &journal{}}, nil, nil, true)
	want := runConfig{Seed: 7, VirtualHost: true, Anonymous: true, Mode: "plant-only", Timeout: "0s"}
	if !reflect.DeepEqual(rc.Config, want) || rc.Endpoint != "https://s3.example.com/store" || rc.Cleanup.State != cleanupKept || rc.Completed {
		t.Errorf("got %+v %+v, want %+v, the path, kept and not completed", rc, rc.Config, want)
	}
}

// TestReceiptRecordsPlantJournal: a -read-only -journal run records the
// journal it took the stored keys from, by its file name alone (the
// receipt may be sent on; the directory is the operator's).
func TestReceiptRecordsPlantJournal(t *testing.T) {
	o := &options{endpoint: "https://s3.example.com", region: "r", bucket: "b", seed: defaultSeed, readOnly: true, journal: filepath.Join("runs", "plant.journal")}
	rc := o.newReceipt(nowForTest, &runner{root: "swath-s3check/x/"}, nil, nil, false)
	if want := (runConfig{Seed: defaultSeed, Mode: "read-only", Journal: "plant.journal", Timeout: "0s"}); !reflect.DeepEqual(rc.Config, want) {
		t.Errorf("got %+v, want %+v", rc.Config, want)
	}
}

// TestRecordedEndpointKeepsEscapes: an endpoint path holding an escaped
// delimiter (/a%3Fb) is recorded escaped, so the command a report builds
// from it sends the same path, not a query.
func TestRecordedEndpointKeepsEscapes(t *testing.T) {
	o := &options{endpoint: "https://s3.example.com/a%3Fb%23c/"}
	if got, want := o.recordedEndpoint(), "https://s3.example.com/a%3Fb%23c"; got != want {
		t.Errorf("recorded %q, want %q", got, want)
	}
}

// linkedDir is a directory and a symbolic link to it, in a fresh temporary
// directory; the test is skipped where links cannot be made (Windows
// without the privilege).
func linkedDir(t *testing.T, makeLink bool) (dir, link string) {
	t.Helper()
	base := t.TempDir()
	dir, link = filepath.Join(base, "real"), filepath.Join(base, "alias")
	if err := os.Mkdir(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(dir, filepath.Join(base, "probe")); err != nil {
		t.Skip("no symbolic links here:", err)
	}
	if makeLink {
		if err := os.Symlink(dir, link); err != nil {
			t.Fatal(err)
		}
	}
	return dir, link
}

// TestReceiptAliasAtSetup: a -receipt naming the journal through a linked
// directory is a different path until the journal exists. The run refuses
// it then, once the journal is created and before anything is written.
func TestReceiptAliasAtSetup(t *testing.T) {
	c := newCLI(t)
	dir, link := linkedDir(t, true)
	jpath := filepath.Join(dir, "run.journal")
	code, out := c.run("-run", "order-prefix-key", "-keep", "-journal", jpath, "-receipt", filepath.Join(link, "run.journal"))
	if code != 2 || !strings.Contains(out, "is the journal") {
		t.Errorf("exit %d, want 2 naming the journal:\n%s", code, out)
	}
	if held := c.held(); held > 0 {
		t.Errorf("%d objects written before the receipt was refused", held)
	}
}

// TestReceiptAliasAtWrite: a link to the journal's directory made during
// the run makes the -receipt the journal by the time it is written. The
// receipt is refused there, the journal kept as it is, and the command
// that cleans up is printed.
func TestReceiptAliasAtWrite(t *testing.T) {
	c := newCLI(t)
	dir, link := linkedDir(t, false)
	jpath := filepath.Join(dir, "run.journal")
	var once sync.Once
	c.f.setAnswer(func(w http.ResponseWriter, r *http.Request, key string) bool {
		if r.Method == http.MethodPut {
			once.Do(func() {
				if err := os.Symlink(dir, link); err != nil {
					t.Error(err)
				}
			})
		}
		return false
	})
	code, out := c.run("-run", "order-prefix-key", "-keep", "-journal", jpath, "-receipt", filepath.Join(link, "run.journal"))
	if code != 2 || !strings.Contains(out, "is the journal") {
		t.Errorf("exit %d, want 2 naming the journal:\n%s", code, out)
	}
	if es, err := readJournal(jpath); err != nil || len(es) < 3 {
		t.Fatalf("the journal reads %d lines, %v", len(es), err)
	}
	c.f.setAnswer(nil)
	if code, out := c.run(printed(t, out, "clean up with: ")...); code != 0 || c.held() > 0 {
		t.Errorf("the printed cleanup: exit %d, %d objects held\n%s", code, c.held(), out)
	}
}

// journaledFirst is an answer hook that requires the intent of each PUT
// to be in the journal at jpath before the request reaches the store (a
// barrier at the request: the journal is read as the request arrives). It
// records each PUT that arrived unjournaled in missed.
func journaledFirst(jpath string, missed *[]string) func(w http.ResponseWriter, r *http.Request, key string) bool {
	sent := map[string]int{} // PUTs of each key that arrived
	return func(w http.ResponseWriter, r *http.Request, key string) bool {
		if r.Method != http.MethodPut {
			return false
		}
		es, err := readJournal(jpath)
		intents := 0
		for _, e := range es {
			if e.Op == opPut && e.Key == key {
				intents++
			}
		}
		if sent[key]++; err != nil || intents < sent[key] {
			*missed = append(*missed, fmt.Sprintf("%s (%d sent, %d journaled, %v)", key, sent[key], intents, err))
		}
		return false
	}
}

// TestRunLifecycle: the command end to end on the fake, as main runs it.
// Every PUT is journaled before it is sent. A clean run exits 0, deletes
// all it wrote and removes its journal. A run whose DELETEs are refused
// exits 2, keeps the journal and prints the -cleanup that finishes it,
// which exits 2 while DELETEs are refused and 0 once they are not. -keep
// and -plant-only keep what they wrote and print the command that deletes
// it (and, after -plant-only, the one that judges it).
func TestRunLifecycle(t *testing.T) {
	refuseDeletes := func(c *cli, jpath string, missed *[]string, refuse bool) {
		first := journaledFirst(jpath, missed)
		c.f.setAnswer(func(w http.ResponseWriter, r *http.Request, key string) bool {
			if refuse && r.Method == http.MethodDelete {
				xmlError(w, 403, "AccessDenied")
				return true
			}
			return first(w, r, key)
		})
	}
	const check = "order-prefix-key"
	for _, c := range []struct {
		name  string
		flags []string
		check func(t *testing.T, c *cli, jpath string, code int, out string)
	}{
		{"clean", nil, func(t *testing.T, c *cli, jpath string, code int, out string) {
			if _, err := os.Stat(jpath); code != 0 || c.held() > 0 || err == nil || strings.Contains(out, "-cleanup") {
				t.Errorf("exit %d, %d objects held, journal %v; want 0, none, removed, no -cleanup\n%s", code, c.held(), err, out)
			}
		}},
		{"deletes refused", []string{"refuse"}, func(t *testing.T, c *cli, jpath string, code int, out string) {
			if _, err := os.Stat(jpath); code != 2 || c.held() == 0 || err != nil || !strings.Contains(out, "left: bucket") {
				t.Fatalf("exit %d, %d objects held, journal %v; want 2, the objects, the journal and what is left\n%s", code, c.held(), err, out)
			}
			again := printed(t, out, "finish the cleanup with: ")
			if code, out := c.run(again...); code != 2 || c.held() == 0 {
				t.Errorf("-cleanup while DELETEs are refused: exit %d, %d objects held; want 2\n%s", code, c.held(), out)
			}
			c.f.setAnswer(nil)
			if code, out := c.run(again...); code != 0 || c.held() > 0 {
				t.Errorf("-cleanup: exit %d, %d objects held; want 0, none\n%s", code, c.held(), out)
			}
		}},
		{"keep", []string{"-keep"}, func(t *testing.T, c *cli, jpath string, code int, out string) {
			if _, err := os.Stat(jpath); code != 0 || c.held() == 0 || err != nil {
				t.Fatalf("exit %d, %d objects held, journal %v; want 0, the objects and the journal\n%s", code, c.held(), err, out)
			}
			if code, out := c.run(printed(t, out, "clean up with: ")...); code != 0 || c.held() > 0 {
				t.Errorf("-cleanup: exit %d, %d objects held; want 0, none\n%s", code, c.held(), out)
			}
		}},
		{"plant-only", []string{"-plant-only"}, func(t *testing.T, c *cli, jpath string, code int, out string) {
			if _, err := os.Stat(jpath); code != 0 || c.held() == 0 || err != nil {
				t.Fatalf("exit %d, %d objects held, journal %v; want 0, the fixture and the journal\n%s", code, c.held(), err, out)
			}
			cleanupArgs := printed(t, out, "clean up with: ")
			if code, out := c.run(printed(t, out, "judge it with: ")...); code != 0 || !strings.Contains(out, check+" ") || strings.Contains(out, "planted") {
				t.Errorf("-read-only: exit %d; want 0 and the check judged\n%s", code, out)
			}
			if code, out := c.run(cleanupArgs...); code != 0 || c.held() > 0 {
				t.Errorf("-cleanup: exit %d, %d objects held; want 0, none\n%s", code, c.held(), out)
			}
		}},
	} {
		t.Run(c.name, func(t *testing.T) {
			cl := newCLI(t)
			jpath := filepath.Join(t.TempDir(), "run.journal")
			var missed []string
			refuse := slices.Contains(c.flags, "refuse")
			refuseDeletes(cl, jpath, &missed, refuse)
			flags := slices.DeleteFunc(slices.Clone(c.flags), func(f string) bool { return f == "refuse" })
			code, out := cl.run(append([]string{"-run", check, "-journal", jpath}, flags...)...)
			cl.f.mu.Lock()
			if len(missed) > 0 || cl.f.puts == 0 {
				t.Errorf("%d PUTs; sent before their intent was journaled: %v", cl.f.puts, missed)
			}
			cl.f.mu.Unlock()
			c.check(t, cl, jpath, code, out)
		})
	}
}

// TestRunFinishUnreadableJournal: the journal cannot be read back for the
// cleanup at the end of the run. The run exits 2 and still prints the
// command that finishes the cleanup, which works once the journal can be
// read.
func TestRunFinishUnreadableJournal(t *testing.T) {
	if runtime.GOOS == "windows" || os.Geteuid() == 0 {
		t.Skip("file modes do not keep this user from reading here")
	}
	c := newCLI(t)
	jpath := filepath.Join(t.TempDir(), "run.journal")
	var once sync.Once
	c.f.setAnswer(func(w http.ResponseWriter, r *http.Request, key string) bool {
		if r.Method == http.MethodPut { // the journal exists, and the run appends through its open file
			once.Do(func() {
				if err := os.Chmod(jpath, 0o200); err != nil {
					t.Error(err)
				}
			})
		}
		return false
	})
	code, out := c.run("-run", "order-prefix-key", "-journal", jpath)
	if code != 2 || c.held() == 0 {
		t.Fatalf("exit %d, %d objects held; want 2 and the objects\n%s", code, c.held(), out)
	}
	again := printed(t, out, "finish the cleanup with: ")
	if err := os.Chmod(jpath, 0o600); err != nil {
		t.Fatal(err)
	}
	c.f.setAnswer(nil)
	if code, out := c.run(again...); code != 0 || c.held() > 0 {
		t.Errorf("-cleanup: exit %d, %d objects held; want 0, none\n%s", code, c.held(), out)
	}
}

// TestRunSaysBucketVersioned: a run on a -bucket with versioning on says
// so, and deletes every version it made there.
func TestRunSaysBucketVersioned(t *testing.T) {
	c := newCLI(t)
	c.f.mu.Lock()
	c.f.buckets["bkt"].versioned = true
	c.f.mu.Unlock()
	code, out := c.run("-run", "order-prefix-key", "-journal", filepath.Join(t.TempDir(), "run.journal"))
	if code != 0 || c.held() > 0 || !strings.Contains(out, "bucket bkt has versioning enabled") {
		t.Errorf("exit %d, %d keys held; want 0, none, and the versioning named\n%s", code, c.held(), out)
	}
}
