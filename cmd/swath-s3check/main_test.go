// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"bytes"
	"context"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// TestRunArgs: the command line goes through run, as main gives it: -h is
// usage and 0, a flag that does not exist is usage and 2, and what a run
// prints goes to stdout, a failure to stderr.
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
	} {
		var stdout, stderr bytes.Buffer
		code := run(c.args, &stdout, &stderr)
		if code != c.code || !strings.Contains(stdout.String(), c.stdout) || !strings.Contains(stderr.String(), c.errs) ||
			c.stdout == "" && stdout.Len() > 0 || c.errs == "" && stderr.Len() > 0 {
			t.Errorf("%v: exit %d, stdout %q, stderr %q", c.args, code, stdout.String(), stderr.String())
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

// TestReceiptJournalAlias: -receipt names the journal through a directory
// alias, and the journal does not exist yet, so the paths compare unequal
// before it is made. Once made they are one file: the run must stop
// before writing, and the journal must still read as a journal.
func TestReceiptJournalAlias(t *testing.T) {
	e := newEnv(t, quirks{})
	dir := t.TempDir()
	real := filepath.Join(dir, "real")
	if err := os.Mkdir(real, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(real, filepath.Join(dir, "alias")); err != nil {
		t.Skip("no symlinks:", err)
	}
	jpath := filepath.Join(real, "run.journal")
	puts := e.putsTo("bkt")
	t.Setenv("AWS_ACCESS_KEY_ID", canary)
	t.Setenv("AWS_SECRET_ACCESS_KEY", "secret")
	t.Setenv("AWS_SESSION_TOKEN", "")
	t.Setenv("AWS_PROFILE", "")
	t.Setenv("AWS_CONFIG_FILE", "/nonexistent")
	t.Setenv("AWS_SHARED_CREDENTIALS_FILE", "/nonexistent")
	o := &options{endpoint: e.stores["bucket"].endpoint.String(), region: "us-east-1", bucket: "bkt", prefix: "swath-s3check/",
		plantOnly: true, only: "order-prefix-key", journal: jpath, receipt: filepath.Join(dir, "alias", "run.journal"), timeout: 5 * time.Second, seed: defaultSeed}
	var out bytes.Buffer
	if code := o.main(&out, io.Discard); code == 0 {
		t.Errorf("the run went ahead: %s", out.String())
	}
	if _, err := readJournal(jpath); err != nil {
		t.Errorf("the journal no longer reads: %v", err)
	}
	if n := puts.Load(); n > 0 {
		t.Errorf("%d PUTs sent", n)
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
