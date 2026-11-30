// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"bytes"
	"context"
	"io"
	"path/filepath"
	"strings"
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
	rc := o.newReceipt(nowForTest, "swath-s3check/x/", nil, nil, true)
	want := runConfig{Seed: 7, VirtualHost: true, Anonymous: true, Mode: "plant-only"}
	if rc.Config == nil || *rc.Config != want || rc.Endpoint != "https://s3.example.com/store" || !rc.Kept || !rc.Interrupted {
		t.Errorf("got %+v %+v, want %+v, the path, kept and interrupted", rc, rc.Config, want)
	}
}

// TestReceiptRecordsPlantJournal: a -read-only -journal run records the
// journal it took the stored keys from, by its file name alone (the
// receipt may be sent on; the directory is the operator's).
func TestReceiptRecordsPlantJournal(t *testing.T) {
	o := &options{endpoint: "https://s3.example.com", region: "r", bucket: "b", seed: defaultSeed, readOnly: true, journal: filepath.Join("runs", "plant.journal")}
	rc := o.newReceipt(nowForTest, "swath-s3check/x/", nil, nil, false)
	if want := (runConfig{Seed: defaultSeed, Mode: "read-only", Journal: "plant.journal"}); rc.Config == nil || *rc.Config != want {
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
