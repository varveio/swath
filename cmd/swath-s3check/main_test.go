// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"bytes"
	"context"
	"encoding/pem"
	"flag"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"io"
	"log"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
)

// TestRunArgs: the command line goes through run, as main gives it: -h is
// help on stdout and 0; a missing or unknown command, a flag the command
// does not have, a missing or stray argument and a missing required flag
// are usage errors (2) on stderr that name the command's synopsis.
func TestRunArgs(t *testing.T) {
	t.Chdir(t.TempDir()) // a command that slipped through would write here
	store := []string{"--endpoint", "http://127.0.0.1:1", "--bucket", "b"}
	for _, c := range []struct {
		args         []string
		code         int
		stdout, errs string
	}{
		{[]string{"-h"}, 0, "Advanced:\n  fixture plant", ""},
		{[]string{"--help"}, 0, "usage: swath-s3check COMMAND", ""},
		{nil, 2, "", "no command given"},
		{[]string{"nope"}, 2, "", `no command "nope"`},
		{[]string{"run", "-h"}, 0, "usage: swath-s3check run --endpoint URL --bucket B", ""},
		{[]string{"cleanup", "--help"}, 0, "  --endpoint URL", ""},
		{[]string{"run", "-no-such-flag"}, 2, "", "flag provided but not defined: -no-such-flag\nusage: swath-s3check run --endpoint URL"},
		{[]string{"run", "--bucket", "b"}, 2, "", "--endpoint is required\nusage: swath-s3check run "},
		{[]string{"list"}, 0, "key-charset", ""},
		{[]string{"list", "extra", "args"}, 2, "", "unexpected arguments [\"extra\" \"args\"]\nusage: swath-s3check list"},
		{[]string{"report"}, 2, "", "missing argument\nusage: swath-s3check report RECEIPT"},
		{[]string{"cleanup", "--endpoint", "http://127.0.0.1:1", "--bucket", "b"}, 2, "", "usage: swath-s3check cleanup --endpoint URL --bucket B [--versions-bucket V] [options] JOURNAL"},
		{append([]string{"run", "--only", "no-such-check"}, store...), 2, "", `--only: no check or group "no-such-check"`},
		{[]string{"explain", "no-such-check"}, 2, "", `no check "no-such-check"`},
		{[]string{"explain", "key-charset"}, 0, "key-charset", ""},
		{[]string{"fixture"}, 2, "", "give plant, judge or export\nusage: swath-s3check fixture plant"},
		{[]string{"fixture", "-h"}, 0, "usage: swath-s3check fixture export --root R [options] FILE", ""},
		{[]string{"fixture", "nope"}, 2, "", `no command "fixture nope"`},
		{[]string{"fixture", "export", "f.tsv"}, 2, "", "--root is required"},
		{[]string{"version", "extra"}, 2, "", "unexpected arguments"},
	} {
		var stdout, stderr bytes.Buffer
		code := run(c.args, &stdout, &stderr)
		if code != c.code || !strings.Contains(stdout.String(), c.stdout) || !strings.Contains(stderr.String(), c.errs) ||
			c.stdout == "" && stdout.Len() > 0 || c.errs == "" && stderr.Len() > 0 {
			t.Errorf("%q: exit %d, stdout %q, stderr %q", c.args, code, stdout.String(), stderr.String())
		}
	}
	if entries, _ := os.ReadDir("."); len(entries) > 0 {
		t.Errorf("a usage error wrote %v", entries)
	}
}

// TestParseArgs: flags come before, between and after the arguments, in
// each form the flag package reads; "--" ends the flags, unless it is a
// flag's value.
func TestParseArgs(t *testing.T) {
	for _, c := range []struct {
		args       []string
		pos        []string
		name, dash string
		v          bool
	}{
		{[]string{"--name", "n", "a", "b"}, []string{"a", "b"}, "n", "", false},
		{[]string{"a", "--name", "n", "b", "-v"}, []string{"a", "b"}, "n", "", true},
		{[]string{"a", "b", "-name=n", "--v"}, []string{"a", "b"}, "n", "", true},
		{[]string{"a", "--", "-v", "--name", "n"}, []string{"a", "-v", "--name", "n"}, "", "", false},
		{[]string{"-v", "--", "a"}, []string{"a"}, "", "", true},
		{[]string{"--dash", "--", "a", "-v"}, []string{"a"}, "", "--", true},
		{[]string{"a", "-", "b"}, []string{"a", "-", "b"}, "", "", false},
		{nil, nil, "", "", false},
	} {
		fs := flag.NewFlagSet("t", flag.ContinueOnError)
		fs.SetOutput(io.Discard)
		name, dash := fs.String("name", "", ""), fs.String("dash", "", "")
		v := fs.Bool("v", false, "")
		pos, err := parseArgs(fs, c.args)
		if err != nil || !slices.Equal(pos, c.pos) || *name != c.name || *dash != c.dash || *v != c.v {
			t.Errorf("%q: %q %v, name %q, dash %q, v %v; want %q, %q, %q, %v", c.args, pos, err, *name, *dash, *v, c.pos, c.name, c.dash, c.v)
		}
	}
}

// TestFlagsOfOtherCommands: a command refuses a flag that is not its own,
// before anything is read, sent or written: report reads a receipt alone;
// cleanup takes only where the stores are, so a prefix, a fixture, --keep
// or --receipt beside it would silently do nothing. One bucket given as
// both buckets is refused too.
func TestFlagsOfOtherCommands(t *testing.T) {
	t.Chdir(t.TempDir()) // a flag that slipped through would write here
	store := []string{"--endpoint", "http://127.0.0.1:1", "--bucket", "b", "--anonymous"}
	for _, c := range []struct {
		args []string
		want string
	}{
		{[]string{"report", "run.json", "--bucket", "b"}, "swath-s3check report: flag provided but not defined: -bucket"},
		{[]string{"report", "run.json", "-v"}, "flag provided but not defined: -v"},
		{append([]string{"cleanup", "j", "--root", "r/"}, store...), "swath-s3check cleanup: flag provided but not defined: -root"},
		{append([]string{"cleanup", "j", "--fixture", "f.tsv"}, store...), "flag provided but not defined: -fixture"},
		{append([]string{"cleanup", "j", "--keep"}, store...), "flag provided but not defined: -keep"},
		{append([]string{"cleanup", "j", "--receipt", "r.json"}, store...), "flag provided but not defined: -receipt"},
		{append([]string{"fixture", "plant", "--junit", "j.xml"}, store...), "flag provided but not defined: -junit"},
		{append([]string{"fixture", "judge", "--keep", "--root", "r/"}, store...), "flag provided but not defined: -keep"},
		{append([]string{"run", "--root", "r/"}, store...), "flag provided but not defined: -root"},
		{append([]string{"run", "--versions-bucket", "b"}, store...), "--versions-bucket b is --bucket"},
		{append([]string{"cleanup", "j", "--versions-bucket", "b"}, store...), "--versions-bucket b is --bucket"},
	} {
		var stdout, stderr bytes.Buffer
		if code := run(c.args, &stdout, &stderr); code != 2 || !strings.Contains(stderr.String(), c.want) || stdout.Len() > 0 {
			t.Errorf("%v: exit %d, stdout %q, stderr %q; want 2 and %q", c.args, code, stdout.String(), stderr.String(), c.want)
		}
	}
	if entries, _ := os.ReadDir("."); len(entries) > 0 {
		t.Errorf("a refused command wrote %v", entries)
	}
}

// TestOutputsIsJournal: a receipt or a JUnit report written over the
// journal would lose what the cleanup needs; the run refuses before it
// writes anything.
func TestOutputsIsJournal(t *testing.T) {
	for _, flag := range []string{"--receipt", "--junit"} {
		p := filepath.Join(t.TempDir(), "run.journal")
		var out bytes.Buffer
		code := run([]string{"run", "--endpoint", "http://127.0.0.1:1", "--bucket", "b", "--anonymous", "--timeout", "1s",
			flag, p, "--journal", filepath.Join(filepath.Dir(p), ".", "run.journal")}, &out, &out)
		if code != 2 || !strings.Contains(out.String(), flag+" "+p+" is the journal") {
			t.Errorf("%s: exit %d, want 2 naming the journal:\n%s", flag, code, out.String())
		}
		if _, err := os.Stat(p); err == nil || strings.Contains(out.String(), "checking") {
			t.Errorf("%s: the run started: %s", flag, out.String())
		}
	}
}

// TestOutputsCheckedFirst: an output that cannot be written, two outputs
// that are one file, an expectations file that does not read and a CA
// bundle that does not are refused before any request (exit 2).
func TestOutputsCheckedFirst(t *testing.T) {
	c := newCLI(t)
	dir := t.TempDir()
	bad := filepath.Join(dir, "bad.expect")
	if err := os.WriteFile(bad, []byte("order-prefix-key deviates\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	for _, x := range []struct {
		args []string
		want string
	}{
		{[]string{"--junit", filepath.Join(dir, "no-such-dir", "j.xml")}, "--junit " + filepath.Join(dir, "no-such-dir", "j.xml")},
		{[]string{"--receipt", dir}, "a directory"},
		{[]string{"--receipt", filepath.Join(dir, "r"), "--junit", filepath.Join(dir, ".", "r")}, "--receipt and --junit are one file"},
		{[]string{"--expect", bad}, bad + ", line 1: "},
		{[]string{"--ca-bundle", filepath.Join(dir, "no-such.pem")}, "CA bundle"},
	} {
		code, out := c.run(append([]string{"run", "--only", "order-prefix-key", "--journal", filepath.Join(dir, "run.journal")}, x.args...)...)
		c.f.mu.Lock()
		requests := len(c.f.paths)
		c.f.mu.Unlock()
		if code != 2 || !strings.Contains(out, x.want) || requests > 0 {
			t.Errorf("%q: exit %d, %d requests; want 2, none, and %q:\n%s", x.args, code, requests, x.want, out)
		}
	}
}

// TestCleanupCommandQuoted: the printed command runs as printed: words
// quoted, and a journal that would read as a flag after "--".
func TestCleanupCommandQuoted(t *testing.T) {
	o := &options{endpoint: "http://localhost:9000", region: "us-east-1", bucket: "b", anonymous: true, caBundle: "my ca.pem", noVerify: true}
	got := o.cleanupCommand("run files/it's.journal")
	for _, want := range []string{" cleanup --endpoint ", "--anonymous", "--ca-bundle 'my ca.pem'", "--no-verify-ssl", ` 'run files/it'\''s.journal'`} {
		if !strings.Contains(got, want) {
			t.Errorf("%s: no %s", got, want)
		}
	}
	if got := o.cleanupCommand("-j"); !strings.HasSuffix(got, " -- -j") {
		t.Errorf("%s: the journal reads as a flag", got)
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
	for cmd, want := range map[string]string{o.cleanupCommand("j"): " cleanup --endpoint ", o.judgeCommand("j"): " fixture judge --endpoint "} {
		if !strings.HasPrefix(cmd, program()+want) {
			t.Errorf("%q does not run %s%s", cmd, program(), want)
		}
	}
}

// TestJudgeCommandKeepsSelection: the command printed after fixture plant
// judges the checks that planted, with the same corpus, under the same
// name.
func TestJudgeCommandKeepsSelection(t *testing.T) {
	o := &options{endpoint: "https://e", region: "r", bucket: "b", only: "max-keys-cap,order-random", skip: "metadata", costly: true, seed: 7, target: "My Store"}
	got := o.judgeCommand("j")
	for _, want := range []string{"--journal j", "--only max-keys-cap,order-random", "--skip metadata", "--costly", "--seed 7", "--target 'My Store'"} {
		if !strings.Contains(got, want) {
			t.Errorf("%q lacks %q", got, want)
		}
	}
	if d := (&options{seed: defaultSeed}).judgeCommand("j"); strings.Contains(d, "--seed") || strings.Contains(d, "--costly") || strings.Contains(d, "--target") {
		t.Errorf("defaults are carried: %q", d)
	}
}

// TestEndpointUserinfoRefused: credentials in the endpoint URL would be
// printed in the commands the tool suggests; such an endpoint is refused.
func TestEndpointUserinfoRefused(t *testing.T) {
	o := &options{endpoint: "https://user:pass@example.com", region: "us-east-1", bucket: "b", anonymous: true}
	if _, _, err := o.stores(context.Background(), io.Discard); err == nil {
		t.Error("an endpoint with userinfo was accepted")
	}
}

// TestRegionAndCABundleDefaults: --region defaults to AWS_REGION, then
// AWS_DEFAULT_REGION, then us-east-1, and --ca-bundle to AWS_CA_BUNDLE; a
// flag given wins.
func TestRegionAndCABundleDefaults(t *testing.T) {
	for _, c := range []struct {
		region, defaultRegion, bundle string
		args                          []string
		wantRegion, wantBundle        string
	}{
		{"", "", "", nil, "us-east-1", ""},
		{"", "eu-west-1", "", nil, "eu-west-1", ""},
		{"auto", "eu-west-1", "ca.pem", nil, "auto", "ca.pem"},
		{"auto", "eu-west-1", "ca.pem", []string{"--region", "r", "--ca-bundle", "mine.pem"}, "r", "mine.pem"},
	} {
		t.Setenv("AWS_REGION", c.region)
		t.Setenv("AWS_DEFAULT_REGION", c.defaultRegion)
		t.Setenv("AWS_CA_BUNDLE", c.bundle)
		inv, code := parseCommand(append([]string{"cleanup", "--endpoint", "e", "--bucket", "b", "j"}, c.args...), io.Discard, io.Discard)
		if inv == nil || inv.o.region != c.wantRegion || inv.o.caBundle != c.wantBundle {
			t.Errorf("%+v: exit %d, %+v; want region %q, bundle %q", c, code, inv, c.wantRegion, c.wantBundle)
		}
	}
}

// TestSwathsTLSFlag: --no-verify-ssl is named, and warns, as Swath's own
// S3 flag does (internal/cli and internal/source, read here rather than
// linked: the checker links none of Swath's code).
func TestSwathsTLSFlag(t *testing.T) {
	for _, c := range []struct{ file, name, want string }{
		{"../../internal/cli/groups.go", "noVerifyFlag", noVerifyFlag},
		{"../../internal/source/trust.go", "NoVerifyWarning", noVerifyWarning},
	} {
		f, err := parser.ParseFile(token.NewFileSet(), c.file, nil, 0)
		if err != nil {
			t.Fatal(err)
		}
		got := ""
		ast.Inspect(f, func(n ast.Node) bool {
			if v, ok := n.(*ast.ValueSpec); ok && len(v.Names) == 1 && v.Names[0].Name == c.name && len(v.Values) == 1 {
				if lit, ok := v.Values[0].(*ast.BasicLit); ok {
					got, _ = strconv.Unquote(lit.Value)
				}
			}
			return true
		})
		if got != c.want {
			t.Errorf("%s's %s is %q; the checker's is %q", c.file, c.name, got, c.want)
		}
	}
}

// TestLinksNoSwathCode: the checker imports no package of the module but
// internal/buildinfo, which imports none: its verdicts owe nothing to
// Swath's listing code.
func TestLinksNoSwathCode(t *testing.T) {
	for _, dir := range []string{".", "../../internal/buildinfo"} {
		files, err := filepath.Glob(filepath.Join(dir, "*.go"))
		if err != nil {
			t.Fatal(err)
		}
		for _, file := range files {
			if strings.HasSuffix(file, "_test.go") {
				continue
			}
			f, err := parser.ParseFile(token.NewFileSet(), file, nil, parser.ImportsOnly)
			if err != nil {
				t.Fatal(err)
			}
			for _, imp := range f.Imports {
				p, _ := strconv.Unquote(imp.Path.Value)
				if strings.HasPrefix(p, "github.com/varveio/swath") && (dir != "." || p != "github.com/varveio/swath/internal/buildinfo") {
					t.Errorf("%s imports %s", file, p)
				}
			}
		}
	}
}

// TestSelection: --only and --skip take check ids and group names. Every
// check is in a group, and no group is named as a check is. A group's
// costly checks run with --costly; a costly check --only names by its id
// runs.
func TestSelection(t *testing.T) {
	ids := func(o *options) string {
		cs, err := o.selected()
		if err != nil {
			return err.Error()
		}
		var out []string
		for _, c := range cs {
			out = append(out, c.id)
		}
		return strings.Join(out, ",")
	}
	for _, c := range catalog(1) {
		if c.group == "" || slices.ContainsFunc(catalog(1), func(d check) bool { return d.id == string(c.group) }) {
			t.Errorf("%s: group %q", c.id, c.group)
		}
	}
	for _, c := range []struct {
		o    options
		want string
	}{
		{options{only: "delimiter"}, "delimiter-spellings,prefixes-encoded-order,delimiter-paginated,delimiter-start-after"},
		{options{only: "order"}, "order-prefix-key,order-unnormalized"},
		{options{only: "order", costly: true}, "order-prefix-key,order-unnormalized,order-random"},
		{options{only: "order-random, versions"}, "versions-order,versions-interleave,versions-latest,order-random"},
		{options{only: "versions", skip: "versions-latest"}, "versions-order,versions-interleave"},
		{options{only: "writes,max-keys-cap", skip: "metadata"}, "conditional-put,max-keys-cap"},
		{options{only: "nope"}, `--only: no check or group "nope"`},
		{options{skip: "keys,"}, ""},
	} {
		if got := ids(&c.o); c.want != "" && got != c.want && !strings.HasPrefix(got, c.want+" (") {
			t.Errorf("--only %q --skip %q --costly=%v: %s, want %s", c.o.only, c.o.skip, c.o.costly, got, c.want)
		}
	}
	all, _ := (&options{skip: "keys,"}).selected()
	if len(all) != len(catalog(1))-2-2 { // the keys group, and the costly checks
		t.Errorf("--skip keys runs %d checks", len(all))
	}
}

// TestReceiptRecordsOptions: the receipt keeps what repeating the run
// needs: the seed, the addressing, unsigned requests, the mode, the
// endpoint's path, the target's name; and whether the cleanup ran and the
// run finished.
func TestReceiptRecordsOptions(t *testing.T) {
	o := &options{endpoint: "https://s3.example.com/store/", region: "r", bucket: "b", seed: 7, virtualHost: true, anonymous: true, phase: plantOnly, keep: true, target: "My Store 1.0"}
	rc := o.newReceipt(nowForTest, &runner{root: "swath-s3check/x/", j: &journal{}}, nil, nil, true)
	want := runConfig{Seed: 7, VirtualHost: true, Anonymous: true, Mode: "plant-only", Timeout: "0s"}
	if !reflect.DeepEqual(rc.Config, want) || rc.Endpoint != "https://s3.example.com/store" || rc.Cleanup.State != cleanupKept || rc.Completed || rc.Target != "My Store 1.0" {
		t.Errorf("got %+v %+v, want %+v, the path, the target, kept and not completed", rc, rc.Config, want)
	}
}

// TestReceiptRecordsPlantJournal: a fixture judge --journal run records
// the journal it took the stored keys from, by its file name alone (the
// receipt may be sent on; the directory is the operator's).
func TestReceiptRecordsPlantJournal(t *testing.T) {
	o := &options{endpoint: "https://s3.example.com", region: "r", bucket: "b", seed: defaultSeed, phase: readOnly, journal: filepath.Join("runs", "plant.journal")}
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

// TestReceiptAliasAtSetup: a --receipt naming the journal through a linked
// directory is a different path until the journal exists. The run refuses
// it then, once the journal is created and before anything is written.
func TestReceiptAliasAtSetup(t *testing.T) {
	c := newCLI(t)
	dir, link := linkedDir(t, true)
	jpath := filepath.Join(dir, "run.journal")
	code, out := c.run("run", "--only", "order-prefix-key", "--keep", "--journal", jpath, "--receipt", filepath.Join(link, "run.journal"))
	if code != 2 || !strings.Contains(out, "is the journal") {
		t.Errorf("exit %d, want 2 naming the journal:\n%s", code, out)
	}
	if held := c.held(); held > 0 {
		t.Errorf("%d objects written before the receipt was refused", held)
	}
}

// TestReceiptAliasAtWrite: a link to the journal's directory made during
// the run, in place of the directory the --receipt named when the run
// started, makes the --receipt the journal by the time it is written. The
// receipt is refused there, the journal kept as it is, and the command
// that cleans up is printed.
func TestReceiptAliasAtWrite(t *testing.T) {
	c := newCLI(t)
	dir, link := linkedDir(t, false)
	if err := os.Mkdir(link, 0o700); err != nil { // a directory of its own when the run checks its outputs
		t.Fatal(err)
	}
	jpath := filepath.Join(dir, "run.journal")
	var once sync.Once
	c.f.setAnswer(func(w http.ResponseWriter, r *http.Request, key string) bool {
		if r.Method == http.MethodPut {
			once.Do(func() {
				if err := os.Remove(link); err != nil {
					t.Error(err)
				}
				if err := os.Symlink(dir, link); err != nil {
					t.Error(err)
				}
			})
		}
		return false
	})
	code, out := c.run("run", "--only", "order-prefix-key", "--keep", "--journal", jpath, "--receipt", filepath.Join(link, "run.journal"))
	if code != 2 || !strings.Contains(out, "is the journal") {
		t.Errorf("exit %d, want 2 naming the journal:\n%s", code, out)
	}
	if es, err := readJournal(jpath); err != nil || len(es) < 3 {
		t.Fatalf("the journal reads %d lines, %v", len(es), err)
	}
	c.f.setAnswer(nil)
	if code, out := c.exec(printed(t, out, "clean up with: ")...); code != 0 || c.held() > 0 {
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
// all it wrote, removes its journal and writes its receipt beside it. A run
// whose DELETEs are refused exits 2, keeps the journal and prints the
// cleanup command that finishes it, which exits 2 while DELETEs are refused
// and 0 once they are not. --keep and fixture plant keep what they wrote
// and print the command that deletes it (and, after fixture plant, the one
// that judges it). Each printed command runs word for word.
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
		args  []string
		check func(t *testing.T, c *cli, jpath string, code int, out string)
	}{
		{"clean", []string{"run"}, func(t *testing.T, c *cli, jpath string, code int, out string) {
			if _, err := os.Stat(jpath); code != 0 || c.held() > 0 || err == nil || strings.Contains(out, " cleanup --endpoint") {
				t.Errorf("exit %d, %d objects held, journal %v; want 0, none, removed, no cleanup command\n%s", code, c.held(), err, out)
			}
			if rc, err := readReceipt(strings.TrimSuffix(jpath, ".journal") + ".json"); err != nil || len(rc.Results) != 1 || rc.Results[0].Verdict != conforms {
				t.Errorf("the receipt beside the journal: %v, %+v", err, rc)
			}
		}},
		{"deletes refused", []string{"run", "refuse"}, func(t *testing.T, c *cli, jpath string, code int, out string) {
			if _, err := os.Stat(jpath); code != 2 || c.held() == 0 || err != nil || !strings.Contains(out, "left: bucket") {
				t.Fatalf("exit %d, %d objects held, journal %v; want 2, the objects, the journal and what is left\n%s", code, c.held(), err, out)
			}
			again := printed(t, out, "finish the cleanup with: ")
			if code, out := c.exec(again...); code != 2 || c.held() == 0 {
				t.Errorf("cleanup while DELETEs are refused: exit %d, %d objects held; want 2\n%s", code, c.held(), out)
			}
			c.f.setAnswer(nil)
			if code, out := c.exec(again...); code != 0 || c.held() > 0 {
				t.Errorf("cleanup: exit %d, %d objects held; want 0, none\n%s", code, c.held(), out)
			}
		}},
		{"keep", []string{"run", "--keep"}, func(t *testing.T, c *cli, jpath string, code int, out string) {
			if _, err := os.Stat(jpath); code != 0 || c.held() == 0 || err != nil {
				t.Fatalf("exit %d, %d objects held, journal %v; want 0, the objects and the journal\n%s", code, c.held(), err, out)
			}
			if code, out := c.exec(printed(t, out, "clean up with: ")...); code != 0 || c.held() > 0 {
				t.Errorf("cleanup: exit %d, %d objects held; want 0, none\n%s", code, c.held(), out)
			}
		}},
		{"fixture plant", []string{"fixture", "plant"}, func(t *testing.T, c *cli, jpath string, code int, out string) {
			if _, err := os.Stat(jpath); code != 0 || c.held() == 0 || err != nil {
				t.Fatalf("exit %d, %d objects held, journal %v; want 0, the fixture and the journal\n%s", code, c.held(), err, out)
			}
			cleanupArgs := printed(t, out, "clean up with: ")
			if code, out := c.exec(printed(t, out, "judge it with: ")...); code != 0 || !strings.Contains(out, check+" ") || strings.Contains(out, "planted") {
				t.Errorf("fixture judge: exit %d; want 0 and the check judged\n%s", code, out)
			}
			if code, out := c.exec(cleanupArgs...); code != 0 || c.held() > 0 {
				t.Errorf("cleanup: exit %d, %d objects held; want 0, none\n%s", code, c.held(), out)
			}
		}},
	} {
		t.Run(c.name, func(t *testing.T) {
			cl := newCLI(t)
			jpath := filepath.Join(t.TempDir(), "run.journal")
			var missed []string
			refuse := slices.Contains(c.args, "refuse")
			refuseDeletes(cl, jpath, &missed, refuse)
			args := slices.DeleteFunc(slices.Clone(c.args), func(f string) bool { return f == "refuse" })
			code, out := cl.run(append(args, "--only", check, "--journal", jpath)...)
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
// cleanup at the end of the run. The run exits 2, still prints the command
// that finishes the cleanup, which works once the journal can be read, and
// still writes its receipt, which says the cleanup did not run.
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
	code, out := c.run("run", "--only", "order-prefix-key", "--journal", jpath)
	if code != 2 || c.held() == 0 {
		t.Fatalf("exit %d, %d objects held; want 2 and the objects\n%s", code, c.held(), out)
	}
	again := printed(t, out, "finish the cleanup with: ")
	if rc, err := readReceipt(filepath.Join(filepath.Dir(jpath), "run.json")); err != nil || rc.Cleanup.State != cleanupNotRun || !strings.Contains(strings.Join(rc.Cleanup.Left, ""), "could not be read back") || len(rc.Results) != 1 {
		t.Errorf("the receipt: %v %+v; want it, its result, and the cleanup that did not run", err, rc)
	}
	if err := os.Chmod(jpath, 0o600); err != nil {
		t.Fatal(err)
	}
	c.f.setAnswer(nil)
	if code, out := c.exec(again...); code != 0 || c.held() > 0 {
		t.Errorf("cleanup: exit %d, %d objects held; want 0, none\n%s", code, c.held(), out)
	}
}

// TestPreflightFailureRecorded: a run whose preflight fails (credentials
// that may list but not write) exits 2 and still writes its receipt and
// its JUnit report, each saying why.
func TestPreflightFailureRecorded(t *testing.T) {
	c := newCLI(t)
	c.f.setAnswer(func(w http.ResponseWriter, r *http.Request, key string) bool {
		if r.Method == http.MethodPut {
			xmlError(w, 403, "AccessDenied")
			return true
		}
		return false
	})
	dir := t.TempDir()
	junit := filepath.Join(dir, "run.xml")
	code, out := c.run("run", "--only", "order-prefix-key", "--journal", filepath.Join(dir, "run.journal"), "--junit", junit)
	if code != 2 || !strings.Contains(out, "the preflight failed: bucket bkt") {
		t.Errorf("exit %d; want 2 and the preflight's failure\n%s", code, out)
	}
	rc, err := readReceipt(filepath.Join(dir, "run.json"))
	if err != nil || rc.Completed || !strings.HasPrefix(rc.Stopped, "the preflight failed: bucket bkt") || len(rc.Results) > 0 {
		t.Errorf("the receipt: %v %+v; want it, saying why", err, rc)
	}
	if b, err := os.ReadFile(junit); err != nil || !strings.Contains(string(b), `<testcase name="__run__"`) {
		t.Errorf("the JUnit report: %v\n%s", err, b)
	}
}

// syncBuffer is a buffer a test reads while the run writes to it.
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

// TestRunTellsItsProgress: before its first request a run names the
// target, the endpoint, the buckets, the prefix, about how much it writes,
// its journal and receipt, and warns of the bucket's features it must not
// have; then it says when planting starts, a line a check as it finishes,
// and when the cleanup starts and ends; then, once, the totals and where
// its receipt is, with the command that reports it.
func TestRunTellsItsProgress(t *testing.T) {
	c := newCLI(t)
	var stdout syncBuffer
	var before string
	var once sync.Once
	c.f.setAnswer(func(w http.ResponseWriter, r *http.Request, key string) bool {
		once.Do(func() { before = stdout.String() })
		return false
	})
	jpath := filepath.Join(t.TempDir(), "run.journal")
	code := run([]string{"run", "--endpoint", c.endpoint, "--bucket", "bkt", "--only", "order-prefix-key,versions-order", "--journal", jpath, "--target", "Fake 1.0"}, &stdout, io.Discard)
	for _, want := range []string{"swath-s3check " + buildVersion() + ": checking Fake 1.0\n", "  endpoint  " + c.endpoint + ", region us-east-1\n",
		"  buckets   bkt\n", "  prefix    swath-s3check/", "  writes    about 10 objects, then deletes them (about 30 requests",
		"  journal   " + jpath, "  receipt   " + strings.TrimSuffix(jpath, ".journal") + ".json", "without Object Lock, replication or event notifications"} {
		if !strings.Contains(before, want) {
			t.Errorf("before the first request, no %q:\n%s", want, before)
		}
	}
	out := stdout.String()
	receipt := strings.TrimSuffix(jpath, ".journal") + ".json"
	for _, want := range []string{"planting fixtures and judging 2 checks\n[1/2] order-prefix-key         conforms\n[2/2] versions-order           skipped   needs --versions-bucket\n",
		"cleaning up: deleting what the journal records\ncleaned up: nothing left\n2 checks: conforms 1, skipped 1; the checks sent ",
		"receipt: " + receipt + "; its report: " + commandLine(program(), "report", receipt) + "\n"} {
		if code != 0 || !strings.Contains(out, want) {
			t.Errorf("exit %d, no %q:\n%s", code, want, out)
		}
	}
	if n := strings.Count(out, "order-prefix-key "); n != 1 || strings.Contains(out, "deviates: ") {
		t.Errorf("a check's line is printed %d times, or the legend of a run where all conform:\n%s", n, out)
	}
}

// TestPlannedWrites: the banner's count is the objects a run writes: each
// fixture key a check plants, and the writes of a check that writes its
// own (versions-order's history, delete markers among them), but not the
// checks a run skips.
func TestPlannedWrites(t *testing.T) {
	e := newEnv(t, quirks{})
	var cs []check
	for _, c := range catalog(1) {
		if c.id == "order-prefix-key" || c.id == "versions-order" {
			cs = append(cs, c)
		}
	}
	e.r.run(context.Background(), cs)
	es, err := readJournal(e.jpath)
	if err != nil {
		t.Fatal(err)
	}
	writes := 0
	for _, x := range es {
		if x.Op == opPut || x.Op == opDelete {
			writes++
		}
	}
	if got := plannedWrites(cs, full, true); got != writes {
		t.Errorf("planned %d writes; the run journaled %d", got, writes)
	}
	if got := plannedWrites(cs, full, false); got != 10 { // without the versioned bucket, versions-order is skipped
		t.Errorf("planned %d writes without the versioned bucket, want order-prefix-key's 10", got)
	}
	if got := plannedWrites(catalog(1)[:1], plantOnly, true); got != 0 { // key-charset writes: not in a plant run
		t.Errorf("planned %d writes for a check a plant run skips", got)
	}
}

// TestRunTLS: a store behind a certificate the system does not trust is
// reached with --ca-bundle naming its certificate, or with --no-verify-ssl,
// which warns as Swath does; without either the preflight fails.
func TestRunTLS(t *testing.T) {
	c := newCLI(t)
	srv := httptest.NewUnstartedServer(c.f)
	srv.Config.ErrorLog = log.New(io.Discard, "", 0) // the refused handshake is the point
	srv.StartTLS()
	t.Cleanup(srv.Close)
	dir := t.TempDir()
	bundle := filepath.Join(dir, "ca.pem")
	if err := os.WriteFile(bundle, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: srv.Certificate().Raw}), 0o600); err != nil {
		t.Fatal(err)
	}
	for _, x := range []struct {
		args []string
		code int
		want string
	}{
		{nil, 2, "certificate"},
		{[]string{"--ca-bundle", bundle}, 0, "conforms"},
		{[]string{"--no-verify-ssl"}, 0, noVerifyWarning},
	} {
		code, out := c.exec(append([]string{"run", "--endpoint", srv.URL, "--bucket", "bkt", "--only", "order-prefix-key", "--journal", filepath.Join(dir, "run.journal"), "--timeout", "5s"}, x.args...)...)
		if code != x.code || !strings.Contains(out, x.want) {
			t.Errorf("%q: exit %d; want %d and %q\n%s", x.args, code, x.code, x.want, out)
		}
	}
}

// TestRunAgainstExpectations: a run with --expect compares each outcome
// with the file's: a check that conforms where a deviation was expected is
// fixed, which fails the run (exit 1) and its JUnit case; once the file
// expects what the store does, the run passes (exit 0).
func TestRunAgainstExpectations(t *testing.T) {
	c := newCLI(t)
	dir := t.TempDir()
	exp, junit := filepath.Join(dir, "fake.expect"), filepath.Join(dir, "fake.xml")
	for _, x := range []struct {
		file string
		code int
		want string
	}{
		{"order-prefix-key deviates silent  # not any more\n", 1, "against expectations (" + exp + "):\n  fixed (now conforms): order-prefix-key\n"},
		{"# the fake conforms\nversions-order skipped\n", 0, "  expectations matched; 0 known deviations remain\n"},
	} {
		if err := os.WriteFile(exp, []byte(x.file), 0o600); err != nil {
			t.Fatal(err)
		}
		code, out := c.run("run", "--only", "order-prefix-key,versions-order", "--journal", filepath.Join(dir, "run.journal"), "--expect", exp, "--junit", junit)
		b, err := os.ReadFile(junit)
		if code != x.code || !strings.Contains(out, x.want) || err != nil || strings.Contains(string(b), "<failure") != (x.code == 1) {
			t.Errorf("%q: exit %d, want %d and %q\n%s\n%s", x.file, code, x.code, x.want, out, b)
		}
	}
}

// TestRunSaysBucketVersioned: a run on a --bucket with versioning on says
// so, and deletes every version it made there.
func TestRunSaysBucketVersioned(t *testing.T) {
	c := newCLI(t)
	c.f.mu.Lock()
	c.f.buckets["bkt"].versioned = true
	c.f.mu.Unlock()
	code, out := c.run("run", "--only", "order-prefix-key", "--journal", filepath.Join(t.TempDir(), "run.journal"))
	if code != 0 || c.held() > 0 || !strings.Contains(out, "bucket bkt has versioning enabled") {
		t.Errorf("exit %d, %d keys held; want 0, none, and the versioning named\n%s", code, c.held(), out)
	}
}

// TestHelp: each command's -h gives its synopsis, a paragraph and its
// flags as --name, a one-letter flag as -v; the program's -h lists the
// commands, everyday then advanced, and the exit statuses.
func TestHelp(t *testing.T) {
	var top bytes.Buffer
	run([]string{"-h"}, &top, io.Discard)
	everyday, advanced, _ := strings.Cut(top.String(), "\nAdvanced:")
	for _, c := range commands {
		part := map[bool]string{false: everyday, true: advanced}[c.advanced]
		if !strings.Contains(part, "\n  "+c.name+" ") {
			t.Errorf("the help does not list %s with its kind:\n%s", c.name, top.String())
		}
		var out bytes.Buffer
		if code := run(append(strings.Fields(c.name), "-h"), &out, io.Discard); code != 0 || !strings.HasPrefix(out.String(), "usage: "+c.usageLine()+"\n\n"+c.about+"\n") {
			t.Errorf("%s -h: exit %d\n%s", c.name, code, out.String())
		}
		if c.flags != nil && (!strings.Contains(out.String(), "\nOptions:\n  -") || strings.Contains(out.String(), "\n  -endpoint")) {
			t.Errorf("%s -h: its flags are not listed as --name:\n%s", c.name, out.String())
		}
	}
	if !strings.Contains(top.String(), "Exit status: 0 ") {
		t.Errorf("the help gives no exit status:\n%s", top.String())
	}
	var run1 bytes.Buffer
	run([]string{"run", "-h"}, &run1, io.Discard)
	for _, want := range []string{"\n  -v ", "\n  --timeout duration", "(default 30s)", "\n  --only IDS ", "\n  --no-verify-ssl "} {
		if !strings.Contains(run1.String(), want) {
			t.Errorf("run -h lacks %q:\n%s", want, run1.String())
		}
	}
}
