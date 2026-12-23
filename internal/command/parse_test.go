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
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/spf13/pflag"

	"github.com/varveio/swath/internal/cli"
	"github.com/varveio/swath/internal/inventory"
	"github.com/varveio/swath/internal/registry"
	"github.com/varveio/swath/internal/shellword"
)

// TestGNUParsing: short flags bundle and take attached values, long flags
// take --name value and --name=value, flags and SOURCE interleave, a long
// name with one dash is refused naming the right spelling, and -- ends the
// flags for good.
func TestGNUParsing(t *testing.T) {
	for _, c := range []struct {
		args   []string
		check  func(o options) bool
		reason string
	}{
		{[]string{"s3://b", "-d1"}, func(o options) bool { return o.depth == 1 }, "-d1"},
		{[]string{"-d", "2", "s3://b"}, func(o options) bool { return o.depth == 2 }, "-d 2"},
		{[]string{"s3://b", "--depth=3"}, func(o options) bool { return o.depth == 3 }, "--depth=3"},
		{[]string{"--depth", "4", "s3://b"}, func(o options) bool { return o.depth == 4 }, "--depth 4"},
		{[]string{"-vq", "s3://b"}, func(o options) bool { return o.term.verbose == 1 && o.term.quiet == 1 }, "-vq"},
		{[]string{"s3://b", "-vvv", "-qq"}, func(o options) bool { return o.term.verbose == 3 && o.term.quiet == 2 }, "-vvv -qq"},
		{[]string{"-j8", "s3://b", "--no-stats"}, func(o options) bool { return o.workers == 8 && o.term.stats.set && !o.term.stats.on }, "-j8 after"},
	} {
		o, root, err := parseList(context.Background(), c.args, io.Discard, command{count: true, du: true})
		if err != nil || root != "s3://b" || !c.check(o) {
			t.Errorf("%s: %v, root %q", c.reason, err, root)
		}
	}
	_, _, err := parseList(context.Background(), []string{"s3://b", "-depth", "1"}, io.Discard, command{count: true, du: true})
	if exitOf(err) != exitUsage || !strings.Contains(err.Error(), "unknown flag -depth (did you mean --depth?)") {
		t.Errorf("-depth: %v", err)
	}
	var out bytes.Buffer
	err = run(context.Background(), []string{"--", ".", "--help"}, &out, false)
	if exitOf(err) != exitUsage || !strings.Contains(err.Error(), `unexpected argument "--help"`) || out.Len() != 0 {
		t.Errorf("list -- . --help: %v, stdout %q", err, out.String())
	}
	// SOURCE after -- may look like a flag.
	o, root, err := parseList(context.Background(), []string{"--workers", "2", "--", "-dir"}, io.Discard, command{diag: true, count: true})
	if err != nil || root != "-dir" || o.workers != 2 {
		t.Errorf("-- -dir: %v %q", err, root)
	}
	// A flag's value, and anything after --, is not read as a flag
	// spelled with one dash.
	for _, args := range [][]string{
		{"s3://b", "--include", "-verbose"},
		{"s3://b", "-v", "--include", "-depth"},
		{"--include=-verbose", "s3://b"},
		{"--include", "x", "--", "-verbose"},
	} {
		o, _, err := parseList(context.Background(), args, io.Discard, command{})
		if err != nil || len(o.filter.Include) != 1 {
			t.Errorf("%q: %v, includes %q", args, err, o.filter.Include)
		}
	}
	if err := dispatch(context.Background(), []string{"list", "--include", "-verbose", "--help"}, io.Discard); !errors.Is(err, pflag.ErrHelp) {
		t.Errorf("the root read list's value as its flag: %v", err)
	}
}

// TestEnumBeforeFlag: a flag that takes one of fixed choices does not take
// the flag after it as its value (swath list SOURCE --sort -o out/, a 0.3
// command line, read -o as --sort's value and refused out/ as a second
// SOURCE), and the refusal is in the format the line asks for.
func TestEnumBeforeFlag(t *testing.T) {
	for _, c := range []struct {
		cmd  command
		args []string
		want string
	}{
		{command{}, []string{"src", "--sort", "-o", "out/"}, "--sort has no meaning for swath list: it shapes swath du's totals"},
		{command{}, []string{"src", "--sort"}, "--sort has no meaning for swath list: it shapes swath du's totals"},
		{command{count: true, du: true}, []string{"src", "--sort", "-d", "1"}, "--sort needs a value (name|size)"},
		{command{count: true, du: true}, []string{"src", "--format", "--no-header"}, "--format needs a value (auto|table|tsv|jsonl)"},
		{command{}, []string{"src", "--color", "-v"}, "--color needs a value (auto|always|never)"},
	} {
		_, _, err := parseList(context.Background(), c.args, io.Discard, c.cmd)
		if exitOf(err) != exitUsage || err == nil || err.Error() != c.want {
			t.Errorf("swath %s %q: %v, want %q", c.cmd.name(), c.args, err, c.want)
		}
	}
	for _, args := range [][]string{{"src", "--sort=size"}, {"src", "--sort", "size"}} {
		if o, _, err := parseList(context.Background(), args, io.Discard, command{count: true, du: true}); err != nil || o.sortBy != sortSize {
			t.Errorf("swath du %q: %v, sort %q", args, err, o.sortBy)
		}
	}
	flags, _ := argFlags(newFlags(&options{}, false), []string{"src", "--sort", "--log-format", "json"}, true)
	if askedFormat(flags) != logJSON {
		t.Errorf("--sort took --log-format as its value: %+v", flags)
	}
}

// TestUsageErrors: an unknown flag names the nearest one (or the flag
// another tool's spelling stands for, or what swath du takes for a GNU du
// spelling) and the help to read; a value error
// names the flag and the accepted form; a non-positive count is refused.
func TestUsageErrors(t *testing.T) {
	for _, c := range []struct {
		args []string
		want string
	}{
		{[]string{"s3://b", "--workres", "2"}, "unknown flag --workres (did you mean --workers?)"},
		{[]string{"s3://b", "--region", "x"}, "unknown flag --region (did you mean --s3-region?)"},
		{[]string{"s3://b", "--profile", "x"}, "unknown flag --profile (did you mean --s3-profile?)"},
		{[]string{"s3://b", "--request-payer"}, "unknown flag --request-payer (did you mean --s3-requester-pays?)"},
		{[]string{"s3://b", "--requester-pays"}, "unknown flag --requester-pays (did you mean --s3-requester-pays?)"},
		{[]string{"s3://b", "--endpoint", "http://x"}, "unknown flag --endpoint (did you mean --endpoint-url?)"},
		{[]string{"s3://b", "--bogus"}, "unknown flag --bogus"},
		{[]string{"s3://b", "--path-style"}, "unknown flag --path-style (did you mean --s3-path-style?)"},
		{[]string{"s3://b", "--fips"}, "unknown flag --fips (did you mean --s3-fips?)"},
		{[]string{"s3://b", "--dualstack"}, "unknown flag --dualstack (did you mean --s3-dualstack?)"},
		{[]string{"s3://b", "--fetch-owner"}, "unknown flag --fetch-owner (did you mean --s3-fetch-owner?)"},
		{[]string{"s3://b", "--bearer-token-command", "x"}, "unknown flag --bearer-token-command (did you mean --s3-bearer-token-command?)"},
		{[]string{"s3://b", "--gcs-credentials", "x"}, "unknown flag --gcs-credentials (did you mean --gcs-credentials-file?)"},
		{[]string{"s3://b", "--gcs-user-project", "x"}, "unknown flag --gcs-user-project (did you mean --gcs-billing-project?)"},
		{[]string{"s3://b", "--azblob-sas", "x"}, "unknown flag --azblob-sas (did you mean --azure-sas-token?)"},
		{[]string{"s3://b", "--no-sign-request"}, "unknown flag --no-sign-request (did you mean --anonymous?)"},
		{[]string{"s3://b", "--one-filesystem"}, "unknown flag --one-filesystem (did you mean --one-file-system?)"},
		{[]string{"s3://b", "--limiter=false"}, "unknown flag --limiter (did you mean --no-adaptive-limit?)"},
		{[]string{"s3://b", "--concurrency", "8"}, "unknown flag --concurrency (did you mean --workers?)"},
		{[]string{"/d", "-s"}, "unknown flag -s (the total alone is the default: --depth 0)"},
		{[]string{"/d", "--summarize"}, "unknown flag --summarize (the total alone is the default: --depth 0)"},
		{[]string{"s3://b", "--force-path-style"}, "unknown flag --force-path-style (did you mean --s3-path-style?)"},
		{[]string{"s3://b", "--no-force-path-style"}, "unknown flag --no-force-path-style (did you mean --no-s3-path-style?)"},
		{[]string{"s3://b", "--bearer-token-refresh-interval", "1h"}, "unknown flag --bearer-token-refresh-interval (did you mean --s3-bearer-token-refresh-interval?)"},
		{[]string{"s3://b", "--idle-timeout", "1m"}, "unknown flag --idle-timeout (did you mean --stall-timeout?)"},
		{[]string{"s3://b", "--no-progress-timeout", "1m"}, "unknown flag --no-progress-timeout (did you mean --stall-timeout?)"},
		{[]string{"s3://b", "--restart"}, "unknown flag --restart (did you mean --overwrite?)"},
		{[]string{"s3://b", "--force"}, "unknown flag --force (did you mean --overwrite?)"},
		{[]string{"s3://b", "--parquet-part-size", "1M"}, "unknown flag --parquet-part-size (did you mean --part-size?)"},
		{[]string{"s3://b", "--part-rotation-interval", "1m"}, "unknown flag --part-rotation-interval (did you mean --part-interval?)"},
		{[]string{"s3://b", "--part-rotation-max-rows", "5"}, "unknown flag --part-rotation-max-rows (did you mean --part-max-rows?)"},
		{[]string{"s3://b", "--checkpoint", "none"}, "unknown flag --checkpoint (a dataset of an object store keeps a journal; swath diag list --no-journal turns it off)"},
		{[]string{"s3://b", "--compression", "zstd"}, "unknown flag --compression (the -o name decides"},
		{[]string{"s3://b", "--output-type", "file"}, "unknown flag --output-type (the -o name decides"},
		{[]string{"s3://b", "--tune", "x=y"}, "unknown flag --tune (the settings are flags"},
		{[]string{"s3://b", "--min-size", "1e3"}, `--min-size "1e3": want a size such as 1K, 1.5GiB or 256MB: bytes, or K, M, G, T, KiB`},
		{[]string{"s3://b", "--modified-since", "yesterday"}, `--modified-since "yesterday": want a time such as`},
		{[]string{"s3://b", "--include-regex", "["}, "--include-regex " + shellword.Quote("[") + ": want a regular expression in Go's RE2 syntax: missing closing ]"},
		{[]string{"s3://b", "--sort", "bytes"}, `--sort "bytes": want name or size`},
		{[]string{"s3://b", "--format", "json"}, `--format "json": want auto, table, tsv or jsonl (did you mean jsonl?)`},
		{[]string{"s3://b", "--format", "TSV"}, `--format "TSV": want auto, table, tsv or jsonl (did you mean tsv?)`},
		{[]string{"s3://b", "--format", "parquet"}, `--format "parquet": want auto, table, tsv or jsonl (a Parquet dataset is swath list -o DIR)`},
		{[]string{"s3a://b/p"}, "unsupported source s3a:// (did you mean s3://b/p?); SOURCE is "},
		{[]string{"https://bkt.s3.amazonaws.com/logs/x"}, "unsupported source https:// (did you mean s3://bkt/logs/x?)"},
		{[]string{"https://bkt.s3.eu-west-1.amazonaws.com/"}, "unsupported source https:// (did you mean s3://bkt?)"},
		{[]string{"https://s3.us-east-2.amazonaws.com/bkt/p"}, "unsupported source https:// (did you mean s3://bkt/p?)"},
		{[]string{"https://storage.googleapis.com/bkt/p?x=y"}, "unsupported source https:// (did you mean gs://bkt/p?)"},
		{[]string{"https://bkt.storage.googleapis.com/p"}, "unsupported source https:// (did you mean gs://bkt/p?)"},
		{[]string{"gcs://bkt"}, "unsupported source gcs:// (did you mean gs://bkt?)"},
		{[]string{"file:///data/x"}, "unsupported source file:// (did you mean " + filepath.FromSlash("/data/x") + "?)"},
		{[]string{"https://example.com/x"}, "unsupported source https://; SOURCE is a local directory or file, "},
		{[]string{"abfs://c@acct.dfs.core.windows.net/"}, "unsupported source abfs://; SOURCE is"},
		{[]string{"s3:/bkt/x"}, "s3:/bkt/x is a local path (did you mean s3://bkt/x? for a local directory write ./s3:/bkt/x)"},
		{[]string{"GS:/bkt"}, "GS:/bkt is a local path (did you mean gs://bkt? for a local directory write ./GS:/bkt)"},
		{[]string{"/d", "-h"}, "-h is help; sizes are already human-readable in the table"},
		{[]string{"s3://b", "--max-duration", "2x"}, `--max-duration "2x": want a duration such as 90s, 1h30m`},
		{[]string{"s3://b", "--max-duration=-1s"}, `--max-duration "-1s": negative`},
		{[]string{"s3://b", "--workers", "0"}, `--workers "0": want a whole number of at least 1`},
		{[]string{"s3://b", "-j0"}, `--workers "0": want a whole number of at least 1`},
		{[]string{"s3://b", "--encoders", "0"}, `--encoders "0": want a whole number of at least 1`},
		{[]string{"s3://b", "--depth"}, "--depth needs a value (N)"},
		{[]string{"s3://b", "--max-prefixes", "0"}, `--max-prefixes "0": want a whole number of at least 1`},
		{[]string{"s3://b", "--max-keys", "-1"}, "--max-keys"},
		{[]string{"s3://b", "--columns", ""}, `--columns "": an empty name`},
		{[]string{"s3://b", "--columns", ","}, `--columns ",": an empty name`},
		{[]string{"s3://b", "--storage-class", ","}, `--storage-class ",": an empty name`},
		{[]string{"s3://b", "--storage-class=STANDARD,"}, `--storage-class "STANDARD,": an empty name`},
	} {
		_, _, err := parseList(context.Background(), c.args, io.Discard, command{count: true, du: true})
		var sh seeHelp
		if exitOf(err) != exitUsage || !strings.Contains(err.Error(), c.want) || !errors.As(err, &sh) || sh.see() != "See 'swath du --help'." {
			t.Errorf("%q: %v, want %q and the help to read", c.args, err, c.want)
		}
	}
}

// TestMalformedSourceIsUsage: a SOURCE URL that does not parse, and a
// --sort-buffer below the minimum, are usage errors (exit 2) found before
// anything runs, naming what is wrong; they exited 1 when the run opened
// the source or validated its configuration.
func TestMalformedSourceIsUsage(t *testing.T) {
	for _, c := range []struct {
		args []string
		want string
	}{
		{[]string{"s3://"}, `not an s3://bucket[/prefix] URL: "s3://"`},
		{[]string{"s3:///x"}, `no bucket in "s3:///x"`},
		{[]string{"gs://"}, `not a gs://bucket[/prefix] URL: "gs://"`},
		{[]string{"az://acct"}, `no account or container in "az://acct": want az://ACCOUNT/CONTAINER[/PREFIX]`},
		{[]string{"s3://b", "--sort-buffer", "64K", "-o", "x"}, `--sort-buffer "64KiB": want at least 128KiB`},
	} {
		for _, cmd := range []command{{}, {count: true, du: true}} {
			if cmd.du && len(c.args) > 1 {
				continue // swath du takes no --sort-buffer
			}
			_, _, err := parseList(context.Background(), c.args, io.Discard, cmd)
			if exitOf(err) != exitUsage || err.Error() != c.want {
				t.Errorf("swath %s %q: %v, want %q, exit 2", cmd.name(), c.args, err, c.want)
			}
		}
	}
	if _, _, err := parseList(context.Background(), []string{"s3://b", "--sort-buffer", "128K", "-o", "x"}, io.Discard, command{}); err != nil {
		t.Errorf("--sort-buffer 128K: %v", err)
	}
}

// TestDispatch: ls is list, swath help COMMAND is COMMAND --help, the
// global flags come before the command word too, and an unknown command
// gets the nearest one, or swath list for a source given without one.
func TestDispatch(t *testing.T) {
	ctx := context.Background()
	var a, b bytes.Buffer
	if err := dispatch(ctx, []string{"help", "list"}, &a); !errors.Is(err, pflag.ErrHelp) {
		t.Fatal(err)
	}
	if err := dispatch(ctx, []string{"ls", "--help"}, &b); !errors.Is(err, pflag.ErrHelp) {
		t.Fatal(err)
	}
	if a.String() != b.String() || !strings.Contains(a.String(), "Usage: swath list SOURCE") {
		t.Fatalf("swath help list and swath ls --help differ:\n%s\n%s", a.String(), b.String())
	}
	src := localSource(t)
	// --color reaches the command (and its check) from before the word.
	if err := dispatch(ctx, []string{"--color", "sometimes", "du", src}, io.Discard); exitOf(err) != exitUsage || !strings.Contains(err.Error(), "--color") {
		t.Errorf("--color before du: %v", err)
	}
	if err := dispatch(ctx, []string{"-q", "--color=never", "du", src, "--no-stats"}, io.Discard); err != nil {
		t.Errorf("-q before du: %v", err)
	}
	if err := dispatch(ctx, []string{"--workers", "2", "du", src}, io.Discard); exitOf(err) != exitUsage || !strings.Contains(err.Error(), "unknown flag --workers") {
		t.Errorf("--workers before du: %v", err)
	}
	for word, want := range map[string]string{
		"lst":    `unknown command "lst" (did you mean "list"?)`,
		"s3://b": `unknown command "s3://b" (did you mean "swath list s3://b"?)`,
		src:      "(did you mean " + strconv.Quote("swath list "+src) + "?)", // quoted: a Windows path's backslashes are escaped
		"zzzzz":  `unknown command "zzzzz"`,
	} {
		err := dispatch(ctx, []string{word}, io.Discard)
		var sh seeHelp
		if exitOf(err) != exitUsage || !strings.Contains(err.Error(), want) || !errors.As(err, &sh) || sh.see() != "See 'swath --help'." {
			t.Errorf("%s: %v", word, err)
		}
	}
	var v bytes.Buffer
	if err := dispatch(ctx, []string{"-V"}, &v); err != nil || !strings.HasPrefix(v.String(), "swath ") {
		t.Errorf("-V: %v %q", err, v.String())
	}
}

// TestShowFlagsAfterDir: swath show takes its flag after DIR too.
func TestShowFlagsAfterDir(t *testing.T) {
	for _, args := range [][]string{{"--help"}, {"x", "--help"}, {"x", "-h"}} {
		var out bytes.Buffer
		if err := show(args, &out); !errors.Is(err, pflag.ErrHelp) || !strings.Contains(out.String(), "--journal") {
			t.Errorf("show %q: %v", args, err)
		}
	}
	if err := show([]string{t.TempDir(), "--journal"}, io.Discard); exitOf(err) == exitUsage {
		t.Errorf("show DIR --journal: a usage error: %v", err)
	}
}

// TestHelpForms: -h is one line per flag, --help adds each flag's further
// text; neither shows =false nor names Java.
func TestHelpForms(t *testing.T) {
	var short, long bytes.Buffer
	if err := dispatch(context.Background(), []string{"list", "-h"}, &short); !errors.Is(err, pflag.ErrHelp) {
		t.Fatal(err)
	}
	if err := dispatch(context.Background(), []string{"list", "--help"}, &long); !errors.Is(err, pflag.ErrHelp) {
		t.Fatal(err)
	}
	const advice = "Raise it (128, 256)"
	if strings.Contains(short.String(), advice) || !strings.Contains(long.String(), advice) {
		t.Fatalf("-h shows the long text, or --help lacks it")
	}
	for _, s := range []string{short.String(), long.String()} {
		for _, bad := range []string{"=false", "Java", "colour"} {
			if strings.Contains(s, bad) {
				t.Errorf("help shows %q", bad)
			}
		}
		for _, l := range strings.Split(s, "\n") {
			if len(l) > plainHelpWidth {
				t.Errorf("help line over %d columns: %q", plainHelpWidth, l)
			}
		}
	}
}

// TestSourceForms: a URL scheme is matched in any case, and an Azure Blob
// service URL is the az:// source it names, its SAS redacted where it is
// recorded or shown.
func TestSourceForms(t *testing.T) {
	for in, want := range map[string]string{
		"S3://bkt/p": "s3://bkt/p",
		"Gs://bkt":   "gs://bkt",
		"https://acct.blob.core.windows.net/cont/logs/": "az://acct/cont/logs/",
		"https://ACCT.blob.core.windows.net/cont":       "az://acct/cont",
	} {
		o, root, err := parseList(context.Background(), []string{in, "-o", filepath.Join(t.TempDir(), "ds")}, io.Discard, command{})
		if err != nil || root != want || o.argv[len(o.argv)-1] != want {
			t.Errorf("%s: %q, %v", in, root, err)
		}
	}
	const sas = "sv=2024-01-01&sig=SECRET"
	o, root, err := parseList(context.Background(), []string{"https://acct.blob.core.windows.net/cont?" + sas, "-o", filepath.Join(t.TempDir(), "ds")}, io.Discard, command{})
	if err != nil || root != "az://acct/cont?"+sas {
		t.Fatalf("SAS URL: %q, %v", root, err)
	}
	if got := strings.Join(redactArgv(o.argv), " "); strings.Contains(got, "SECRET") {
		t.Errorf("recorded %q", got)
	}
	err = dispatch(context.Background(), []string{"https://acct.blob.core.windows.net/cont?" + sas}, io.Discard)
	if err == nil || strings.Contains(err.Error(), "SECRET") {
		t.Errorf("unknown command shows the SAS: %v", err)
	}
	if _, _, err := parseList(context.Background(), []string{"https://example.com/x", "-o", filepath.Join(t.TempDir(), "ds")}, io.Discard, command{}); err != nil {
		t.Logf("another https URL: %v", err) // left to the lookup's refusal when the run starts
	}
}

// TestOutputDestination: -o names a dataset directory, a text file, or
// stdout; a name ending in a data-file extension swath does not write, and
// a bucket URL without --work-dir, are refused; a trailing slash is a
// directory; a --format that agrees with the file's name is accepted.
func TestOutputDestination(t *testing.T) {
	dir := t.TempDir()
	for _, c := range []struct {
		args   []string
		text   string // the text format, "" for a dataset
		refuse string
	}{
		{[]string{"-o", "out.parquet"}, "", "a dataset is a directory of parts"},
		{[]string{"-o", "out.parquet/"}, "", ""},
		{[]string{"-o", "inventory/"}, "", ""},
		{[]string{"-o", "inventory"}, "", ""},
		{[]string{"-o", "out.tsv/"}, "", ""},
		{[]string{"-o", "rows.tsv"}, "tsv", ""},
		{[]string{"-o", "rows.jsonl.zst"}, "jsonl", ""},
		{[]string{"-o", "rows.tsv", "--format", "tsv"}, "tsv", ""},
		{[]string{"-o", "rows.tsv", "--format", "jsonl"}, "", "names tsv"},
		{[]string{"-o", "ds", "--format", "tsv"}, "", "is a dataset directory"},
		{[]string{"-o", "out.csv"}, "", "does not write .csv files"},
		{[]string{"-o", "out.json"}, "", "does not write .json"},
		{[]string{"-o", "out.ndjson"}, "", "does not write"},
		{[]string{"-o", "out.txt"}, "", "does not write"},
		{[]string{"-o", "x.tsv.bz2"}, "", "does not write .bz2"},
		{[]string{"-o", "x.csv.gz"}, "", "does not write .gz"},
		{[]string{"-o", "x.gz"}, "", "does not write .gz"},
		{[]string{"-o", "x.zst"}, "", "does not write .zst"},
		{[]string{"-o", "x.xz"}, "", "does not write .xz"},
		{[]string{"-o", "s3://bkt/out"}, "", "needs --work-dir"},
		{[]string{"-o", "gs://bkt/out"}, "", "needs --work-dir"},
		{[]string{"-o", "https://acct.blob.core.windows.net/c"}, "", "want s3://BUCKET"},
	} {
		args := append([]string{"s3://bkt"}, c.args...)
		for i, a := range args {
			if i > 0 && args[i-1] == "-o" && !strings.Contains(a, "://") {
				args[i] = filepath.Join(dir, a) + map[bool]string{true: "/"}[strings.HasSuffix(a, "/")]
			}
		}
		o, _, err := parseList(context.Background(), args, io.Discard, command{})
		switch {
		case c.refuse != "":
			if exitOf(err) != exitUsage || !strings.Contains(err.Error(), c.refuse) {
				t.Errorf("%q: %v, want a refusal %q", c.args, err, c.refuse)
			}
		case err != nil:
			t.Errorf("%q: %v", c.args, err)
		case c.text == "" && o.text != nil, c.text != "" && (o.text == nil || o.text.Format != c.text):
			t.Errorf("%q: text %+v, want %q", c.args, o.text, c.text)
		}
	}
	if _, err := os.Stat(filepath.Join(dir, "s3:")); err == nil {
		t.Error("-o s3://... made a local directory")
	}
}

// TestParquetOutputNameRefusal pins the one-line usage refusal before a
// source is opened or an output/work directory is created.
func TestParquetOutputNameRefusal(t *testing.T) {
	t.Chdir(t.TempDir())
	for _, dest := range []string{
		"inventory.parquet", "inventory.PaRqUeT", "nested/inventory.parquet",
		"s3://out/inventory.parquet", "gs://out/nested/inventory.PARQUET", "az://acct/out/inventory.parquet",
	} {
		t.Run(dest, func(t *testing.T) {
			for _, work := range []bool{false, true} {
				if work && !hasScheme(dest) {
					continue
				}
				args := []string{"list", "missing-source", "-o", dest}
				if work {
					args = append(args, "--work-dir", "work")
				}
				err := dispatch(context.Background(), args, io.Discard)
				want := "-o " + dest + ": a dataset is a directory of parts; use a name without .parquet, or add / to select a directory"
				if exitOf(err) != exitUsage || classify(err, nil, "").Class != inventory.ClassUsage || err.Error() != want {
					t.Fatalf("%q: %v, want usage error %q", args, err, want)
				}
			}
			if !hasScheme(dest) {
				err := dispatch(context.Background(), []string{"resume", dest}, io.Discard)
				want := "resume " + dest + ": a dataset is a directory of parts; use a name without .parquet, or add / to select a directory"
				if exitOf(err) != exitUsage || classify(err, nil, "").Class != inventory.ClassUsage || err.Error() != want {
					t.Fatalf("resume %s: %v, want usage error %q", dest, err, want)
				}
			}
		})
	}
	entries, err := os.ReadDir(".")
	if err != nil || len(entries) != 0 {
		t.Fatalf("refusal created output or work files: %v, %v", entries, err)
	}
}

// TestDatasetDirectoryNames exercises directory names through publication and
// resume. A trailing separator explicitly selects a directory, even with a
// .parquet suffix; the bare name is refused even for a complete dataset.
func TestDatasetDirectoryNames(t *testing.T) {
	captureStderr(t)
	ctx := context.Background()
	src := localSource(t)
	for _, name := range []string{"inventory.parquet/", "inventory.PaRqUeT/", "inventory/", "other-name"} {
		t.Run(name, func(t *testing.T) {
			dir := filepath.Join(t.TempDir(), strings.TrimSuffix(name, "/"))
			if strings.HasSuffix(name, "/") {
				dir += "/"
			}
			if err := dispatch(ctx, []string{"list", src, "-o", dir, "--no-stats"}, io.Discard); err != nil {
				t.Fatal(err)
			}
			if err := dispatch(ctx, []string{"resume", dir}, io.Discard); err != nil {
				t.Fatalf("resume of explicit directory: %v", err)
			}
			bare := strings.TrimSuffix(dir, "/")
			refused := bare + ".parquet"
			if err := os.Rename(bare, refused); err != nil {
				t.Fatal(err)
			}
			err := dispatch(ctx, []string{"resume", refused}, io.Discard)
			want := "resume " + refused + ": a dataset is a directory of parts; use a name without .parquet, or add / to select a directory"
			if exitOf(err) != exitUsage || classify(err, nil, "").Class != inventory.ClassUsage || err.Error() != want {
				t.Fatalf("resume %s: %v, want usage error %q", refused, err, want)
			}
			if err := dispatch(ctx, []string{"resume", refused + "/"}, io.Discard); err != nil {
				t.Fatalf("resume of renamed explicit directory: %v", err)
			}
		})
	}
}

// TestRecordedCommandCanonical: the recorded command is every flag in its
// long --name=value form (--name for a switch), in the order given, then
// SOURCE (after -- when it looks like a flag): what swath resume re-parses.
func TestRecordedCommandCanonical(t *testing.T) {
	o, _, err := parseList(context.Background(), []string{"-j4", "s3://b", "-vv", "--s3-region", "x", "-o", "ds", "--no-stats", "--anonymous"}, io.Discard, command{})
	want := []string{"list", "--workers=4", "--verbose", "--verbose", "--s3-region=x", "--output=ds", "--no-stats", "--anonymous", "s3://b"}
	if err != nil || !slices.Equal(o.argv, want) {
		t.Fatalf("%v: %q, want %q", err, o.argv, want)
	}
	o, _, err = parseList(context.Background(), []string{"-o", "ds", "--", "-dir"}, io.Discard, command{diag: true})
	if want := []string{"diag", "list", "--output=ds", "--", "-dir"}; err != nil || !slices.Equal(o.argv, want) {
		t.Fatalf("%v: %q, want %q", err, o.argv, want)
	}
}

// TestRecordedCommandRoundTrip: every value-taking flag's recorded form
// parses back to the same value and the same SOURCE, for an empty value
// (--name=, not --name, which would take the next argument), one that
// starts with a dash, one that holds '=', and one that looks like a URL
// with credentials (s3://user@host/p?sig=x#f): a flag that does not name a
// place or a secret (cli.Flag.Shown) holds data, a filter, recorded
// as given, through the registry's second pass too, so a resume's filters
// equal the run's.
func TestRecordedCommandRoundTrip(t *testing.T) {
	accepted := 0
	newFlags(&options{}, true).VisitAll(func(fl *pflag.Flag) {
		if fl.NoOptDefVal != "" || cli.Described(fl).Shown != "" {
			return
		}
		for _, v := range []string{"", "-x", "a=b", "s3://user@host/p?sig=x#f", "a@b", "?x", "#x", "sig=x"} {
			f1 := newFlags(&options{}, true)
			p1, err := parseFlags(f1, cmdDiagList, []string{"--" + fl.Name, v, "s3://b"}, nil)
			if err != nil {
				continue // a value this flag refuses
			}
			accepted++
			if !slices.Equal(p1.recorded, p1.given) || !slices.Equal(registry.RedactArgv(p1.recorded), p1.recorded) {
				t.Errorf("--%s %q: recorded %q, through the registry %q", fl.Name, v, p1.recorded, registry.RedactArgv(p1.recorded))
			}
			f2 := newFlags(&options{}, true)
			p2, err := parseFlags(f2, cmdDiagList, append(slices.Clone(p1.recorded), "s3://b"), nil)
			if err != nil || !slices.Equal(p2.recorded, p1.recorded) || !slices.Equal(p2.operands, []string{"s3://b"}) ||
				f2.Lookup(fl.Name).Value.String() != f1.Lookup(fl.Name).Value.String() {
				t.Errorf("--%s %q: recorded %q, parsed back %q %q (%v)", fl.Name, v, p1.recorded, p2.recorded, p2.operands, err)
			}
		}
	})
	if accepted == 0 {
		t.Fatal("no flag took any of the values")
	}
	o, _, err := parseList(context.Background(), []string{"s3://b", "--include-regex", "s3://user@host/path", "-o", "ds"}, io.Discard, command{})
	if err != nil || !slices.Contains(registry.RedactArgv(o.argv), "--include-regex=s3://user@host/path") {
		t.Errorf("a filter that looks like a URL: %q (%v)", registry.RedactArgv(o.argv), err)
	}
}

// TestNegation: a default-on switch is turned off by --no-NAME; a
// resumable switch has its other spelling for a resume to undo it, outside
// the list help; a provider's switch is refused on another provider's
// source in either spelling.
func TestNegation(t *testing.T) {
	if _, _, err := parseList(context.Background(), []string{"s3://b", "-o", "ds", "--no-adaptive-limit", "--adaptive-limit", "--anonymous", "--no-anonymous"}, io.Discard, command{}); err != nil {
		t.Fatal(err)
	}
	f := newFlags(&options{}, true)
	if err := f.Parse([]string{"--anonymous", "--no-anonymous", "--no-adaptive-limit", "--adaptive-limit"}); err != nil {
		t.Fatal(err)
	}
	for n, want := range map[string]string{"anonymous": "false", "no-adaptive-limit": "false"} {
		if got := f.Lookup(n).Value.String(); got != want {
			t.Errorf("--%s then its undo: %s", n, got)
		}
	}
	for _, n := range []string{"no-anonymous", "adaptive-limit", "spill-compress", "no-spill-plain", "no-adaptive-limit-slow-start"} {
		if fl := f.Lookup(n); fl == nil || !fl.Hidden {
			t.Errorf("--%s: no hidden undo spelling", n)
		}
	}
	if f.Lookup("no-seed") == nil || f.Lookup("seed") != nil {
		t.Error("--no-seed, a frozen switch, has an undo spelling")
	}
	for _, args := range [][]string{{"gs://b", "--no-s3-path-style"}, {"gs://b", "--s3-path-style"}, {"az://a/c", "--no-anonymous"}} {
		if _, _, err := parseList(context.Background(), append(args, "-o", "ds"), io.Discard, command{}); args[0] == "az://a/c" && err != nil {
			t.Errorf("%q: %v", args, err)
		} else if args[0] != "az://a/c" && (exitOf(err) != exitUsage || !strings.Contains(err.Error(), "applies to S3 sources, not to GCS sources")) {
			t.Errorf("%q: %v", args, err)
		}
	}
}

// TestResumeFrozenFlag: a resume naming a flag fixed for the run is
// refused naming it and the help to read.
func TestResumeFrozenFlag(t *testing.T) {
	err := resume(context.Background(), []string{t.TempDir(), "--part-size", "1MiB"}, io.Discard)
	if exitOf(err) != exitUsage || !strings.Contains(err.Error(), "--part-size is fixed for the run and cannot change on resume") {
		t.Fatalf("%v", err)
	}
}

// TestReportStdout: --report - prints the run report on stdout, and
// nothing else goes there (a dataset run prints no summary line); it is
// refused where stdout carries rows.
func TestReportStdout(t *testing.T) {
	src := localSource(t)
	var out bytes.Buffer
	if err := run(context.Background(), []string{src, "-o", filepath.Join(t.TempDir(), "ds"), "--no-stats", "--report", "-"}, &out, false); err != nil {
		t.Fatal(err)
	}
	var r inventory.Report
	if err := json.Unmarshal(out.Bytes(), &r); err != nil || r.Output.RowsEmitted != 2 {
		t.Fatalf("stdout %q: %v", out.String(), err)
	}
	out.Reset()
	if err := run(context.Background(), []string{src, "-o", filepath.Join(t.TempDir(), "ds"), "--no-stats"}, &out, false); err != nil || out.Len() != 0 {
		t.Fatalf("swath list -o wrote %q on stdout (%v)", out.String(), err)
	}
	if err := runDu(context.Background(), []string{src, "--report", "-"}, &out); exitOf(err) != exitUsage || !strings.Contains(err.Error(), "carries the rows") || out.Len() != 0 {
		t.Fatalf("du --report -: %v, stdout %q", err, out.String())
	}
	if err := run(context.Background(), []string{src, "--format", "tsv", "--report", "-"}, &out, false); exitOf(err) != exitUsage || out.Len() != 0 {
		t.Fatalf("list to stdout --report -: %v, stdout %q", err, out.String())
	}
	// A refusal before the run (an unknown scheme) prints its report too.
	out.Reset()
	err := run(context.Background(), []string{"bad://b", "-o", filepath.Join(t.TempDir(), "ds"), "--report", "-"}, &out, false)
	r = inventory.Report{}
	if exitOf(err) != exitUsage || json.Unmarshal(out.Bytes(), &r) != nil || r.Outcome.ExitCode != exitUsage {
		t.Fatalf("unknown scheme, --report -: %v, stdout %q", err, out.String())
	}
}

// TestResumeDecidesByDisk: after the dataset-name check, swath resume
// reads what DIR holds: a dataset named rows.tsv (-o rows.tsv/) is found
// with or without the slash; a text file's name that is no directory is a
// text run, which keeps no journal.
func TestResumeDecidesByDisk(t *testing.T) {
	captureStderr(t)
	ctx := context.Background()
	dir := filepath.Join(t.TempDir(), "rows.tsv")
	if err := run(ctx, []string{localSource(t), "-o", dir + string(filepath.Separator), "--no-stats"}, io.Discard, false); err != nil {
		t.Fatal(err)
	}
	for _, d := range []string{dir, dir + string(filepath.Separator)} {
		var out bytes.Buffer
		if err := resume(ctx, []string{d}, &out); err != nil || !strings.Contains(out.String(), "already complete") {
			t.Errorf("resume %s: %v, stdout %q", d, err, out.String())
		}
	}
	if err := resume(ctx, []string{filepath.Join(t.TempDir(), "x.tsv")}, io.Discard); err == nil || !strings.Contains(err.Error(), errText.Error()) {
		t.Errorf("resume of a text file's name: %v", err)
	}
}

// TestGlobalFlagsEverywhere: --log-format, --color, -v and -q are taken
// after the command word by every command, and a command line refused
// before --log-format is read still reports in the format it asks for.
func TestGlobalFlagsEverywhere(t *testing.T) {
	src := localSource(t)
	for _, args := range [][]string{
		{"list", src, "--bogus", "--log-format", "json"},
		{"list", src, "--bogus", "--log-format=json"},
		{"show", filepath.Join(t.TempDir(), "nosuchdir"), "--log-format", "json"},
		{"completion", "nosuchshell", "-q", "--log-format", "json"},
		{"resume", filepath.Join(t.TempDir(), "nosuchdir"), "--bogus", "--log-format", "json"},
		{"lst", "--log-format", "json"},
	} {
		stderr := captureStderr(t)
		t.Cleanup(func() { logs.Store(nil) })
		code := conclude(dispatch(context.Background(), args, io.Discard))
		var ev map[string]any
		if code == exitOK || json.Unmarshal(bytes.TrimSpace(stderr.Bytes()), &ev) != nil || ev["event"] != "outcome" {
			t.Errorf("%q: exit %d, stderr %q", args, code, stderr.String())
		}
	}
	// The format is read as the parser reads the flags: a value is a
	// value, -- ends them, the last one wins; every early refusal (a
	// one-dash name, an unknown flag) is reported in it. The rule's two
	// edges, not defects: after -- everything is an operand, so
	// swath -- oops --log-format json reports in text; and for a command
	// line that does not parse (--bogus show --output --log-format json)
	// the format is best effort, either is acceptable (not tested).
	for _, c := range []struct {
		args []string
		json bool
	}{
		{[]string{"--log-format", "text", "list", src, "--include", "--log-format", "json", "--bogus"}, false},
		{[]string{"list", src, "-verbose", "--log-format", "json"}, true},
		{[]string{"list", src, "--include=--log-format", "json", "--bogus"}, false},
		{[]string{"list", src, "--bogus", "--", "--log-format", "json"}, false},
		{[]string{"list", src, "--log-format", "json", "--log-format", "text", "--bogus"}, false},
		{[]string{"list", src, "--log-format", "text", "--log-format=json", "--bogus"}, true},
		{[]string{"--bogus", "list", src, "--log-format", "json"}, true},
		{[]string{"diag", "oops", "--log-format", "json"}, true},
		{[]string{"oops", "--log-format", "json"}, true},
		{[]string{"--", "oops", "--log-format", "json"}, false},
	} {
		stderr := captureStderr(t)
		t.Cleanup(func() { logs.Store(nil) })
		code := conclude(dispatch(context.Background(), c.args, io.Discard))
		if isJSON := json.Valid(bytes.TrimSpace(stderr.Bytes())); code != exitUsage || isJSON != c.json {
			t.Errorf("%q: exit %d, json %v, stderr %q", c.args, code, isJSON, stderr.String())
		}
	}
	if err := dispatch(context.Background(), []string{"completion", "bash", "--color", "never", "-v"}, io.Discard); err != nil {
		t.Errorf("completion with global flags: %v", err)
	}
	if err := dispatch(context.Background(), []string{"show", t.TempDir(), "--color", "sometimes"}, io.Discard); exitOf(err) != exitUsage || !strings.Contains(err.Error(), "--color") {
		t.Errorf("show --color sometimes: %v", err)
	}
}

// TestShortHelp: -h is the usage, the one-line description, the examples
// and the groups a first run needs (shortGroups), each flag's description
// on one line at 100 columns, then the line naming --help for the rest;
// list -h stays under 60 lines.
func TestShortHelp(t *testing.T) {
	for _, cmd := range []command{{}, {count: true, du: true}, {diag: true, count: true}} {
		var o options
		f := newFlags(&o, cmd.diag)
		var b bytes.Buffer
		usage(&b, f, cmd, helpStyle{width: maxHelpWidth})
		out := b.String()
		lines := strings.Split(strings.TrimSuffix(out, "\n"), "\n")
		if !cmd.count && len(lines) >= 60 {
			t.Errorf("%s -h: %d lines", cmd.name(), len(lines))
		}
		if !strings.HasSuffix(out, fmt.Sprintf(shortTail, cmd.name())) || strings.Contains(out, cli.GroupPerformance+":") {
			t.Errorf("%s -h:\n%s", cmd.name(), out)
		}
		f.VisitAll(func(fl *pflag.Flag) {
			if shown(fl, cmd) && slices.Contains(shortGroups, groupOf(fl)) && !strings.Contains(out, cli.Described(fl).Usage) {
				t.Errorf("%s -h: --%s's description wraps or is missing", cmd.name(), fl.Name)
			}
		})
		for _, l := range lines {
			if len(l) > maxHelpWidth {
				t.Errorf("%s -h: line over %d columns: %q", cmd.name(), maxHelpWidth, l)
			}
		}
	}
}

// TestRefusalsSayWhy: a text -o in a directory that does not exist says
// so before listing; show --journal on a committed dataset says a dataset
// keeps no journal.
func TestRefusalsSayWhy(t *testing.T) {
	captureStderr(t)
	src := localSource(t)
	missing := filepath.Join(t.TempDir(), "missing")
	err := run(context.Background(), []string{src, "-o", filepath.Join(missing, "rows.tsv")}, io.Discard, false)
	if exitOf(err) != exitUsage || !strings.Contains(err.Error(), "its directory "+missing+" does not exist") {
		t.Errorf("-o in a missing directory: %v", err)
	}
	ds := filepath.Join(t.TempDir(), "ds")
	if err := run(context.Background(), []string{src, "-o", ds, "--no-stats"}, io.Discard, false); err != nil {
		t.Fatal(err)
	}
	if err := show([]string{ds, "--journal"}, io.Discard); err == nil || !strings.Contains(err.Error(), "is a committed dataset, which keeps no journal") {
		t.Errorf("show --journal on a dataset: %v", err)
	}
}

// TestShortHelpRefusedWithArguments: -h alone prints the short help; -h
// with anything else on swath list or du is refused (du users type it for
// human-readable sizes), and --help is help wherever it stands.
func TestShortHelpRefusedWithArguments(t *testing.T) {
	ctx := context.Background()
	for _, args := range [][]string{{"du", "-h", "t"}, {"du", "t", "-h"}, {"du", "-h", "-d", "1", "t"}, {"list", "t", "-h"}, {"ls", "-h", "t"}} {
		var out bytes.Buffer
		err := dispatch(ctx, args, &out)
		var sh seeHelp
		if exitOf(err) != exitUsage || err.Error() != "-h is help; sizes are already human-readable in the table" || !errors.As(err, &sh) || out.Len() != 0 {
			t.Errorf("%q: %v, stdout %d bytes", args, err, out.Len())
		}
	}
	for _, args := range [][]string{{"du", "-h"}, {"list", "-h"}, {"du", "--help", "t"}, {"du", "t", "--help"}, {"diag", "list", "t", "-h"}} {
		var out bytes.Buffer
		if err := dispatch(ctx, args, &out); !errors.Is(err, pflag.ErrHelp) || !strings.HasPrefix(out.String(), "Usage: ") {
			t.Errorf("%q: %v", args, err)
		}
	}
	var out bytes.Buffer
	if err := dispatch(ctx, nil, &out); !errors.Is(err, pflag.ErrHelp) || !strings.Contains(out.String(), "Commands:") {
		t.Errorf("bare swath: %v, %q", err, out.String())
	}
}

// TestCommandSpellings: GNU du's hints are swath du's alone; --max-depth is
// a second spelling of --depth on swath du; -x is --one-file-system.
func TestCommandSpellings(t *testing.T) {
	list, du := command{}, command{count: true, du: true}
	for _, c := range []struct {
		args []string
		want string
	}{
		{[]string{"/d", "--summarize"}, "unknown flag --summarize"},
		{[]string{"/d", "-s"}, "unknown flag -s"},
		{[]string{"/d", "--max-depth", "1"}, "--max-depth has no meaning for swath list: it shapes swath du's totals"},
	} {
		_, _, err := parseList(context.Background(), c.args, io.Discard, list)
		if exitOf(err) != exitUsage || err.Error() != c.want {
			t.Errorf("list %q: %v, want %q", c.args, err, c.want)
		}
	}
	for _, args := range [][]string{{"/d", "--max-depth", "2"}, {"/d", "--max-depth=2"}, {"/d", "-d2"}} {
		if o, _, err := parseList(context.Background(), args, io.Discard, du); err != nil || o.depth != 2 {
			t.Errorf("du %q: %v, depth %d", args, err, o.depth)
		}
	}
	if _, root, err := parseList(context.Background(), []string{"./s3:/x"}, io.Discard, du); err != nil || root != "./s3:/x" {
		t.Errorf("./s3:/x, the local spelling the refusal names: %v, %q", err, root)
	}
	for _, cmd := range []command{list, du} {
		o, _, err := parseList(context.Background(), []string{t.TempDir(), "-x"}, io.Discard, cmd)
		if err != nil || !slices.Contains(o.argv, "--one-file-system") {
			t.Errorf("%s -x: %v, %q", cmd.name(), err, o.argv)
		}
	}
}

// TestOutputNameRules: a name with a .tsv or .jsonl component ends there
// or in .gz or .zst (any case), else it is refused, never made a dataset
// directory; a trailing / is a directory; a path typed with one slash after
// a scheme is refused; a file or device -o is refused with what to do; the
// part flags are refused with text rows.
func TestOutputNameRules(t *testing.T) {
	dir := t.TempDir()
	file := filepath.Join(dir, "afile")
	if err := os.WriteFile(file, nil, 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "out.tsv"), nil, 0o644); err != nil {
		t.Fatal(err)
	}
	in := func(n string) string { return filepath.Join(dir, n) }
	for _, c := range []struct {
		out    string
		text   string
		refuse string
	}{
		{in("y.jsonl.zstd"), "", "(did you mean " + in("y.jsonl.zst") + "?)"},
		{in("z.tsv.lz4"), "", "a .tsv file's name ends in .tsv, .tsv.gz or .tsv.zst, and a directory's in /"},
		{in("z.TSV.LZ4"), "", "a .tsv file's name ends in"},
		{in("z.tsv.d"), "", "a .tsv file's name ends in"},
		{in("z.tsv.d") + "/", "", ""},
		{in("y.TSV"), "tsv", ""},
		{in("z.tsv.GZ"), "tsv", ""},
		{in("z.JSONL.Zst"), "jsonl", ""},
		{in("z.out"), "", ""},
		{"s3:/bkt/x", "", "-o s3:/bkt/x is a local path (did you mean s3://bkt/x? for a local directory write ./s3:/bkt/x)"},
		{file, "", "-o " + file + ": " + file + " is a file, and a dataset is a directory; rows go to a file named .tsv or .jsonl"},
		{in("out.tsv") + "/", "", "is a file, and a dataset is a directory"},
		{os.DevNull, "", "swath diag count lists without writing"},
	} {
		if c.out == os.DevNull && runtime.GOOS == "windows" {
			continue
		}
		o, _, err := parseList(context.Background(), []string{"s3://bkt", "-o", c.out}, io.Discard, command{})
		switch {
		case c.refuse != "":
			if exitOf(err) != exitUsage || !strings.Contains(err.Error(), c.refuse) {
				t.Errorf("-o %s: %v, want %q", c.out, err, c.refuse)
			}
		case err != nil:
			t.Errorf("-o %s: %v", c.out, err)
		case c.text == "" && o.text != nil, c.text != "" && (o.text == nil || o.text.Format != c.text):
			t.Errorf("-o %s: text %+v, want %q", c.out, o.text, c.text)
		}
	}
	for _, args := range [][]string{
		{"-o", in("rows.tsv"), "--part-size", "1M"},
		{"--part-interval", "5s"},
		{"-o", in("rows.jsonl.zst"), "--part-max-rows", "5"},
	} {
		_, _, err := parseList(context.Background(), append([]string{"s3://bkt"}, args...), io.Discard, command{})
		if exitOf(err) != exitUsage || !strings.Contains(err.Error(), "shapes a dataset's Parquet parts; text rows have none") {
			t.Errorf("%q: %v", args, err)
		}
	}
	if _, _, err := parseList(context.Background(), []string{"s3://bkt", "-o", in("ds"), "--part-size", "1M", "--part-max-rows", "5"}, io.Discard, command{}); err != nil {
		t.Errorf("part flags with a dataset: %v", err)
	}
}

// TestBareTimeIsLocal: a --modified-since or --modified-until time without
// an offset is local time (TZ), the tables' form included; the recorded
// command carries the UTC time it names, and one with Z or an offset is
// kept as given. The zone is 5 hours west of UTC, as TZ=America/New_York
// in winter (time.Local, which TZ sets at start).
func TestBareTimeIsLocal(t *testing.T) {
	was := time.Local
	time.Local = time.FixedZone("EST", -5*3600)
	t.Cleanup(func() { time.Local = was })
	for in, want := range map[string]string{
		"2026-11-15 07:45":          "2026-11-15T12:45:00Z",
		"2026-11-15T07:45:00":       "2026-11-15T12:45:00Z",
		"2026-11-15":                "2026-11-15T05:00:00Z",
		"2026-11-15T07:45:00Z":      "2026-11-15T07:45:00Z",
		"2026-11-15T07:45:00+01:00": "2026-11-15T07:45:00+01:00",
	} {
		o, _, err := parseList(context.Background(), []string{t.TempDir(), "--modified-since", in, "--modified-until", in}, io.Discard, command{count: true, du: true})
		if err != nil || !slices.Contains(o.argv, "--modified-since="+want) || !slices.Contains(o.argv, "--modified-until="+want) {
			t.Errorf("%q: %v, recorded %q, want %q", in, err, o.argv, want)
		}
	}
}
