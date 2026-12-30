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
	"maps"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/spf13/pflag"

	"github.com/varveio/swath/internal/dataset"
	"github.com/varveio/swath/internal/faults"
	"github.com/varveio/swath/internal/importer"
	"github.com/varveio/swath/internal/importer/importertest"
	"github.com/varveio/swath/internal/inventory"
	"github.com/varveio/swath/internal/source/s3/s3test"
	"github.com/varveio/swath/objfile/s3/s3fake"
)

// fakeReport is fakeKind's report.
type fakeReport struct {
	Source string `json:"source"`
}

func (r *fakeReport) Summary() importer.Summary {
	return importer.Summary{Meta: dataset.Meta{Coverage: dataset.Coverage{Complete: true}}}
}

// withFakeKind adds a kind named fake, whose SOURCE is no file, to
// importKinds for the test: its run records the SOURCE it is given and
// returns run's report and error.
func withFakeKind(t *testing.T, run func(source string) (importer.Report, error)) *string {
	t.Helper()
	var got string
	k := importer.Kind{Name: "fake", Summary: "a test kind", Help: importer.Help{Operand: "ARN", About: "A test kind."},
		Define: func(*pflag.FlagSet) importer.RunFunc {
			return func(_ context.Context, source string, _ importer.Common) (importer.Report, error) {
				got = source
				return run(source)
			}
		}}
	saved := importKinds
	importKinds = append(slices.Clone(importKinds), k)
	t.Cleanup(func() { importKinds = saved })
	return &got
}

// TestImportSourceNotAFile: the command leaves SOURCE to the kind, which
// may name something other than a file (an ARN), and hands it on as
// given.
func TestImportSourceNotAFile(t *testing.T) {
	captureStderr(t)
	got := withFakeKind(t, func(source string) (importer.Report, error) { return &fakeReport{Source: source}, nil })
	const arn = "arn:aws:s3tables:us-east-1:123456789012:bucket/b/table/t"
	if err := dispatch(context.Background(), []string{"import", "fake", arn, "-o", filepath.Join(t.TempDir(), "ds"), "-q"}, &bytes.Buffer{}); err != nil {
		t.Fatal(err)
	}
	if *got != arn {
		t.Fatalf("the kind ran with %q, want %q", *got, arn)
	}
}

// TestImportNilReport: a run that fails with no report writes the
// envelope alone, with how the import ended, and its error is the run's,
// with no complaint about the report.
func TestImportNilReport(t *testing.T) {
	captureStderr(t)
	boom := errors.New("boom")
	for name, rep := range map[string]importer.Report{"nil": nil, "typed nil": (*fakeReport)(nil)} {
		t.Run(name, func(t *testing.T) {
			withFakeKind(t, func(string) (importer.Report, error) { return rep, boom })
			report := filepath.Join(t.TempDir(), "r.json")
			err := dispatch(context.Background(), []string{"import", "fake", "x", "-o", filepath.Join(t.TempDir(), "ds"), "--report", report}, &bytes.Buffer{})
			if err == nil || err.Error() != "boom" {
				t.Fatalf("%v, want the run's error alone", err)
			}
			var m map[string]any
			if b, rerr := os.ReadFile(report); rerr != nil || json.Unmarshal(b, &m) != nil || m["kind"] != "fake" || m["report_version"] != float64(inventory.ReportVersion) ||
				!slices.Equal(slices.Sorted(maps.Keys(m)), []string{"attempt", "build", "kind", "outcome", "report_version"}) {
				t.Fatalf("report %v (%v), want the envelope alone", m, rerr)
			}
			if o := m["outcome"].(map[string]any); o["status"] != "failed" || o["error"] != "boom" || o["class"] != "fatal" || o["exit_code"] != float64(exitFatal) {
				t.Errorf("outcome %v", o)
			}
		})
	}
}

// TestImportKindUsage: a kind's refusal of its own flags (missing,
// conflicting, malformed) or of its operand's form is a usage error that
// sees the kind's help, written to no report.
func TestImportKindUsage(t *testing.T) {
	captureStderr(t)
	src := csvInventory(t, `"bkt","a","1","2026-11-30T10:00:00.000Z"`)
	seed := filepath.Join(t.TempDir(), "seed")
	if err := dispatch(context.Background(), []string{"import", "s3-inventory", src, "-o", seed, "-q"}, &bytes.Buffer{}); err != nil {
		t.Fatal(err)
	}
	const conflict = "--seed-from: --mode stream does not route by range"
	for _, c := range []struct {
		kind string
		args []string
		want string
	}{
		{"s3-inventory", []string{src, "--mode", "bogus"}, `--mode "bogus"`},
		{"s3-inventory", []string{src, "--mode", "direct"}, `--mode "direct"`},
		{"s3-inventory", []string{src, "--ranges", "4"}, "--ranges"},
		{"s3-inventory", []string{src, "--mode", "stream", "--seed-from", seed}, conflict},
		{"s3-inventory", []string{"s3://inv/manifest.json", "--anonymous", "--s3-profile", "p"}, "--anonymous excludes --s3-profile"},
		{"s3-inventory", []string{src, "--s3-region", "eu-west-1"}, "the --s3-* options are for an s3:// SOURCE"}, // an s3:// SOURCE's option with a local one
		{"s3-inventory", []string{"gs://inv/manifest.json"}, "gs://inv/manifest.json"},
		// An endpoint that refuses: were it read, the import would fail at once, not as a usage error.
		{"s3-inventory", []string{"s3://bad bucket/manifest.json", "--anonymous", "--endpoint-url", "http://127.0.0.1:1"}, "not a bucket name"},
		{"s3-inventory", []string{"s3://inv/manifest.json", "--anonymous", "--endpoint-url", "http://h/?q"}, "--endpoint-url: "},
		{"s3-inventory", []string{src, "--prefix", "a\xff"}, "--prefix: not UTF-8"},
		// Neither is needed to import src, which is in order.
		{"s3-inventory", []string{src, "--duckdb", filepath.Join(src, "none")}, "none not found"},
		{"s3-inventory", []string{src, "--seed-from", filepath.Join(src, "none")}, "none: not a committed dataset"},
		{"s3-metadata", []string{"s3://logs/2026/"}, "want s3://logs alone"},
		{"s3-metadata", []string{"gs://logs"}, "gs://logs"},
		{"s3-metadata", []string{src, "--s3-profile", "p"}, "--s3-profile"},
		{"s3-metadata", []string{src, "--snapshot", "latest"}, `--snapshot "latest"`},
		{"s3-metadata", []string{src, "--mode", "range"}, "--mode"}, // the inventories'
		{"gcs-insights", []string{"bq://my-project.my_insights"}, "--bucket NAME is required"},
		{"gcs-insights", []string{"my-project.my_insights", "--bucket", "logs"}, "want bq://PROJECT.DATASET"},
		{"gcs-insights", []string{"bq://my-project.my_insights", "--bucket", "logs", "--max-bytes-billed", "0"}, "--max-bytes-billed"},
		{"gcs-insights", []string{"bq://my-project.my_insights", "--bucket", "logs", "--mode", "range"}, "--mode"}, // the inventories'
		{"gcs-inventory", []string{"s3://reports/x_manifest.json"}, "want a local path or gs://BUCKET/PATH"},
		{"gcs-inventory", []string{"gs://reports"}, "want gs://BUCKET/PATH"},
		{"gcs-inventory", []string{"x_manifest.json", "--gcs-credentials-file", "f"}, "are for a gs:// MANIFEST"},
		{"gcs-inventory", []string{"x_manifest.json", "--mode", "bogus"}, `--mode "bogus"`},
		{"gcs-inventory", []string{"x_manifest.json", "--mode", "stream", "--seed-from", seed}, conflict},
		{"gcs-inventory", []string{"gs://reports/x_manifest.json", "--all-versions"}, "--all-versions"}, // gcs-insights'
		{"hdfs-fsimage", []string{hdfsImage}, "--hdfs-nameservice NAME is required"},
		{"hdfs-fsimage", []string{hdfsImage, "--hdfs-nameservice", "ns1/data"}, `--hdfs-nameservice "ns1/data"`},
		{"hdfs-fsimage", []string{"hdfs://ns1/", "--hdfs-nameservice", "ns1"}, "want a local path"},
		{"hdfs-fsimage", []string{hdfsImage, "--hdfs-nameservice", "ns1", "--prefix", "data"}, "ends in /"},
		{"hdfs-fsimage", []string{hdfsImage, "--hdfs-nameservice", "ns1", "--work-dir", "s", "--mode", "range"}, "--mode"}, // the inventories'
		{"listing", []string{"l.parquet"}, "--source-uri is required"},
		{"listing", []string{"https://example.org/l.parquet", "--source-uri", "https://example.org/"}, "want a local path"},
		{"listing", []string{"l.parquet", "--source-uri", "example.org"}, "want an address with a scheme"},
		{"listing", []string{"l.parquet", "--source-uri", "https://user:secret@example.org/"}, "without credentials"},
		{"listing", []string{"l.parquet", "--source-uri", "s3://logs/"}, "swath lists this itself"},
		{"listing", []string{"l.parquet", "--source-uri", "https://example.org/", "--mode", "bogus"}, `--mode "bogus"`},
		{"listing", []string{"l.parquet", "--source-uri", "https://example.org/", "--listed-at", "yesterday"}, "want a time such as 2026-01-01"},
		{"listing", []string{"l.parquet", "--source-uri", "https://example.org/", "--listed-at", "9999-12-31T23:59:59-01:00"}, "want a time such as 2026-01-01"},
		{"listing", []string{"l.parquet", "--source-uri", "https://example.org/", "--listed-at", "2026-02-30"}, "2026-02-30 is no such day"},
		{"listing", []string{"l.parquet", "--source-uri", "https://example.org/", "--listed-at", "2h"}, "want a time such as 2026-01-01"}, // the name says no direction: now-2h
		{"listing", []string{"s3:/b/l.parquet", "--source-uri", "https://example.org/"}, "FILE s3:/b/l.parquet is a local path (did you mean s3://b/l.parquet?"},
		{"listing", []string{"l.parquet", "--source-uri", "https://example.org/", "--work-dir", "s3://b/w"}, "--work-dir s3://b/w: want a local path"},
		{"s3-metadata", []string{"s3://tenant:bkt"}, "a bucket of Amazon S3 has no colon"},
	} {
		out := filepath.Join(t.TempDir(), "ds")
		report := filepath.Join(t.TempDir(), "r.json")
		err := dispatch(context.Background(), append([]string{"import", c.kind, "-o", out, "--report", report}, c.args...), &bytes.Buffer{})
		var u usageError
		var see seeHelp
		if !errors.As(err, &u) || !errors.As(err, &see) || see.see() != "See 'swath import "+c.kind+" --help'." || !strings.Contains(err.Error(), c.want) {
			t.Errorf("%s %q: %v, want a usage error saying %q, seeing swath import %s --help", c.kind, c.args, err, c.want, c.kind)
		}
		if _, err := os.Stat(report); !os.IsNotExist(err) {
			t.Errorf("%s %q: a report was written (%v)", c.kind, c.args, err)
		}
		if _, err := os.Stat(out); !os.IsNotExist(err) {
			t.Errorf("%s %q: left %s", c.kind, c.args, out)
		}
	}
}

// TestImportOutputRefused: an -o an import may not write is refused as a
// listing's is: the same words, exit code and outcome.
func TestImportOutputRefused(t *testing.T) {
	captureStderr(t)
	src, out := csvInventory(t, `"bkt","a","1","2026-11-30T10:00:00.000Z"`), t.TempDir()
	if err := os.WriteFile(filepath.Join(out, "mine"), nil, 0o644); err != nil {
		t.Fatal(err)
	}
	for _, more := range [][]string{nil, {"--overwrite"}} {
		var ends []string
		for _, args := range [][]string{{"list", src}, {"import", "s3-inventory", src}} {
			report := filepath.Join(t.TempDir(), "r.json")
			err := dispatch(context.Background(), append(append(args, "-o", out, "--report", report), more...), &bytes.Buffer{})
			var rep struct{ Outcome inventory.Outcome }
			if b, rerr := os.ReadFile(report); rerr != nil || json.Unmarshal(b, &rep) != nil {
				t.Fatalf("%q: the report: %v", args, rerr)
			}
			o := &rep.Outcome
			ends = append(ends, fmt.Sprint(exitCode(t, err), err, o.Status, o.Class, o.ExitCode, o.Error))
		}
		if ends[0] != ends[1] || !strings.HasPrefix(ends[0], "2 ") {
			t.Errorf("%q: a listing ends %s, an import %s", more, ends[0], ends[1])
		}
	}
}

// TestImportOutputName: an -o that names a text file, stdout or a file swath
// does not write is no dataset's: a usage error, that makes nothing. The same
// name ending in / is a directory's, as in swath list.
func TestImportOutputName(t *testing.T) {
	captureStderr(t)
	src := csvInventory(t, `"bkt","a","1","2026-11-30T10:00:00.000Z"`)
	t.Chdir(t.TempDir())
	if err := os.WriteFile("file", nil, 0o644); err != nil {
		t.Fatal(err)
	}
	// Were an address not refused, it would be this server's, with these keys.
	srv := httptest.NewServer(http.NotFoundHandler())
	defer srv.Close()
	t.Setenv("AWS_ACCESS_KEY_ID", "test")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "test")
	run := func(out string) error {
		args := []string{"import", "s3-inventory", src, "-o", out}
		if hasScheme(out) {
			args = append(args, "--output-endpoint-url", srv.URL, "--output-s3-region", "us-east-1")
		}
		return dispatch(context.Background(), args, &bytes.Buffer{})
	}
	for _, out := range []string{"-", "out.tsv", "out.JSONL", "out.tsv.gz", "out.tsv.lz4", "out.csv", "x.parquet", "s3:/bkt/x", "file", "s3://bkt/x.parquet"} {
		err := run(out)
		var u usageError
		if !errors.As(err, &u) || !strings.HasPrefix(err.Error(), "-o "+out) || !strings.Contains(err.Error(), "dataset") {
			t.Errorf("-o %s: %v, want a usage error that says a dataset is written", out, err)
		}
	}
	if left, err := os.ReadDir("."); err != nil || len(left) != 1 {
		t.Errorf("left %v (%v)", left, err)
	}
	for _, out := range []string{"out.tsv/", "x.parquet/", "v1.2"} {
		if err := run(out); err != nil || !dataset.Committed(out) {
			t.Errorf("-o %s: %v, want a dataset there", out, err)
		}
	}
}

// TestImportRetry: an import that fails, on a row or once its parts are in
// place, leaves an output the corrected command can write, one holding an
// interrupted import that --overwrite was replacing included, and that show
// calls no run.
func TestImportRetry(t *testing.T) {
	captureStderr(t)
	const row = `"bkt","a","1","2026-11-30T10:00:00.000Z"`
	good, bad := csvInventory(t, row), csvInventory(t, row, `"bkt","b","-1","2026-11-30T10:00:00.000Z"`)
	for name, c := range map[string]struct {
		src   string
		point string // the fault it fails at
		prior bool   // an interrupted import is there
	}{
		"a bad row":                              {src: bad},
		"the parts in place":                     {src: good, point: "published"},
		"a bad row, in place of an interruption": {src: bad, prior: true},
	} {
		t.Run(name, func(t *testing.T) {
			out := filepath.Join(t.TempDir(), "ds")
			args := []string{"import", "s3-inventory", c.src, "-o", out}
			if c.prior {
				interruptedImport(t, good, out)
				args = append(args, "--overwrite")
			}
			reached := false
			restore := faults.Set(func(p string) error {
				if reached = reached || p == c.point; p == c.point {
					return errors.New("boom")
				}
				return nil
			})
			err := dispatch(context.Background(), args, &bytes.Buffer{})
			restore()
			if err == nil || reached != (c.point != "") {
				t.Fatalf("%v (reached %q: %t), want it to fail", err, c.point, reached)
			}
			if err := show([]string{out}, io.Discard); err == nil || !strings.HasSuffix(err.Error(), "holds neither a dataset nor an interrupted run") {
				t.Errorf("show: %v, want no run", err)
			}
			if err := dispatch(context.Background(), []string{"import", "s3-inventory", good, "-o", out}, &bytes.Buffer{}); err != nil {
				t.Errorf("the corrected command: %v", err)
			}
		})
	}
}

// TestShowRunning: swath show does not call a listing that still runs
// interrupted, nor say to resume it, before a part is saved, after one, and
// beside the dataset it replaces.
func TestShowRunning(t *testing.T) {
	captureStderr(t)
	s3test.NoCredentials(t)
	srv := httptest.NewServer(s3test.Handler(s3test.Backend(t, s3test.Keys(3000, 11))))
	t.Cleanup(srv.Close)
	out := filepath.Join(t.TempDir(), "ds")
	args := []string{"s3://bkt/", "--endpoint-url", srv.URL, "--s3-region", "us-east-1", "--anonymous", "-o", out, "--part-size", "4KiB", "--part-interval", "0", "--no-progress"}
	for _, c := range []struct {
		flags []string
		want  string
	}{
		{nil, out + ": a run is writing it now\n"},
		{[]string{"--overwrite"}, "a run that replaces it (--overwrite) is writing now; this dataset stays until it commits\n"},
	} {
		var shown bytes.Buffer
		showed := errors.New("not shown")
		restore := faults.Set(func(p string) error {
			if p == "published" && shown.Len() == 0 {
				showed = show([]string{out}, &shown)
			}
			return nil
		})
		err := run(context.Background(), append(slices.Clone(args), c.flags...), io.Discard, false)
		restore()
		if err != nil {
			t.Fatal(err)
		}
		if s := shown.String(); showed != nil || !strings.Contains(s, c.want) || strings.Contains(s, "interrupted") || strings.Contains(s, "swath resume") {
			t.Errorf("%v: %v:\n%s\nwant %q", c.flags, showed, s, c.want)
		}
	}
}

// TestShowRunningImport: swath show does not call an import that still runs
// interrupted, nor say to start it over.
func TestShowRunningImport(t *testing.T) {
	captureStderr(t)
	out := filepath.Join(t.TempDir(), "ds")
	var shown bytes.Buffer
	showed := errors.New("not shown")
	defer faults.Set(func(p string) error {
		if p == "published" {
			showed = show([]string{out}, &shown)
		}
		return nil
	})()
	src := csvInventory(t, `"bkt","a","1","2026-11-30T10:00:00.000Z"`)
	if err := dispatch(context.Background(), []string{"import", "s3-inventory", src, "-o", out}, &bytes.Buffer{}); err != nil {
		t.Fatal(err)
	}
	if want := out + ": an import is running\n"; showed != nil || shown.String() != want {
		t.Errorf("%q (%v), want %q", shown.String(), showed, want)
	}
}

// interruptedImport leaves at out what an import of src killed with its parts
// in place does.
func interruptedImport(t *testing.T, src, out string) {
	t.Helper()
	at := filepath.Join(t.TempDir(), "ds")
	copied := errors.New("not copied")
	restore := faults.Set(func(p string) error {
		if p == "published" {
			// The lock is held, and Windows lets no one read it then.
			ws := filepath.Join(out, dataset.Workspace)
			copied = errors.Join(os.CopyFS(filepath.Join(out, dataset.DataDir), os.DirFS(filepath.Join(at, dataset.DataDir))),
				os.CopyFS(filepath.Join(ws, dataset.PartsDir), os.DirFS(filepath.Join(at, dataset.Workspace, dataset.PartsDir))),
				os.WriteFile(filepath.Join(ws, dataset.LockName), nil, 0o644))
		}
		return nil
	})
	defer restore()
	if err := errors.Join(dispatch(context.Background(), []string{"import", "s3-inventory", src, "-o", at}, &bytes.Buffer{}), copied); err != nil {
		t.Fatal(err)
	}
}

// TestShowInterruptedImport: swath show calls what a killed import leaves an
// import's, and says what starts it over, which does; without --overwrite an
// import names what is in its way.
func TestShowInterruptedImport(t *testing.T) {
	captureStderr(t)
	src, out := csvInventory(t, `"bkt","a","1","2026-11-30T10:00:00.000Z"`), filepath.Join(t.TempDir(), "ds")
	interruptedImport(t, src, out)
	var shown bytes.Buffer
	if err := show([]string{out}, &shown); err != nil {
		t.Fatal(err)
	}
	if want := out + ": interrupted import, not resumable\n" +
		"  stopped   not recorded (a killed import records nothing)\n" +
		"  resume    none: an import starts over\n" +
		"  next      swath import KIND SOURCE -o " + shellOperand(out) + " --overwrite imports it again from the start\n"; shown.String() != want {
		t.Errorf("%s\nwant\n%s", shown.String(), want)
	}
	args := []string{"import", "s3-inventory", src, "-o", out}
	if err := dispatch(context.Background(), args, &bytes.Buffer{}); exitCode(t, err) != exitUsage || !strings.Contains(err.Error(), "it holds an interrupted import (use --overwrite") {
		t.Errorf("import into it: %v", err)
	}
	if err := dispatch(context.Background(), append(args, "--overwrite"), &bytes.Buffer{}); err != nil || !dataset.Committed(out) {
		t.Errorf("--overwrite: %v", err)
	}
}

// TestImportNoSource: every kind words a local operand that is not there
// alike.
func TestImportNoSource(t *testing.T) {
	captureStderr(t)
	missing := filepath.Join(t.TempDir(), "none")
	for kind, more := range map[string][]string{"s3-inventory": nil, "s3-metadata": nil, "gcs-inventory": nil,
		"hdfs-fsimage": {"--hdfs-nameservice", "ns"}, "listing": {"--source-uri", "https://example.org/"}} {
		i := slices.IndexFunc(importKinds, func(k importer.Kind) bool { return k.Name == kind })
		err := dispatch(context.Background(), append([]string{"import", kind, missing, "-o", filepath.Join(t.TempDir(), "ds")}, more...), &bytes.Buffer{})
		// The rest is the system's words, without the call that failed.
		if want := importKinds[i].Help.Operand + " " + missing + ": "; !errors.Is(err, os.ErrNotExist) || !strings.HasPrefix(err.Error(), want) || strings.Count(err.Error(), missing) != 1 {
			t.Errorf("%s: %v, want %q and why", kind, err, want)
		}
	}
}

// TestImportNoteEvent: what a kind adds to the closing lines is an event
// when there are none.
func TestImportNoteEvent(t *testing.T) {
	stderr := captureStderr(t)
	args := append([]string{"import", "gcs-insights", "-o", filepath.Join(t.TempDir(), "ds"), "--log-format", "json"}, insightsArgs(insightsServer(t, "a"))...)
	if err := dispatch(context.Background(), args, &bytes.Buffer{}); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(stderr.String(), `"event":"progress"`) || !strings.Contains(stderr.String(), ` billed"}`) {
		t.Errorf("stderr %s", stderr)
	}
}

// TestImportEvents: an import's start and outcome events are a listing's.
func TestImportEvents(t *testing.T) {
	stderr := captureStderr(t)
	src, out := csvInventory(t, `"bkt","a","1","2026-11-30T10:00:00.000Z"`), filepath.Join(t.TempDir(), "ds")
	conclude(dispatch(context.Background(), []string{"import", "s3-inventory", src, "-o", out, "-v", "--log-format", "json"}, &bytes.Buffer{}))
	var events []map[string]any
	for l := range strings.Lines(stderr.String()) {
		var e map[string]any
		if err := json.Unmarshal([]byte(l), &e); err != nil {
			t.Fatalf("%q: %v", l, err)
		}
		events = append(events, e)
	}
	if len(events) != 2 {
		t.Fatalf("events %v", events)
	}
	for i, want := range []map[string]any{
		{"event": "start", "msg": "importing " + src + " to " + out, "source": src, "mode": "dataset", "destination": out},
		{"event": "outcome", "msg": "ok", "class": "ok", "exit_code": 0.0, "status": "committed", "complete": true, "stop_reason": "end_of_scope"},
	} {
		for k, v := range want {
			if events[i][k] != v {
				t.Errorf("%s: %s is %v, want %v", want["event"], k, events[i][k], v)
			}
		}
		if id := events[i]["attempt_id"]; id == nil || id != events[0]["attempt_id"] {
			t.Errorf("%s: attempt %v", want["event"], id)
		}
	}
}

// helpSections are a help's flag groups: each heading and the long flags
// under it, in order.
func helpSections(help string) (titles []string, flags map[string][]string) {
	flags = map[string][]string{}
	title := ""
	for _, l := range strings.Split(help, "\n") {
		if l != "" && !strings.HasPrefix(l, " ") && strings.HasSuffix(l, ":") {
			title = strings.TrimSuffix(l, ":")
			titles = append(titles, title)
			continue
		}
		flags[title] = append(flags[title], helpFlags(l)...)
	}
	return titles, flags
}

// TestImportHelpGroups: Output holds what swath list's does of an import's
// flags, and --prefix; a kind's own flags (but its tuning) follow in a group
// of its own, then Performance and Reporting.
func TestImportHelpGroups(t *testing.T) {
	check := func(args []string, own string) {
		t.Helper()
		var b bytes.Buffer
		if err := dispatch(context.Background(), args, &b); !errors.Is(err, pflag.ErrHelp) {
			t.Fatalf("%q: %v", args, err)
		}
		got, flags := helpSections(b.String())
		got = slices.DeleteFunc(got, func(s string) bool { return s == "Examples" || s == "Kinds" })
		want := []string{"Output", "Performance", "Reporting"}
		if own != "" {
			want = slices.Insert(want, 1, own)
		}
		if !slices.Equal(got, want) {
			t.Errorf("%q: groups %q, want %q", args, got, want)
		}
		if f := flags["Output"]; !slices.Equal(f, []string{"output", "overwrite", "prefix", "work-dir",
			"output-gcs-credentials-file", "output-s3-region", "output-s3-profile", "output-azure-sas-token", "output-endpoint-url"}) {
			t.Errorf("%q: Output holds %q", args, f)
		}
	}
	check([]string{"import", "--help"}, "")
	for _, k := range importKinds {
		check([]string{"import", k.Name, "--help"}, k.Help.Group)
	}
}

// TestImportRanges: the report counts the range mode's key ranges as
// range.ranges, one more than its splitters; no member says buckets for
// them.
func TestImportRanges(t *testing.T) {
	bin := importertest.DuckDB(t)
	captureStderr(t)
	var lines []string
	for _, k := range []string{"d", "a", "c", "b", "f", "e"} {
		lines = append(lines, `"bkt","`+k+`","1","2026-11-30T10:00:00.000Z"`)
	}
	src := csvInventory(t, lines...)
	var stdout bytes.Buffer
	err := dispatch(context.Background(), []string{"import", "s3-inventory", src, "-o", filepath.Join(t.TempDir(), "ds"), "-q", "--duckdb", bin,
		"--mode", "range", "--report", "-"}, &stdout)
	if err != nil {
		t.Fatal(err)
	}
	var rep struct {
		Range map[string]any `json:"range"`
	}
	if err := json.Unmarshal(stdout.Bytes(), &rep); err != nil {
		t.Fatal(err)
	}
	splitters, _ := rep.Range["splitters"].(float64)
	if _, ok := rep.Range["buckets"]; ok || splitters == 0 || rep.Range["ranges"] != splitters+1 {
		t.Fatalf("range %v, want its splitters' ranges", rep.Range)
	}
}

// TestImportS3Profile: --s3-profile names the shared config profile an
// s3:// SOURCE is read with: its credentials, and its region.
func TestImportS3Profile(t *testing.T) {
	captureStderr(t)
	dir := t.TempDir()
	cfg := filepath.Join(dir, "config")
	if err := os.WriteFile(cfg, []byte("[profile inv]\naws_access_key_id = PROFILEKEY\naws_secret_access_key = secret\nregion = eu-west-3\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("AWS_CONFIG_FILE", cfg)
	t.Setenv("AWS_SHARED_CREDENTIALS_FILE", filepath.Join(dir, "none"))
	t.Setenv("AWS_ACCESS_KEY_ID", "ENVKEY")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "envsecret")
	t.Setenv("AWS_PROFILE", "")
	t.Setenv("AWS_REGION", "")
	t.Setenv("AWS_DEFAULT_REGION", "")
	local := csvInventory(t, `"bkt","a","1","2026-11-30T10:00:00.000Z"`)
	inv := s3fake.New("inv")
	for name, key := range map[string]string{"manifest.json": "cfg/manifest.json", "data/f.csv.gz": "inv/data/f.csv.gz"} {
		b, err := os.ReadFile(filepath.Join(local, name))
		if err != nil {
			t.Fatal(err)
		}
		inv.Put(key, b)
	}
	var mu sync.Mutex
	var auth []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		auth = append(auth, r.Header.Get("Authorization"))
		mu.Unlock()
		inv.ServeHTTP(w, r)
	}))
	defer srv.Close()
	out := filepath.Join(t.TempDir(), "ds")
	if err := dispatch(context.Background(), []string{"import", "s3-inventory", "s3://inv/cfg/manifest.json", "--endpoint-url", srv.URL, "--s3-profile", "inv", "-o", out, "-q"}, io.Discard); err != nil {
		t.Fatal(err)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(auth) == 0 {
		t.Fatal("no request")
	}
	for _, a := range auth {
		if !strings.Contains(a, "Credential=PROFILEKEY/") || !strings.Contains(a, "/eu-west-3/s3/") {
			t.Errorf("a request signed %q, want the profile's key and region", a)
		}
	}
}

// TestImportReportEnvelope: each kind's report, as a failed run returns
// it, marshals inside the Envelope as an object with exactly one "kind",
// the kind's Name.
func TestImportReportEnvelope(t *testing.T) {
	for _, k := range importKinds {
		f := pflag.NewFlagSet(k.Name, pflag.ContinueOnError)
		run := kindFlags(f, &importer.Common{}, k)
		c := importer.Common{Destination: importer.Destination{Out: filepath.Join(t.TempDir(), "ds")}}
		rep, err := run(context.Background(), filepath.Join(t.TempDir(), "missing"), c)
		if err == nil || rep == nil {
			t.Fatalf("%s: report %v, error %v: want a failed run's report", k.Name, rep, err)
		}
		b, err := json.Marshal(importer.Envelope{Kind: k.Name, Report: rep})
		if err != nil {
			t.Fatalf("%s: %v", k.Name, err)
		}
		dec := json.NewDecoder(bytes.NewReader(b))
		if tok, err := dec.Token(); err != nil || tok != json.Delim('{') {
			t.Fatalf("%s: %s is not an object", k.Name, b)
		}
		var kinds []any
		for dec.More() {
			name, err := dec.Token()
			if err != nil {
				t.Fatal(err)
			}
			var v any
			if err := dec.Decode(&v); err != nil {
				t.Fatal(err)
			}
			if name == "kind" {
				kinds = append(kinds, v)
			}
		}
		if len(kinds) != 1 || kinds[0] != k.Name {
			t.Errorf("%s: kind members %v in %s, want one, %q", k.Name, kinds, b, k.Name)
		}
	}
}
