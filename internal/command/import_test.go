// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package command

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/spf13/pflag"

	"github.com/varveio/swath/internal/dataset"
	"github.com/varveio/swath/internal/importer"
	"github.com/varveio/swath/internal/importer/gcsinsights/bigquerytest"
	"github.com/varveio/swath/internal/importer/gcsinventory/inventorytest"
	"github.com/varveio/swath/internal/importer/importertest"
	"github.com/varveio/swath/reader"
)

// csvInventory writes a one-file CSV S3 Inventory report of lines into a
// new directory and returns it.
func csvInventory(t *testing.T, lines ...string) string {
	t.Helper()
	dir := t.TempDir()
	if err := os.MkdirAll(filepath.Join(dir, "data"), 0o755); err != nil {
		t.Fatal(err)
	}
	var b bytes.Buffer
	zw := gzip.NewWriter(&b)
	zw.Write([]byte(strings.Join(lines, "\n") + "\n"))
	if err := zw.Close(); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "data", "f.csv.gz"), b.Bytes(), 0o644); err != nil {
		t.Fatal(err)
	}
	m, _ := json.Marshal(map[string]any{"sourceBucket": "bkt", "fileFormat": "CSV", "fileSchema": "Bucket, Key, Size, LastModifiedDate",
		"files": []map[string]any{{"key": "inv/data/f.csv.gz", "size": b.Len()}}})
	if err := os.WriteFile(filepath.Join(dir, "manifest.json"), m, 0o644); err != nil {
		t.Fatal(err)
	}
	return dir
}

// TestImportCommand: swath import writes the dataset and its report, and
// refuses a malformed command line as a usage error.
func TestImportCommand(t *testing.T) {
	stderr := captureStderr(t)
	src := csvInventory(t, `"bkt","a%2Bb","1","2026-11-30T10:00:00.000Z"`, `"bkt","c","2","2026-11-30T10:00:00.000Z"`)
	out := filepath.Join(t.TempDir(), "ds")
	var stdout bytes.Buffer
	if err := dispatch(context.Background(), []string{"import", "s3-inventory", src, "-o", out, "--report", "-"}, &stdout); err != nil {
		t.Fatalf("import: %v\n%s", err, stderr)
	}
	var rep struct {
		Kind     string `json:"kind"`
		Rows     int64  `json:"rows"`
		ModeUsed string `json:"mode_used"`
		SchemaID string `json:"schema_id"`
	}
	if err := json.Unmarshal(stdout.Bytes(), &rep); err != nil {
		t.Fatalf("report: %v\n%s", err, stdout.String())
	}
	if rep.Kind != "s3-inventory" || rep.Rows != 2 || rep.ModeUsed != "stream" || rep.SchemaID != "swath/s3-objects/v1" || !dataset.Committed(out) {
		t.Fatalf("report %+v", rep)
	}
	if lines := strings.Split(stderr.String(), "\n"); len(lines) != 3 || !strings.HasPrefix(lines[0], "  complete: 2 objects, 3 B in ") ||
		!strings.Contains(lines[0], "s → "+out+" (1 part, ") || lines[1] != "  from an S3 Inventory report" {
		t.Fatalf("stderr: %s", stderr)
	}
	for _, args := range [][]string{
		{"import", "s3-inventory", src},                                               // no -o
		{"import", "s3-inventory", "-o", out},                                         // no SOURCE
		{"import", "s3-inventory", src, src, "-o", out},                               // two SOURCEs
		{"import", "s3-inventory", src, "-o", out, "--bogus"},                         // an unknown flag
		{"import", "s3-inventory", src, "-o", out, "--output-s3-region", "eu-west-1"}, // a bucket's option with a local -o
	} {
		var u usageError
		if err := dispatch(context.Background(), args, &bytes.Buffer{}); !errors.As(err, &u) {
			t.Errorf("%q: %v, want a usage error", args, err)
		}
	}
	// A dataset in -o is replaced only with --overwrite.
	if err := dispatch(context.Background(), []string{"import", "s3-inventory", src, "-o", out}, &bytes.Buffer{}); err == nil {
		t.Fatal("an import over a dataset without --overwrite")
	}
	if err := dispatch(context.Background(), []string{"import", "s3-inventory", src, "-o", out, "--overwrite", "-q"}, &bytes.Buffer{}); err != nil {
		t.Fatalf("--overwrite: %v", err)
	}
}

// TestOverwriteOtherSchema: neither an import nor a listing replaces the
// other's dataset with --overwrite: they are of different schemas.
func TestOverwriteOtherSchema(t *testing.T) {
	captureStderr(t)
	inventory, tree := csvInventory(t, `"bkt","a","1","2026-11-30T10:00:00.000Z"`), t.TempDir()
	if err := os.WriteFile(filepath.Join(tree, "f"), nil, 0o644); err != nil {
		t.Fatal(err)
	}
	imported := []string{"import", "s3-inventory", inventory, "-q"}
	listed := []string{"list", tree, "--no-stats"}
	for _, c := range []struct{ first, then []string }{{listed, imported}, {imported, listed}} {
		out := filepath.Join(t.TempDir(), "ds")
		if err := dispatch(t.Context(), append(slices.Clone(c.first), "-o", out), &bytes.Buffer{}); err != nil {
			t.Fatal(err)
		}
		before, err := os.ReadFile(filepath.Join(out, dataset.ManifestName))
		if err != nil {
			t.Fatal(err)
		}
		err = dispatch(t.Context(), append(slices.Clone(c.then), "-o", out, "--overwrite"), &bytes.Buffer{})
		if !errors.Is(err, dataset.ErrNotDataset) || !strings.Contains(err.Error(), string(reader.LocalV1)) || !strings.Contains(err.Error(), string(reader.S3ObjectsV1)) {
			t.Errorf("swath %s over a dataset of swath %s: %v, want it refused, naming both schemas", c.then[0], c.first[0], err)
		}
		// --overwrite was given: it is not the way out.
		if code, msg := exitCode(t, err), err.Error(); code != exitUsage || !strings.HasPrefix(msg, "-o: "+out+": ") || !strings.HasSuffix(msg, "; write to a new directory") {
			t.Errorf("swath %s over a dataset of swath %s: exit %d, %s", c.then[0], c.first[0], code, msg)
		}
		if after, err := os.ReadFile(filepath.Join(out, dataset.ManifestName)); err != nil || !bytes.Equal(before, after) {
			t.Errorf("swath %s changed the dataset of swath %s (%v)", c.then[0], c.first[0], err)
		}
	}
}

// TestImportReportSidePath: --report is checked as swath list's is, before
// the import runs: never a file of the local output (the manifest, the
// cut file, inside data/, the directory itself), nor inside another
// dataset, nor a name whose directory does not exist. Stdout, a name
// outside, and an ordinary name directly in the output are written.
func TestImportReportSidePath(t *testing.T) {
	captureStderr(t)
	src := csvInventory(t, `"bkt","a","1","2026-11-30T10:00:00.000Z"`)
	base := t.TempDir()
	out, other := filepath.Join(base, "ds"), filepath.Join(base, "other")
	for _, o := range []string{out, other} {
		if err := dispatch(context.Background(), []string{"import", "s3-inventory", src, "-o", o, "-q"}, &bytes.Buffer{}); err != nil {
			t.Fatal(err)
		}
	}
	manifest := filepath.Join(out, dataset.ManifestName)
	committed, err := os.ReadFile(manifest)
	if err != nil {
		t.Fatal(err)
	}
	for _, report := range []string{
		manifest,
		filepath.Join(out, dataset.CutsName),
		filepath.Join(out, "data", "r.json"),
		out,
		filepath.Join(other, "r.json"),
		filepath.Join(other, dataset.ManifestName),
		filepath.Join(base, "missing", "r.json"),
	} {
		var u usageError
		err := dispatch(context.Background(), []string{"import", "s3-inventory", src, "-o", out, "--overwrite", "-q", "--report", report}, &bytes.Buffer{})
		if !errors.As(err, &u) || !strings.Contains(err.Error(), "--report") {
			t.Errorf("--report %s: %v, want a usage error", report, err)
		}
	}
	if b, err := os.ReadFile(manifest); err != nil || !bytes.Equal(b, committed) {
		t.Fatalf("a refused --report changed the dataset: %v\n%s", err, b)
	}
	if _, err := os.Stat(filepath.Join(other, "r.json")); !os.IsNotExist(err) {
		t.Fatalf("a report was written inside another dataset: %v", err)
	}
	// Nor the local SOURCE, nor an existing file inside a SOURCE directory.
	inv := filepath.Join(src, "manifest.json")
	original, err := os.ReadFile(inv)
	if err != nil {
		t.Fatal(err)
	}
	for _, c := range []struct{ source, report string }{{src, inv}, {src, filepath.Join(src, "data", "f.csv.gz")}, {inv, inv}} {
		var u usageError
		err := dispatch(context.Background(), []string{"import", "s3-inventory", c.source, "-o", out, "--overwrite", "-q", "--report", c.report}, &bytes.Buffer{})
		if !errors.As(err, &u) || !strings.Contains(err.Error(), "local source") {
			t.Errorf("SOURCE %s, --report %s: %v, want a usage error", c.source, c.report, err)
		}
	}
	if b, err := os.ReadFile(inv); err != nil || !bytes.Equal(b, original) {
		t.Fatalf("a refused --report changed the inventory: %v\n%s", err, b)
	}
	for _, report := range []string{"-", filepath.Join(base, "r.json"), filepath.Join(out, "r.json"), filepath.Join(src, "r.json")} {
		var stdout bytes.Buffer
		if err := dispatch(context.Background(), []string{"import", "s3-inventory", src, "-o", out, "--overwrite", "-q", "--report", report}, &stdout); err != nil {
			t.Fatalf("--report %s: %v", report, err)
		}
		b := stdout.Bytes()
		if report != "-" {
			b, _ = os.ReadFile(report)
		}
		if !strings.Contains(string(b), `"schema_id"`) {
			t.Fatalf("--report %s: %s", report, b)
		}
	}
}

// TestImportReportInputs: --report is refused where it would replace a file an
// import reads that SOURCE does not name or hold, and the file is left as it
// was, with nothing at OUT. The import may fail before it knows the file.
func TestImportReportInputs(t *testing.T) {
	captureStderr(t)
	link := func(t *testing.T, file, name string) {
		t.Helper()
		if err := os.Symlink(file, name); err != nil {
			t.Skip(err)
		}
	}
	const line = `"bkt","a","1","2026-11-30T10:00:00.000Z"`
	for name, input := range map[string]func(t *testing.T) (report string, args []string){
		"s3-inventory, a file beside the SOURCE directory": func(t *testing.T) (string, []string) {
			dir := csvInventory(t, line)
			src := filepath.Join(dir, "2026-12-01T01-00Z")
			manifest, err := os.ReadFile(filepath.Join(dir, "manifest.json"))
			// Its first file is not there, so the import would fail.
			manifest = bytes.Replace(manifest, []byte(`"files":[`), []byte(`"files":[{"key":"inv/data/gone.csv.gz","size":1},`), 1)
			if err = errors.Join(err, os.Mkdir(src, 0o755), os.WriteFile(filepath.Join(src, "manifest.json"), manifest, 0o644)); err != nil {
				t.Fatal(err)
			}
			return filepath.Join(dir, "data", "f.csv.gz"), []string{"s3-inventory", src}
		},
		"s3-inventory, a file that is a link": func(t *testing.T) (string, []string) {
			dir := csvInventory(t, line)
			file, moved := filepath.Join(dir, "data", "f.csv.gz"), filepath.Join(t.TempDir(), "f")
			if err := os.Rename(file, moved); err != nil {
				t.Fatal(err)
			}
			link(t, moved, file)
			return file, []string{"s3-inventory", filepath.Join(dir, "manifest.json")}
		},
		"gcs-inventory": func(t *testing.T) (string, []string) {
			manifest := inventorytest.Local(t, gcsInventory(t, "a", "b"))
			shards, err := filepath.Glob(filepath.Join(filepath.Dir(manifest), "*.parquet"))
			if err != nil || len(shards) != 2 {
				t.Fatal(shards, err)
			}
			return shards[1], []string{"gcs-inventory", manifest}
		},
		"gcs-inventory, named with a slash at its end": func(t *testing.T) (string, []string) {
			manifest := inventorytest.Local(t, gcsInventory(t, "a"))
			shards, err := filepath.Glob(filepath.Join(filepath.Dir(manifest), "*.parquet"))
			if err != nil || len(shards) == 0 {
				t.Fatal(shards, err)
			}
			return shards[0] + "/", []string{"gcs-inventory", manifest}
		},
		"s3-inventory, the file of a manifest that is a link in SOURCE": func(t *testing.T) (string, []string) {
			src, manifest := t.TempDir(), filepath.Join(t.TempDir(), "m") // and is no manifest
			if err := os.WriteFile(manifest, []byte("{"), 0o644); err != nil {
				t.Fatal(err)
			}
			link(t, manifest, filepath.Join(src, "manifest.json"))
			return manifest, []string{"s3-inventory", src}
		},
		"listing, a link's file": func(t *testing.T) (string, []string) {
			src, file := t.TempDir(), listingFile(t, filepath.Join(t.TempDir(), "l"))
			link(t, file, filepath.Join(src, "l.parquet"))
			return file, []string{"listing", src, "--source-uri", "https://example.org/pub/"}
		},
		"hdfs-fsimage, the VERSION file": func(t *testing.T) (string, []string) {
			b, err := os.ReadFile(filepath.Join(filepath.Dir(hdfsImage), "VERSION"))
			version := filepath.Join(t.TempDir(), "VERSION")
			if err = errors.Join(err, os.WriteFile(version, b, 0o644)); err != nil {
				t.Fatal(err)
			}
			return version, []string{"hdfs-fsimage", hdfsImage, "--hdfs-nameservice", "ns", "--hdfs-version-file", version}
		},
		"hdfs-fsimage, the VERSION file above a link's directory": func(t *testing.T) (string, []string) {
			b, err := os.ReadFile(filepath.Join(filepath.Dir(hdfsImage), "VERSION"))
			dir, name := t.TempDir(), filepath.Join(t.TempDir(), "link")
			version := filepath.Join(dir, "VERSION")
			if err = errors.Join(err, os.WriteFile(version, b, 0o644), os.Mkdir(filepath.Join(dir, "current"), 0o755)); err != nil {
				t.Fatal(err)
			}
			link(t, filepath.Join(dir, "current"), name)
			given := name + string(filepath.Separator) + ".." + string(filepath.Separator) + "VERSION"
			if _, err := os.Stat(given); err != nil {
				t.Skip("the system takes the .. from the link's name:", err)
			}
			return version, []string{"hdfs-fsimage", hdfsImage, "--hdfs-nameservice", "ns", "--hdfs-version-file", given}
		},
	} {
		t.Run(name, func(t *testing.T) {
			report, args := input(t)
			file := strings.TrimSuffix(report, "/")
			before, err := os.ReadFile(file)
			if err != nil {
				t.Fatal(err)
			}
			out := filepath.Join(t.TempDir(), "ds")
			err = dispatch(context.Background(), slices.Concat([]string{"import"}, args, []string{"-o", out, "-q", "--report", report}), &bytes.Buffer{})
			var u usageError
			if !errors.As(err, &u) || !strings.Contains(err.Error(), "--report "+report+": is the local source") {
				t.Errorf("%v, want a usage error", err)
			}
			if after, err := os.ReadFile(file); err != nil || !bytes.Equal(after, before) {
				t.Errorf("the file was replaced (%v): %.200s", err, after)
			}
			if _, err := os.Stat(out); !os.IsNotExist(err) {
				t.Errorf("left %s (%v)", out, err)
			}
		})
	}
}

// TestImportReportRemoteSource: the files of a local directory whose name reads
// as a URI are not those of the report in the bucket.
func TestImportReportRemoteSource(t *testing.T) {
	captureStderr(t)
	for _, c := range []struct {
		kind, source string
		report       func(t *testing.T) string // a directory with a report, its manifest "manifest.json"
	}{
		{"s3-inventory", "s3://b/manifest.json", func(t *testing.T) string {
			return csvInventory(t, `"bkt","a","1","2026-11-30T10:00:00.000Z"`)
		}},
		{"gcs-inventory", "gs://b/manifest.json", func(t *testing.T) string {
			manifest := inventorytest.Local(t, gcsInventory(t, "a"))
			dir := filepath.Dir(manifest)
			if err := os.Rename(manifest, filepath.Join(dir, "manifest.json")); err != nil {
				t.Fatal(err)
			}
			return dir
		}},
	} {
		t.Run(c.kind, func(t *testing.T) {
			report := c.report(t)
			t.Chdir(t.TempDir())
			dir := filepath.FromSlash(strings.TrimSuffix(c.source, "/manifest.json"))
			if err := os.MkdirAll(filepath.Dir(dir), 0o755); err != nil {
				t.Skip(err)
			}
			if err := os.CopyFS(dir, os.DirFS(report)); err != nil {
				t.Fatal(err)
			}
			var files []string
			for _, pattern := range []string{"*.parquet", filepath.Join("data", "*")} {
				m, _ := filepath.Glob(filepath.Join(dir, pattern))
				files = append(files, m...)
			}
			if len(files) == 0 {
				t.Fatal("no file")
			}
			err := dispatch(context.Background(), []string{"import", c.kind, c.source, "-o", "ds", "--report", "." + string(filepath.Separator) + files[0], "--mode", "bogus"}, &bytes.Buffer{})
			if err == nil || !strings.Contains(err.Error(), `--mode "bogus"`) {
				t.Errorf("%v, want --mode refused alone", err)
			}
		})
	}
}

// TestImportRedacted: credentials in SOURCE, a form the kind refuses as a
// usage error, reach neither the error nor stderr, and no report is
// written (s3inventory's TestRedacted checks the report Run returns).
func TestImportRedacted(t *testing.T) {
	stderr := captureStderr(t)
	report := filepath.Join(t.TempDir(), "r.json")
	err := dispatch(context.Background(), []string{"import", "s3-inventory", "s3://user:secret@bucket/manifest.json", "-o", filepath.Join(t.TempDir(), "ds"), "--report", report}, &bytes.Buffer{})
	var u usageError
	if !errors.As(err, &u) {
		t.Fatalf("%v, want a usage error", err)
	}
	if strings.Contains(err.Error(), "secret") || strings.Contains(stderr.String(), "secret") {
		t.Fatalf("a credential is shown:\nerror: %v\nstderr: %s", err, stderr)
	}
	if _, err := os.Stat(report); !os.IsNotExist(err) {
		t.Fatalf("a report was written (%v)", err)
	}
}

// kindNames are the kinds' command words, in their help's order.
func kindNames() []string {
	var names []string
	for _, k := range importKinds {
		names = append(names, k.Name)
	}
	return names
}

// TestImportKindRequired: swath import takes its kind first, as a word of
// its own. None, an unknown word, a flag in its place and the form
// without a kind (swath import SOURCE) are usage errors that name the
// kinds, and never import: a SOURCE given as the kind is shown redacted.
func TestImportKindRequired(t *testing.T) {
	captureStderr(t)
	src := csvInventory(t, `"bkt","a","1","2026-11-30T10:00:00.000Z"`)
	out := filepath.Join(t.TempDir(), "ds")
	names := kindNames()
	last := len(names) - 1
	kinds := strings.Join(names[:last], ", ") + " or " + names[last]
	for _, c := range []struct {
		args []string
		want string
	}{
		{[]string{"import"}, "swath import takes a kind: " + kinds},
		{[]string{"import", "-o", out, "s3-inventory", src}, "swath import takes a kind: " + kinds},
		{[]string{"import", "s3_inventory", src, "-o", out}, `unknown kind "s3_inventory": swath import takes ` + kinds},
		{[]string{"import", src, "-o", out}, fmt.Sprintf("unknown kind %q: swath import takes %s", src, kinds)},
		{[]string{"import", "s3://user:secret@bkt/manifest.json", "-o", out}, "swath import takes " + kinds},
	} {
		err := dispatch(context.Background(), c.args, &bytes.Buffer{})
		var u usageError
		var see seeHelp
		if !errors.As(err, &u) || !errors.As(err, &see) || see.cmd != "import" || !strings.Contains(err.Error(), c.want) {
			t.Errorf("%q: %v, want a usage error saying %q, seeing swath import --help", c.args, err, c.want)
		}
		if err != nil && strings.Contains(err.Error(), "secret") {
			t.Errorf("%q: a credential is shown: %v", c.args, err)
		}
		if _, err := os.Stat(out); !os.IsNotExist(err) {
			t.Fatalf("%q: imported into %s", c.args, out)
		}
	}
}

// TestImportWrongKindFlag: a kind takes the shared flags and its own, so
// another kind's flag is an unknown flag, refused before anything runs.
// The other kind is a test kind with a flag of its own beside each real
// kind.
func TestImportWrongKindFlag(t *testing.T) {
	captureStderr(t)
	src := csvInventory(t, `"bkt","a","1","2026-11-30T10:00:00.000Z"`)
	out := filepath.Join(t.TempDir(), "ds")
	other := importer.Kind{Name: "other", Summary: "a test kind", Help: importer.Help{Operand: "SOURCE", About: "A test kind."},
		Define: func(f *pflag.FlagSet) importer.RunFunc {
			f.String("other-only", "", "a flag of the test kind's own")
			return func(context.Context, string, importer.Common) (importer.Report, error) {
				t.Error("the test kind ran")
				return nil, nil
			}
		}}
	saved := importKinds
	importKinds = append(slices.Clone(importKinds), other)
	t.Cleanup(func() { importKinds = saved })
	var cases [][]string
	for _, k := range saved {
		cases = append(cases, []string{"import", k.Name, src, "-o", out, "--other-only", "x"})
	}
	cases = append(cases,
		[]string{"import", "other", src, "-o", out, "--mode", "range"},
		[]string{"import", "other", src, "-o", out, "--all-versions"})
	for _, args := range cases {
		err := dispatch(context.Background(), args, &bytes.Buffer{})
		var u usageError
		var see seeHelp
		flag := args[len(args)-1]
		if flag == "range" || flag == "x" {
			flag = args[len(args)-2]
		}
		if !errors.As(err, &u) || !errors.As(err, &see) || see.cmd != "import "+args[1] || !strings.HasPrefix(err.Error(), "unknown flag "+flag) {
			t.Errorf("%q: %v, want unknown flag %s, seeing swath import %s --help", args, err, flag, args[1])
		}
		if _, err := os.Stat(out); !os.IsNotExist(err) {
			t.Fatalf("%q: imported into %s", args, out)
		}
	}
}

// helpFlags are the long flags a help lists, in order.
func helpFlags(help string) []string {
	var names []string
	for _, l := range strings.Split(help, "\n") {
		f := strings.Fields(l)
		if len(f) > 0 && strings.HasPrefix(f[0], "-") && !strings.HasPrefix(f[0], "--") && len(f) > 1 {
			f = f[1:] // -o, --output
		}
		if len(f) > 0 && strings.HasPrefix(f[0], "--") && strings.HasPrefix(l, "  ") && !strings.HasPrefix(l, "        ") {
			names = append(names, strings.TrimPrefix(f[0], "--"))
		}
	}
	return names
}

// definedFlags are the flags define adds to an empty set.
func definedFlags(define func(*pflag.FlagSet)) []string {
	f := pflag.NewFlagSet("", pflag.ContinueOnError)
	define(f)
	var names []string
	f.VisitAll(func(fl *pflag.Flag) { names = append(names, fl.Name) })
	slices.Sort(names)
	return names
}

// TestImportHelp: swath import --help lists the kinds, each with its
// summary, and the shared flags only; swath import KIND --help (and swath
// help import KIND) its usage, its examples and exactly the shared flags
// and its own, none of another kind's.
func TestImportHelp(t *testing.T) {
	shared := definedFlags(func(f *pflag.FlagSet) {
		importer.DefineCommon(f, &importer.Common{}, "")
		var o termOptions
		o.registerGlobal(f)
	})
	kinds, width := "\nKinds:\n", 0
	for _, name := range kindNames() {
		width = max(width, len(name))
	}
	for _, k := range importKinds {
		kinds += fmt.Sprintf("  %-*s  %s\n", width, k.Name, k.Summary)
	}
	for _, args := range [][]string{{"import", "--help"}, {"import", "-h"}, {"help", "import"}} {
		var out bytes.Buffer
		if err := dispatch(context.Background(), args, &out); err != nil && !errors.Is(err, pflag.ErrHelp) {
			t.Fatalf("%q: %v", args, err)
		}
		h := out.String()
		if !strings.HasPrefix(h, "Usage: swath import KIND SOURCE -o OUT [OPTIONS]\n") {
			t.Errorf("%q: usage\n%s", args, h)
		}
		if !strings.Contains(h, kinds) {
			t.Errorf("%q: the kinds are not listed\n%s", args, h)
		}
		if got := slices.Sorted(slices.Values(helpFlags(h))); !slices.Equal(got, shared) {
			t.Errorf("%q: flags %q, want the shared %q", args, got, shared)
		}
	}
	own := map[string][]string{}
	for _, k := range importKinds {
		own[k.Name] = definedFlags(func(f *pflag.FlagSet) { k.Define(f) })
	}
	for _, k := range importKinds {
		want := slices.Sorted(slices.Values(append(slices.Clone(shared), own[k.Name]...)))
		for _, args := range [][]string{{"import", k.Name, "--help"}, {"import", k.Name, "-h"}, {"help", "import", k.Name}} {
			var out bytes.Buffer
			if err := dispatch(context.Background(), args, &out); err != nil && !errors.Is(err, pflag.ErrHelp) {
				t.Fatalf("%q: %v", args, err)
			}
			h := out.String()
			if !strings.HasPrefix(h, "Usage: swath import "+k.Name+" "+k.Help.Operand+" -o OUT [OPTIONS]\n") || !strings.Contains(h, k.Help.Examples[0]) {
				t.Errorf("%q: usage or examples\n%s", args, h)
			}
			if got := slices.Sorted(slices.Values(helpFlags(h))); !slices.Equal(got, want) {
				t.Errorf("%q: flags %q, want the shared and its own %q", args, got, want)
			}
		}
	}
}

// TestImportKinds pins the kinds' names, which are reader's origin kinds, and
// that each is the origin kind its import records, in the manifest and the
// report: one spelling for the command word and the dataset. The manifest says
// what time the rows describe and that they are eventual, unless the kind's
// source cannot (untimed). Each kind also asks whether OUT can be written
// before it reads SOURCE.
func TestImportKinds(t *testing.T) {
	captureStderr(t)
	sources := map[string][]string{
		"hdfs-fsimage": {hdfsImage, "--hdfs-nameservice", "ns"},
	}
	untimed := map[string]string{
		"hdfs-fsimage": "an image is exact at one transaction, and states no time",
	}
	check := func(t *testing.T, k importer.Kind) {
		switch k.Name {
		case "s3-inventory":
			dir := csvInventory(t, `"bkt","a","1","2026-11-30T10:00:00.000Z"`)
			manifest := filepath.Join(dir, "manifest.json")
			b, err := os.ReadFile(manifest)
			if err != nil {
				t.Fatal(err)
			}
			b = bytes.Replace(b, []byte("{"), []byte(`{"creationTimestamp":"1796086800000",`), 1)
			if err := os.WriteFile(manifest, b, 0o644); err != nil {
				t.Fatal(err)
			}
			sources[k.Name] = []string{dir}
		case "s3-metadata":
			table, bin := metadataTable(t)
			sources[k.Name] = []string{table, "--duckdb", bin}
		case "gcs-insights":
			sources[k.Name] = insightsArgs(insightsServer(t, "a", "b"))
		case "gcs-inventory":
			sources[k.Name] = []string{inventorytest.Local(t, gcsInventory(t, "a", "b"))}
		case "listing":
			sources[k.Name] = []string{listingFile(t, filepath.Join(t.TempDir(), "l.parquet")), "--source-uri", "https://example.org/pub/", "--listed-at", "2026-11-30T10:00:00Z"}
		}
		out := filepath.Join(t.TempDir(), "ds")
		var stdout bytes.Buffer
		args := append([]string{"import", k.Name, "-o", out, "-q", "--report", "-"}, sources[k.Name]...)
		if err := dispatch(context.Background(), args, &stdout); err != nil {
			t.Fatalf("%q: %v", args, err)
		}
		var rep struct {
			Kind string `json:"kind"`
		}
		if err := json.Unmarshal(stdout.Bytes(), &rep); err != nil || rep.Kind != k.Name {
			t.Errorf("%s: the report's kind %q (%v), want %q", k.Name, rep.Kind, err, k.Name)
		}
		b, err := os.ReadFile(filepath.Join(out, dataset.ManifestName))
		if err != nil {
			t.Fatal(err)
		}
		var m struct {
			Extensions struct {
				Swath struct {
					Origin struct {
						Kind string `json:"kind"`
					} `json:"origin"`
					SourceTime *reader.SourceTime `json:"source_time"`
					Coverage   reader.Coverage    `json:"coverage"`
				} `json:"swath"`
			} `json:"extensions"`
		}
		if err := json.Unmarshal(b, &m); err != nil || m.Extensions.Swath.Origin.Kind != k.Name {
			t.Errorf("%s: the manifest's origin kind %q (%v), want %q", k.Name, m.Extensions.Swath.Origin.Kind, err, k.Name)
		}
		st, cov := m.Extensions.Swath.SourceTime, m.Extensions.Swath.Coverage
		if cov.ListingStartedAt != nil || cov.ListingFinishedAt != nil {
			t.Errorf("listing times %v and %v, want none: no listing made it", cov.ListingStartedAt, cov.ListingFinishedAt)
		}
		if why, ok := untimed[k.Name]; ok {
			if st != nil || cov.Consistency != nil {
				t.Errorf("source_time %+v and consistency %v, want none: %s", st, cov.Consistency, why)
			}
			return
		}
		if st == nil || st.Basis == nil || st.At == nil {
			t.Errorf("source_time %+v, want a basis and a time", st)
		}
		if cov.Consistency == nil || *cov.Consistency != reader.ConsistencyEventual {
			t.Errorf("consistency %v, want %s", cov.Consistency, reader.ConsistencyEventual)
		}
	}
	// An OUT that cannot be written is refused before SOURCE, which is not
	// there (for gcs-insights, a BigQuery that answers no query), is read.
	missing := filepath.Join(t.TempDir(), "missing")
	unread := map[string][]string{
		"s3-inventory":  {missing},
		"s3-metadata":   {missing},
		"gcs-inventory": {filepath.Join(missing, "manifest.json")},
		"gcs-insights":  insightsArgs(bigquerytest.New(t, &bigquerytest.Server{})),
		"hdfs-fsimage":  {missing, "--hdfs-nameservice", "ns"},
		"listing":       {missing, "--source-uri", "https://example.org/pub/"},
	}
	refused := func(t *testing.T, k importer.Kind) {
		if unread[k.Name] == nil {
			t.Fatal("no SOURCE for the kind")
		}
		out := t.TempDir()
		if err := os.WriteFile(filepath.Join(out, "mine"), nil, 0o644); err != nil {
			t.Fatal(err)
		}
		err := dispatch(t.Context(), append([]string{"import", k.Name, "-o", out, "-q"}, unread[k.Name]...), &bytes.Buffer{})
		if !errors.Is(err, dataset.ErrNotEmpty) || exitCode(t, err) != exitUsage || !strings.HasPrefix(err.Error(), out+": ") || !strings.Contains(err.Error(), "(use --overwrite ") {
			t.Errorf("%v, want OUT refused", err)
		}
	}
	for _, k := range importKinds {
		t.Run(k.Name, func(t *testing.T) { check(t, k) })
		t.Run(k.Name+"/destination first", func(t *testing.T) { refused(t, k) })
	}
}

// metadataTable is a copy of an S3 Metadata table AWS wrote, and a duckdb
// that reads it; without one the test is skipped (importertest.DuckDB).
func metadataTable(t *testing.T) (dir, duckdb string) {
	t.Helper()
	duckdb = importertest.DuckDB(t, importer.Extension{Name: "iceberg", Install: "INSTALL iceberg"})
	return filepath.Join(importertest.Unpack(t, "../importer/s3metadata/testdata/versioned.tar.gz"), "versioned"), duckdb
}
