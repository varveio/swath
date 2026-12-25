// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package importer

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

// needDuckDB is the duckdb command line a test runs, or skips without
// one. When SWATH_TEST_DUCKDB names it, as CI does, one that is missing
// or does not run fails the test instead.
func needDuckDB(t *testing.T) string {
	t.Helper()
	bin := os.Getenv("SWATH_TEST_DUCKDB")
	skip := t.Skipf
	if bin != "" {
		skip = t.Fatalf // named (CI names it): required
	} else {
		bin = "duckdb"
	}
	if _, err := exec.LookPath(bin); err != nil {
		skip("no duckdb command line (%v); set SWATH_TEST_DUCKDB", err)
	}
	if _, err := FindDuckDB(context.Background(), bin); err != nil {
		skip("duckdb: %v", err)
	}
	return bin
}

// TestRouteExpr: the range router's CASE WHEN routes keys as Go's byte
// order does (bucket i holds the keys up to splitter i), splitters with NUL, 0x41, 0xff, quotes and non-ASCII
// bytes included, written as hex BLOB literals.
func TestRouteExpr(t *testing.T) {
	splitters := []string{"\x00", "A", "a'b", "é", "\xff"}
	e := routeExpr(splitters)
	for _, s := range []string{"encode(key) <", `'\x00'::BLOB`, `'\x41'::BLOB`, `'\x61\x27\x62'::BLOB`, `'\xC3\xA9'::BLOB`, `'\xFF'::BLOB`} {
		if !strings.Contains(strings.ToUpper(e), strings.ToUpper(s)) {
			t.Fatalf("%s lacks %s", e, s)
		}
	}
	for _, bad := range []string{"CAST", "ASOF", "COLLATE"} {
		if strings.Contains(strings.ToUpper(e), bad) {
			t.Fatalf("%s holds %s", e, bad)
		}
	}
	bin := needDuckDB(t)
	keys := []string{"", "\x01", "@", "A", "A\x00", "B", "a'", "a'b", "a'c", "z", "é", "éa", "ê", "\U0001F600"}
	var vals []string
	for _, k := range keys {
		vals = append(vals, "(decode("+Blob(k)+"))") // a NUL ends SQL text: the key's bytes as a BLOB
	}
	d, err := FindDuckDB(context.Background(), bin)
	if err != nil {
		t.Fatal(err)
	}
	d.Temp = t.TempDir()
	sql := "SELECT key, " + e + " AS b FROM (VALUES " + strings.Join(vals, ",") + ") t(key) ORDER BY " + KeyBytes + ";\n"
	got, err := d.Run(context.Background(), Session{Threads: 1, Memory: 256}, sql)
	if err != nil {
		t.Fatal(err)
	}
	lines := strings.Split(strings.TrimSpace(string(got)), "\n")[1:]
	sorted := slices.Clone(keys)
	slices.Sort(sorted)
	if len(lines) != len(keys) {
		t.Fatalf("%d lines: %s", len(lines), got)
	}
	for i, k := range sorted {
		want, _ := slices.BinarySearch(splitters, k) // a splitter ends its bucket
		if !strings.HasSuffix(lines[i], fmt.Sprintf(",%d", want)) {
			t.Errorf("key %q: %q, want bucket %d", k, lines[i], want)
		}
	}
}

// TestRunIgnoresDuckDBRC: a ~/.duckdbrc whose statement prints a result
// does not reach what the runner parses: Sample, Partition, SortTo and
// Transcode read their own output only.
func TestRunIgnoresDuckDBRC(t *testing.T) {
	bin := needDuckDB(t)
	home := t.TempDir()
	if err := os.WriteFile(filepath.Join(home, ".duckdbrc"), []byte("SELECT 1 AS startup;\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	t.Setenv("HOME", home)
	ctx := context.Background()
	d, err := FindDuckDB(ctx, bin)
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	d.Temp = filepath.Join(dir, "duckdb")
	s := Session{Threads: 1, Memory: MinMemory}
	src := "SELECT key FROM (VALUES ('c'), ('a'), ('d'), ('b')) t(key)"
	if keys, err := d.Sample(ctx, s, src, 2); err != nil || len(keys) != 1 {
		t.Fatalf("Sample: %q, %v", keys, err)
	}
	byBucket, err := d.Partition(ctx, s, src, []string{"b"}, filepath.Join(dir, "spool"))
	if err != nil || len(byBucket) != 2 || byBucket[0][0].Rows != 2 || byBucket[1][0].Rows != 2 {
		t.Fatalf("Partition: %+v, %v", byBucket, err)
	}
	if n, err := d.SortTo(ctx, s, src, filepath.Join(dir, "sorted.parquet")); err != nil || n != 4 {
		t.Fatalf("SortTo: %d, %v", n, err)
	}
	if n, err := d.Transcode(ctx, s, src, filepath.Join(dir, "transcoded.parquet")); err != nil || n != 4 {
		t.Fatalf("Transcode: %d, %v", n, err)
	}
	// The init files are the runs' own, removed after them.
	if m, _ := filepath.Glob(filepath.Join(d.Temp, "duckdb-init-*")); len(m) != 0 {
		t.Fatalf("init files left: %q", m)
	}
}

// TestExtensionDir: extensions are loaded from the directory
// SWATH_DUCKDB_EXTENSION_DIR names, and without it from the user's home. The
// extensions here are not ones, so each LOAD fails and names the file it chose.
func TestExtensionDir(t *testing.T) {
	ctx := context.Background()
	bin := needDuckDB(t)
	home, dir := t.TempDir(), t.TempDir()
	t.Setenv("HOME", home)
	t.Setenv("USERPROFILE", home)
	t.Setenv(ExtensionDirEnv, "")
	d, err := FindDuckDB(ctx, bin)
	if err != nil {
		t.Fatal(err)
	}
	out, err := d.Run(ctx, Session{Threads: 1, Memory: MinMemory}, "PRAGMA platform;\n")
	if err != nil {
		t.Fatal(err)
	}
	_, platform, _ := strings.Cut(strings.TrimSpace(string(out)), "\n")
	loads := func(what, extensions string) {
		t.Helper()
		file := filepath.Join(extensions, d.Version, strings.TrimSpace(platform), "swath_test.duckdb_extension")
		if err := os.MkdirAll(filepath.Dir(file), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(file, []byte("not an extension"), 0o644); err != nil {
			t.Fatal(err)
		}
		d, err := FindDuckDB(ctx, bin)
		if err != nil {
			t.Fatal(err)
		}
		_, err = d.Run(ctx, Session{Threads: 1, Memory: MinMemory}, NoInstall+"LOAD swath_test;\n")
		if err == nil || !strings.Contains(filepath.ToSlash(err.Error()), filepath.ToSlash(file)+"' is not") {
			t.Fatalf("%s: LOAD: %v; want it to choose %s", what, err, file)
		}
	}
	loads("variable unset", filepath.Join(home, ".duckdb", "extensions"))
	t.Setenv(ExtensionDirEnv, dir)
	loads("variable set", dir)
	// What Require says to run installs into that directory.
	if d, err = FindDuckDB(ctx, bin); err != nil {
		t.Fatal(err)
	}
	d.Setup = NoInstall
	err = d.Require(ctx, "the test", Extension{"swath_test", "INSTALL swath_test"})
	if want := "SET extension_directories=" + List([]string{dir}) + "; INSTALL swath_test"; err == nil || !strings.Contains(err.Error(), want) {
		t.Fatalf("Require: %v; want %s", err, want)
	}
}

// TestParseStats: a COPY's statistics are its header's three columns and
// a whole record for every file; a header alone is no file (a COPY of no
// rows that wrote none), while no output, a header without a column, or a
// record cut short or not a number is an error, never fewer files.
func TestParseStats(t *testing.T) {
	const header = "filename,count,file_size_bytes,footer_size_bytes\n"
	got, err := parseStats([]byte(header + "a.parquet,3,100,10\nb.parquet,0,113,101\n"))
	if want := []Copied{{"a.parquet", 3, 100}, {"b.parquet", 0, 113}}; err != nil || !slices.Equal(got, want) {
		t.Fatalf("%+v, %v; want %+v", got, err, want)
	}
	if got, err := parseStats([]byte(header)); err != nil || got == nil || len(got) != 0 {
		t.Fatalf("header alone: %+v, %v; want no files", got, err)
	}
	for name, out := range map[string]string{
		"no output": "",
		// Numbers everywhere: a column missing is refused as missing, not
		// as another column's value that does not parse.
		"no filename":          "count,file_size_bytes\n1,2\n",
		"no count":             "filename,file_size_bytes\n7,2\n",
		"no file_size_bytes":   "filename,count\n7,1\n",
		"a record cut short":   header + "a.parquet,3,100,10\nb.parquet,4\n",
		"a count not a number": header + "a.parquet,x,100,10\n",
	} {
		if got, err := parseStats([]byte(out)); !errors.Is(err, ErrDuckDB) {
			t.Errorf("%s: %+v, %v; want ErrDuckDB", name, got, err)
		}
	}
}

// TestCopyNoRows: duckdb's statistics of a COPY of no rows, as the runner
// reads them: Partition writes no file (no bucket), SortTo and Transcode
// one file of no rows.
func TestCopyNoRows(t *testing.T) {
	bin := needDuckDB(t)
	ctx := context.Background()
	d, err := FindDuckDB(ctx, bin)
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	d.Temp = filepath.Join(dir, "duckdb")
	s := Session{Threads: 1, Memory: MinMemory}
	src := "SELECT key FROM (VALUES ('a')) t(key) WHERE false"
	if byBucket, err := d.Partition(ctx, s, src, []string{"m"}, filepath.Join(dir, "spool")); err != nil || slices.ContainsFunc(byBucket, func(f []Copied) bool { return len(f) > 0 }) {
		t.Fatalf("Partition: %+v, %v", byBucket, err)
	}
	if n, err := d.SortTo(ctx, s, src, filepath.Join(dir, "sorted.parquet")); err != nil || n != 0 {
		t.Fatalf("SortTo: %d, %v", n, err)
	}
	if n, err := d.Transcode(ctx, s, src, filepath.Join(dir, "transcoded.parquet")); err != nil || n != 0 {
		t.Fatalf("Transcode: %d, %v", n, err)
	}
}

// TestRefuse: a check that fails in SQL (Refuse) is ErrMalformed, with
// its message and without duckdb's; any other failure is ErrDuckDB.
func TestRefuse(t *testing.T) {
	bin := needDuckDB(t)
	ctx := context.Background()
	d, err := FindDuckDB(ctx, bin)
	if err != nil {
		t.Fatal(err)
	}
	d.Temp = t.TempDir()
	s := Session{Threads: 1, Memory: MinMemory}
	_, err = d.Run(ctx, s, "SELECT CASE WHEN k = 'x' THEN "+Refuse("'key ' || k")+" ELSE k END FROM (VALUES ('a'), ('x')) t(k);\n")
	if !errors.Is(err, ErrMalformed) || errors.Is(err, ErrDuckDB) || err.Error() != "malformed inventory entry: key x" {
		t.Fatalf("%v; want ErrMalformed: key x", err)
	}
	if _, err := d.Run(ctx, s, "SELECT nope;\n"); !errors.Is(err, ErrDuckDB) || errors.Is(err, ErrMalformed) {
		t.Fatalf("%v; want ErrDuckDB", err)
	}
	// duckdb quotes the statement around a binder error: a Refuse there is
	// SQL text, not a check that failed.
	_, err = d.Run(ctx, s, "SELECT CASE WHEN k = 'x' THEN "+Refuse("'key ' || k")+" ELSE nope END FROM (VALUES ('a')) t(k);\n")
	if !errors.Is(err, ErrDuckDB) || errors.Is(err, ErrMalformed) {
		t.Fatalf("%v; want ErrDuckDB", err)
	}
}

// TestPartitionUnderBucketDir: the buckets are read from the directories
// Partition writes, not from a directory above it named like one.
func TestPartitionUnderBucketDir(t *testing.T) {
	bin := needDuckDB(t)
	ctx := context.Background()
	d, err := FindDuckDB(ctx, bin)
	if err != nil {
		t.Fatal(err)
	}
	d.Temp = t.TempDir()
	s := Session{Threads: 1, Memory: MinMemory}
	src := "SELECT key FROM (VALUES ('c'), ('a'), ('d'), ('b')) t(key)"
	for _, above := range []string{"bucket_id=0", "bucket_id=x"} {
		dir := filepath.Join(t.TempDir(), above)
		if err := os.Mkdir(dir, 0o755); err != nil {
			t.Fatal(err)
		}
		byBucket, err := d.Partition(ctx, s, src, []string{"b"}, filepath.Join(dir, "spool"))
		if err != nil || len(byBucket) != 2 || byBucket[0][0].Rows != 2 || byBucket[1][0].Rows != 2 {
			t.Errorf("under %s: %+v, %v; want buckets 0 and 1 of 2 rows", above, byBucket, err)
		}
	}
}

// TestDuckDBCancelled: a cancelled context is the context's error, not a
// duckdb that cannot run.
func TestDuckDBCancelled(t *testing.T) {
	bin := needDuckDB(t)
	d, err := FindDuckDB(context.Background(), bin)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := FindDuckDB(ctx, bin); !errors.Is(err, context.Canceled) || errors.Is(err, ErrDuckDB) {
		t.Errorf("FindDuckDB: %v; want context.Canceled", err)
	}
	if err := d.CheckORC(ctx); !errors.Is(err, context.Canceled) || errors.Is(err, ErrDuckDB) {
		t.Errorf("CheckORC: %v; want context.Canceled", err)
	}
}

// TestInitFileError: what failed the init file is in the error (a full disk
// is one a script can act on).
func TestInitFileError(t *testing.T) {
	none := filepath.Join(t.TempDir(), "none")
	t.Setenv("TMPDIR", none)
	t.Setenv("TMP", none) // Windows'
	if _, err := (&Duck{}).Run(context.Background(), Session{}, ""); !errors.Is(err, fs.ErrNotExist) || !errors.Is(err, ErrDuckDB) {
		t.Errorf("%v, want the file system's error", err)
	}
}

// TestSetup: a session runs Duck.Setup before its SQL, and nothing the
// setup prints (CREATE SECRET's result, a SELECT's) reaches what the
// runner parses; a Local session does not run it; a setup that fails fails
// the run.
func TestSetup(t *testing.T) {
	bin := needDuckDB(t)
	ctx := context.Background()
	d, err := FindDuckDB(ctx, bin)
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	d.Temp = filepath.Join(dir, "duckdb")
	d.Setup = "SELECT 'noise' AS startup;\nCREATE TABLE src AS SELECT key FROM (VALUES ('c'), ('a'), ('d'), ('b')) t(key);\nSELECT * FROM src;\n"
	s := Session{Threads: 1, Memory: MinMemory}
	const src = "SELECT key FROM src"
	if out, err := d.Run(ctx, s, "SELECT count(*) AS n FROM src;\n"); err != nil || strings.TrimSpace(string(out)) != "n\n4" {
		t.Fatalf("Run: %q, %v; want its own output alone", out, err)
	}
	if keys, err := d.Sample(ctx, s, src, 2); err != nil || len(keys) != 1 {
		t.Fatalf("Sample: %q, %v", keys, err)
	}
	byBucket, err := d.Partition(ctx, s, src, []string{"b"}, filepath.Join(dir, "spool"))
	if err != nil || len(byBucket) != 2 || byBucket[0][0].Rows != 2 || byBucket[1][0].Rows != 2 {
		t.Fatalf("Partition: %+v, %v", byBucket, err)
	}
	local := s
	local.Local = true
	if _, err := d.Run(ctx, local, "SELECT count(*) FROM src;\n"); !errors.Is(err, ErrDuckDB) || !strings.Contains(err.Error(), "src") {
		t.Fatalf("a Local session: %v; want no table src", err)
	}
	d.Env = func(context.Context) ([]string, error) { return []string{"SWATH_TEST_SETUP=on"}, nil }
	const env = "SELECT coalesce(getenv('SWATH_TEST_SETUP'), '') AS e;\n"
	if out, err := d.Run(ctx, s, env); err != nil || strings.TrimSpace(string(out)) != "e\non" {
		t.Fatalf("Env: %q, %v", out, err)
	}
	if out, err := d.Run(ctx, local, env); err != nil || strings.Contains(string(out), "on") {
		t.Fatalf("a Local session has the source's environment: %q, %v", out, err)
	}
	d.Env = nil
	d.Setup = "SELECT nope;\n"
	if _, err := d.Run(ctx, s, "SELECT 1;\n"); !errors.Is(err, ErrDuckDB) || !strings.Contains(err.Error(), "nope") {
		t.Fatalf("a setup that fails: %v; want its error", err)
	}
}

// TestRequireMissing: an extension that does not load is named, with the
// command that installs it.
func TestRequireMissing(t *testing.T) {
	bin := needDuckDB(t)
	d, err := FindDuckDB(context.Background(), bin)
	if err != nil {
		t.Fatal(err)
	}
	err = d.Require(context.Background(), "a tape", Extension{"swath_no_such_extension", "INSTALL swath_no_such_extension"})
	if !errors.Is(err, ErrDuckDB) || !strings.Contains(err.Error(), "a tape needs DuckDB's swath_no_such_extension extension ("+d.Path+` -c "INSTALL swath_no_such_extension")`) || d.Setup != "" {
		t.Fatalf("%v, setup %q", err, d.Setup)
	}
}

// TestAgentMode: duckdb's agent mode, forced on in the user's
// environment, changes neither what a run prints nor a refusal's message.
func TestAgentMode(t *testing.T) {
	bin := needDuckDB(t)
	t.Setenv("DUCKDB_AGENT_MODE", "1")
	t.Setenv("AI_AGENT", "test")
	ctx := context.Background()
	d, err := FindDuckDB(ctx, bin)
	if err != nil {
		t.Fatal(err)
	}
	s := Session{Threads: 1, Memory: MinMemory}
	if out, err := d.Run(ctx, s, "SELECT 1 AS n;\n"); err != nil || strings.TrimSpace(string(out)) != "n\n1" {
		t.Fatalf("%q, %v", out, err)
	}
	if _, err := d.Run(ctx, s, "SELECT "+Refuse("'key \"x\"'")+";\n"); err == nil || err.Error() != `malformed inventory entry: key "x"` {
		t.Fatalf("%v; want the refusal as written", err)
	}
}
