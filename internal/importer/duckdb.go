// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package importer

import (
	"bytes"
	"context"
	"encoding/csv"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"
)

// ErrDuckDB marks a step that needs the duckdb command line (a range
// sort, an ORC inventory) when it cannot run: missing, too old, or
// without an extension the source needs.
var ErrDuckDB = errors.New("duckdb")

// minDuckDB is the oldest duckdb this runner's SQL is written for.
var minDuckDB = [2]int{1, 5}

// ExtensionDirEnv names the directory duckdb loads its extensions from, for
// an installation that keeps them outside the user's home, as a container
// image does. duckdb has a setting for it and no variable of its own.
const ExtensionDirEnv = "SWATH_DUCKDB_EXTENSION_DIR"

// Duck runs the duckdb command line: SQL on its stdin, never in its
// arguments, each run in its own process group, killed whole when the
// import stops.
type Duck struct {
	DuckDBInfo
	Temp string // DuckDB's spill directory; "" leaves it DuckDB's default
	// Extensions, if set, is the directory every session loads extensions
	// from, in place of the one in the user's home (ExtensionDirEnv).
	Extensions string
	// Setup is the SQL a session runs before its own unless it is Local:
	// what reading the kind's source needs (LOAD, CREATE SECRET, ATTACH).
	// What it prints is discarded. Require adds to it.
	Setup string
	// Env, if set, is what Setup needs in duckdb's environment (KEY=VALUE:
	// the source's credentials, which no SQL carries), asked for before
	// each session that runs it.
	Env func(context.Context) ([]string, error)
}

var versionRE = regexp.MustCompile(`v(\d+)\.(\d+)\.(\d+)`)

// FindDuckDB checks bin (a name on PATH or a path) is a duckdb of at least
// minDuckDB.
func FindDuckDB(ctx context.Context, bin string) (*Duck, error) {
	if bin == "" {
		bin = "duckdb"
	}
	path, err := exec.LookPath(bin)
	if err != nil {
		return nil, fmt.Errorf("%w: %s not found (install DuckDB %d.%d or later, or give --duckdb PATH): %w", ErrDuckDB, bin, minDuckDB[0], minDuckDB[1], err)
	}
	vctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	cmd := exec.CommandContext(vctx, path, "--version")
	procGroup(cmd)
	out, err := cmd.Output()
	if ctx.Err() != nil {
		return nil, context.Cause(ctx)
	}
	if err != nil {
		return nil, fmt.Errorf("%w: %s --version: %w", ErrDuckDB, path, err)
	}
	m := versionRE.FindStringSubmatch(string(out))
	if m == nil {
		return nil, fmt.Errorf("%w: %s --version printed %q, not a DuckDB version", ErrDuckDB, path, strings.TrimSpace(string(out)))
	}
	major, _ := strconv.Atoi(m[1])
	minor, _ := strconv.Atoi(m[2])
	if major < minDuckDB[0] || major == minDuckDB[0] && minor < minDuckDB[1] {
		return nil, fmt.Errorf("%w: %s is DuckDB %s; %d.%d or later is needed", ErrDuckDB, path, m[0], minDuckDB[0], minDuckDB[1])
	}
	return &Duck{DuckDBInfo: DuckDBInfo{Path: path, Version: m[0]}, Extensions: os.Getenv(ExtensionDirEnv)}, nil
}

// MinMemory is the least memory a run is given, whatever its Session
// asks.
const MinMemory = 64 << 20

// Session is a run's settings.
type Session struct {
	Threads  int
	Memory   int64  // bytes (at least MinMemory)
	Ordered  bool   // preserve_insertion_order: a sorted COPY keeps its order
	TempName string // the run's spill directory under Duck.Temp ("": Temp itself)
	Local    bool   // reads only files duckdb wrote: no Duck.Setup
}

// maxStderr bounds the duckdb error text kept for a failure.
const maxStderr = 16 << 10

// Run runs sql in a fresh duckdb and returns what it printed (CSV). The
// session starts from an empty init file, not the user's ~/.duckdbrc,
// whose statements would print into the output; HOME is kept, so the
// extensions installed there load unless Extensions is set. A failure an
// entry's check raised (Refuse) is ErrMalformed.
func (d *Duck) Run(ctx context.Context, s Session, sql string) ([]byte, error) {
	var pre strings.Builder
	// DUCKDB_AGENT_MODE=1 in the user's environment (duckdb 2.0) would put
	// a banner and JSON on stderr, where Refuse's message is read.
	env := append(os.Environ(), "DUCKDB_AGENT_MODE=0")
	fmt.Fprintf(&pre, "SET threads=%d;\nSET memory_limit='%dMB';\nSET preserve_insertion_order=%t;\nSET enable_progress_bar=false;\n", max(1, s.Threads), max(MinMemory, s.Memory)>>20, s.Ordered)
	initDir := os.TempDir()
	if d.Temp != "" {
		t := d.Temp
		if s.TempName != "" {
			t = filepath.Join(t, s.TempName)
		}
		// duckdb creates its temporary directory when it first spills,
		// but not the directories above it.
		if err := os.MkdirAll(t, 0o755); err != nil {
			return nil, err
		}
		fmt.Fprintf(&pre, "SET temp_directory=%s;\n", Quote(t))
		initDir = d.Temp
	}
	if s := d.setExtensions(); s != "" {
		pre.WriteString(s + "\n")
	}
	if d.Setup != "" && !s.Local {
		// CREATE SECRET prints a result: only sql's own output is read.
		if d.Env != nil {
			e, err := d.Env(ctx)
			if err != nil {
				return nil, err
			}
			env = append(env, e...)
		}
		fmt.Fprintf(&pre, ".output %s\n%s.output\n", os.DevNull, d.Setup)
	}
	rc, err := os.CreateTemp(initDir, "duckdb-init-*.sql")
	if err != nil {
		return nil, fmt.Errorf("%w: its init file: %w", ErrDuckDB, err)
	}
	_ = rc.Close()
	defer os.Remove(rc.Name())
	cmd := exec.CommandContext(ctx, d.Path, "-batch", "-init", rc.Name(), "-bail", "-csv")
	procGroup(cmd)
	cmd.WaitDelay = 5 * time.Second
	cmd.Env = env
	cmd.Stdin = strings.NewReader(pre.String() + sql)
	var stdout bytes.Buffer
	stderr := &capped{max: maxStderr}
	cmd.Stdout, cmd.Stderr = &stdout, stderr
	err = cmd.Run()
	if ctx.Err() != nil {
		return nil, context.Cause(ctx)
	}
	if err != nil {
		msg := strings.TrimSpace(stderr.String())
		if msg == "" {
			msg = strings.TrimSpace(stdout.String())
		}
		if _, what, ok := strings.Cut(msg, refused); ok {
			what, _, _ = strings.Cut(what, "\n")
			return nil, fmt.Errorf("%w: %s", ErrMalformed, what)
		}
		return nil, fmt.Errorf("%w: %w: %s", ErrDuckDB, err, msg)
	}
	return stdout.Bytes(), nil
}

// refused starts the message of an entry's check that failed in SQL
// (Refuse): Run reads it back as ErrMalformed.
var refused = ErrMalformed.Error() + ": "

// Refuse is an SQL expression that fails the statement with what (an SQL
// string expression): an inventory entry that cannot be imported, which
// Run returns as ErrMalformed. refused is built by concatenation, never
// written whole in the SQL, so duckdb quoting the statement in another
// error does not read as a check that failed.
func Refuse(what string) string {
	return "error(" + Quote(refused[:1]) + " || " + Quote(refused[1:]) + " || " + what + ")"
}

// capped keeps the first max bytes written to it.
type capped struct {
	bytes.Buffer
	max int
}

func (c *capped) Write(p []byte) (int, error) {
	if room := c.max - c.Len(); room > 0 {
		c.Buffer.Write(p[:min(room, len(p))])
	}
	return len(p), nil
}

// Extension is a DuckDB extension a source needs, and the SQL that
// installs it.
type Extension struct{ Name, Install string }

// ORC reads ORC files.
var ORC = Extension{"orc", "INSTALL orc FROM community"}

// CheckORC requires the ORC extension.
func (d *Duck) CheckORC(ctx context.Context) error {
	return d.Require(ctx, "an ORC inventory", ORC)
}

// NoInstall is setup, given before Require, that keeps LOAD from
// downloading a core extension that is not installed, which duckdb does by
// default: what an import runs is what the user installed.
const NoInstall = "SET autoinstall_known_extensions=false;\n"

// setExtensions is the SQL that has duckdb keep its extensions in
// Extensions, "" when it is not set.
func (d *Duck) setExtensions() string {
	if d.Extensions == "" {
		return ""
	}
	return "SET extension_directories=" + List([]string{d.Extensions}) + "; "
}

// Require loads each extension once, refusing with what to do when one is
// not installed, and adds them to Setup; what is what needs them.
func (d *Duck) Require(ctx context.Context, what string, exts ...Extension) error {
	for _, e := range exts {
		load := "LOAD " + e.Name + ";\n"
		if _, err := d.Run(ctx, Session{Threads: 1, Memory: 256 << 20}, load+"SELECT 1;\n"); err != nil {
			if ctx.Err() != nil {
				return context.Cause(ctx)
			}
			return fmt.Errorf("%s needs DuckDB's %s extension (%s -c \"%s\"): %w", what, e.Name, d.Path, d.setExtensions()+e.Install, err)
		}
		d.Setup += load
	}
	return nil
}

// Quote is a SQL string literal.
func Quote(s string) string { return "'" + strings.ReplaceAll(s, "'", "''") + "'" }

// Ident is a SQL identifier.
func Ident(s string) string { return `"` + strings.ReplaceAll(s, `"`, `""`) + `"` }

// Blob is a BLOB literal of b's exact bytes, every byte escaped, so no
// byte of a key (a quote, a backslash, NUL, invalid UTF-8) is read as
// syntax.
func Blob(b string) string {
	var s strings.Builder
	s.Grow(4*len(b) + 10)
	s.WriteByte('\'')
	for i := 0; i < len(b); i++ {
		fmt.Fprintf(&s, `\x%02X`, b[i])
	}
	s.WriteString("'::BLOB")
	return s.String()
}

// KeyBytes is the expression every byte comparison, route and sort is on:
// the key's UTF-8 bytes as a BLOB. CAST(key AS BLOB) would read \xNN
// escapes in the key's text, and COLLATE BINARY does not parse.
const KeyBytes = "encode(key)"

// UnderPrefix is a condition on key, an expression, that the key starts
// with prefix, by their bytes.
func UnderPrefix(key, prefix string) string {
	return fmt.Sprintf("encode(%s)[1:%d] = %s", key, len(prefix), Blob(prefix))
}

// routeExpr is a bucket number for each row: bucket i holds the keys in
// (splitters[i-1], splitters[i]], the last those after the last splitter.
// It is a binary search of CASE WHENs, evaluated row by row as the rows
// stream (a join on the splitters would sort them).
func routeExpr(splitters []string) string {
	var rec func(lo, hi int) string
	rec = func(lo, hi int) string {
		if lo == hi {
			return strconv.Itoa(lo)
		}
		mid := (lo + hi) / 2
		return fmt.Sprintf("(CASE WHEN %s <= %s THEN %s ELSE %s END)", KeyBytes, Blob(splitters[mid]), rec(lo, mid), rec(mid+1, hi))
	}
	return rec(0, len(splitters))
}

// CheckPaths refuses local files, before duckdb is to read them, at a path it
// would read as a pattern: it takes the files that match, if there are any,
// not the one named. A file in a bucket has no path yet: its copy is read
// where it is, as a pattern no file matches is read as a path (but by read_orc)
// and the scratch directory has a name no other has.
func CheckPaths(files []File) error {
	for i := range files {
		if err := checkPath(files[i].Path, "rename the file or directory"); err != nil {
			return err
		}
	}
	return nil
}

// CheckScratch is CheckPaths for copies in the scratch directory dir, for a
// reader that needs it.
func CheckScratch(dir string) error {
	return checkPath(dir, "give a directory without them with --work-dir DIR")
}

func checkPath(p, remedy string) error {
	if strings.ContainsAny(p, "*?[") {
		return fmt.Errorf("%s: duckdb reads *, ? and [ in a path as a pattern; %s", p, remedy)
	}
	return nil
}

// List is a SQL list of string literals: the files a read_csv or
// read_parquet reads (CheckPaths first).
func List(files []string) string {
	q := make([]string, len(files))
	for i, f := range files {
		q[i] = Quote(f)
	}
	return "[" + strings.Join(q, ", ") + "]"
}

// ReadParquet is the table of files' rows. DuckDB would read a column of
// theirs from a NAME=VALUE directory on a path.
func ReadParquet(files []string) string {
	return "read_parquet(" + List(files) + ", hive_partitioning=false)"
}

// Copied is one file a COPY wrote (RETURN_STATS): its path, rows and bytes.
type Copied struct {
	Path  string
	Rows  int64
	Bytes int64
}

// statsColumns are the RETURN_STATS columns parseStats reads.
var statsColumns = []string{"filename", "count", "file_size_bytes"}

// parseStats reads a COPY's RETURN_STATS output: CSV with a header that
// names statsColumns, then a record for each file written. A COPY of no
// rows that writes no file (PARTITION_BY) prints the header alone; no
// output at all, a header without those columns, or a record cut short or
// not a number is an error, never fewer files.
func parseStats(out []byte) ([]Copied, error) {
	r := csv.NewReader(bytes.NewReader(out))
	r.FieldsPerRecord = -1
	recs, err := r.ReadAll()
	if err != nil {
		return nil, fmt.Errorf("%w: COPY statistics: %w", ErrDuckDB, err)
	}
	if len(recs) == 0 {
		return nil, fmt.Errorf("%w: COPY printed no statistics", ErrDuckDB)
	}
	var idx [3]int
	for i, c := range statsColumns {
		if idx[i] = slices.Index(recs[0], c); idx[i] < 0 {
			return nil, fmt.Errorf("%w: COPY statistics without %s: %q", ErrDuckDB, c, recs[0])
		}
	}
	fi, ci, bi := idx[0], idx[1], idx[2]
	copied := []Copied{}
	for i, rec := range recs[1:] {
		if len(rec) <= max(fi, ci, bi) {
			return nil, fmt.Errorf("%w: COPY statistics: record %d has %d fields, the header %d", ErrDuckDB, i+1, len(rec), len(recs[0]))
		}
		n, err1 := strconv.ParseInt(rec[ci], 10, 64)
		b, err2 := strconv.ParseInt(rec[bi], 10, 64)
		if err := errors.Join(err1, err2); err != nil {
			return nil, fmt.Errorf("%w: COPY statistics: record %d: %w", ErrDuckDB, i+1, err)
		}
		copied = append(copied, Copied{Path: rec[fi], Rows: n, Bytes: b})
	}
	return copied, nil
}

// sampleRows is the keys sampled a bucket: enough that the tiles' ends
// split the keys evenly, whatever the inventory's size.
const sampleRows = 1024

// Sample picks up to n-1 splitters from a reservoir sample of the keys
// (sampleRows a bucket, every key of a smaller inventory): the last key of
// each of n tiles of the sorted sample, ascending without repeats.
func (d *Duck) Sample(ctx context.Context, s Session, src string, n int) ([]string, error) {
	sql := fmt.Sprintf(`SELECT hex(max(kb)) AS b FROM (SELECT kb, ntile(%d) OVER (ORDER BY kb) AS t FROM (SELECT %s AS kb FROM (%s) USING SAMPLE %d ROWS (reservoir))) WHERE t < %d GROUP BY t ORDER BY t;`+"\n",
		n, KeyBytes, src, n*sampleRows, n)
	out, err := d.Run(ctx, s, sql)
	if err != nil {
		return nil, err
	}
	recs, err := csv.NewReader(bytes.NewReader(out)).ReadAll()
	if err != nil {
		return nil, fmt.Errorf("%w: sample: %w", ErrDuckDB, err)
	}
	var keys []string
	for i, rec := range recs {
		if i == 0 || len(rec) != 1 { // the header
			continue
		}
		k, err := hex.DecodeString(rec[0])
		if err != nil {
			return nil, fmt.Errorf("%w: sample: %w", ErrDuckDB, err)
		}
		if len(keys) == 0 || string(k) > keys[len(keys)-1] {
			keys = append(keys, string(k))
		}
	}
	return keys, nil
}

// Partition routes src's rows into buckets by splitters, each bucket's
// files under dir/bucket_id=N, and returns each bucket's files, by its
// number (none for a bucket of no rows).
func (d *Duck) Partition(ctx context.Context, s Session, src string, splitters []string, dir string) ([][]Copied, error) {
	sql := fmt.Sprintf("COPY (SELECT *, %s AS bucket_id FROM (%s)) TO %s (FORMAT parquet, PARTITION_BY (bucket_id), COMPRESSION zstd, COMPRESSION_LEVEL 1, ROW_GROUP_SIZE 100000, OVERWRITE_OR_IGNORE, RETURN_STATS);\n",
		routeExpr(splitters), src, Quote(dir))
	out, err := d.Run(ctx, s, sql)
	if err != nil {
		return nil, err
	}
	stats, err := parseStats(out)
	if err != nil {
		return nil, err
	}
	byBucket := make([][]Copied, len(splitters)+1)
	for _, c := range stats {
		b, ok := bucketOf(dir, c.Path)
		if !ok || b < 0 || b >= len(byBucket) {
			return nil, fmt.Errorf("%w: partition wrote %s, outside any bucket", ErrDuckDB, c.Path)
		}
		byBucket[b] = append(byBucket[b], c)
	}
	return byBucket, nil
}

// bucketOf is the bucket of a file Partition wrote under dir: the
// bucket_id=N directory directly below dir.
func bucketOf(dir, path string) (int, bool) {
	rel, err := filepath.Rel(dir, path)
	if err != nil {
		return 0, false
	}
	seg, _, _ := strings.Cut(filepath.ToSlash(rel), "/")
	v, ok := strings.CutPrefix(seg, "bucket_id=")
	if !ok {
		return 0, false
	}
	n, err := strconv.Atoi(v)
	return n, err == nil
}

// SortTo writes src's rows sorted by key bytes, a key's by within (SQL
// ORDER BY terms; none leaves their order to duckdb), to the Parquet file out
// (LZ4, read straight back by the encoder) and returns the rows written.
func (d *Duck) SortTo(ctx context.Context, s Session, src, out string, within ...string) (int64, error) {
	order := strings.Join(append([]string{KeyBytes}, within...), ", ")
	return d.Transcode(ctx, s, fmt.Sprintf("SELECT * FROM (%s) ORDER BY %s", src, order), out)
}

// Transcode writes src's rows, in their order, to the Parquet file out
// (ORC's stream path: the encoder checks the order).
func (d *Duck) Transcode(ctx context.Context, s Session, src, out string) (int64, error) {
	s.Ordered = true
	sql := fmt.Sprintf("COPY (%s) TO %s (FORMAT parquet, COMPRESSION lz4, ROW_GROUP_SIZE 65536, RETURN_STATS);\n", src, Quote(out))
	o, err := d.Run(ctx, s, sql)
	if err != nil {
		return 0, err
	}
	stats, err := parseStats(o)
	if err != nil {
		return 0, err
	}
	var n int64
	for _, c := range stats {
		n += c.Rows
	}
	return n, nil
}
