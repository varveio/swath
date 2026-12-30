// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"maps"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/varveio/swath/internal/plains3"
)

// Verdicts. A run that a cap, a signal or the store cut short proves nothing
// of swath either way.
const (
	pass       = "pass"
	fail       = "fail"
	incomplete = "incomplete"
)

// report is the check report: what ran against what, and how it compared.
type report struct {
	Version  int       `json:"fieldtest_report"`
	Verdict  string    `json:"verdict"`
	Reason   string    `json:"reason,omitempty"`
	Target   string    `json:"target"`
	Bucket   string    `json:"bucket"`
	Revision string    `json:"revision"`
	Digest   string    `json:"corpus_sha256"`
	Record   string    `json:"record_sha256"`
	Swath    string    `json:"swath_version"`
	Binary   string    `json:"swath_sha256"`
	Started  time.Time `json:"started_at"`
	Finished time.Time `json:"finished_at"`
	Requests int64     `json:"requests"`
	Cap      int64     `json:"request_cap"`
	Runs     []run     `json:"runs"`
	dir      string    // where it was written
}

// run is one case of the check.
type run struct {
	Case     string   `json:"case"`
	Verdict  string   `json:"verdict"`
	Reason   string   `json:"reason,omitempty"`
	Args     []string `json:"args,omitempty"`
	Exit     int      `json:"exit"`
	Cause    string   `json:"cause,omitempty"`
	Requests int64    `json:"requests"`
	Rows     int      `json:"rows"`
	*differences
}

// checker runs one check. It reads the store and writes only to dir.
type checker struct {
	t      target
	c      credentials
	bin    string // the swath binary
	dir    string // absolute; for the datasets, swath's reports and logs, and the report
	want   []row
	report report
}

// check lists the target with the swath binary bin, as a user would, and
// compares each answer with the fill record. What it leaves is in dir, or in
// a new temporary directory for "". The error is why it could not begin; the
// verdict is the report's.
func check(ctx context.Context, t target, c credentials, bin, record, dir string, verifyStore bool) (*report, error) {
	want, sum, err := readRecord(record, t)
	if err != nil {
		return nil, err
	}
	k := &checker{t: t, c: c, want: want, report: report{Version: 1, Target: t.name, Bucket: t.bucket, Revision: t.revision,
		Digest: t.digest(), Record: sum, Started: time.Now().UTC(), Cap: t.caps.checkRequests}}
	if k.bin, err = filepath.Abs(bin); err != nil {
		return nil, err
	}
	b, err := os.ReadFile(k.bin)
	if err != nil {
		return nil, err
	}
	h := sha256.Sum256(b)
	k.report.Binary = hex.EncodeToString(h[:])
	if k.dir, err = emptyDir(dir); err != nil {
		return nil, err
	}
	k.report.dir = k.dir
	env, err := k.env()
	if err != nil {
		return nil, err
	}
	version := exec.CommandContext(ctx, k.bin, "version")
	version.Dir, version.Env = k.dir, env
	v, err := version.Output()
	if err != nil {
		if dir == "" {
			os.RemoveAll(k.dir) // made above, and nothing is in it to look at
		}
		return nil, fmt.Errorf("%s version: %w", bin, err)
	}
	k.report.Swath, _, _ = strings.Cut(string(v), "\n")

	ctx, cancel := withTimeCap(ctx, t.caps.checkTime, fmt.Errorf("the check took longer than %s", t.caps.checkTime))
	defer cancel()
	cases := []func(context.Context) run{
		func(ctx context.Context) run { return k.list(ctx, 1) },
		func(ctx context.Context) run { return k.list(ctx, 64) },
		k.du,
		k.anonymous,
	}
	if verifyStore {
		cases = slices.Insert(cases, 0, k.store)
	}
	for _, f := range cases {
		r := f(ctx)
		k.report.Requests += r.Requests
		k.report.Runs = append(k.report.Runs, r)
		if r.Verdict == incomplete {
			break // the cap or the time is spent, or the store does not answer
		}
	}
	k.report.conclude()
	b, err = json.MarshalIndent(k.report, "", "  ")
	if err != nil {
		return nil, err
	}
	return &k.report, os.WriteFile(filepath.Join(k.dir, "report.json"), append(b, '\n'), 0o644)
}

// conclude is the verdict of all the runs: a failure stands whatever else
// was cut short, and only a check whose every run passed passes.
func (r *report) conclude() {
	r.Verdict, r.Finished = pass, time.Now().UTC()
	for _, want := range []string{fail, incomplete} {
		for _, c := range r.Runs {
			if c.Verdict == want {
				r.Verdict, r.Reason = want, c.Case+": "+c.Reason
				return
			}
		}
	}
}

// source is what every run lists: the corpus's root.
func (k *checker) source() string { return "s3://" + k.t.bucket + "/" + k.t.prefix() }

// list writes the listing to a dataset at one worker count and holds its
// physical rows to the record.
func (k *checker) list(ctx context.Context, workers int) run {
	name := fmt.Sprintf("list-w%d", workers)
	out := filepath.Join(k.dir, name)
	r, s := k.swath(ctx, name, "list", k.source(), "--workers", strconv.Itoa(workers), "-o", out)
	if r.Verdict != "" || !s.complete(&r) {
		return r
	}
	rows, err := readDataset(ctx, out)
	if ctx.Err() != nil {
		return r.cut(context.Cause(ctx))
	}
	if err != nil {
		return r.failed("%v", err)
	}
	r.Rows = len(rows)
	return r.compared(compare(k.want, rows))
}

// total is one row of swath du's JSON lines for a bucket
// (docs/reference/du-rows.md): every field but dirs, which a bucket's rows
// do not have.
type total struct {
	RowType          string    `json:"row_type"`
	Depth            int       `json:"depth"`
	Prefix           string    `json:"prefix"`
	Objects          int64     `json:"objects"`
	Size             int64     `json:"size"`
	SizeMissing      int64     `json:"size_missing"`
	Allocated        *int64    `json:"allocated_bytes"` // null: a bucket has none
	AllocatedMissing int64     `json:"allocated_bytes_missing"`
	Modified         time.Time `json:"max_last_modified"`
	Primary          string    `json:"primary"`
	Sort             string    `json:"sort"`
	LinksOnce        bool      `json:"links_once"`
}

// duDepth reaches each suite's folder.
const duDepth = 2

// totals are the rows swath du is to print for the record's objects.
func totals(root string, want []row) []total {
	at := map[string]*total{}
	for _, w := range want {
		prefix := root
		for depth := 0; ; depth++ {
			s := at[prefix]
			if s == nil {
				s = &total{RowType: "prefix", Depth: depth, Prefix: prefix, Primary: "size", Sort: "name"}
				if depth == 0 {
					s.RowType = "total"
				}
				at[prefix] = s
			}
			s.Objects, s.Size, s.AllocatedMissing = s.Objects+1, s.Size+w.size, s.AllocatedMissing+1
			if w.modified.After(s.Modified) {
				s.Modified = w.modified
			}
			i := strings.IndexByte(w.key[len(prefix):], '/')
			if i < 0 || depth == duDepth {
				break
			}
			prefix = w.key[:len(prefix)+i+1]
		}
	}
	var out []total
	for _, s := range at {
		out = append(out, *s)
	}
	slices.SortFunc(out, func(a, b total) int { return strings.Compare(a.Prefix, b.Prefix) })
	return out
}

// du holds swath du's totals, and its rows' order, to the record.
func (k *checker) du(ctx context.Context) run {
	r, s := k.swath(ctx, "du", "du", k.source(), "--depth", strconv.Itoa(duDepth), "--format", "jsonl")
	if r.Verdict != "" || !s.complete(&r) {
		return r
	}
	rows, d, err := compareTotals(totals(k.t.prefix(), k.want), s.stdout)
	if r.Rows = rows; err != nil {
		return r.failed("row %d of the totals: %v", rows+1, err)
	}
	return r.compared(d)
}

// compareTotals holds the JSON lines swath du printed to want, field by
// field: a field that is absent or null is not one that is zero. It returns
// how many rows it read.
func compareTotals(want []total, stdout []byte) (rows int, d differences, err error) {
	dec := json.NewDecoder(bytes.NewReader(stdout))
	dec.UseNumber()
	for ; ; rows++ {
		var got map[string]any
		if err := dec.Decode(&got); errors.Is(err, io.EOF) {
			break
		} else if err != nil {
			return rows, d, err
		}
		if rows >= len(want) {
			d.add("row %d: %q is extra", rows+1, got["prefix"])
			continue
		}
		b, err := json.Marshal(want[rows])
		if err != nil {
			return rows, d, err
		}
		var fields map[string]any
		wdec := json.NewDecoder(bytes.NewReader(b))
		wdec.UseNumber()
		if err := wdec.Decode(&fields); err != nil {
			return rows, d, err
		}
		for _, name := range slices.Sorted(maps.Keys(fields)) {
			g, ok := got[name]
			if name == "max_last_modified" {
				s, _ := g.(string)
				if at, err := time.Parse(time.RFC3339Nano, s); err == nil && micros(at).Equal(micros(want[rows].Modified)) {
					continue
				}
			} else if ok && g == fields[name] {
				continue
			}
			d.add("row %d (%q): %s is %v, want %v", rows+1, want[rows].Prefix, name, g, fields[name])
		}
	}
	for _, w := range want[min(rows, len(want)):] {
		d.add("%q is missing", w.Prefix)
	}
	return rows, d, nil
}

// anonymous is the negative case: the corpus is private, so a listing
// without credentials must fail, and as access_denied.
func (k *checker) anonymous(ctx context.Context) run {
	out := filepath.Join(k.dir, "anonymous")
	r, s := k.swath(ctx, "anonymous", "list", k.source(), "--anonymous", "-o", out)
	if r.Verdict != "" {
		return r
	}
	if r.Exit != 1 || r.Cause != "access_denied" {
		return r.failed("exit %d, cause %q: want exit 1, cause \"access_denied\": %s", r.Exit, r.Cause, s.Outcome.Error)
	}
	if _, err := os.Stat(filepath.Join(out, "manifest.json")); !errors.Is(err, fs.ErrNotExist) {
		return r.failed("the refused listing left a manifest (%v)", err)
	}
	r.Verdict = pass
	return r
}

// store is no run of swath's: the independent listing, which tells a store
// that changed since its fill from a swath that lists it wrong. If it does
// not come to its end, for whatever reason, that says nothing of swath.
func (k *checker) store(ctx context.Context) run {
	r := run{Case: "store"}
	if k.report.Cap <= k.report.Requests {
		return r.cut(k.spent())
	}
	client, err := k.t.client(ctx, k.c, k.report.Cap-k.report.Requests)
	if err != nil {
		return r.cut(err)
	}
	rows, err := k.t.walk(ctx, client, k.c)
	r.Requests, r.Rows = client.Sent(), len(rows)
	switch {
	case ctx.Err() != nil:
		return r.cut(context.Cause(ctx))
	case errors.Is(err, plains3.ErrRequestCap):
		return r.cut(fmt.Errorf("%w: %w", errCap, err))
	case err != nil:
		return r.cut(err)
	}
	return r.compared(compare(k.want, rows))
}

func (r run) failed(format string, args ...any) run {
	r.Verdict, r.Reason = fail, fmt.Sprintf(format, args...)
	return r
}

// cut is r ended before its answer.
func (r run) cut(why error) run {
	r.Verdict, r.Reason = incomplete, why.Error()
	return r
}

func (r run) compared(d differences) run {
	r.Verdict, r.differences = pass, &d
	if d.Count > 0 {
		return r.failed("%d differences, the first: %s", d.Count, d.Sample[0])
	}
	return r
}

// swathReport is what a check reads of swath's own run report.
type swathReport struct {
	Outcome struct {
		Class      string `json:"class"`
		Exit       int    `json:"exit_code"`
		Cause      string `json:"cause"`
		Complete   bool   `json:"complete"`
		StopReason string `json:"stop_reason"`
		Error      string `json:"error"`
	} `json:"outcome"`
	Requests struct {
		Attempts int64 `json:"http_attempts"`
	} `json:"requests"`
	stdout []byte
}

// complete holds a run that was to succeed to its own complete verdict, and
// otherwise fails r.
func (s swathReport) complete(r *run) bool {
	o := s.Outcome
	if r.Exit != 0 || o.Class != "ok" || !o.Complete || o.StopReason != "end_of_scope" {
		*r = r.failed("exit %d, class %q, complete %t, stop reason %q: %s", r.Exit, o.Class, o.Complete, o.StopReason, o.Error)
		return false
	}
	return true
}

// errCap ends a run whose requests passed the check's cap.
var errCap = errors.New("the check's request cap is spent")

// spent is errCap for a run that nothing of the cap is left for.
func (k *checker) spent() error {
	return fmt.Errorf("%w: none is left of %d", errCap, k.report.Cap)
}

// swath runs the binary once, unless nothing is left of the cap. swath has no
// request cap of its own, so this counts the requests as its log tells of
// each and kills the run at the first one past the cap. Two things pass it
// all the same. What is in flight by then (at most a request a worker) is
// sent too. And swath drops request lines when its stderr does not drain
// fast enough, so the live count may be short and the kill late; the run's
// own report has every request, and a run it shows past the cap is
// incomplete whatever it listed. The run's verdict is set only if it was cut
// short or left no report.
func (k *checker) swath(ctx context.Context, name string, args ...string) (run, swathReport) {
	reportPath, logPath := filepath.Join(k.dir, name+".report.json"), filepath.Join(k.dir, name+".log")
	args = append(args, "--s3-region", k.t.region, "--report", reportPath, "--log-format", "json", "-vvv", "--no-progress",
		"--stall-timeout", "1m", "--max-duration", k.t.caps.checkTime.String())
	if k.t.endpoint != "" {
		args = append(args, "--endpoint-url", k.t.endpoint)
	}
	r, s := run{Case: name, Args: args}, swathReport{}
	left := k.report.Cap - k.report.Requests
	if left <= 0 {
		return r.cut(k.spent()), s
	}
	ctx, kill := context.WithCancelCause(ctx)
	defer kill(nil)
	cmd := exec.CommandContext(ctx, k.bin, args...)
	cmd.Dir = k.dir
	env, err := k.env()
	if err != nil {
		return r.failed("%v", err), s
	}
	cmd.Env = append(env, "AWS_ACCESS_KEY_ID="+k.c.id, "AWS_SECRET_ACCESS_KEY="+k.c.secret)
	var stdout bytes.Buffer
	cmd.Stdout = &stdout
	stderr, err := cmd.StderrPipe()
	if err != nil {
		return r.failed("%v", err), s
	}
	log, err := os.Create(logPath)
	if err != nil {
		return r.failed("%v", err), s
	}
	defer log.Close()
	if err := cmd.Start(); err != nil {
		if ctx.Err() != nil { // it was not started for that
			return r.cut(context.Cause(ctx)), s
		}
		return r.failed("%v", err), s
	}
	// The log is written beside the counting: one that cannot be written does
	// not end it.
	kept := bufio.NewWriter(log)
	lines := bufio.NewReader(stderr)
	for {
		line, err := lines.ReadBytes('\n')
		kept.Write(line) // its error stays, and is Flush's
		var e struct {
			Event string `json:"event"`
		}
		if json.Unmarshal(line, &e) == nil && e.Event == "request" {
			if r.Requests++; r.Requests > left {
				kill(errCap)
			}
		}
		if err != nil {
			if !errors.Is(err, io.EOF) {
				kill(fmt.Errorf("swath's requests can no longer be counted: %w", err))
			}
			break
		}
	}
	waitErr, logErr := cmd.Wait(), kept.Flush()
	r.Exit, s.stdout = cmd.ProcessState.ExitCode(), stdout.Bytes()
	b, readErr := os.ReadFile(reportPath)
	if readErr == nil {
		readErr = json.Unmarshal(b, &s)
	}
	r.Cause, r.Requests = s.Outcome.Cause, max(r.Requests, s.Requests.Attempts)
	switch {
	case r.Requests > left:
		r.Verdict, r.Reason = incomplete, fmt.Sprintf("%v: %d requests in this run, %d were left of %d", errCap, r.Requests, left, k.report.Cap)
	case ctx.Err() != nil:
		return r.cut(context.Cause(ctx)), s
	case logErr != nil:
		return r.cut(fmt.Errorf("swath's log is lost: %w", logErr)), s
	case readErr != nil:
		return r.failed("swath left no report (%v, %v); its log is %s", waitErr, readErr, logPath), s
	}
	return r, s
}

// env is the environment of a swath run but for the lister's credentials: a
// home and AWS configuration files that hold nothing, so that neither the
// host's profiles nor its AWS_ENDPOINT_URL reach it.
func (k *checker) env() ([]string, error) {
	home := filepath.Join(k.dir, "home")
	if err := os.MkdirAll(home, 0o755); err != nil {
		return nil, err
	}
	none := filepath.Join(home, "none")
	if err := os.WriteFile(none, nil, 0o644); err != nil {
		return nil, err
	}
	env := []string{"HOME=" + home, "USERPROFILE=" + home, "TMPDIR=" + home, "TMP=" + home, "TEMP=" + home,
		"AWS_CONFIG_FILE=" + none, "AWS_SHARED_CREDENTIALS_FILE=" + none, "AWS_EC2_METADATA_DISABLED=true"}
	// Proxies and trust are the host's to say; Windows needs its root.
	for _, name := range []string{"PATH", "SYSTEMROOT", "HTTPS_PROXY", "https_proxy", "NO_PROXY", "no_proxy", "SSL_CERT_FILE", "SSL_CERT_DIR"} {
		if v, ok := os.LookupEnv(name); ok {
			env = append(env, name+"="+v)
		}
	}
	return env, nil
}
