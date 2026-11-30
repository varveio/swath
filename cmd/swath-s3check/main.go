// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

// Command swath-s3check, the S3 listing contract checker, checks an
// S3-compatible endpoint's listing behavior against AWS's documentation and
// recorded AWS results. It plants small fixtures under a fresh prefix of a
// scratch bucket, sends listing (and a few write) requests, judges each
// answer, prints a verdict a check, and deletes exactly what it wrote. It
// uses none of Swath's listing code: requests are signed with the AWS
// SDK's SigV4 signer and sent and parsed here, so answers are judged as the
// store sent them. A pass covers the checks that ran, on that endpoint and
// configuration; it certifies nothing else.
//
// AWS S3 is the control: every check of an earlier build of the checker (27
// checks, before key-charset's empty-segment probe and conditional-put's
// read-backs) conformed there on 2026-11-29; a run of this one is pending. A
// check that fails on AWS needs investigating: the check, or AWS, has
// changed.
//
//	go run ./cmd/swath-s3check -endpoint https://t3.storage.dev -region auto \
//	  -bucket scratch [-versions-bucket scratch-versioned] -receipt run.json
//
// A store that cannot be written to (swath-replay) is judged on a fixture:
// -fixture FILE -root ROOT writes the keys the listing checks plant, and
// -read-only -root ROOT runs those checks against a store that holds them
// (with -anonymous, requests go unsigned).
//
// -report RECEIPT prints a receipt as a Markdown report for the store's
// provider, from the receipt alone.
//
// A verdict is conforms, deviates (a documented rule is broken; severity
// silent, stop or minor), differs (AWS does otherwise but promises
// nothing), skipped (the run lacks what it needs, or the store refuses
// fixture keys it needs) or error. Exit status: 0, 1 if a check deviates,
// 2 if a check could not be judged, the setup failed, or the cleanup could
// not show everything deleted (it prints the command that finishes it). A
// check's listing that gets no answer within -timeout is the store hanging:
// a deviation (stop), exit 1. Any other answer lost (a write's or a read's,
// a cut connection, any request of the preflight or the cleanup) is an
// error of the run, exit 2.
package main

import (
	"context"
	"crypto/rand"
	"encoding/binary"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/url"
	"os"
	"os/signal"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	v4 "github.com/aws/aws-sdk-go-v2/aws/signer/v4"
	"github.com/aws/aws-sdk-go-v2/config"
)

type options struct {
	endpoint, region, bucket, versions, prefix string
	only, skip                                 string
	costly                                     bool
	seed                                       uint64
	receipt, journal, cleanup, fixture, root   string
	report                                     string
	keep, list, virtualHost, recordEndpoint    bool
	anonymous, verbose, version                bool
	readOnly, plantOnly                        bool
	timeout                                    time.Duration
	set                                        map[string]bool // the flags given, by name
}

// defaultSeed is -seed's default: order-random's corpus as published.
const defaultSeed = 20261127

func main() {
	os.Exit(run(os.Args[1:], os.Stdout, os.Stderr))
}

// run is the command on args: the report, the summary and the commands
// it suggests go to stdout, usage and failures to stderr. It returns the
// exit status.
func run(args []string, stdout, stderr io.Writer) int {
	fs, o := flags(stderr)
	switch err := fs.Parse(args); {
	case errors.Is(err, flag.ErrHelp):
		return 0
	case err != nil:
		return 2 // the flag set has printed it, with the usage
	case fs.NArg() > 0:
		return fail(stderr, fmt.Errorf("unexpected arguments %q: the command takes flags only (see -h)", fs.Args()))
	}
	fs.Visit(func(f *flag.Flag) { o.set[f.Name] = true })
	return o.main(stdout, stderr)
}

// flags is the command's flag set, which parses into the options.
func flags(stderr io.Writer) (*flag.FlagSet, *options) {
	fs := flag.NewFlagSet("swath-s3check", flag.ContinueOnError)
	fs.SetOutput(stderr)
	fs.Usage = func() {
		fmt.Fprint(stderr, `swath-s3check: check an S3 endpoint's listing behavior against AWS's
documentation and recorded AWS results. It writes small fixtures under a fresh
prefix of a scratch bucket and deletes exactly what it wrote; keep the journal
it names until its cleanup succeeds. -list shows the checks.

usage: swath-s3check -endpoint URL -region REGION -bucket SCRATCH [-versions-bucket SCRATCH-VERSIONED] [flags]
       swath-s3check -report RECEIPT.json > report.md

Exit status: 0 no check deviated or erred; 1 a check deviates (a check's
listing that gets no answer within -timeout counts: the store hangs); 2 an
error of the run: a check not judged, the setup failed, any other answer
lost (a write's or a read's, a cut connection, any request of the preflight
or the cleanup), or a cleanup that could not show everything deleted (the
command that finishes it is printed).

`)
		fs.PrintDefaults()
	}
	o := &options{set: map[string]bool{}}
	fs.StringVar(&o.endpoint, "endpoint", "", "the store's S3 endpoint URL")
	fs.StringVar(&o.region, "region", "us-east-1", "the region requests are signed for")
	fs.StringVar(&o.bucket, "bucket", "", "a scratch bucket the checks write to")
	fs.StringVar(&o.versions, "versions-bucket", "", "a scratch bucket with versioning on, for the versions checks")
	fs.StringVar(&o.prefix, "prefix", "swath-s3check/", "the folder each run's prefix is made under")
	fs.StringVar(&o.only, "run", "", "run only these checks (comma-separated ids)")
	fs.StringVar(&o.skip, "skip", "", "skip these checks (comma-separated ids)")
	fs.BoolVar(&o.costly, "costly", false, "also run the checks that write hundreds of objects")
	fs.Uint64Var(&o.seed, "seed", defaultSeed, "the seed of order-random's corpus")
	fs.StringVar(&o.receipt, "receipt", "", "write the receipt (every exchange of the checks, as JSON) to this file")
	fs.StringVar(&o.journal, "journal", "", "the journal of the run's writes (default swath-s3check-RUN.journal); with -read-only, the -plant-only run's, read")
	fs.StringVar(&o.cleanup, "cleanup", "", "delete what an earlier run's journal records, and exit")
	fs.BoolVar(&o.keep, "keep", false, "leave the run's objects in place")
	fs.StringVar(&o.fixture, "fixture", "", "write the keys the checks that only list would plant under -root, as a swath-replay .tsv fixture, and exit")
	fs.BoolVar(&o.plantOnly, "plant-only", false, "plant the listing checks' fixtures and keep them, judging nothing: judge later with -read-only -journal, clean up with -cleanup")
	fs.BoolVar(&o.readOnly, "read-only", false, "the store already holds the fixtures (of -journal's -plant-only run, or -fixture's under -root): write nothing, skip the checks that write")
	fs.StringVar(&o.root, "root", "", "the run's prefix, with -fixture and -read-only (default: a fresh one under -prefix)")
	fs.BoolVar(&o.list, "list", false, "print the checks and exit")
	fs.BoolVar(&o.version, "version", false, "print the build and exit")
	fs.StringVar(&o.report, "report", "", "print a -receipt file as a Markdown report for the store's provider, and exit (reads nothing else)")
	fs.BoolVar(&o.verbose, "v", false, "after each check that does not conform, print its rule and every finding")
	fs.BoolVar(&o.virtualHost, "virtual-host", false, "address the bucket in the host name, not the path")
	fs.BoolVar(&o.anonymous, "anonymous", false, "send requests unsigned (a public bucket, or a local swath-replay)")
	fs.BoolVar(&o.recordEndpoint, "record-endpoint", false, "record the endpoint host as given (default: account-like labels masked)")
	fs.DurationVar(&o.timeout, "timeout", 30*time.Second, "how long a request may take")
	return fs, o
}

// fail reports err on w: exit status 2.
func fail(w io.Writer, err error) int {
	fmt.Fprintln(w, "swath-s3check:", err)
	return 2
}

// main runs what the options ask. The run owns, in order: the signal
// context, the stores, the journal (created by setup, closed by finish),
// and the objects the journal records (deleted by finish).
func (o *options) main(stdout, stderr io.Writer) int {
	if o.version {
		fmt.Fprintln(stdout, "swath-s3check "+buildVersion())
		return 0
	}
	if err := o.alone(); err != nil {
		return fail(stderr, err)
	}
	if o.report != "" {
		if err := report(stdout, o.report); err != nil {
			return fail(stderr, err)
		}
		return 0
	}
	checks, err := o.selected()
	if err != nil {
		return fail(stderr, err)
	}
	if o.list {
		printCatalog(stdout, catalog(o.seed))
		return 0
	}
	planted, err := o.validate()
	if err != nil {
		return fail(stderr, err)
	}
	if o.fixture != "" {
		n, err := writeFixture(o.fixture, o.root, checks)
		if err != nil {
			return fail(stderr, err)
		}
		fmt.Fprintf(stdout, "%d keys under %s in %s\n", n, o.root, o.fixture)
		return 0
	}

	ctx, stopSignals := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stopSignals()
	stores, secrets, err := o.stores(ctx)
	if err != nil {
		return fail(stderr, err)
	}
	u, _ := url.Parse(o.endpoint)
	scrub := scrubber(secrets, account.FindAllString(u.Host, -1))
	if o.cleanup != "" {
		return o.cleanupJournal(ctx, stdout, stderr, stores, scrub)
	}
	started := time.Now()
	r, jpath, err := o.setup(stores, scrub, planted, started)
	if err != nil {
		return fail(stderr, err)
	}
	fmt.Fprintf(stdout, "swath-s3check %s: %s bucket %s, prefix %s, journal %s\n", buildVersion(), o.recordedEndpoint(), o.bucket, r.root, jpath)
	var results []*result
	perr := r.preflight(ctx)
	if r.bucketVersioning != "" {
		fmt.Fprintf(stdout, "bucket %s has versioning %s: the cleanup deletes the versions the run makes there by id\n", o.bucket, strings.ToLower(r.bucketVersioning))
	}
	if perr == nil {
		results = r.run(ctx, checks)
	}
	interrupted := ctx.Err() != nil
	// From here a second Ctrl-C ends the process: the cleanup that follows
	// may be stopped that way, and its journal names what to finish.
	stopSignals()
	left, err := o.finish(r, jpath, stores)
	if err != nil {
		fmt.Fprintf(stdout, "finish the cleanup with: %s\n", o.cleanupCommand(jpath))
		return fail(stderr, err)
	}
	if perr != nil {
		o.settle(stdout, r, jpath, left)
		return fail(stderr, errors.New(scrub.text(perr.Error()))) // it may quote the store's answer
	}

	rc := o.newReceipt(started, r, results, left, interrupted)
	rc.summary(stdout, o.verbose)
	if interrupted {
		fmt.Fprintln(stdout, "interrupted: the remaining checks were not run")
	}
	if o.plantOnly {
		fmt.Fprintf(stdout, "judge it with: %s\n", o.readOnlyCommand(jpath))
	}
	o.settle(stdout, r, jpath, left)
	if o.receipt != "" {
		// Checked again where the journal is kept: a -receipt that reaches it
		// by another path (a link made since the setup) would be renamed over
		// it. The cleanup command is printed above.
		if err := o.receiptIsNot(jpath); r.j != nil && err != nil {
			return fail(stderr, err)
		}
		if err := rc.write(o.receipt); err != nil {
			return fail(stderr, err)
		}
	}
	return exit(results, left, interrupted)
}

// recordedEndpoint is the endpoint as the run prints and records it:
// scheme, host (account-like labels masked unless -record-endpoint) and
// path.
func (o *options) recordedEndpoint() string {
	u, _ := url.Parse(o.endpoint)
	path := strings.TrimSuffix(u.EscapedPath(), "/") // escaped as given: /a%3Fb is a path, not a query
	if !o.recordEndpoint {
		path = account.ReplaceAllString(path, "ACCOUNT")
	}
	return redactHost(u.Scheme, u.Host, o.recordEndpoint) + path
}

// newReceipt is the receipt of r's run: its results, what the cleanup
// left, and what repeating it needs.
func (o *options) newReceipt(started time.Time, r *runner, results []*result, left []string, interrupted bool) *receipt {
	c := runConfig{Seed: o.seed, VirtualHost: o.virtualHost, Anonymous: o.anonymous, Costly: o.costly, Timeout: o.timeout.String()}
	if o.only != "" {
		c.Only = strings.Split(o.only, ",")
	}
	if o.skip != "" {
		c.Skip = strings.Split(o.skip, ",")
	}
	switch {
	case o.plantOnly:
		c.Mode = "plant-only"
	case o.readOnly:
		c.Mode = "read-only"
		if o.journal != "" {
			c.Journal = filepath.Base(o.journal) // the directory is the operator's
		}
	}
	rc := &receipt{Schema: receiptSchema, Tool: "swath-s3check", Version: buildVersion(), Started: started, Endpoint: o.recordedEndpoint(),
		Region: o.region, Bucket: o.bucket, Versions: o.versions, Prefix: r.root, Config: c, Results: results,
		Completed: !interrupted, Cleanup: cleanupOf(r.j != nil, o.keep, left)}
	if interrupted {
		rc.Stopped = "interrupted: the checks after the last result were not run"
	}
	rc.tally()
	rc.Requests.Preflight, rc.Requests.Cleanup = r.preflightRequests, r.cleanupRequests
	return rc
}

// storeFlags say where a run's stores are and how to reach them: all that
// -cleanup takes besides the journal.
var storeFlags = []string{"endpoint", "region", "bucket", "versions-bucket", "virtual-host", "anonymous", "record-endpoint", "timeout"}

// alone refuses a flag given beside one that would ignore it: -report
// reads a receipt alone, and -cleanup takes only where the stores are.
func (o *options) alone() error {
	only := func(mode string, allowed ...string) error {
		var extra []string
		for name := range o.set {
			if name != mode && !slices.Contains(allowed, name) {
				extra = append(extra, "-"+name)
			}
		}
		if len(extra) == 0 {
			return nil
		}
		slices.Sort(extra)
		return fmt.Errorf("-%s does not take %s (see -h)", mode, strings.Join(extra, " "))
	}
	switch {
	case o.report != "":
		return only("report")
	case o.cleanup != "":
		return only("cleanup", storeFlags...)
	}
	return nil
}

// validate refuses flags that do not go together. For -read-only
// -journal it reads the -plant-only run's journal and returns its
// entries; its prefix is the run's unless -root names one. -plant-only
// keeps what it plants: its next phases need it.
func (o *options) validate() ([]entry, error) {
	o.keep = o.keep || o.plantOnly
	var planted []entry
	if o.readOnly && o.journal != "" {
		es, err := readJournal(o.journal)
		if err != nil {
			return nil, err
		}
		if _, root := storedKeys(es); o.root == "" {
			o.root = root
		}
		planted = es
	}
	switch {
	case o.plantOnly && (o.readOnly || o.fixture != "" || o.cleanup != ""):
		return nil, errors.New("-plant-only is a run of its own: not with -read-only, -fixture or -cleanup")
	case o.fixture != "" && o.root == "":
		return nil, errors.New("-fixture needs -root")
	case o.readOnly && o.root == "":
		return nil, errors.New("-read-only needs -root, or -journal of the -plant-only run")
	case o.root != "" && o.fixture == "" && !o.readOnly:
		return nil, errors.New("-root is for -fixture and -read-only; a run that writes makes a fresh prefix under -prefix")
	case o.root != "":
		if err := checkRoot(o.root); err != nil {
			return nil, err
		}
	}
	if o.fixture != "" {
		return planted, nil // it writes a file: no store
	}
	switch {
	case o.endpoint == "" || o.bucket == "":
		return nil, errors.New("-endpoint and -bucket are required (see -h)")
	case o.versions == o.bucket:
		return nil, fmt.Errorf("-versions-bucket %s is -bucket: give a second bucket, with versioning on (the run writes its preflight object to each, and cleans up each bucket's writes on their own: the other's would look like another run's)", o.versions)
	}
	if err := o.receiptIsNot(o.journal); err != nil {
		return nil, err
	}
	return planted, nil
}

// receiptIsNot refuses a -receipt that names the journal at path: it
// would be written over what the cleanup needs.
func (o *options) receiptIsNot(path string) error {
	if o.receipt != "" && path != "" && sameFile(o.receipt, path) {
		return fmt.Errorf("-receipt %s is the journal: it would be written over what the cleanup needs", o.receipt)
	}
	return nil
}

// cleanupJournal is -cleanup: it deletes what an earlier run's journal
// records. Ctrl-C stops it; the journal stays for another try.
func (o *options) cleanupJournal(ctx context.Context, stdout, stderr io.Writer, stores map[string]*store, scrub redactor) int {
	es, err := readJournal(o.cleanup)
	if err != nil {
		return fail(stderr, err)
	}
	left := cleanup(ctx, stores, es, patience)
	for _, l := range left {
		fmt.Fprintln(stdout, "left:", scrub.text(l))
	}
	fmt.Fprintf(stdout, "cleaned up %s: %d entries, %d left\n", o.cleanup, len(es), len(left))
	if len(left) > 0 || ctx.Err() != nil {
		return 2
	}
	return 0
}

// setup makes the run's runner: its prefix (a fresh one, or -read-only's)
// and phase, and, for a run that writes, its journal, which finish closes.
// It returns the journal's path as the run prints it.
func (o *options) setup(stores map[string]*store, scrub redactor, planted []entry, started time.Time) (*runner, string, error) {
	r := &runner{bucket: stores[bucketStore], vers: stores[versionsStore], root: o.root, scrub: scrub, timeout: o.timeout, patience: patience}
	if o.readOnly {
		r.phase = readOnly
		if o.journal != "" {
			if err := bound(stores, planted); err != nil {
				return nil, "", fmt.Errorf("-journal %s: %w", o.journal, err)
			}
			r.stored, _ = storedKeys(planted)
		}
		return r, "none (-read-only)", nil
	}
	if o.plantOnly {
		r.phase = plantOnly
	}
	var rnd [8]byte
	rand.Read(rnd[:])
	root, err := runRoot(o.prefix, started, binary.BigEndian.Uint64(rnd[:]))
	if err != nil {
		return nil, "", err
	}
	r.root = root
	jpath := o.journal
	if jpath == "" {
		jpath = "swath-s3check-" + strings.ReplaceAll(strings.TrimSuffix(strings.TrimPrefix(root, o.prefix), "/"), "/", "-") + ".journal"
	}
	if r.j, err = createJournal(jpath, root, r.bucket, r.vers); err != nil {
		return nil, "", err
	}
	// Only now that the journal exists does sameFile see through a -receipt
	// that names it by another path (a linked directory, another case on a
	// case-insensitive filesystem). Nothing has been written: the journal
	// holds its header alone.
	if err := o.receiptIsNot(jpath); err != nil {
		r.j.close()
		os.Remove(jpath)
		return nil, "", err
	}
	return r, jpath, nil
}

// finish closes the run's journal and, unless the run keeps its objects,
// deletes what the journal records. It returns what the cleanup could not
// show deleted, scrubbed: it quotes answers, which may echo what
// identifies the caller.
func (o *options) finish(r *runner, jpath string, stores map[string]*store) ([]string, error) {
	if r.j == nil {
		return nil, nil
	}
	if err := r.j.close(); err != nil {
		return nil, err
	}
	if o.keep {
		return nil, nil
	}
	es, err := readJournal(jpath)
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	defer cancel()
	sent := sentBy(r.bucket, r.vers)
	left := cleanup(ctx, stores, es, r.patience)
	r.cleanupRequests = sentBy(r.bucket, r.vers) - sent
	for i, l := range left {
		left[i] = r.scrub.text(l)
	}
	return left, nil
}

// settle prints what the cleanup left and the command that finishes it,
// or, for a run that kept its objects, the command that deletes them; a
// journal whose cleanup left nothing is removed.
func (o *options) settle(w io.Writer, r *runner, jpath string, left []string) {
	for _, l := range left {
		fmt.Fprintln(w, "left:", l)
	}
	switch {
	case len(left) > 0:
		fmt.Fprintf(w, "finish the cleanup with: %s\n", o.cleanupCommand(jpath))
	case r.j == nil: // it wrote nothing
	case o.keep:
		fmt.Fprintf(w, "clean up with: %s\n", o.cleanupCommand(jpath))
	default:
		os.Remove(jpath)
	}
}

// cleanupCommand is the command that finishes this run's cleanup: every
// flag that says where its objects are and how to reach them.
func (o *options) cleanupCommand(journal string) string {
	return program() + " " + shellJoin(append(o.storeArgs(), "-cleanup", journal))
}

// readOnlyCommand judges what a -plant-only run planted.
// It selects the same checks, with the same corpus.
func (o *options) readOnlyCommand(journal string) string {
	args := append(o.storeArgs(), "-read-only", "-journal", journal)
	if o.only != "" {
		args = append(args, "-run", o.only)
	}
	if o.skip != "" {
		args = append(args, "-skip", o.skip)
	}
	if o.costly {
		args = append(args, "-costly")
	}
	if o.seed != defaultSeed {
		args = append(args, "-seed", strconv.FormatUint(o.seed, 10))
	}
	return program() + " " + shellJoin(args)
}

func (o *options) storeArgs() []string {
	args := []string{"-endpoint", o.endpoint, "-region", o.region, "-bucket", o.bucket}
	if o.versions != "" {
		args = append(args, "-versions-bucket", o.versions)
	}
	if o.virtualHost {
		args = append(args, "-virtual-host")
	}
	if o.anonymous {
		args = append(args, "-anonymous")
	}
	return args
}

// goRun runs swath-s3check from a checkout of the repository.
const goRun = "go run ./cmd/swath-s3check"

// program is this program as it was invoked, for the commands a run
// prints: the binary of a release archive, or a build of a checkout, is the
// one that wrote the journal and reads it back.
func program() string { return programAt(os.Args[0]) }

// programAt is the program invoked as arg0, quoted for the shell. A binary
// `go run` built ($WORK/b001/exe/NAME) is deleted when it exits, so its
// command is goRun.
func programAt(arg0 string) string {
	exe := filepath.Dir(arg0)
	if filepath.Base(exe) == "exe" && strings.HasPrefix(filepath.Base(filepath.Dir(filepath.Dir(exe))), "go-build") {
		return goRun
	}
	return shellJoin([]string{arg0})
}

// command is the shell command running swath-s3check with args from a
// checkout: a report's reader has a clone, not the run's binary.
func command(args []string) string { return goRun + " " + shellJoin(args) }

// shellJoin is args as shell words, each quoted where the shell would split
// or expand it.
func shellJoin(args []string) string {
	q := make([]string, len(args))
	for i, a := range args {
		if a != "" && strings.Trim(a, "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789-_./:=@,+%") == "" {
			q[i] = a
		} else {
			q[i] = "'" + strings.ReplaceAll(a, "'", `'\''`) + "'"
		}
	}
	return strings.Join(q, " ")
}

// sameFile reports whether paths a and b name one file: the same file when
// both exist, else the same absolute path.
func sameFile(a, b string) bool {
	fa, errA := os.Stat(a)
	fb, errB := os.Stat(b)
	if errA == nil && errB == nil {
		return os.SameFile(fa, fb)
	}
	absA, errA := filepath.Abs(a)
	absB, errB := filepath.Abs(b)
	return errA == nil && errB == nil && absA == absB
}

// selected is the catalog narrowed by -run, -skip and -costly.
func (o *options) selected() ([]check, error) {
	all := catalog(o.seed)
	ids := func(s string) ([]string, error) {
		if s == "" {
			return nil, nil
		}
		out := strings.Split(s, ",")
		for _, id := range out {
			if !slices.ContainsFunc(all, func(c check) bool { return c.id == id }) {
				return nil, fmt.Errorf("no check %q (see -list)", id)
			}
		}
		return out, nil
	}
	only, err := ids(o.only)
	if err != nil {
		return nil, err
	}
	skip, err := ids(o.skip)
	if err != nil {
		return nil, err
	}
	var out []check
	for _, c := range all {
		switch {
		case slices.Contains(skip, c.id):
		case len(only) > 0:
			if slices.Contains(only, c.id) {
				out = append(out, c)
			}
		case c.costly && !o.costly:
		default:
			out = append(out, c)
		}
	}
	return out, nil
}

// stores builds the stores the run uses (signed with the AWS SDK's
// default credential chain: environment, shared files), and what they
// sign with (access key ids and session tokens, renewals included), for
// the scrubber.
func (o *options) stores(ctx context.Context) (map[string]*store, *signingSecrets, error) {
	u, err := url.Parse(o.endpoint)
	if err != nil || u.Scheme == "" || u.Host == "" {
		return nil, nil, fmt.Errorf("-endpoint %q: not a URL", o.endpoint)
	}
	if u.User != nil { // it would be printed in the commands this tool suggests
		return nil, nil, errors.New("-endpoint: credentials in the URL are not accepted; use the AWS credential chain")
	}
	var provider aws.CredentialsProvider
	secrets := secretsOf()
	if !o.anonymous {
		cfg, err := config.LoadDefaultConfig(ctx, config.WithRegion(o.region))
		if err != nil {
			return nil, nil, err
		}
		creds, err := cfg.Credentials.Retrieve(ctx)
		if err != nil {
			return nil, nil, fmt.Errorf("credentials: %w (or -anonymous)", err)
		}
		secrets.add(creds.AccessKeyID)
		secrets.add(creds.SecretAccessKey) // never sent; scrubbed should a store echo it
		secrets.add(creds.SessionToken)
		provider = cfg.Credentials
	}
	signer := v4.NewSigner(func(s *v4.SignerOptions) { s.DisableURIPathEscaping = true })
	mk := func(name, bucket string) *store {
		return &store{name: name, http: httpClient(o.timeout), signer: signer, creds: provider, endpoint: u,
			region: o.region, bucket: bucket, virtualHost: o.virtualHost, secrets: secrets}
	}
	stores := map[string]*store{bucketStore: mk(bucketStore, o.bucket)}
	if o.versions != "" {
		stores[versionsStore] = mk(versionsStore, o.versions)
	}
	return stores, secrets, nil
}
