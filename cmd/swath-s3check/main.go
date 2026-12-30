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
// configuration; it certifies nothing else. AWS S3 is the control: a check
// that fails on AWS needs investigating, as the check or AWS has changed.
//
//	swath-s3check run --endpoint https://t3.storage.dev --region auto \
//	  --bucket scratch [--versions-bucket scratch-versioned]
//
// swath-s3check -h lists the commands: run, list, explain, report, expect,
// cleanup, version, and the advanced fixture plant, judge and export, which
// split a run in phases or judge a store that cannot be written to
// (swath-replay).
//
// A verdict is conforms, deviates (a documented rule is broken; severity
// silent, stop or minor), differs (AWS does otherwise but promises
// nothing), skipped (the run lacks what it needs, or the store refuses
// fixture keys it needs) or error. The exit statuses are usage's.
package main

import (
	"cmp"
	"context"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"encoding/binary"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"path"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"text/tabwriter"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	v4 "github.com/aws/aws-sdk-go-v2/aws/signer/v4"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/varveio/swath/internal/buildinfo"
)

// name is the program's name, as usage and the build line give it.
const name = "swath-s3check"

func main() {
	os.Exit(run(os.Args[1:], os.Stdout, os.Stderr))
}

// options are what a command's flags and environment give it. Each
// command defines only the flags it reads.
type options struct {
	// Where the stores are and how to reach them (connectionFlags).
	endpoint, region, bucket, versions string
	virtualHost, anonymous, noVerify   bool
	caBundle                           string
	timeout                            time.Duration
	// Which checks (selectionFlags).
	only, skip string
	costly     bool
	seed       uint64
	// What a run writes and keeps.
	prefix, journal, root, receipt, junit, expect, target string
	keep, verbose, recordEndpoint                         bool
	phase                                                 phase
	set                                                   map[string]bool // the flags given, by name
}

// defaultSeed is --seed's default: order-random's corpus as published.
const defaultSeed = 20261127

// subcommand is one of the program's commands.
type subcommand struct {
	name     string   // "run", or "fixture plant"
	synopsis string   // what follows the name in usage
	summary  string   // one line, for the list of commands
	about    string   // one paragraph, for the command's -h
	advanced bool     // listed apart, after the everyday commands
	nargs    int      // the arguments it takes besides its flags
	required []string // the flags it cannot do without
	flags    func(o *options, fs *flag.FlagSet)
	run      func(o *options, args []string, stdout, stderr io.Writer) int
}

// commands is every command, in the order usage lists them.
var commands = []*subcommand{
	{name: "run", synopsis: "--endpoint URL --bucket B [--versions-bucket V] [options]",
		summary: "check an endpoint: plant fixtures, judge each check, delete what was written",
		about: `Plants each check's fixture under a fresh prefix of the scratch bucket, sends
the check's requests, judges the answers and deletes exactly what it wrote, as
its journal records. It prints a line a check as it finishes, then a summary;
the receipt keeps every request and answer. With --expect it compares each
outcome with an expectations file, and exits 1 only when one differs. A run
that cannot finish its cleanup prints the command that does.`,
		required: []string{"endpoint", "bucket"}, flags: runFlags, run: (*options).check},
	{name: "list", summary: "list the checks: id, group, basis, what a run needs for each, rule",
		about: `Prints every check, one a line, in the order a run runs them.`,
		run: func(o *options, _ []string, stdout, _ io.Writer) int {
			printCatalog(stdout, catalog(defaultSeed))
			return 0
		}},
	{name: "explain", synopsis: "CHECK", nargs: 1,
		summary: "explain a check: its rule, basis, fixture and what a deviation costs a client",
		about:   `Prints what CHECK asserts and why S3 is held to it, what it plants and asks, and what a client that follows S3's rules experiences where it deviates.`,
		run:     explainCommand},
	{name: "report", synopsis: "RECEIPT", nargs: 1,
		summary: "print a receipt as a Markdown report for the store's engineers",
		about:   `Renders RECEIPT, a run's receipt, as Markdown on standard output, from the receipt alone.`,
		run: func(_ *options, args []string, stdout, stderr io.Writer) int {
			if err := report(stdout, args[0]); err != nil {
				return fail(stderr, err)
			}
			return 0
		}},
	{name: "expect", synopsis: "[--check FILE] RECEIPT", nargs: 1,
		summary: "print an expectations file from a receipt, or compare a receipt with one",
		about: `Without --check, prints an expectations file that RECEIPT meets: a line a
check that did not conform, in catalog order. It refuses the receipt of a run
that erred or did not complete, and writes no file. With --check FILE, compares
RECEIPT with the expectations in FILE as run --expect does: exit 0 when they
match, 1 when an outcome differs, 2 when the run erred.`,
		flags: func(o *options, fs *flag.FlagSet) {
			fs.StringVar(&o.expect, "check", "", "compare RECEIPT with the expectations in this `FILE`")
		},
		run: expectCommand},
	{name: "cleanup", synopsis: "--endpoint URL --bucket B [--versions-bucket V] [options] JOURNAL", nargs: 1,
		summary: "delete what an earlier run's journal records",
		about: `Deletes what JOURNAL, an earlier run's journal, records the run wrote, and
nothing else: give the stores as the run did. Ctrl-C stops it; the journal
stays for another try. It exits 0 once it can show everything deleted.`,
		required: []string{"endpoint", "bucket"}, flags: (*options).connectionFlags, run: (*options).cleanupCommandRun},
	{name: "version", summary: "print the build (also --version)",
		about: `Prints the program's version and commit.`,
		run: func(_ *options, _ []string, stdout, _ io.Writer) int {
			fmt.Fprintf(stdout, "%s %s\n%s\n", name, buildVersion(), buildinfo.Homepage)
			return 0
		}},
	{name: "fixture plant", advanced: true, synopsis: "--endpoint URL --bucket B [options]",
		summary: "plant the listing checks' fixtures and keep them, judging nothing",
		about: `Plants the fixtures of the checks that only list, keeps them and judges
nothing, so that fixture judge can judge them later, as often as wanted. It
prints the command that judges them and the one that deletes them.`,
		required: []string{"endpoint", "bucket"},
		flags: func(o *options, fs *flag.FlagSet) {
			o.phase = plantOnly
			o.connectionFlags(fs)
			o.selectionFlags(fs)
			o.writerFlags(fs)
			o.outputFlags(fs)
		},
		run: (*options).check},
	{name: "fixture judge", advanced: true, synopsis: "--endpoint URL --bucket B (--journal J | --root R) [options]",
		summary: "judge fixtures the store already holds, writing nothing",
		about: `Judges the listing checks on fixtures the store already holds: those a
fixture plant run's journal (--journal) records as stored, or, under --root,
every key fixture export names. It writes nothing; the checks that write are
skipped.`,
		required: []string{"endpoint", "bucket"},
		flags: func(o *options, fs *flag.FlagSet) {
			o.phase = readOnly
			o.connectionFlags(fs)
			o.selectionFlags(fs)
			o.outputFlags(fs)
			o.judgeFlags(fs)
			fs.StringVar(&o.journal, "journal", "", "the fixture plant run's journal `FILE`, read: the prefix and the keys it stored")
			fs.StringVar(&o.root, "root", "", "the run's `PREFIX`, where the fixture is (default: the journal's)")
		},
		run: (*options).check},
	{name: "fixture export", advanced: true, synopsis: "--root R [options] FILE", nargs: 1,
		summary: "write the listing checks' fixture keys as a swath-replay fixture",
		about: `Writes the keys the checks that only list would plant under --root to FILE,
as a swath-replay .tsv fixture, for fixture judge --root to judge a store that
cannot be written to.`,
		required: []string{"root"},
		flags: func(o *options, fs *flag.FlagSet) {
			o.selectionFlags(fs)
			fs.StringVar(&o.root, "root", "", "the `PREFIX` the keys go under, ending in /")
		},
		run: exportCommand},
}

// exitStatuses is what the program's exit status means.
const exitStatuses = `Exit status: 0 no check deviated or erred (with --expect: every outcome is the
expected one); 1 a check deviates (with --expect: an outcome is not the
expected one); 2 a usage error, or an error of the run: a check that could not
finish, a failed setup or preflight, a lost answer, an interrupted run, or a
cleanup that could not show everything deleted (the command that finishes it
is printed). A listing the store answers with a server error after the retries,
while it lists the check's prefix, is not judged and no error of the run. A
check's listing that gets no answer within --timeout is a deviation (stop): the
store hangs.
`

// usage is the program's help: its commands, everyday then advanced, and
// its exit statuses.
func usage(w io.Writer) {
	fmt.Fprintf(w, `usage: %s COMMAND [options] [arguments]

%s checks an S3-compatible endpoint's listing behavior against AWS's
documentation and recorded AWS results. It writes small fixtures under a fresh
prefix of a scratch bucket and deletes exactly what it wrote.
`, name, name)
	tw := tabwriter.NewWriter(w, 0, 4, 2, ' ', 0)
	for _, advanced := range []bool{false, true} {
		fmt.Fprintln(tw, map[bool]string{false: "\nCommands:", true: "\nAdvanced:"}[advanced])
		for _, c := range commands {
			if c.advanced == advanced {
				fmt.Fprintf(tw, "  %s\t%s\n", c.name, c.summary)
			}
		}
	}
	tw.Flush()
	fmt.Fprintf(w, "\n%s\n'%s COMMAND -h' describes a command and its options.\n", exitStatuses, name)
}

// run is the command on args: what a command reports and the commands it
// suggests go to stdout, usage errors and failures to stderr. It returns
// the exit status.
func run(args []string, stdout, stderr io.Writer) int {
	inv, code := parseCommand(args, stdout, stderr)
	if inv == nil {
		return code
	}
	return inv.c.run(inv.o, inv.args, stdout, stderr)
}

// invocation is a command line read: the command, its options and its
// arguments.
type invocation struct {
	c    *subcommand
	o    *options
	args []string
}

// parseCommand reads args. When they ask only for help, or do not make a
// command line, it answers on stdout or stderr and returns no invocation
// and the exit status.
func parseCommand(args []string, stdout, stderr io.Writer) (*invocation, int) {
	if len(args) == 0 {
		fmt.Fprintf(stderr, "%s: no command given\n\n", name)
		usage(stderr)
		return nil, 2
	}
	switch args[0] {
	case "-h", "-help", "--help":
		usage(stdout)
		return nil, 0
	case "-version", "--version":
		args = append([]string{"version"}, args[1:]...)
	}
	words := 1
	if args[0] == "fixture" {
		if len(args) < 2 || strings.HasPrefix(args[1], "-") {
			return nil, fixtureUsage(args[1:], stdout, stderr)
		}
		words = 2
	}
	cmdName := strings.Join(args[:words], " ")
	i := slices.IndexFunc(commands, func(c *subcommand) bool { return c.name == cmdName })
	if i < 0 {
		fmt.Fprintf(stderr, "%s: no command %q\n\n", name, cmdName)
		usage(stderr)
		return nil, 2
	}
	c := commands[i]
	o := &options{set: map[string]bool{}}
	fs := flag.NewFlagSet(name+" "+c.name, flag.ContinueOnError)
	fs.SetOutput(io.Discard) // usage and help are printed here, once
	if c.flags != nil {
		c.flags(o, fs)
	}
	pos, err := parseArgs(fs, args[words:])
	switch {
	case errors.Is(err, flag.ErrHelp):
		c.help(stdout, fs)
		return nil, 0
	case err != nil:
		return nil, c.usageError(stderr, err.Error())
	case len(pos) < c.nargs:
		return nil, c.usageError(stderr, "missing argument")
	case len(pos) > c.nargs:
		return nil, c.usageError(stderr, fmt.Sprintf("unexpected arguments %q", pos[c.nargs:]))
	}
	fs.Visit(func(f *flag.Flag) { o.set[f.Name] = true })
	for _, r := range c.required {
		if !o.set[r] {
			return nil, c.usageError(stderr, "--"+r+" is required")
		}
	}
	o.resolve(fs)
	return &invocation{c, o, pos}, 0
}

// fixtureUsage answers fixture without one of its commands: its help for
// -h, else a usage error.
func fixtureUsage(args []string, stdout, stderr io.Writer) int {
	w, code := stderr, 2
	if len(args) > 0 && slices.Contains([]string{"-h", "-help", "--help"}, args[0]) {
		w, code = stdout, 0
	} else {
		fmt.Fprintf(stderr, "%s fixture: give plant, judge or export\n", name)
	}
	for _, c := range commands {
		if c.advanced {
			fmt.Fprintf(w, "usage: %s\n", c.usageLine())
		}
	}
	return code
}

// usageLine is c's synopsis: the program, the command and what follows.
func (c *subcommand) usageLine() string {
	return strings.TrimSpace(name + " " + c.name + " " + c.synopsis)
}

// usageError reports a command line c cannot run: exit status 2.
func (c *subcommand) usageError(w io.Writer, msg string) int {
	fmt.Fprintf(w, "%s %s: %s\nusage: %s\n'%s %s -h' describes its options.\n", name, c.name, msg, c.usageLine(), name, c.name)
	return 2
}

// help is c's -h: its synopsis, what it does and its flags.
func (c *subcommand) help(w io.Writer, fs *flag.FlagSet) {
	fmt.Fprintf(w, "usage: %s\n\n%s\n", c.usageLine(), c.about)
	first := true
	tw := tabwriter.NewWriter(w, 0, 4, 2, ' ', 0)
	fs.VisitAll(func(f *flag.Flag) {
		if first {
			fmt.Fprintln(tw, "\nOptions:")
			first = false
		}
		metavar, text := flag.UnquoteUsage(f)
		word := "--" + f.Name
		if len(f.Name) == 1 {
			word = "-" + f.Name
		}
		if metavar != "" {
			word += " " + metavar
		}
		if !slices.Contains([]string{"", "0", "false"}, f.DefValue) {
			text += " (default " + f.DefValue + ")"
		}
		fmt.Fprintf(tw, "  %s\t%s\n", word, text)
	})
	tw.Flush()
}

// parseArgs parses args into fs's flags and returns the arguments that are
// not flags, in order: flags may come before, between and after them (the
// flag package stops at the first). "--" ends the flags.
func parseArgs(fs *flag.FlagSet, args []string) ([]string, error) {
	var pos []string
	for {
		if err := fs.Parse(args); err != nil {
			return nil, err
		}
		rest := fs.Args()
		if ended(fs, args[:len(args)-len(rest)]) {
			return append(pos, rest...), nil
		}
		if len(rest) == 0 {
			return pos, nil
		}
		pos, args = append(pos, rest[0]), rest[1:]
	}
}

// ended reports whether the flags parsed ended at "--": their last word,
// unless that word is the value of the flag before it.
func ended(fs *flag.FlagSet, parsed []string) bool {
	n := len(parsed)
	if n == 0 || parsed[n-1] != "--" {
		return false
	}
	if n > 1 && strings.HasPrefix(parsed[n-2], "-") && !strings.Contains(parsed[n-2], "=") {
		if f := fs.Lookup(strings.TrimLeft(parsed[n-2], "-")); f != nil {
			b, ok := f.Value.(interface{ IsBoolFlag() bool })
			return ok && b.IsBoolFlag()
		}
	}
	return true
}

// fail reports err on w: exit status 2.
func fail(w io.Writer, err error) int {
	fmt.Fprintln(w, name+":", err)
	return 2
}

// connectionFlags say where the stores are and how to reach them: every
// command that sends requests takes them, and the commands a run prints
// carry them (connectionArgs).
func (o *options) connectionFlags(fs *flag.FlagSet) {
	fs.StringVar(&o.endpoint, "endpoint", "", "the store's S3 endpoint `URL`")
	fs.StringVar(&o.region, "region", "", "the `REGION` requests are signed for (default $AWS_REGION, then $AWS_DEFAULT_REGION, then us-east-1)")
	fs.StringVar(&o.bucket, "bucket", "", "a scratch `BUCKET` the checks write to")
	fs.StringVar(&o.versions, "versions-bucket", "", "a second scratch `BUCKET`, with versioning on, for the versions checks")
	fs.BoolVar(&o.virtualHost, "virtual-host", false, "address the bucket in the host name, not the path")
	fs.BoolVar(&o.anonymous, "anonymous", false, "send requests unsigned (a public bucket, or a local swath-replay)")
	fs.StringVar(&o.caBundle, "ca-bundle", "", "trust the certificates in this PEM `FILE` besides the system's (default $AWS_CA_BUNDLE)")
	fs.BoolVar(&o.noVerify, noVerifyFlag, false, "do not verify the store's TLS certificate (warns)")
	fs.DurationVar(&o.timeout, "timeout", 30*time.Second, "how long a request may take")
}

// selectionFlags say which checks run.
func (o *options) selectionFlags(fs *flag.FlagSet) {
	fs.StringVar(&o.only, "only", "", "run only these checks: comma-separated `IDS` or groups (a costly check named by its id runs)")
	fs.StringVar(&o.skip, "skip", "", "skip these checks: comma-separated `IDS` or groups")
	fs.BoolVar(&o.costly, "costly", false, "also run the checks that write hundreds of objects")
	fs.Uint64Var(&o.seed, "seed", defaultSeed, "the `SEED` of order-random's corpus")
}

// writerFlags say where a run that writes makes its prefix and keeps its
// journal.
func (o *options) writerFlags(fs *flag.FlagSet) {
	fs.StringVar(&o.prefix, "prefix", "swath-s3check/", "the `FOLDER` each run's prefix is made under")
	fs.StringVar(&o.journal, "journal", "", "the journal `FILE` of the run's writes (default swath-s3check-RUN.journal)")
}

// outputFlags say what a run that judges or plants records.
func (o *options) outputFlags(fs *flag.FlagSet) {
	fs.StringVar(&o.receipt, "receipt", "", "write the receipt (every exchange of the checks, as JSON) to this `FILE` (default: beside the journal, with .json)")
	fs.StringVar(&o.target, "target", "", "the store's `NAME`, for the receipt and the report (default: the endpoint)")
	fs.BoolVar(&o.recordEndpoint, "record-endpoint", false, "record the endpoint host as given (default: account-like labels masked)")
	fs.BoolVar(&o.verbose, "v", false, "after each check that does not conform, print its rule and every finding")
}

// judgeFlags say how a run that judges reports against expectations.
func (o *options) judgeFlags(fs *flag.FlagSet) {
	fs.StringVar(&o.expect, "expect", "", "compare each outcome with the expectations in this `FILE` (see the expect command)")
	fs.StringVar(&o.junit, "junit", "", "write the outcomes as a JUnit XML report to this `FILE`")
}

// runFlags are the run command's.
func runFlags(o *options, fs *flag.FlagSet) {
	o.connectionFlags(fs)
	o.selectionFlags(fs)
	o.writerFlags(fs)
	o.outputFlags(fs)
	o.judgeFlags(fs)
	fs.BoolVar(&o.keep, "keep", false, "leave the run's objects in place (the cleanup command is printed)")
}

// noVerifyFlag and noVerifyWarning are as Swath's own S3 flags name the
// switch and warn of it.
const (
	noVerifyFlag    = "no-verify-ssl"
	noVerifyWarning = "--no-verify-ssl: TLS certificates are not verified; anyone on the network path can read and alter what swath reads"
)

// resolve fills the defaults that come from the environment: the region
// and the CA bundle, where the command takes them and they were not given.
func (o *options) resolve(fs *flag.FlagSet) {
	if fs.Lookup("region") != nil && !o.set["region"] {
		o.region = cmp.Or(os.Getenv("AWS_REGION"), os.Getenv("AWS_DEFAULT_REGION"), "us-east-1")
	}
	if fs.Lookup("ca-bundle") != nil && !o.set["ca-bundle"] {
		o.caBundle = os.Getenv("AWS_CA_BUNDLE")
	}
}

// explainCommand is explain CHECK.
func explainCommand(_ *options, args []string, stdout, stderr io.Writer) int {
	i := slices.IndexFunc(catalog(defaultSeed), func(c check) bool { return c.id == args[0] })
	if i < 0 {
		return fail(stderr, fmt.Errorf("no check %q ('%s list' shows them)", args[0], name))
	}
	explainCheck(stdout, catalog(defaultSeed)[i])
	return 0
}

// exportCommand is fixture export FILE.
func exportCommand(o *options, args []string, stdout, stderr io.Writer) int {
	checks, err := o.selected()
	if err == nil {
		err = checkRoot(o.root)
	}
	if err != nil {
		return fail(stderr, err)
	}
	n, err := writeFixture(args[0], o.root, checks)
	if err != nil {
		return fail(stderr, err)
	}
	fmt.Fprintf(stdout, "%d keys under %s in %s\n", n, o.root, args[0])
	return 0
}

// check is run, fixture plant and fixture judge. The run owns, in order:
// the signal context, the stores, the journal (created by setup, closed by
// finish), and the objects the journal records (deleted by finish). Every
// run that reaches the preflight writes its receipt, failures included.
func (o *options) check(_ []string, stdout, stderr io.Writer) int {
	checks, err := o.selected()
	if err != nil {
		return fail(stderr, err)
	}
	var exp *expectations
	if o.expect != "" {
		if exp, err = readExpectations(o.expect, catalog(o.seed)); err != nil {
			return fail(stderr, err)
		}
	}
	planted, err := o.validate()
	if err != nil {
		return fail(stderr, err)
	}
	started := time.Now()
	root, jpath, err := o.plan(started)
	if err != nil {
		return fail(stderr, err)
	}
	if err := o.checkOutputs(jpath); err != nil {
		return fail(stderr, err)
	}

	ctx, stopSignals := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stopSignals()
	stores, secrets, err := o.stores(ctx, stderr)
	if err != nil {
		return fail(stderr, err)
	}
	u, _ := url.Parse(o.endpoint)
	scrub := scrubber(secrets, account.FindAllString(u.Host, -1))
	r, err := o.setup(stores, scrub, planted, root, jpath)
	if err != nil {
		return fail(stderr, err)
	}
	o.banner(stdout, r, jpath, checks)
	var results []*result
	perr := r.preflight(ctx)
	if r.bucketVersioning != "" {
		fmt.Fprintf(stdout, "bucket %s has versioning %s: the cleanup deletes the versions the run makes there by id\n", o.bucket, strings.ToLower(r.bucketVersioning))
	}
	if perr == nil {
		results = o.judge(ctx, stdout, r, checks)
	}
	interrupted := ctx.Err() != nil
	// From here a second Ctrl-C ends the process: the cleanup that follows
	// may be stopped that way, and its journal names what to finish.
	stopSignals()
	left, ferr := o.finish(stdout, r, jpath, stores)

	rc := o.newReceipt(started, r, results, left, interrupted)
	switch {
	case perr != nil:
		rc.Completed, rc.Stopped = false, scrub.text("the preflight failed: "+perr.Error()) // it may quote the store's answer
	case ferr != nil:
		rc.Cleanup = cleaned{State: cleanupNotRun, Left: []string{"the journal could not be read back: " + ferr.Error()}}
	}
	code := rc.exit()
	if perr == nil {
		rc.summary(stdout, o.verbose)
		if interrupted {
			fmt.Fprintln(stdout, "interrupted: the remaining checks were not run")
		}
		if exp != nil {
			if matched := exp.report(stdout, results); code != 2 {
				code = map[bool]int{true: 0, false: 1}[matched]
			}
		}
		if o.phase == plantOnly {
			fmt.Fprintf(stdout, "judge it with: %s\n", o.judgeCommand(jpath))
		}
	}
	if ferr != nil {
		fmt.Fprintf(stdout, "finish the cleanup with: %s\n", o.cleanupCommand(jpath))
	} else {
		o.settle(stdout, r, jpath, left)
	}
	if err := o.writeOutputs(rc, exp, o.readJournal(jpath)); err != nil {
		return fail(stderr, err)
	}
	fmt.Fprintf(stdout, "receipt: %s\nits report: %s\n", o.receipt, commandLine(program(), "report", o.receipt))
	if o.junit != "" {
		fmt.Fprintf(stdout, "JUnit report: %s\n", o.junit)
	}
	switch {
	case perr != nil:
		return fail(stderr, errors.New(rc.Stopped))
	case ferr != nil:
		return fail(stderr, ferr)
	}
	return code
}

// readJournal is the journal a run must not write over: its own, or the
// fixture plant run's that fixture judge reads.
func (o *options) readJournal(jpath string) string { return cmp.Or(jpath, o.journal) }

// judge runs the checks, a line a check as it finishes.
func (o *options) judge(ctx context.Context, w io.Writer, r *runner, checks []check) []*result {
	what := map[phase]string{full: "planting fixtures and judging", plantOnly: "planting the fixtures of", readOnly: "judging"}[o.phase]
	fmt.Fprintf(w, "%s %d checks\n", what, len(checks))
	n := 0
	r.done = func(res *result) {
		n++
		checkLines(w, fmt.Sprintf("[%*d/%d] ", len(strconv.Itoa(len(checks))), n, len(checks)), res, o.verbose)
	}
	return r.run(ctx, checks)
}

// writeOutputs writes the receipt and, if asked, the JUnit report. Each is
// checked again where the journal is kept: one that reaches it by another
// path (a link made since the setup) would be renamed over it. The command
// that cleans up has been printed.
func (o *options) writeOutputs(rc *receipt, exp *expectations, journal string) error {
	if err := o.notJournal(journal); err != nil {
		return err
	}
	if err := rc.write(o.receipt); err != nil {
		return err
	}
	if o.junit == "" {
		return nil
	}
	return replaceFile(o.junit, func(w io.Writer) error { return writeJUnit(w, rc, exp) })
}

// recordedEndpoint is the endpoint as the run prints and records it:
// scheme, host (account-like labels masked unless --record-endpoint) and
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
	switch o.phase {
	case plantOnly:
		c.Mode = modePlant
	case readOnly:
		c.Mode = modeJudge
		if o.journal != "" {
			c.Journal = filepath.Base(o.journal) // the directory is the operator's
		}
	}
	rc := &receipt{Schema: receiptSchema, Tool: name, Version: buildVersion(), Started: started, Target: o.target, Endpoint: o.recordedEndpoint(),
		Region: o.region, Bucket: o.bucket, Versions: o.versions, Prefix: r.root, Config: c, Results: results,
		Completed: !interrupted, Cleanup: cleanupOf(r.j != nil, o.keep, left)}
	if interrupted {
		rc.Stopped = "interrupted: the checks after the last result were not run"
	}
	rc.tally()
	rc.Requests.Preflight, rc.Requests.Cleanup = r.preflightRequests, r.cleanupRequests
	return rc
}

// validate refuses what does not go together. For fixture judge --journal
// it reads the plant run's journal and returns its entries; its prefix is
// the run's unless --root names one. A plant run keeps what it plants: its
// next phases need it.
func (o *options) validate() ([]entry, error) {
	o.keep = o.keep || o.phase == plantOnly
	var planted []entry
	if o.phase == readOnly {
		if o.journal != "" {
			es, err := readJournal(o.journal)
			if err != nil {
				return nil, err
			}
			if _, root := storedKeys(es); o.root == "" {
				o.root = root
			}
			planted = es
		}
		if o.root == "" {
			return nil, errors.New("fixture judge needs --journal of the fixture plant run, or --root")
		}
		if err := checkRoot(o.root); err != nil {
			return nil, err
		}
	}
	if o.versions == o.bucket {
		return nil, fmt.Errorf("--versions-bucket %s is --bucket: give a second bucket, with versioning on (the run writes its preflight object to each, and cleans up each bucket's writes on their own: the other's would look like another run's)", o.versions)
	}
	return planted, nil
}

// plan is the run's prefix and, for a run that writes, its journal's path
// (fresh, or --journal), and the receipt's default path beside it.
func (o *options) plan(started time.Time) (root, jpath string, err error) {
	if o.phase == readOnly {
		if o.receipt == "" {
			stem := name + "-" + path.Base(o.root) + "-judged"
			if o.journal != "" {
				stem = strings.TrimSuffix(o.journal, filepath.Ext(o.journal)) + "-judged"
			}
			o.receipt = stem + ".json"
		}
		return o.root, "", nil
	}
	var rnd [8]byte
	rand.Read(rnd[:])
	if root, err = runRoot(o.prefix, started, binary.BigEndian.Uint64(rnd[:])); err != nil {
		return "", "", err
	}
	jpath = o.journal
	if jpath == "" {
		jpath = name + "-" + strings.ReplaceAll(strings.TrimSuffix(strings.TrimPrefix(root, o.prefix), "/"), "/", "-") + ".journal"
	}
	if o.receipt == "" {
		o.receipt = strings.TrimSuffix(jpath, filepath.Ext(jpath)) + ".json"
	}
	return root, jpath, nil
}

// outputs are the files a run writes besides its journal, by the flags
// that name them.
func (o *options) outputs() [][2]string {
	var out [][2]string
	for _, f := range [][2]string{{"--receipt", o.receipt}, {"--junit", o.junit}} {
		if f[1] != "" {
			out = append(out, f)
		}
	}
	return out
}

// checkOutputs checks, before any request, that the run can write its
// outputs: each where it goes (as the write will: a new file beside it),
// none the journal, no two the same file.
func (o *options) checkOutputs(jpath string) error {
	outs := o.outputs()
	for i, f := range outs {
		for _, g := range outs[:i] {
			if sameFile(f[1], g[1]) {
				return fmt.Errorf("%s and %s are one file, %s", g[0], f[0], f[1])
			}
		}
		if err := creatable(f[1]); err != nil {
			return fmt.Errorf("%s %s: %w", f[0], f[1], err)
		}
	}
	return o.notJournal(o.readJournal(jpath))
}

// notJournal refuses an output that names the journal at path: it would
// be written over what the cleanup needs.
func (o *options) notJournal(path string) error {
	for _, f := range o.outputs() {
		if path != "" && sameFile(f[1], path) {
			return fmt.Errorf("%s %s is the journal: it would be written over what the cleanup needs", f[0], f[1])
		}
	}
	return nil
}

// creatable checks that path can be written as replaceFile writes it: a
// new file in its directory, renamed over it.
func creatable(path string) error {
	if fi, err := os.Stat(path); err == nil && fi.IsDir() {
		return errors.New("a directory")
	}
	f, err := os.CreateTemp(filepath.Dir(path), "."+filepath.Base(path)+".*")
	if err != nil {
		return err
	}
	f.Close()
	return os.Remove(f.Name())
}

// replaceFile writes path with write: a new private file, renamed over it
// once complete, so a reader never sees half of one.
func replaceFile(path string, write func(io.Writer) error) error {
	f, err := os.CreateTemp(filepath.Dir(path), "."+filepath.Base(path)+".*")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name()) // gone once renamed; left only on failure
	if err := write(f); err != nil {
		f.Close()
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	return os.Rename(f.Name(), path)
}

// cleanupCommandRun is the cleanup command: it deletes what an earlier
// run's journal records. Ctrl-C stops it; the journal stays for another
// try.
func (o *options) cleanupCommandRun(args []string, stdout, stderr io.Writer) int {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if o.versions == o.bucket {
		return fail(stderr, fmt.Errorf("--versions-bucket %s is --bucket", o.versions))
	}
	stores, secrets, err := o.stores(ctx, stderr)
	if err != nil {
		return fail(stderr, err)
	}
	u, _ := url.Parse(o.endpoint)
	scrub := scrubber(secrets, account.FindAllString(u.Host, -1))
	es, err := readJournal(args[0])
	if err != nil {
		return fail(stderr, err)
	}
	left := cleanup(ctx, stores, es, cleanupPatience)
	for _, l := range left {
		fmt.Fprintln(stdout, "left:", scrub.text(l))
	}
	fmt.Fprintf(stdout, "cleaned up %s: %d entries, %d left\n", args[0], len(es), len(left))
	if len(left) > 0 || ctx.Err() != nil {
		return 2
	}
	return 0
}

// setup makes the run's runner: its prefix and phase and, for a run that
// writes, its journal at jpath, which finish closes.
func (o *options) setup(stores map[string]*store, scrub redactor, planted []entry, root, jpath string) (*runner, error) {
	r := &runner{bucket: stores[bucketStore], vers: stores[versionsStore], root: root, scrub: scrub, timeout: o.timeout, patience: patience, cleanupPatience: cleanupPatience, phase: o.phase}
	if o.phase == readOnly {
		if o.journal != "" {
			if err := bound(stores, planted); err != nil {
				return nil, fmt.Errorf("--journal %s: %w", o.journal, err)
			}
			r.stored, _ = storedKeys(planted)
		}
		return r, nil
	}
	var err error
	if r.j, err = createJournal(jpath, root, r.bucket, r.vers); err != nil {
		return nil, err
	}
	// Only now that the journal exists does sameFile see through an output
	// that names it by another path (a linked directory, another case on a
	// case-insensitive filesystem). Nothing has been written: the journal
	// holds its header alone.
	if err := o.notJournal(jpath); err != nil {
		r.j.close()
		os.Remove(jpath)
		return nil, err
	}
	return r, nil
}

// finish closes the run's journal and, unless the run keeps its objects,
// deletes what the journal records, saying when it starts and ends. It
// returns what the cleanup could not show deleted, scrubbed: it quotes
// answers, which may echo what identifies the caller.
func (o *options) finish(w io.Writer, r *runner, jpath string, stores map[string]*store) ([]string, error) {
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
	fmt.Fprintln(w, "cleaning up: deleting what the journal records")
	sent := sentBy(r.bucket, r.vers)
	// Not the run's context: a Ctrl-C has already stopped the checks, and a
	// second one ends the process; the cleanup's own budgets bound it.
	left := cleanup(context.Background(), stores, es, r.cleanupPatience)
	r.cleanupRequests = sentBy(r.bucket, r.vers) - sent
	for i, l := range left {
		left[i] = r.scrub.text(l)
	}
	if len(left) == 0 {
		fmt.Fprintln(w, "cleaned up: nothing left")
	} else {
		fmt.Fprintf(w, "cleaned up, but %d left\n", len(left))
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
	return commandLine(program(), append(append([]string{"cleanup"}, o.connection().args()...), argument(journal)...)...)
}

// judgeCommand judges what a fixture plant run planted. It selects the
// same checks, with the same corpus, under the same name.
func (o *options) judgeCommand(journal string) string {
	args := append(append([]string{"fixture", "judge"}, o.connection().args()...), "--journal", journal)
	for _, f := range [][2]string{{"--only", o.only}, {"--skip", o.skip}, {"--target", o.target}} {
		if f[1] != "" {
			args = append(args, f[0], f[1])
		}
	}
	if o.costly {
		args = append(args, "--costly")
	}
	if o.seed != defaultSeed {
		args = append(args, "--seed", strconv.FormatUint(o.seed, 10))
	}
	return commandLine(program(), args...)
}

// connection is where a run's stores are and how they are reached: what
// every command that sends requests takes, and every command printed for
// a run, by the run or by its report, carries.
type connection struct {
	endpoint, region, bucket, versions, caBundle string
	virtualHost, anonymous, noVerify             bool
}

// connection is the run's.
func (o *options) connection() connection {
	return connection{o.endpoint, o.region, o.bucket, o.versions, o.caBundle, o.virtualHost, o.anonymous, o.noVerify}
}

// args are c as a command's flags.
func (c connection) args() []string {
	args := []string{"--endpoint", c.endpoint, "--region", c.region, "--bucket", c.bucket}
	if c.versions != "" {
		args = append(args, "--versions-bucket", c.versions)
	}
	if c.caBundle != "" {
		args = append(args, "--ca-bundle", c.caBundle)
	}
	for _, f := range []struct {
		on   bool
		flag string
	}{{c.virtualHost, "--virtual-host"}, {c.anonymous, "--anonymous"}, {c.noVerify, "--" + noVerifyFlag}} {
		if f.on {
			args = append(args, f.flag)
		}
	}
	return args
}

// commandLine is program run with args, each quoted for the shell: every
// command the tool prints, and every one its report gives.
func commandLine(program string, args ...string) string { return program + " " + shellJoin(args) }

// argument is arg as a printed command's last argument: after "--" when it
// would read as a flag.
func argument(arg string) []string {
	if strings.HasPrefix(arg, "-") {
		return []string{"--", arg}
	}
	return []string{arg}
}

// goRun runs swath-s3check from a checkout of the repository.
const goRun = "go run ./cmd/swath-s3check"

// program is this program as it was invoked, for the commands a run
// prints: the binary of a release archive, or a build of a checkout, is the
// one that wrote the journal and reads it back. A report names the program
// swath-s3check (name): its reader has a release, not the run's binary.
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

// selection is what --only or --skip names: check ids and groups.
type selection struct {
	ids    map[string]bool
	groups map[group]bool
}

func (s selection) empty() bool { return len(s.ids)+len(s.groups) == 0 }

// parseSelection reads a comma-separated list of check ids and the
// catalog's group names given to flag.
func parseSelection(flag, list string, all []check) (selection, error) {
	s := selection{map[string]bool{}, map[group]bool{}}
	for _, w := range strings.Split(list, ",") {
		switch w = strings.TrimSpace(w); {
		case w == "":
		case slices.ContainsFunc(all, func(c check) bool { return c.id == w }):
			s.ids[w] = true
		case slices.ContainsFunc(all, func(c check) bool { return string(c.group) == w }):
			s.groups[group(w)] = true
		default:
			return s, fmt.Errorf("--%s: no check or group %q ('%s list' shows the checks)", flag, w, name)
		}
	}
	return s, nil
}

// selected is the catalog narrowed by --only, --skip and --costly. A
// costly check runs with --costly, or when --only names it by its id.
func (o *options) selected() ([]check, error) {
	all := catalog(o.seed)
	only, err := parseSelection("only", o.only, all)
	if err != nil {
		return nil, err
	}
	skip, err := parseSelection("skip", o.skip, all)
	if err != nil {
		return nil, err
	}
	var out []check
	for _, c := range all {
		switch {
		case skip.ids[c.id] || skip.groups[c.group]:
		case only.ids[c.id], only.groups[c.group] && (!c.costly || o.costly), only.empty() && (!c.costly || o.costly):
			out = append(out, c)
		}
	}
	return out, nil
}

// stores builds the stores the run uses (signed with the AWS SDK's
// default credential chain: environment, shared files), and what they
// sign with (access key ids and session tokens, renewals included), for
// the scrubber. Unverified TLS is warned of on w.
func (o *options) stores(ctx context.Context, w io.Writer) (map[string]*store, *signingSecrets, error) {
	u, err := url.Parse(o.endpoint)
	if err != nil || u.Scheme == "" || u.Host == "" {
		return nil, nil, fmt.Errorf("--endpoint %q: not a URL", o.endpoint)
	}
	if u.User != nil { // it would be printed in the commands this tool suggests
		return nil, nil, errors.New("--endpoint: credentials in the URL are not accepted; use the AWS credential chain")
	}
	tlsConfig, err := o.tlsConfig()
	if err != nil {
		return nil, nil, err
	}
	if o.noVerify {
		fmt.Fprintln(w, name+":", noVerifyWarning)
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
			return nil, nil, fmt.Errorf("credentials: %w (or --anonymous)", err)
		}
		secrets.add(creds.AccessKeyID)
		secrets.add(creds.SecretAccessKey) // never sent; scrubbed should a store echo it
		secrets.add(creds.SessionToken)
		provider = cfg.Credentials
	}
	signer := v4.NewSigner(func(s *v4.SignerOptions) { s.DisableURIPathEscaping = true })
	mk := func(name, bucket string) *store {
		c := httpClient(o.timeout)
		c.Transport.(*http.Transport).TLSClientConfig = tlsConfig
		return &store{name: name, http: c, signer: signer, creds: provider, endpoint: u,
			region: o.region, bucket: bucket, virtualHost: o.virtualHost, secrets: secrets}
	}
	stores := map[string]*store{bucketStore: mk(bucketStore, o.bucket)}
	if o.versions != "" {
		stores[versionsStore] = mk(versionsStore, o.versions)
	}
	return stores, secrets, nil
}

// tlsConfig is how requests verify the store's certificate, as Swath's own
// --ca-bundle and --no-verify-ssl ask: nil for the system's roots; the
// bundle's certificates besides them; or no verification. A bundle that
// cannot be read or holds no PEM certificate is refused, never ignored.
func (o *options) tlsConfig() (*tls.Config, error) {
	if o.noVerify {
		return &tls.Config{InsecureSkipVerify: true}, nil
	}
	if o.caBundle == "" {
		return nil, nil
	}
	pem, err := os.ReadFile(o.caBundle)
	if err != nil {
		return nil, fmt.Errorf("CA bundle: %w", err)
	}
	roots, err := x509.SystemCertPool()
	if err != nil {
		roots = x509.NewCertPool() // no system roots to add to: the bundle's alone
	}
	if !roots.AppendCertsFromPEM(pem) {
		return nil, fmt.Errorf("CA bundle %s: no PEM certificate in the file", o.caBundle)
	}
	return &tls.Config{RootCAs: roots}, nil
}
