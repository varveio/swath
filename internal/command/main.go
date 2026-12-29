// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

// Package command is the swath command line as a function another Go
// program can call: Main runs a command line with the flags, help, output,
// progress files and exit codes of the swath binary, which is Exit(Main(...))
// and nothing else (cmd/swath).
//
// Main is for a process dedicated to the call: a child that a host starts
// to run one swath command line. The process-wide policy of the command is
// set when Main is called, never when the package is imported, and is not
// undone when Main returns: Main turns off the Azure SDK's own log (it
// quotes request URLs, a SAS included), handles SIGINT, SIGTERM and SIGHUP
// (unless ignored at start) by stopping the run, prints the progress record
// at SIGUSR1 (and SIGINFO where the platform has it), ignores SIGPIPE, and
// arms the forced exit: a run that a signal, --max-duration,
// --stall-timeout or --spill-wait-timeout stopped and that has not finished
// stopping after a grace period ends the process (os.Exit) with its exit
// code, whatever still blocks. A run given SWATH_CPUPROFILE profiles the
// whole process.
//
// Terminal detection (the --format auto choice, color, the live progress
// line) follows the stdout and stderr given to Main: a writer that is not
// an *os.File is not a terminal, as a pipe is not to the binary.
package command

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/signal"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
	"unicode"
	"unicode/utf8"

	azlog "github.com/Azure/azure-sdk-for-go/sdk/azcore/log"
	"github.com/spf13/pflag"

	"github.com/varveio/swath/internal/buildinfo"
	"github.com/varveio/swath/internal/cli"
	"github.com/varveio/swath/internal/dataset"
	"github.com/varveio/swath/internal/faults"
	"github.com/varveio/swath/internal/filter"
	"github.com/varveio/swath/internal/inventory"
	"github.com/varveio/swath/internal/journal"
	"github.com/varveio/swath/internal/jsontime"
	"github.com/varveio/swath/internal/registry"
	"github.com/varveio/swath/internal/runtrace"
	"github.com/varveio/swath/internal/source"
	"github.com/varveio/swath/internal/source/localfs"
	"github.com/varveio/swath/internal/textout"
	"github.com/varveio/swath/internal/totals"
	"github.com/varveio/swath/objfile"
	readerlisting "github.com/varveio/swath/reader/listing"
)

// shutdownGrace bounds the time a stopped run (a signal, the deadline, a
// stall) spends stopping. A variable only for the process tests, which set
// a shorter one (SWATH_TEST_GRACE, testHooks); the release binary has no
// way to change it.
var shutdownGrace = 15 * time.Second

// exitAfterGrace exits the process with code if it is still running
// shutdownGrace after a stop began: blocked disk I/O or code that does not
// watch its context cannot outlive a signal, --max-duration or the stall
// timeout. Main sets it; tests run the command in process and leave it nil.
var exitAfterGrace func(code int, why string)

// graceGate, nil in the release binary, holds the start of the grace until
// a test has built the state its forced exit needs (SWATH_TEST_GRACE_GATE,
// testHooks).
var graceGate func()

// host is the program this copy of swath is built into, as Main was given
// it; empty in the swath binary.
var host string

// forensics is the running attempt, for the goroutine dump and the
// outcome written at a forced exit.
var forensics atomic.Pointer[forensicTarget]

type forensicTarget struct {
	ctx    context.Context // the run's: its cause is why it stopped
	dir    string
	pr     *inventory.Progress
	report string // --report
	argv   []string
	att    *inventory.Attempt
	t      *terminal // the run's terminal result
}

// Main runs the swath command line args, without the program name, and
// returns its exit code; it sets the process-wide policy the package
// documentation lists. hostName names the program this copy of swath is
// built into, empty in the swath binary: swath --version then says that
// the copy is the one built into it, whose version is whatever that
// program pinned and can trail a swath release. Rows, help, the version
// and --report - go to stdout; the log, the progress line, the statistics
// and the outcome to stderr. A run stops when ctx is canceled.
func Main(ctx context.Context, hostName string, args []string, stdout, stderr io.Writer) int {
	// The Azure SDK's own log (azcore writes it to stderr when
	// AZURE_SDK_GO_LOGGING=all) quotes request URLs, a SAS included: swath
	// turns it off before any SDK use (TestAzureSDKLogSuppressed).
	azlog.SetListener(nil)
	host = hostName
	errOut = stderr
	stdoutFile, stderrFile = streamFile(stdout), streamFile(stderr)
	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	sigs := make(chan os.Signal, 2)
	signal.Notify(sigs, os.Interrupt, syscall.SIGTERM)
	if !signal.Ignored(syscall.SIGHUP) {
		// A closed terminal or SSH session stops the run as SIGTERM does,
		// its outcome recorded; under nohup the hangup stays ignored.
		signal.Notify(sigs, syscall.SIGHUP)
	}
	// A closed stdout pipe is an error to the writer, not a fatal signal:
	// a text stream whose reader went away ends with exit 0.
	signal.Ignore(syscall.SIGPIPE)
	testHooks() // before anything that reads shutdownGrace
	finished := make(chan struct{})
	defer close(finished)
	// The forced exit is the one path on which Main ends the process
	// instead of returning: a stopped run must not outlive its grace,
	// whatever blocks it.
	exitAfterGrace = func(code int, why string) {
		go func() {
			if graceGate != nil {
				graceGate()
			}
			select {
			case <-finished:
			case <-time.After(shutdownGrace):
				// The backstop is armed first, before any lock, file,
				// snapshot or diagnostic: whatever blocks below (a
				// classification on a disk that does not return, a full
				// stderr pipe nobody drains), the process exits within
				// forcedAllowance, with the code chosen so far.
				var chosen atomic.Int64
				chosen.Store(int64(code))
				time.AfterFunc(forcedAllowance, func() { exit(int(chosen.Load())) })
				f := forensics.Load()
				if f == nil {
					f = &forensicTarget{}
				}
				// One snapshot for the exit code and every file written;
				// one that comes late (a commit that was under way) still
				// sets the code the run's own accounts carry.
				s, ok := forcedSnapshot(f, code, why, func(s snapshot) { chosen.Store(int64(s.out.ExitCode)) })
				if ok {
					chosen.Store(int64(s.out.ExitCode)) // the run's classification stands
				}
				elog().warn(warnForcedExit, fmt.Sprintf("still stopping (%s) after %s; exiting (an interrupted journaled run can be resumed)", why, shutdownGrace))
				if ok {
					forcedAccount(f, s, why)
				} else {
					elog().warn(warnOutcomeUnrecorded, "the run's result could not be read in time; no outcome is written")
				}
				dumpStacks(f.dir, f.pr, "forced-exit", why, f.pr.Snapshot())
				exit(int(chosen.Load()))
			}
		}()
	}
	go func() {
		select {
		case <-finished:
		case sig := <-sigs:
			cancel(&signalError{sig}) // graceful: the run stops and cleans up
			code := exitInterrupted
			switch sig {
			case syscall.SIGTERM:
				code = exitTerminated
			case syscall.SIGHUP:
				code = exitHangup
			}
			exitAfterGrace(code, sig.String())
		}
	}()
	statusOnSignal()
	return conclude(dispatch(ctx, args, stdout))
}

// Exit ends the process with code as the swath binary does. On Unix a run
// that a signal stopped (exit 130, 143 or 129) dies by that signal, so that
// a calling shell loop stops as it would for any command the signal
// killed; any other code, and every code on Windows, is os.Exit's.
func Exit(code int) { exit(code) }

// classifyRun is the terminal classification of a run's result: output
// that does not hold its scope (entries that could not be read, a key
// limit) exits 3, never 0 (a supervisor must not take it as complete), and
// the provider names the class of its errors. A reader that closed the
// stream took what it wanted: exit 0, whatever was left out.
func classifyRun(ctx context.Context, dir string, provider func(error) string, sum inventory.Report, err error) (error, outcome) {
	var pe *textout.ProjectionError
	switch {
	case err == nil && sum.Outcome.StopReason == inventory.StopDownstreamClosed:
	case err == nil && sum.Outcome.Unreadables() > 0:
		err = unreadableError(sum.Outcome.Unreadables())
	case err == nil && dir != "" && !sum.Outcome.Complete:
		err = errIncomplete
	case err == nil && !sum.Outcome.Complete:
		// Text rows or totals.
		err = &incompleteError{"the output is partial: the listing stopped before the end of its scope (" + sum.Outcome.StopReason + ")"}
	case errors.Is(err, inventory.ErrComplete):
		err = finalizedSample(dir, err)
	case errors.As(err, &pe):
		// Found when the schema is bound, before the listing's first
		// request: a usage error, as at parse time.
		err = usageError{fmt.Errorf("--columns: %w", pe)}
	}
	if err != nil && provider != nil {
		if c := provider(err); c != "" {
			err = &classified{err, c}
		}
	}
	return err, classify(err, context.Cause(ctx), dir)
}

// newAttempt identifies this invocation (inventory.Attempt).
func newAttempt() *inventory.Attempt {
	var b [16]byte
	_, _ = rand.Read(b[:])
	return &inventory.Attempt{ID: hex.EncodeToString(b[:]), StartedAt: jsontime.Of(time.Now())}
}

// cfgOut is the output directory a run with o would own ("" for swath
// count).
func cfgOut(o options) string {
	switch {
	case o.countOnly || o.text != nil:
		return ""
	case o.remote != nil:
		return o.workDir
	}
	return o.out
}

// reported holds the attempts whose terminal report is claimed.
var reported sync.Map

// writeReport writes the run report to path (--report), atomically, when
// the attempt ends. That file, at a path the supervisor names outside the
// output, is the attempt's outcome of record; a failure to write it is
// returned (reportFailed), naming the attempt.
//
// An attempt has one terminal report: the first of its writers (the
// graceful path or the forced exit) claims it and a later one leaves it.
//
// --report - prints it on stdout instead (nil: an account with no stdout
// of its own, a forced exit's, writes none).
func writeReport(path string, r inventory.Report, stdout io.Writer) error {
	switch {
	case path == "-" && stdout != nil:
		return printReport(stdout, r)
	case path == "" || path == "-":
		return nil
	}
	if r.Attempt != nil {
		if _, taken := reported.LoadOrStore(r.Attempt.ID, true); taken {
			return nil
		}
	}
	if err := writeReportFile(path, r); err != nil {
		// The attempt is named, so a supervisor never takes an older
		// report (another attempt's) for this one's outcome.
		id := ""
		if r.Attempt != nil {
			id = r.Attempt.ID
		}
		return fmt.Errorf("the report of attempt %s is not written to %s: %w", id, path, err)
	}
	return nil
}

// printReport prints a report on stdout (--report -).
func printReport(stdout io.Writer, r any) error {
	enc := json.NewEncoder(stdout)
	enc.SetIndent("", "  ")
	return enc.Encode(r)
}

// writeReportFile writes a report to path: a file replaced atomically and
// durably, a stream (streamed) written in place.
func writeReportFile(path string, r any) error {
	if streamed(path) {
		return writeStream(path, r)
	}
	return dataset.ReplaceJSON(path, r, dataset.Durable)
}

// streamed says the report goes to path by writing it, never by renaming a
// file over its name: an existing name that is not a regular file (a
// device, a FIFO, a socket: /dev/stderr, a named pipe), or a descriptor's
// name (/dev/fd/N, /proc/self/fd/N, resolved by checkSidePaths), whatever
// it reaches.
func streamed(path string) bool {
	if fi, err := os.Stat(path); err == nil && !fi.Mode().IsRegular() {
		return true
	}
	dir := filepath.Dir(path)
	return dir == "/dev" || dir == "/dev/fd" || filepath.Base(dir) == "fd" && filepath.Dir(filepath.Dir(dir)) == "/proc"
}

// replacesFile says a report written to path replaces an existing name, or
// as a stream truncates a regular file that holds bytes.
func replacesFile(path string) bool {
	if path == "" || path == "-" {
		return false
	}
	if streamed(path) {
		fi, err := os.Stat(path)
		return err == nil && fi.Mode().IsRegular() && fi.Size() > 0
	}
	_, err := os.Lstat(path)
	return err == nil
}

// writeStream writes r to path, opened as it is, in ReplaceJSON's
// encoding.
func writeStream(path string, r any) error {
	b, err := dataset.EncodeJSON(r)
	if err != nil {
		return err
	}
	f, err := os.OpenFile(path, os.O_WRONLY, 0)
	if err != nil {
		return err
	}
	fi, err := f.Stat()
	if err == nil && fi.Mode().IsRegular() {
		err = checkSingleLink(f, fi)
		if err == nil {
			err = f.Truncate(0)
		}
	}
	if err == nil {
		_, err = f.Write(b)
	}
	return errors.Join(err, f.Close())
}

// reportFailed is the command's error once the report could not be
// written (rerr): the run's own error with it, or, for a run that
// succeeded, that failure (exit 1); the run's outcome stands in its
// accounts.
func reportFailed(err, rerr error) error {
	var ee *exitError
	switch {
	case rerr == nil:
		return err
	case errors.As(err, &ee):
		return &exitError{error: fmt.Errorf("%w; %w", ee.error, rerr), code: ee.code, out: ee.out}
	case err != nil:
		return fmt.Errorf("%w; %w", err, rerr)
	}
	return &exitError{error: rerr, code: exitFatal, out: outcome{Class: inventory.ClassFatal, ExitCode: exitFatal, Message: rerr.Error()}}
}

// stopEarly ends an attempt that stopped before a run began (an unknown
// scheme, say): the report (--report, or stdout for --report -) holds its
// outcome.
func stopEarly(ctx context.Context, stdout io.Writer, report string, argv []string, dir string, att *inventory.Attempt, err error) error {
	o := classify(err, context.Cause(ctx), "")
	o.Attempt = att
	r := inventory.Unstarted(argv, dir, att, err)
	account(&r.Outcome, o)
	o = o.withCoverage(r.Outcome)
	return reportFailed(&exitError{error: err, code: o.ExitCode, out: o}, writeReport(report, r, stdout))
}

// errReportStdout refuses --report - where stdout carries the rows.
var errReportStdout = errors.New("--report - prints the report on stdout, which carries the rows: give --report FILE")

// errText refuses swath resume of a text run.
var errText = errors.New("text output (table, tsv, jsonl) is not resumable: it keeps no journal; run swath list again")

// usageError is a malformed command line.
type usageError struct{ error }

func (e usageError) Unwrap() error { return e.error }

// dispatch runs one command: list (ls), du, resume, show, import KIND,
// diag list or diag count, help or version. The global flags
// (globalFlags) may come before the command word; they are handed to the
// command after it.
func dispatch(ctx context.Context, args []string, stdout io.Writer) error {
	g := pflag.NewFlagSet("swath", pflag.ContinueOnError)
	g.SetInterspersed(false)
	g.SortFlags = false
	g.SetOutput(io.Discard)
	var t termOptions
	t.register(g)
	var version bool
	cli.Define(g, cli.Flag{Name: "version", Short: "V", Value: cli.Switch(&version)})
	p, err := parseFlags(g, "", args, func(fl *pflag.Flag) error {
		if fl.Name != "version" && !slices.Contains(globalFlags, fl.Name) {
			return usageError{fmt.Errorf("--%s goes after the command (swath list ... --%s)", fl.Name, fl.Name)}
		}
		return nil
	})
	// A refusal here (a bad root flag, an unknown command or diag form)
	// is reported in the format the whole command line asks for, read
	// with every command's flags (newFlags with the diagnostic ones takes
	// them all), so that a value is skipped as a value. By rule, a
	// --log-format after -- is an operand (swath -- oops --log-format
	// json reports in text), and for a line that does not parse
	// (--bogus show --output --log-format json) the format is best effort.
	if flags, _ := argFlags(newFlags(&options{}, true), args, true); askedFormat(flags) != "" {
		t.logFormat = askedFormat(flags)
	}
	setLog(t, "")
	switch {
	case errors.Is(err, pflag.ErrHelp):
		rootHelp(stdout, styleFor(stdout, t.color, p.longHelp))
		return err
	case err != nil:
		return err
	case version && len(p.operands) > 0:
		return noArguments("--version", p.operands[0])
	case version:
		printVersion(stdout)
		return nil
	case len(p.operands) == 0:
		rootHelp(stdout, styleFor(stdout, t.color, false)) // bare swath: what to type
		return pflag.ErrHelp
	}
	word, rest := p.operands[0], p.operands[1:]
	with := func(args []string) []string { return append(slices.Clone(p.given), args...) }
	switch word {
	case "list", "ls":
		return run(ctx, with(rest), stdout, false)
	case "du":
		return runDu(ctx, with(rest), stdout)
	case "diag":
		switch {
		case len(rest) == 0:
		case rest[0] == "-h" || rest[0] == "--help":
			var b strings.Builder
			diagHelp.write(&b, styleFor(stdout, t.color, false))
			fmt.Fprint(stdout, b.String())
			return pflag.ErrHelp
		case rest[0] == "list":
			return run(ctx, with(rest[1:]), stdout, true)
		case rest[0] == "count":
			return runCount(ctx, with(rest[1:]), stdout)
		}
		return seeHelp{usageError{errors.New("swath diag takes list or count")}, "diag"}
	case "resume":
		return resume(ctx, with(rest), stdout)
	case "show":
		return show(with(rest), stdout)
	case "import":
		word := ""
		if len(rest) > 0 {
			word = rest[0]
		}
		if word == "-h" || word == "--help" {
			importUsage(stdout, styleFor(stdout, t.color, word == "--help"))
			return pflag.ErrHelp
		}
		k, err := importKind(word)
		if err != nil {
			return err
		}
		return runImport(ctx, k, with(rest[1:]), stdout)
	case "completion":
		return completion(with(rest), stdout)
	case "version":
		if len(rest) > 0 {
			return noArguments("swath version", rest[0])
		}
		printVersion(stdout)
		return nil
	case "help":
		if len(rest) == 0 {
			rootHelp(stdout, styleFor(stdout, t.color, true))
			return nil
		}
		return dispatch(ctx, append(with(rest), "--help"), stdout)
	}
	return seeHelp{usageError{fmt.Errorf("unknown command %q%s", registry.Redact(word), suggestCommand(word))}, ""}
}

// noArguments refuses arg given to what, --version or swath version,
// which takes none.
func noArguments(what, arg string) error {
	return seeHelp{usageError{fmt.Errorf("unexpected argument %q: %s takes none", registry.Redact(arg), what)}, ""}
}

// suggestCommand is the " (did you mean ...?)" of an unknown command
// word: a source given without a command (a URL, an existing directory)
// suggests swath list of it; another word the command within two edits.
func suggestCommand(word string) string {
	if strings.Contains(word, "://") || isDir(word) {
		return " (did you mean \"swath list " + shellOperand(registry.Redact(word)) + "\"?)" // not %q, which would change the shell's quoting
	}
	best, dist := "", 3
	for _, c := range commandWords {
		if d := editDistance(word, c); d < dist {
			best, dist = c, d
		}
	}
	if best == "" {
		return ""
	}
	return fmt.Sprintf(" (did you mean %q?)", best)
}

// isDir reports whether path is an existing directory.
func isDir(path string) bool {
	fi, err := os.Stat(path)
	return err == nil && fi.IsDir()
}

// printVersion prints swath VERSION (REVISION), and in a host's copy
// ", the copy built into HOST" after it (host); then the website's address
// on a line of its own, so the first line stays the one a script reads.
func printVersion(w io.Writer) {
	b := inventory.BuildInfo()
	fmt.Fprintf(w, "swath %s", b.Version)
	if b.Revision != "" {
		fmt.Fprintf(w, " (%s)", b.Revision)
	}
	if host != "" {
		fmt.Fprintf(w, ", the copy built into %s", host)
	}
	fmt.Fprintf(w, "\n%s\n", buildinfo.Homepage)
}

// killMarker is the line SWATH_TEST_KILL_AT=spec writes to stderr, a line
// of its own, just before the process kills itself: id is the harness's
// attempt (SWATH_TEST_KILL_ID), so the line names this attempt and point.
func killMarker(id, spec string) string { return "swath-test-kill " + id + " " + spec }

// hangMarker is the line SWATH_TEST_HANG_AT=spec writes to stderr when
// the goroutine reaching the point blocks, so a harness signals the hung
// run, not one still starting.
func hangMarker(spec string) string { return "swath-test-hang " + spec }

type options struct {
	diag                   bool // swath diag list or count: the diagnostic flags too
	out                    string
	overwrite              bool
	countOnly              bool           // swath du or swath diag count: rows counted, none written
	du                     bool           // swath du: the per-prefix totals
	report                 string         // --report: a file, or - for stdout
	trace                  string         // --trace: the run trace's file, resolved (checkSidePaths)
	parsed                 bool           // command parsed enough to report an early refusal
	argv                   []string       // the command line as recorded: canonical flags, then SOURCE
	alias                  string         // SOURCE as given, when it is an alias (resolveAlias)
	flags                  *pflag.FlagSet // the command line's, with alias
	saveFlags              []string       // argv's flags the hint of a live swath du repeats (saveFlags)
	cpuProfile, memProfile string         // SWATH_CPUPROFILE, SWATH_MEMPROFILE, resolved (checkSidePaths)
	memProfileRate         int            // SWATH_MEMPROFILERATE, with memProfile
	maxDuration, stall     time.Duration
	spillWait              time.Duration // --spill-wait-timeout
	partInterval           time.Duration
	workers, encoders      int
	partSize, rowBudget    size
	spillBudget            zsize
	spillReserve           zsize
	resume, noJournal      bool
	noSpill, spillCompress bool
	spillPlain             bool
	sources                map[string]any      // each provider's options value, by scheme
	owners                 map[string][]string // a provider flag's name: the schemes it applies to
	allVersions            *pflag.Flag         // --all-versions (nil without a provider on the range engine)
	term                   termOptions
	format                 string
	columns                []string        // --columns
	noHeader               bool            // --no-header
	noSort                 bool            // --no-sort: text rows as they are listed (textout.Config.Unordered)
	text                   *textout.Config // resolved: a text run's destination
	held                   bool            // a held directory is listed: a local -o is made absolute once
	localSources           []string        // resolved candidate local sources, including extra operands
	localSourceInfo        os.FileInfo     // held directory identity, without resolving a path
	filter                 filter.Spec
	partMaxRows            int64
	seedFrom               string
	// swath du's per-prefix totals: --depth, --max-prefixes,
	// --apparent-size, and the local --allocated, --count-links and
	// --max-inodes; totals is their output, resolved.
	depth, maxPrefixes, maxInodes       int
	depthSet, sortSet                   bool // -d or --sort given: the table, never the view
	allocated, apparentSize, countLinks bool
	sortBy                              string // --sort: sortName or sortSize
	totals                              *totalsOut
	// swath du --from-dataset DIR [SOURCE]: the dataset directory, and the
	// SOURCE the totals are restricted to, as given ("": the dataset's
	// scope).
	fromDataset, datasetSource string
	// A bucket -o (gs://, s3:// or az://): its work directory, its
	// credentials, region and endpoint (--work-dir,
	// --output-gcs-credentials-file, --output-s3-profile,
	// --output-azure-sas-token, --output-s3-region, --output-endpoint-url),
	// and the location, resolved (nil for any other output).
	workDir, outputCreds, outputEndpoint, outputProfile, outputSAS, outputRegion string
	remote                                                                       *objfile.Location
}

// swath du's --sort orders.
const (
	sortName = "name"
	sortSize = "size"
)

// totalsOut is where swath du writes its prefix rows: stdout, in format
// (textout's TSV, JSONL or Table), by size when sortBy is sortSize
// (totals.SortBySize), TSV without its header line when noHeader.
type totalsOut struct {
	format   string
	sortBy   string
	noHeader bool
	tally    *totals.Tally
	// dataset is the JSON object JSONL rows read from a dataset carry
	// (textout.TotalsLayout.Dataset); nil for a live run.
	dataset []byte
	// view, if set, draws the tally's adaptive view instead of the table
	// (duView).
	view *viewOut
	// scope is the total row's prefix in TSV and JSONL, the key prefix
	// SOURCE names (logs/2026/0, beyond the origin depth counts from), and
	// label what the table's total row names: SOURCE as typed, as the view
	// names it.
	scope, label string
}

// write writes the tally's rows to w. The table shows one figure; for a
// source with allocated bytes a line on stderr under it (unless -q, or
// under --log-format json, whose rows are the machine's) gives the total
// of both (figuresLine).
func (t *totalsOut) write(w io.Writer) error {
	if t.view != nil {
		// Without the primary figure (the names metadata tier reads no
		// sizes) there is nothing to rank: the table's total instead. The
		// tally knows it, directories' own blocks counted.
		if _, ok := t.tally.Result()[0].Figure(t.tally.Options().Primary); ok {
			return t.writeView(w, t.tally.View())
		}
	}
	opt := t.tally.Options()
	l := textout.TotalsLayout{Primary: opt.Primary, Sort: t.sortBy, LinksOnce: t.tally.LinksOnce(), Local: t.tally.Dirs(), NoHeader: t.noHeader, Dataset: t.dataset,
		Total: escapeControl(t.label)}
	rows := t.tally.Result()
	for i := range rows {
		if rows[i].Depth == 0 {
			rows[i].Prefix = t.scope
		}
	}
	if t.sortBy == sortSize {
		totals.SortBySize(rows, opt.Primary)
	}
	if err := textout.WriteTotals(w, t.format, l, rows); err != nil || t.format != textout.Table || !t.tally.Allocated() {
		return err
	}
	if lg := elog(); lg.quiet == 0 && !lg.json {
		for i := range rows {
			if rows[i].Depth == 0 {
				noteKept(errOut, "  "+figuresLine(&rows[i], opt.Primary)+"\n")
			}
		}
	}
	return nil
}

// figuresLine is the total of both figures, the primary first, as the line
// under a table that shows one: "100 MiB in 6 files · 36.4 MiB on disk",
// or with --allocated "36.4 MiB on disk in 6 files · 100 MiB of data"; an
// unknown figure says so, a partial one is marked (textout.TableFigure).
func figuresLine(total *totals.Prefix, primary string) string {
	size, alloc := "size unknown", textout.HeadingOnDisk+" unknown"
	if total.HasSize {
		size = textout.TableFigure(total, totals.Size)
	}
	if total.HasAllocated {
		alloc = textout.TableFigure(total, totals.AllocatedBytes) + " " + textout.HeadingOnDisk
	}
	files := " in " + count(total.Objects) + " " + plural(total.Objects, "file", "files")
	if primary == totals.AllocatedBytes {
		if total.HasSize {
			size += " of data"
		}
		return alloc + files + sep + size
	}
	return size + files + sep + alloc
}

// runtimeFlags may change on swath resume: they do not change the output
// (resources, reporting, time limits) ...
var runtimeFlags = append([]string{"workers", "encoders", "sort-buffer", "spill-budget", "spill-reserve", "no-spill-compress", "spill-plain", "part-interval", "report", cli.TraceFlag, "max-duration", "stall-timeout", "spill-wait-timeout", seedFlag,
	"output-gcs-credentials-file", "output-s3-profile", "output-azure-sas-token"}, termFlags...)

// ... nor do operationalFlags, how requests are authenticated, timed and
// admitted, which no identity holds: the source and output identity (the
// route, the scope, the schema) is checked on resume and refuses a change,
// such as another region resolved from a new profile. They are the shared
// flag groups' and the providers' (registry.FlagGroup.Operational,
// registry.Factory.Operational), secrets included.
var operationalFlags = providerOperational()

// providerOperational collects the operational flags of the shared flag
// groups, then of each provider: its secrets, then its other operational
// flags.
func providerOperational() []string {
	var flags []string
	for _, g := range registry.Groups() {
		flags = append(flags, g.Operational...)
	}
	for _, f := range registry.Factories() {
		for _, s := range f.Secrets {
			flags = append(flags, s.Flag)
		}
		flags = append(flags, f.Operational...)
	}
	return flags
}

// resolveAlias completes a command line whose SOURCE is an alias
// (registry.Factory.Aliases): it sets the flags the scheme stands for that
// were not given, and records them with the root in place of the alias, so
// that a report shows and a resume replays the service in full. It may send
// the service a credential, so it runs once the command line has parsed.
func (o *options) resolveAlias(ctx context.Context, root string) error {
	pf, _, ok := registry.Alias(o.alias)
	if !ok {
		return nil
	}
	flags, err := pf.AliasFlags(ctx, o.alias, o.sources[pf.Scheme])
	switch {
	case errors.Is(err, source.ErrUnsupported), errors.Is(err, readerlisting.ErrInvalidRequest):
		return usageError{err}
	case err != nil:
		return &classified{err, pf.Classify(err)}
	}
	argv := o.argv[:len(o.argv)-1] // without the alias, its last
	for _, fv := range flags {
		fl := o.flags.Lookup(fv.Name)
		given := fl.Changed && (fl.Value.String() != "" || fl.NoOptDefVal != "") // an empty string is none; a switch has no String
		other, negated := strings.CutPrefix(fv.Name, "no-")
		if given || negated && o.flags.Changed(other) {
			continue
		}
		if err := o.flags.Set(fv.Name, fv.Value); err != nil {
			return usageError{err}
		}
		argv = append(argv, flagArg(fl, fv.Value))
	}
	o.argv = append(argv, registry.Redact(root))
	if o.du {
		o.saveFlags = saveFlags(o.flags, o)
	}
	return nil
}

// secretFlags hold a secret, or a command that prints one: their value is
// never recorded (journal, reports, the goroutine dump's outcome), and a
// resume must be given it again.
// They and secretEnv are the output's (registry.OutputSecretFlags) and the
// registered providers' (registry.Factory.Secrets).
var secretFlags, secretEnv = providerSecrets()

// providerSecrets collects the output's secret flags, then the registered
// providers' and the environment variable that may stand in for each on
// resume.
func providerSecrets() ([]string, map[string]string) {
	flags := slices.Clone(registry.OutputSecretFlags)
	env := map[string]string{}
	for _, f := range registry.Factories() {
		for _, s := range f.Secrets {
			flags = append(flags, s.Flag)
			if s.Env != "" {
				env[s.Flag] = s.Env
			}
		}
	}
	return flags, env
}

// redacted replaces a secret flag's value in a recorded command line.
const redacted = "[redacted]"

// redactArgv is the recorded form shared with inventory.Run.
func redactArgv(argv []string) []string { return registry.RedactArgv(argv) }

// resumeFlags are the flags swath resume accepts.
var resumeFlags = append(slices.Clone(runtimeFlags), operationalFlags...)

// foreignFlags refuses a provider flag given explicitly for a root of
// another provider (one provider's credential flag with another's root,
// which that provider would ignore), and a shared group's flag for a
// provider that names no such group. A root no provider takes is left to
// the lookup's own refusal.
func foreignFlags(f *pflag.FlagSet, owners map[string][]string, root string) (err error) {
	pf, lerr := registry.Lookup(root)
	if lerr != nil {
		return nil
	}
	f.Visit(func(fl *pflag.Flag) {
		own, ok := owners[fl.Name]
		if !ok || slices.Contains(own, pf.Scheme) || err != nil {
			return
		}
		names := make([]string, len(own))
		for i, s := range own {
			names[i] = schemeName(s)
		}
		err = fmt.Errorf("--%s applies to %s sources, not to %s sources", fl.Name, strings.Join(names, " and "), schemeName(pf.Scheme))
	})
	return err
}

// schemeName names the provider of scheme as the help does
// (registry.Factory.Title).
func schemeName(scheme string) string {
	for _, f := range registry.Factories() {
		if f.Scheme == scheme {
			return f.Title
		}
	}
	return scheme
}

// rateFitsStall refuses a --request-rate whose spacing between attempts
// exceeds half the stall timeout: the watchdog sees no answered request
// while an attempt waits for its token, so a healthy listing at that rate
// would stop as stuck (exit 75). Half leaves the other half for the
// request itself.
func rateFitsStall(f *pflag.FlagSet, stall time.Duration) error {
	fl := f.Lookup("request-rate")
	if fl == nil || stall <= 0 {
		return nil
	}
	rate, err := strconv.ParseFloat(fl.Value.String(), 64)
	if err != nil || rate <= 0 {
		return nil
	}
	if every := time.Duration(float64(time.Second) / rate); every > stall/2 {
		return fmt.Errorf("--request-rate %g spaces attempts %s apart, more than half of --stall-timeout %s: a healthy run would stop as stuck; raise the rate or the stall timeout",
			rate, every.Round(time.Millisecond), stall)
	}
	return nil
}

// run is swath list (diag: swath diag list).
func run(ctx context.Context, args []string, stdout io.Writer, diag bool) error {
	return runWith(ctx, command{diag: diag}, args, stdout, nil, false, nil)
}

// runCount is swath diag count.
func runCount(ctx context.Context, args []string, stdout io.Writer) error {
	return runWith(ctx, command{diag: true, count: true}, args, stdout, nil, false, nil)
}

// runDu is swath du.
func runDu(ctx context.Context, args []string, stdout io.Writer) error {
	return runWith(ctx, command{count: true, du: true}, args, stdout, nil, false, nil)
}

// command is one of the list commands: swath list, swath du (a count that
// totals per prefix), and the swath diag forms of list and count; embed is
// a swath list a program that embeds swath runs (List), nil for Main's.
// diag is also set for swath resume, whatever command the run recorded: it
// takes the diagnostic flags, and its source is told it serves a
// diagnostic command (registry.Request.Diag), so a run that swath diag
// list started continues.
type command struct {
	diag, count, du bool
	embed           *embedding
}

// held is the directory a program that embeds swath holds open and lists
// instead of SOURCE (List), nil for none.
func (c command) held() *source.Held {
	if c.embed == nil {
		return nil
	}
	return c.embed.held
}

// checkHeld refuses a held directory without its descriptor or its label,
// with a label or prefix that is not UTF-8 (the manifest's JSON would
// record another string than the rows' keys), or whose prefix is no
// directory key (localfs.CheckBase). The label is never quoted: it is the
// caller's, opaque, and may hold a secret no redaction knows of.
func checkHeld(h *source.Held) error {
	switch {
	case h.Dir == nil:
		return errors.New("the held directory: no descriptor")
	case h.URI == "":
		return errors.New("the held directory: no URI to record")
	case !utf8.ValidString(h.URI):
		return errors.New("the held directory's URI is not UTF-8")
	case !utf8.ValidString(h.Prefix):
		return fmt.Errorf("the held directory's prefix %q is not UTF-8", h.Prefix)
	}
	if err := localfs.CheckBase(h.Prefix); err != nil {
		return fmt.Errorf("the held directory's prefix: %w", err)
	}
	return nil
}

// name is the command as typed.
func (c command) name() string {
	n := "list"
	switch {
	case c.du:
		n = "du"
	case c.count:
		n = "count"
	}
	if c.diag {
		n = "diag " + n
	}
	return n
}

// errShortHelp refuses -h given with anything else to swath list or du:
// du, gsutil du and dust users type it for human-readable sizes, and help
// with exit 0 would go down their pipe.
var errShortHelp = errors.New("-h is help; sizes are already human-readable in the table")

// parseList resolves a list command line: its options and SOURCE, with
// the usage refusals (a help request prints the usage to stdout), each
// followed by the command's See line.
func parseList(args []string, stdout io.Writer, cmd command) (o options, root string, err error) {
	defer func() {
		var u usageError
		if sh := (seeHelp{}); errors.As(err, &u) && !errors.As(err, &sh) {
			err = seeHelp{err, cmd.name()}
		}
	}()
	f := newFlags(&o, cmd.diag)
	o.countOnly, o.du = cmd.count, cmd.du
	p, err := parseFlags(f, cmd.name(), args, nil)
	setLog(o.term, "")
	if errors.Is(err, pflag.ErrHelp) {
		if !p.longHelp && !cmd.diag && len(args) > 1 {
			return o, "", usageError{errShortHelp}
		}
		usage(stdout, f, cmd, styleFor(stdout, o.term.color, p.longHelp))
		return o, "", err
	}
	if h := cmd.held(); h != nil {
		// Refused as a command line that did not parse: a held directory
		// without the identity a report records writes nothing, not even
		// the report.
		if err := checkHeld(h); err != nil {
			return o, "", usageError{err}
		}
		info, statErr := h.Dir.Stat()
		if statErr != nil {
			return o, "", usageError{fmt.Errorf("the held directory: %w", statErr)}
		}
		o.localSourceInfo = info
	}
	o.parsed = err == nil
	o.depthSet, o.sortSet = f.Changed("depth") || f.Changed("max-depth"), f.Changed("sort")
	o.argv = commandLine(cmd.name(), p, p.operands...)
	o.protectLocalOperands(p.operands)
	switch {
	case err != nil:
		return o, "", err
	case o.fromDataset != "" && cmd.du:
		return o, "", datasetOptions(f, &o, p.operands)
	case cmd.held() != nil && len(p.operands) > 0:
		return o, "", usageError{errors.New("a held directory is listed instead of SOURCE: give no SOURCE")}
	case cmd.held() != nil:
		// The local provider lists the held directory: no root is named,
		// resolved or recorded. It reads each directory's device, which
		// the names tier does not (localfs.OpenDir).
		if lo, _ := o.sources[""].(*localfs.Options); lo != nil && lo.Fields == localfs.Names {
			return o, "", usageError{errors.New("a held directory is read at a stat tier, which gives each directory's device: not with the names tier")}
		}
	case len(p.operands) == 0:
		return o, "", seeHelp{usageError{errors.New("missing SOURCE")}, cmd.name()}
	case len(p.operands) > 1:
		return o, "", seeHelp{usageError{fmt.Errorf("unexpected argument %q", registry.Redact(p.operands[1]))}, cmd.name()}
	}
	if cmd.held() == nil {
		root = registry.Canonical(p.operands[0])
		if _, _, ok := registry.Alias(p.operands[0]); ok {
			o.alias, o.flags = p.operands[0], f // recorded as given until resolveAlias
		}
	}
	if err := placement(f, cmd); err != nil {
		return o, "", usageError{err}
	}
	if err := schemeTypo(root); err != nil {
		return o, "", usageError{err}
	}
	if _, err := registry.Lookup(root); err != nil {
		return o, "", usageError{err}
	}
	if err := rateFitsStall(f, o.stall); err != nil {
		return o, "", usageError{err}
	}
	if err := o.term.validate(); err != nil {
		return o, "", usageError{err}
	}
	o.filter.Resolve(time.Now())
	for i, a := range o.argv {
		for _, t := range []struct{ flag, v string }{{"--modified-since=", o.filter.Since}, {"--modified-until=", o.filter.Until}} {
			if strings.HasPrefix(a, t.flag) {
				o.argv[i] = t.flag + t.v
			}
		}
	}
	if cmd.du {
		o.saveFlags = saveFlags(f, &o)
	}
	if err := o.filter.Validate(); err != nil {
		return o, "", usageError{err}
	}
	if pf, err := registry.Lookup(root); err == nil && pf.CheckFilter != nil {
		if err := pf.CheckFilter(o.sources[pf.Scheme], &o.filter); err != nil {
			return o, "", usageError{err}
		}
	}
	if o.filter.Base, err = keyOrigin(root); err != nil {
		return o, "", usageError{err} // a malformed URL: s3://, az://ACCOUNT
	}
	if h := cmd.held(); h != nil {
		o.filter.Base = h.Prefix // the held directory's keys start with its prefix
	}
	if f.Changed("sort-buffer") && o.rowBudget < inventory.MinRowBudget {
		return o, "", usageError{fmt.Errorf("--sort-buffer %q: want at least %s", sizeText(int64(o.rowBudget)), sizeText(inventory.MinRowBudget))}
	}
	o.held = cmd.held() != nil
	text, err := resolveOutput(&o, stdoutTerminal())
	if err != nil {
		return o, "", usageError{err}
	}
	o.text = text
	if o.held && o.remote == nil && cfgOut(o) != "" {
		// The dataset is written at its absolute path (filepath.Abs, from
		// $PWD as the shell keeps it, cleaned): resolved here once, the
		// held directory is refused as the output (inventory.Run), staged
		// in, left out of the listing and published at that same path, so
		// held/missing/.. and, from a $PWD that is a symbolic link,
		// ../held are refused as the held directory they write into. A
		// text file's path is resolved so in resolveText.
		if o.out, err = filepath.Abs(o.out); err != nil {
			return o, "", err
		}
	}
	if text != nil {
		for _, n := range partFlags {
			if f.Changed(n) {
				return o, "", usageError{fmt.Errorf("--%s shapes a dataset's Parquet parts; text rows have none (a dataset is -o DIR)", n)}
			}
		}
		for _, n := range sortFlags {
			if text.Unordered && f.Changed(n) {
				return o, "", usageError{fmt.Errorf("--%s shapes the sort, and --no-sort holds no row to sort", n)}
			}
		}
		if rows := text.Path == "" && stdoutTerminal(); rows && o.term.progressForced() {
			if tty, _ := stderrTerminal(); tty && o.term.logFormat != logJSON {
				return o, "", usageError{errors.New("--progress: the rows go to this terminal, where a progress line would break them; redirect stdout or write -o FILE")}
			}
		}
	}
	if err := resolveTotals(&o, root, stdoutTerminal()); err != nil {
		return o, "", usageError{err}
	}
	if fl := f.Lookup(cli.TraceFlag); fl != nil {
		o.trace = fl.Value.String() // the range engine's flag group's (cli.EngineGroup)
	}
	if err := checkSidePaths(&o); err != nil {
		return o, "", usageError{err}
	}
	if o.memProfile != "" {
		if o.memProfileRate, err = memProfileRate(os.Getenv("SWATH_MEMPROFILERATE")); err != nil {
			return o, "", usageError{err}
		}
	}
	if (text != nil && text.Path == "" || o.totals != nil) && o.report == "-" {
		return o, "", usageError{errReportStdout}
	}
	// Last, once the report's destination is known to be safe: this refusal
	// is reported there (runWith).
	if err := foreignFlags(f, o.owners, root); err != nil {
		return o, "", usageError{err}
	}
	if text != nil && text.Path == "" {
		text.Stdout = stdout
	}
	return o, root, nil
}

// runWith runs a list command; recorded is the recorded command (a
// resume's), resumed tells a resume, att is the attempt (nil: a new one).
func runWith(ctx context.Context, cmd command, args []string, stdout io.Writer, recorded []string, resumed bool, att *inventory.Attempt) error {
	if att == nil {
		att = newAttempt()
	}
	o, root, err := parseList(args, stdout, cmd)
	if o.fromDataset != "" && cmd.du && o.parsed {
		if err != nil {
			return err // refused before any report: --from-dataset takes no --report
		}
		setLog(o.term, att.ID) // the outcome event ends it, as every run
		return duFromDataset(ctx, o, stdout)
	}
	if u := (usageError{}); err != nil && o.parsed && o.report != "" && !(errors.As(err, &u) && u.error == errReportStdout) {
		// A refusal of a command line that parsed has a report, unless
		// its destination is itself refused.
		if checkSidePaths(&o) == nil {
			return stopEarly(ctx, stdout, o.report, o.argv, "", att, err)
		}
	}
	if err != nil {
		return err
	}
	if o.text != nil && resumed {
		return usageError{errText}
	}
	// The deadline bounds an alias's lookup (b2://) as it does the listing.
	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	if o.maxDuration > 0 {
		var stopTimer context.CancelFunc
		ctx, stopTimer = context.WithTimeoutCause(ctx, o.maxDuration, errDeadline)
		defer stopTimer()
	}
	if exitAfterGrace != nil {
		// The deadline and the stall timeout stop the run as a signal
		// does, and as surely: after the grace the process exits.
		stopGrace := context.AfterFunc(ctx, func() {
			switch c := context.Cause(ctx); {
			case errors.Is(c, errDeadline):
				exitAfterGrace(exitDeadline, "--max-duration")
			case errors.Is(c, errStuck):
				exitAfterGrace(exitStuck, "--stall-timeout")
			case errors.Is(c, errSpillWait):
				exitAfterGrace(exitDiskFull, "--spill-wait-timeout")
			}
		})
		defer stopGrace()
	}
	if err := o.resolveAlias(ctx, root); err != nil {
		cmd.embed.settled(embedRun{}, err)
		return stopEarly(ctx, stdout, o.report, o.argv, "", att, err)
	}
	toStdout := o.text != nil && o.text.Path == ""
	setLog(o.term, att.ID)
	argv := recorded
	if argv == nil {
		argv = o.argv
	}
	argv = redactArgv(argv)
	pf, err := registry.Lookup(root)
	if err != nil {
		return stopEarly(ctx, stdout, o.report, argv, cfgOut(o), att, usageError{err})
	}
	given := root // as typed, before an --include narrows it: the hint's SOURCE
	if h := cmd.held(); h != nil {
		given = h.URI // its label: never resolved
	}
	if l := elog(); o.du && pf.Scheme == "" && l.quiet == 0 && !l.json && dataset.Committed(root) {
		// swath du DIR totals DIR's own files, as asked; a person who
		// meant the listing a dataset holds learns the command for it.
		noteKept(errOut, "hint: "+escapeControl(root)+" is a swath dataset; to total what it lists: swath du --from-dataset "+shellOperand(root)+"\n")
	}
	root, prefixes, narrowing := narrowRoot(root, &o.filter)
	var original string
	if cmd.held() == nil && root != given {
		original = given
	}
	cfg := inventory.Config{
		Source: inventory.SourceConfig{URI: root, OriginalURI: original, Prefixes: prefixes, Options: o.sources[pf.Scheme], SeedFrom: o.seedFrom, Narrowing: narrowing, Held: cmd.held(), Diag: cmd.diag},
		// A text file is always replaced (written beside its name and
		// renamed into place): --overwrite asks for what happens anyway.
		Output: inventory.OutputConfig{Replace: o.overwrite && o.text == nil, Resume: resumed, NoJournal: o.noJournal, Text: o.text},
		Limits: inventory.Limits{Workers: o.workers, Encoders: o.encoders, RowBudget: int64(o.rowBudget), PartSize: int64(o.partSize), PartInterval: o.partInterval, PartMaxRows: o.partMaxRows,
			Spill: inventory.SpillLimits{Off: o.noSpill, Plain: o.spillPlain, Uncompressed: !o.spillCompress, Max: int64(o.spillBudget), Reserve: int64(o.spillReserve)}},
		Argv:    argv,
		Attempt: att,
		Filter:  &o.filter,
		Warn:    func(c, m string) { elog().warn(c, m) },
	}
	if t := o.totals; t != nil {
		cfg.Totals = t.tally
	}
	if !o.countOnly && o.text == nil {
		cfg.Output.Dir = o.out
	}
	if o.remote != nil {
		// The dataset goes to the bucket; the work directory is owned as a
		// dataset directory is (lock, journal, spill, receipts).
		cfg.Output.Dir = o.workDir
		cfg.Output.Remote = &inventory.RemoteOutput{Location: o.remote.String(), Endpoint: o.outputEndpoint, CredentialsFile: o.outputCreds,
			Profile: o.outputProfile, SAS: o.outputSAS, Region: o.outputRegion}
	}
	prof, err := startProfiles(o.cpuProfile, o.memProfile, o.memProfileRate, func(m string) { elog().warn(warnProfile, m) })
	if err != nil {
		return stopEarly(ctx, stdout, o.report, argv, cfgOut(o), att, err)
	}
	if prof != nil {
		cfg.ListingDone = prof.listingDone
	}
	var traceFile *os.File
	if o.trace != "" {
		if traceFile, err = createNoFollow(o.trace); err != nil {
			return stopEarly(ctx, stdout, o.report, argv, cfgOut(o), att, err)
		}
		cfg.Trace = runtrace.New(traceFile)
	}
	cfg.Progress = &inventory.Progress{}
	logRun(cfg.Progress.RunID)
	fw := newFailureWatch(pf.Title, o.stall)
	term := &terminal{ctx: ctx, dir: cfg.Output.Dir, provider: pf.Classify, att: att}
	forensics.Store(&forensicTarget{ctx: ctx, dir: cfg.Output.Dir, pr: cfg.Progress, report: o.report, argv: argv, att: att, t: term})
	// One terminal result (terminal): the classification is applied to the
	// report before run.json, error.json (Settle) or --report is written,
	// and every one of them derives from it. error.json is written while
	// the run still owns the output (Settle), never by a run that did not.
	cfg.Finalize = func(r *inventory.Report, err error) {
		if (toStdout || o.totals != nil) && brokenPipe(err) {
			// The reader closed the stream: exit 0, as Java's, and the
			// report says the listing did not reach its end.
			err = nil
			r.Outcome.Status, r.Outcome.Complete, r.Outcome.StopReason, r.Outcome.Error = inventory.StatusStopped, false, inventory.StopDownstreamClosed, ""
		}
		if r.Requests != nil {
			r.Requests.FailureWarnings, r.Requests.LogDropped = fw.warnings.Load(), dropped.Load()
		}
		r.Profiles = prof.account()
		term.account(r, err)
	}
	cfg.Commit = term.commit // the commit and its account, one step against a forced exit
	if prof != nil {
		// The profiles' phase switch, which may block on a slow file,
		// finishes before the commit's gate is taken, never inside it.
		cfg.Commit = func(step func() error) error {
			prof.wait()
			return term.commit(step)
		}
	}
	cfg.Listing = func(dir string) {
		if dir != cfg.Output.Dir {
			writeProgress(dir, cfg.Progress) // a replacement names its own source too
		}
		writeProgress(cfg.Output.Dir, cfg.Progress)
	}
	settled, unrecorded := false, ""
	cfg.Settle = func(sum inventory.Report, err error) {
		if cfg.Progress.Started() {
			// The run's final snapshot, done or failed; a refusal under
			// the lock leaves the file as the run before it left it.
			writeProgress(cfg.Output.Dir, cfg.Progress)
		}
		term.account(&sum, err) // a no-op for the accounted report Settle gets
		if werr := writeOutcome(cfg.Output.Dir, outcomeOf(sum)); werr != nil {
			unrecorded = "write " + errorName + ": " + werr.Error()
		} else {
			settled = true
		}
	}
	// The empty scheme is a local path. stdout carries rows to a reader on
	// the same screen while swath list's text goes there; swath du's table
	// comes after its listing, when the live line is gone.
	n := rowNouns(slices.ContainsFunc(pf.Schemas, treeRows), o.versions())
	shown, path := registry.Redact(root), pf.Scheme == ""
	if cmd.held() != nil {
		shown, path = registry.Redact(given), false
	}
	tt := startTerminal(o.term, att, startOf(shown, path, o, cfg.Output.Dir), cfg.Output.Dir != "", n, toStdout && stdoutTerminal(), fw.retrying)
	defer tt.close()
	if t := o.totals; t != nil {
		if tt.disp != nil && stdoutTerminal() {
			tt.disp.erase = true // the table comes after the line, on the same screen
		}
		tt.saveHint = savedInventory(given, o)
		// swath du's rows are its output: written once the count is
		// complete, before the run's end and outcome are settled, after the
		// live line is erased.
		cfg.Deliver = func(context.Context) error {
			tt.disp.stop()
			return t.write(stdout)
		}
	}
	defer watchRequests(fw)() // removed before stderr is restored
	_, disarm := source.ArmUnreachable(o.stall)
	defer disarm()
	status := func() { tt.status(cfg.Progress.Snapshot()) }
	statusNow.Store(&status)
	defer statusNow.Store(nil)
	spill := &spillWatch{dir: cfg.Output.Dir, wait: o.spillWait, fixed: cfg.Limits.Spill.Max > 0}
	cmd.embed.start()
	stopWatch := supervise(ctx, cancel, cfg.Progress, cfg.Output.Dir, o.stall, spill, cfg.Warn, tt.disp, cmd.embed)
	sum, err := inventory.Run(ctx, cfg)
	cmd.embed.settled(embedRun{local: pf.Scheme == "", opened: sum.Invocation.SchemaID != ""}, err)
	_ = faults.At("run-returned") // tests: a stop cause arriving while the run settles
	stopWatch()
	cmd.embed.stopped(cfg.Progress)
	tt.disp.stop()
	if prof != nil {
		prof.stop()
		sum.Profiles = prof.account() // the files' final status, for --report
	}
	err, out := term.classify(sum, err)
	if resumed {
		err = narrowedSince(err, pf, given, root)
	}
	if err == nil && sum.Outcome.Complete {
		// A mistyped prefix lists nothing, which is no failure: it says so,
		// as swath du --from-dataset does.
		missing := sum.Output.EmptyPrefixes
		if sum.Output.RowsFetched+sum.Output.RowsRetained == 0 && sum.Invocation.Narrowing != filter.NarrowPrefixes && pf.KeyPrefix != nil {
			if p, perr := pf.KeyPrefix(root); perr == nil && p != "" {
				missing = []string{p}
			}
		}
		if len(missing) > 0 {
			elog().warn(warnPrefixNotFound, "no key starts with "+quotedSome(missing))
		}
	}
	end := runEnd{source: given, settled: settled, unrecorded: unrecorded, started: cfg.Progress.Snapshot().Liveness() > 0, failing: fw.outstanding(time.Now())}
	err = finishList(stdout, o, cfg.Output.Dir, sum, err, out, end, tt)
	if cfg.Trace != nil {
		// After the dataset, run.json and --report: the run's accounts
		// never wait on the trace file, and its end waits at most
		// traceCloseWait.
		closeTrace(cfg.Trace, traceFile, o.trace, sum.Outcome.Status, out.Class)
	}
	return err
}

// traceCloseWait is how long the end of a run waits for the trace file to
// take what the trace holds (runtrace.Writer.Close).
var traceCloseWait = 2 * time.Second

// closeTrace closes the run trace with the run's outcome, warning when it
// could not be written. A file that stopped taking writes is abandoned,
// not closed in line: closing a file with a write stuck in it can block.
func closeTrace(w *runtrace.Writer, f *os.File, path, status, class string) {
	err := w.Close(traceCloseWait, status, class)
	if stalled := (*runtrace.Stalled)(nil); errors.As(err, &stalled) {
		go f.Close()
	} else if cerr := f.Close(); err == nil {
		err = cerr
	}
	if err != nil {
		elog().warn(warnTrace, "--trace "+path+": "+err.Error())
	}
}

// versions says --all-versions is on: the run lists every version.
func (o *options) versions() bool {
	return o.allVersions != nil && o.allVersions.Value.String() == "true"
}

// runEnd is what finishList knows of a run besides its report: settled
// says error.json holds its outcome, unrecorded why not; started that a
// listing request was answered or a directory read; failing the
// persistent request failure outstanding at its end (failureWatch).
type runEnd struct {
	source     string // SOURCE as typed: unreadable paths below it are shown relative to it
	settled    bool
	unrecorded string
	started    bool
	failing    string
}

// oneLine says a failed run's stderr is its error line alone (D1, D4 of
// the CLI review): a refusal or usage error (exit 2), or a failure before
// any listing request was answered or directory read, other than a stop
// (a signal, the deadline, the stall timeout, a full disk), whose
// statistics stand.
func oneLine(sum inventory.Report, out outcome, started bool) bool {
	switch {
	case out.ExitCode == exitOK:
		return false
	case out.ExitCode == exitUsage:
		return true
	case started || resumableStops[out.Class] || sum.Output.RowsFetched+sum.Output.RowsRetained > 0:
		return false
	}
	return true
}

// finishList is a list command's terminal settlement after its run: the
// accounts derived from the frozen outcome out (the report, -json, the
// outcome on stderr when error.json does not hold it) and the error Main
// exits with.
func finishList(stdout io.Writer, o options, dir string, sum inventory.Report, err error, out outcome, end runEnd, tt *termUI) error {
	settled, unrecorded := end.settled, end.unrecorded
	brief := oneLine(sum, out, end.started)
	failing := ""
	if err != nil && end.failing != "" && out.Cause != source.CauseUnreachable && (out.Class == inventory.ClassStuck || out.Class == inventory.ClassDeadline) {
		// The report's error and the outcome's message name the cause
		// too, not only the error line.
		failing = "; every request was failing: " + end.failing
		out.Message += failing
	}
	if err != nil && out.ExitCode == exitOK {
		// A resume that found the run committed by another process
		// meanwhile: nothing to do, as swath resume on a committed dataset.
		account(&sum.Outcome, out)
		alreadyComplete(stdout, o.report, dir, &sum)
		elog().ended(out.withCoverage(sum.Outcome))
		return reportFailed(nil, writeReport(o.report, sum, stdout))
	}
	if dir != "" && !settled && (err != nil || unrecorded != "") {
		// Refused before ownership (another owner's outcome stands, the
		// run changed meanwhile, or there is none to settle), or the write
		// failed: the outcome goes to stderr instead, with the reason.
		if unrecorded == "" {
			unrecorded = sum.Outcome.Unrecorded
		}
		if unrecorded == "" {
			unrecorded = "stopped before owning the output"
		}
		if (!brief || o.term.verbose > 0) && unrecorded != inventory.UnrecordedDiscarded {
			reportUnrecorded(dir, unrecorded)
		}
	}
	account(&sum.Outcome, out)
	if errors.Is(err, inventory.ErrComplete) {
		committedAccount(dir, &sum)
	}
	sum.Outcome.Unrecorded = unrecorded
	out = out.withCoverage(sum.Outcome)
	if err == nil {
		elog().ended(out)
	}
	// The report goes out on failure too: its outcome names the error.
	rerr := writeReport(o.report, sum, stdout)
	// Entries left out say so, whatever the statistics' gating, before the
	// closing block whose verdict they explain.
	var view *viewOut
	if o.totals != nil {
		view = o.totals.view
	}
	reportUnreadable(&sum, end.source, view)
	closed := false // the closing block's verdict states what is missing
	if !brief || o.term.stats.set {
		closed = tt.stats(&sum, sum.Outcome.StopReason == inventory.StopDownstreamClosed)
	}
	if o.countOnly && !o.du && o.report != "-" && rerr == nil && (err == nil || errors.Is(err, errIncomplete)) {
		countLine(stdout, sum) // partial counts too, as swath du prints partial totals (exit 3)
	}
	switch {
	case err != nil:
		err = explain(err)
		if out.Class == inventory.ClassDeadline {
			err = deadlineAdvice(err, out.Resumable, dir)
		}
		if failing != "" {
			err = fmt.Errorf("%w%s", err, failing)
		}
		// A partial output's verdict is the closing line's when it
		// printed: no second line says it.
		stated := closed && errors.Is(err, errIncomplete)
		return reportFailed(&exitError{error: err, code: out.ExitCode, out: out, stated: stated}, rerr)
	case rerr != nil:
		return reportFailed(nil, rerr)
	}
	// stdout carries the report (--report -), the rows (swath du's:
	// Deliver), swath diag count's line, or nothing: the data went to -o;
	// --stats prints the account on stderr.
	return nil
}

// countLine is swath diag count's output: its one line of counts.
func countLine(stdout io.Writer, sum inventory.Report) {
	if r := sum.SourceReport(); r != nil && r.Brief != "" {
		fmt.Fprint(stdout, r.Brief, " ")
	}
	cpu := fmt.Sprintf("wall=%.3fs user=%s sys=%s peak_rss=%s", float64(sum.Timings.WallMs)/1000,
		measured(sum.Timings.UserCPUMs, 1000, "%.2fs"), measured(sum.Timings.SysCPUMs, 1000, "%.2fs"),
		measured(sum.Process.PeakRSSBytes, 1<<20, "%.1fMiB"))
	fmt.Fprintf(stdout, "rows=%d object_bytes=%s %s\n", sum.Output.RowsEmitted, measured(sum.Output.ObjectBytes, 1, "%.0f"), cpu)
}

// measured formats a measurement divided by unit, or "-" where the
// platform did not measure it.
func measured(v *int64, unit float64, format string) string {
	if v == nil {
		return "-"
	}
	return fmt.Sprintf(format, float64(*v)/unit)
}

// explain adds command-line advice to the errors a user can act on; the
// packages' own messages name no flag.
func explain(err error) error {
	var mm *journal.MismatchError
	var nr *narrowedResume
	var ve *journal.VersionError
	var le *totals.LimitError
	var ce interface { // objhttp.CredentialError
		CredentialRefused() bool
		CredentialSource() string
		CredentialDiscovered() bool
		Unwrap() error
	}
	switch {
	case errors.Is(err, inventory.ErrAmbiguousTail):
		return fmt.Errorf("%w (the part is kept in DIR/.swath/suspect; swath list --overwrite starts over, or removing that directory accepts the source as it is now)", err)
	case errors.Is(err, dataset.ErrPartLimit):
		return fmt.Errorf("%w (the published parts stay, but a resume would stop at the same limit: start over with --overwrite and a larger --part-size, or without --part-max-rows)", err)
	case errors.Is(err, dataset.ErrManifestTooLarge):
		return fmt.Errorf("%w (a run again stops at the same limit: list it again with a larger --part-size, or without --part-max-rows)", err)
	case errors.Is(err, inventory.ErrUnsafeLayout):
		return fmt.Errorf("%w (refused before swath created, renamed or removed anything through that path; parts, journal and suspects are as they were, and the outcome is in the report, and in error.json when swath could take the output lock to settle it (a refused workspace or journal can leave error.json as it was, so --report carries the refusal); inspect the output, or start over with swath list --overwrite)", err)
	case errors.Is(err, dataset.ErrInsideRoot) && errors.Is(err, inventory.ErrInterrupted):
		// --overwrite is refused inside the root: it starts nothing over.
		return fmt.Errorf("-o: %w (swath resume DIR continues it; a new dataset goes to a new directory outside the listed root)", err)
	case errors.Is(err, dataset.ErrInsideRoot):
		// Not empty, or --overwrite given: either way --overwrite cannot
		// help here.
		return fmt.Errorf("-o: %w (write the dataset to a new directory outside the listed root)", err)
	case errors.Is(err, inventory.ErrInterrupted):
		return fmt.Errorf("%w (swath resume DIR continues it; --overwrite starts over)", err)
	case errors.Is(err, dataset.ErrNotEmpty):
		return fmt.Errorf("%w (use --overwrite to replace a previous dataset)", err)
	case errors.Is(err, dataset.ErrOutIsRoot), errors.Is(err, dataset.ErrNotDataset):
		return fmt.Errorf("-o: %w", err)
	case errors.As(err, &nr) && nr.less:
		return fmt.Errorf("%w (the rule by which an --include narrows the listing changed since the swath that started the run: start over with swath list --overwrite)", err)
	case errors.As(err, &nr):
		return fmt.Errorf("%w (this swath narrows the listing to the --include's literal prefix, which the swath that started the run did not: finish the run with that swath, or start over with swath list --overwrite)", err)
	case errors.As(err, &mm):
		return fmt.Errorf("%w (start over with swath list --overwrite, or resume with the original settings)", err)
	case errors.As(err, &ve):
		return fmt.Errorf("%w (finish it with the build that started it, or start over with --overwrite)", err)
	case errors.As(err, &le) && le.Inodes:
		// Counting each hard-linked file once is the default: its cap is
		// one a user meets without asking for it.
		return &restated{err, fmt.Sprintf("the tree has more than %s with several hard links, which swath du counts once each: run it again with -l to count every name, or with --max-inodes N to remember more of them (about 100 MB a million)", plural(le.Max, "1 file", count(int64(le.Max))+" files"))}
	case errors.As(err, &le):
		return fmt.Errorf("%w (lower --depth, or raise --max-prefixes if memory allows: about 150 bytes a prefix)", err)
	case errors.As(err, &ce) && ce.CredentialRefused():
		// No credentials, or none that load: swath never falls back to
		// anonymous requests on its own.
		line := credentialLine(ce.CredentialSource(), ce.Unwrap().Error(), ce.CredentialDiscovered(), elog().shows(lvInfo))
		return &credentialRefusal{error: err, line: line}
	}
	return err
}

// quotedSome is prefixes quoted, the first three by name.
func quotedSome(prefixes []string) string {
	const most = 3
	var b strings.Builder
	for i, p := range prefixes[:min(most, len(prefixes))] {
		if i > 0 {
			b.WriteString(", ")
		}
		fmt.Fprintf(&b, "%q", p)
	}
	if n := len(prefixes) - most; n > 0 {
		fmt.Fprintf(&b, ", nor with %s", plural(n, "1 other", count(int64(n))+" others"))
	}
	return b.String()
}

// narrowedResume is a resume the identity check refused because this
// build narrows, by the run's includes, the source otherwise than the run's
// build did (narrowedSince): to more than it, which listed the source as
// given, or to less.
type narrowedResume struct {
	error
	less bool
}

func (e *narrowedResume) Unwrap() error { return e.error }

// narrowedSince is err as a narrowedResume where it is a resume's source
// mismatch that narrowing alone explains: the journal recorded the source as
// given (its prefix is given's), or narrowed past the prefix this build's
// includes narrow it to (listed's), and this build lists that same source
// (account, container, bucket: the provider's WithPrefix parses and rebuilds
// it).
func narrowedSince(err error, pf registry.Factory, given, listed string) error {
	var mm *journal.MismatchError
	if !errors.As(err, &mm) || mm.Field != "source" || pf.KeyPrefix == nil || pf.WithPrefix == nil {
		return err
	}
	stored, requested := fmt.Sprint(mm.Stored), fmt.Sprint(mm.Requested)
	sp, serr := pf.KeyPrefix(stored)
	gp, gerr := pf.KeyPrefix(given)
	np, nerr := pf.KeyPrefix(listed)
	if serr != nil || gerr != nil || nerr != nil || len(sp) == len(np) || pf.WithPrefix(stored, np) != requested {
		return err
	}
	switch {
	case sp == gp && len(np) > len(sp):
		return &narrowedResume{error: err}
	case strings.HasPrefix(sp, np) && strings.HasPrefix(np, gp):
		return &narrowedResume{error: err, less: true}
	}
	return err
}

// deadlineAdvice says what follows a run --max-duration stopped: a resume,
// which replays the recorded --max-duration unless given another, or, for a
// run without a journal (text, swath du, a local tree), a new run.
func deadlineAdvice(err error, resumable bool, dir string) error {
	if resumable {
		return fmt.Errorf("%w (swath resume %s --max-duration 0 continues it without a deadline; a plain resume keeps the recorded one)", err, shellOperand(dir))
	}
	return fmt.Errorf("%w (it cannot be resumed: run it again with a longer --max-duration, or without one)", err)
}

// credentialRefusal is a credential failure that will not pass, shown as
// its line (credentialLine). The whole cause (an SDK's chain report, a
// token endpoint's answer) is the outcome's message, which -v shows
// (conclude).
type credentialRefusal struct {
	error
	line string
}

func (e *credentialRefusal) Error() string { return e.line }

func (e *credentialRefusal) Unwrap() error { return e.error }

// causeCap bounds the cause's first line in a credential refusal's line,
// in runes.
const causeCap = 200

// credentialLine is a refused credential's line: its source and its
// cause's first line that is not blank (capped at causeCap), control
// characters in either escaped; the --anonymous advice when swath was
// searching for credentials on its own (discovered), not when one was
// configured; and, without -v (verbose), that -v shows what the line
// leaves out (lines before or after it, or past the cap), when it leaves
// something out.
func credentialLine(source, cause string, discovered, verbose bool) string {
	lines := strings.Split(strings.ReplaceAll(cause, "\r", "\n"), "\n")
	first, more := "", false
	for i, l := range lines {
		if first = strings.TrimSpace(l); first != "" {
			more = i > 0 || strings.TrimSpace(strings.Join(lines[i+1:], "")) != ""
			break
		}
	}
	if r := []rune(first); len(r) > causeCap {
		first, more = strings.TrimSpace(string(r[:causeCap]))+"...", true
	}
	msg := "could not obtain credentials (" + escapeControl(source) + ")"
	if first != "" {
		msg += ": " + escapeControl(first)
	}
	var advice []string
	if discovered {
		advice = append(advice, "for public storage use --anonymous")
	}
	if more && !verbose {
		advice = append(advice, "-v shows the details")
	}
	if len(advice) == 0 {
		return msg
	}
	if !strings.HasSuffix(msg, ".") {
		msg += "."
	}
	a := strings.Join(advice, "; ")
	return msg + " " + strings.ToUpper(a[:1]) + a[1:]
}

// escapeControl makes s safe to print on a terminal line: a control
// character (C0, DEL, C1), a line or paragraph separator, a bidirectional
// control and a byte that is not valid UTF-8 are written as an escape (\n,
// \t, \r, else \xHH or \uHHHH), so the text stays on one line and draws
// nothing. Printable Unicode is kept, and a backslash is kept too (a Windows
// path stays readable), so the escape is for the eye, not a codec: the exact
// bytes are in JSON output. It is idempotent.
func escapeControl(s string) string {
	if !strings.ContainsFunc(s, func(r rune) bool { return r == utf8.RuneError || unsafeRune(r) }) {
		return s
	}
	var b strings.Builder
	for i := 0; i < len(s); {
		r, n := utf8.DecodeRuneInString(s[i:])
		switch {
		case r == utf8.RuneError && n == 1:
			fmt.Fprintf(&b, `\x%02x`, s[i])
		case unsafeRune(r):
			switch r {
			case '\n':
				b.WriteString(`\n`)
			case '\r':
				b.WriteString(`\r`)
			case '\t':
				b.WriteString(`\t`)
			default:
				if r < 0x100 {
					fmt.Fprintf(&b, `\x%02x`, r)
				} else {
					fmt.Fprintf(&b, `\u%04x`, r)
				}
			}
		default:
			b.WriteString(s[i : i+n])
		}
		i += n
	}
	return b.String()
}

// unsafeRune is a rune escapeControl writes as an escape: a control
// character, U+2028 and U+2029, and the bidirectional controls that
// reorder what a line shows.
func unsafeRune(r rune) bool {
	switch {
	case unicode.IsControl(r):
		return true
	case r == 0x2028 || r == 0x2029, r == 0x061c, r == 0x200e, r == 0x200f:
		return true
	case r >= 0x202a && r <= 0x202e, r >= 0x2066 && r <= 0x2069:
		return true
	}
	return false
}

// createNoFollow creates or truncates the profile file path, refusing a
// symbolic link at its name (the Lstat; on Unix O_NOFOLLOW too, so a link
// planted after the Lstat fails the open): checkSidePaths checked where the
// link pointed then, and a link is not followed to where it points now.
// The report needs no such open: dataset.Replace renames a temporary file
// over the name, which replaces a link there and never writes its target.
func createNoFollow(path string) (*os.File, error) {
	if fi, err := os.Lstat(path); err == nil && fi.Mode()&os.ModeSymlink != 0 {
		return nil, fmt.Errorf("%s is a symbolic link: a profile is not written through one", path)
	}
	// Inspect the opened file before truncating: a hard link outside the
	// source can still share its bytes, and a name can change after Lstat.
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|oNoFollow, 0o644)
	if err != nil {
		return nil, err
	}
	fi, err := f.Stat()
	if err == nil && fi.Mode().IsRegular() {
		err = checkSingleLink(f, fi)
		if err == nil {
			err = f.Truncate(0)
		}
	}
	if err != nil {
		f.Close()
		return nil, err
	}
	return f, nil
}

// checkSingleLink protects data shared through a name outside the source.
// Only in-place writers need it; a report's rename leaves other links intact.
func checkSingleLink(f *os.File, fi os.FileInfo) error {
	if !fi.Mode().IsRegular() {
		return nil
	}
	linked, err := multipleLinks(f, fi)
	if err == nil && linked {
		err = errors.New("has multiple hard links: refusing to truncate shared file data")
	}
	return err
}

// size is a byte count flag, positive, parsed as the size filters are
// (filter.ParseSize: binary units, any case, an exact decimal quantity).
type size int64

// zsize is a size that may also be 0 (off).
type zsize size

func (s *zsize) String() string { return (*size)(s).String() }

func (s *zsize) Set(v string) error {
	n, err := filter.ParseSize(v)
	if err != nil {
		return err
	}
	*s = zsize(n)
	return nil
}

func (s *size) String() string { return strconv.FormatInt(int64(*s), 10) }

func (s *size) Type() string { return "size" }

func (s *zsize) Type() string { return "size" }

func (s *size) Set(v string) error {
	n, err := filter.ParseSize(v)
	if err != nil {
		return err
	}
	if n <= 0 {
		return errors.New("want a size above 0, such as 64MiB")
	}
	*s = size(n)
	return nil
}

// narrowRoot is an object-store root narrowed to the logical prefix the
// includes share (filter.Spec.NarrowPrefix), any disjoint physical fallback
// prefixes strictly inside that logical scope (filter.Spec.DisjointPrefixes,
// used only if the store refuses the shared prefix with access_denied), and
// the narrowing's engagement. Logical scope and identity stay identical to
// single-prefix narrowing. Only a provider that can name another prefix
// (registry.Factory.WithPrefix) narrows, and only where it can name the
// prefix (filter.NarrowDeclined otherwise).
func narrowRoot(root string, f *filter.Spec) (string, []string, string) {
	pf, err := registry.Lookup(root)
	if err != nil {
		return root, nil, ""
	}
	prefix := "" // a local tree's keys are relative to its root
	if pf.KeyPrefix != nil {
		if prefix, err = pf.KeyPrefix(root); err != nil {
			return root, nil, ""
		}
	}
	narrowed, why := f.NarrowPrefix(prefix)
	if pf.WithPrefix == nil {
		if why == filter.Narrowed {
			return root, nil, filter.NarrowUnsupported
		}
		return root, nil, why
	}
	listed := root
	if why == filter.Narrowed {
		if r := pf.WithPrefix(root, narrowed); r != root {
			listed = r
		} else {
			return root, nil, filter.NarrowDeclined
		}
	}
	effective := prefix
	if listed != root {
		effective = narrowed
	}
	return listed, f.DisjointPrefixes(effective), why
}
