// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package command

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"

	"github.com/spf13/pflag"

	"github.com/varveio/swath/internal/buildinfo"
	"github.com/varveio/swath/internal/cli"
	"github.com/varveio/swath/internal/importer"
	"github.com/varveio/swath/internal/importer/gcsinsights"
	"github.com/varveio/swath/internal/importer/gcsinventory"
	"github.com/varveio/swath/internal/importer/hdfsfsimage"
	"github.com/varveio/swath/internal/importer/listingfile"
	"github.com/varveio/swath/internal/importer/s3inventory"
	"github.com/varveio/swath/internal/importer/s3metadata"
	"github.com/varveio/swath/internal/importer/sorted"
	"github.com/varveio/swath/internal/inventory"
	"github.com/varveio/swath/internal/registry"
)

// importKinds are swath import's kinds, in the order its help lists
// them: swath import KIND SOURCE runs the kind whose Name is KIND.
var importKinds = []importer.Kind{s3inventory.Kind, s3metadata.Kind, gcsinsights.Kind, gcsinventory.Kind, hdfsfsimage.Kind, listingfile.Kind}

// importHelp is swath import's own help text before its kinds.
var importHelp = commandHelp{usage: []string{"import KIND SOURCE -o OUT [OPTIONS]"},
	about: "Convert a store's own record of its keys into a sorted Parquet dataset, as a listing writes it, without listing the store. " +
		"KIND says what SOURCE is; OUT is a dataset directory or a bucket prefix.",
	detail: "The manifest records what the dataset was made from, not a listing time. Every kind takes the options below; swath import KIND --help lists its own."}

// importKindNames is the kinds' names, for messages: "a, b or c".
func importKindNames() string {
	names := make([]string, len(importKinds))
	for i, k := range importKinds {
		names[i] = k.Name
	}
	if len(names) < 2 {
		return strings.Join(names, "")
	}
	return strings.Join(names[:len(names)-1], ", ") + " or " + names[len(names)-1]
}

// importKind is the kind word names: a usage error naming the kinds when
// word is none of them ("" when none is given, or a flag in its place).
func importKind(word string) (importer.Kind, error) {
	if i := slices.IndexFunc(importKinds, func(k importer.Kind) bool { return k.Name == word }); i >= 0 {
		return importKinds[i], nil
	}
	err := errors.New("swath import takes a kind: " + importKindNames())
	if word != "" && !strings.HasPrefix(word, "-") {
		err = fmt.Errorf("unknown kind %q: swath import takes %s", registry.Redact(word), importKindNames())
	}
	return importer.Kind{}, seeHelp{usageError{err}, "import"}
}

// importUsage prints swath import's own help: the kinds, and the flags
// every kind takes.
func importUsage(w io.Writer, s helpStyle) {
	var b strings.Builder
	importHelp.write(&b, s)
	s.heading(&b, "Kinds")
	width := 0
	for _, k := range importKinds {
		width = max(width, len(k.Name))
	}
	for _, k := range importKinds {
		b.WriteString("  " + s.strong(k.Name) + strings.Repeat(" ", width+2-len(k.Name)) + k.Summary + "\n")
	}
	f := pflag.NewFlagSet("import", pflag.ContinueOnError)
	f.SortFlags = false
	importer.DefineCommon(f, &importer.Common{}, "")
	var t termOptions
	t.registerGlobal(f)
	writeGroups(&b, f, s, func(*pflag.Flag) bool { return true })
	b.WriteString("\nSee 'swath import KIND --help'.\n")
	fmt.Fprint(w, b.String())
}

// kindHelp is swath import KIND's help text before its flags.
func kindHelp(k importer.Kind) commandHelp {
	return commandHelp{usage: []string{"import " + k.Name + " " + k.Help.Operand + " -o OUT [OPTIONS]"},
		about: k.Help.About, detail: k.Help.Detail, examples: k.Help.Examples}
}

// kindFlags defines the shared flags and k's own on f: k's run. A flag of
// k's without a help group of its own is shown in k's (importer.Help.Group),
// as a provider's flags are in swath list's help (registerProviders).
func kindFlags(f *pflag.FlagSet, c *importer.Common, k importer.Kind) importer.RunFunc {
	importer.DefineCommon(f, c, k.Help.Prefix)
	own := pflag.NewFlagSet(k.Name, pflag.ContinueOnError)
	own.SortFlags = false
	run := k.Define(own)
	own.VisitAll(func(fl *pflag.Flag) {
		cli.SetGroup(fl, k.Help.Group)
		f.AddFlag(fl)
	})
	return run
}

type runImportResult struct {
	summary   importer.Summary
	output    string
	committed bool
}

// runImport is swath import KIND, args what follows KIND. A usage error,
// the kind's own included (importer.UsageError), sees the kind's help and
// writes no report.
func runImport(ctx context.Context, k importer.Kind, args []string, stdout io.Writer) error {
	_, err := runImportWith(ctx, k, args, stdout)
	return err
}

func runImportWith(ctx context.Context, k importer.Kind, args []string, stdout io.Writer) (res runImportResult, err error) {
	cmd := "import " + k.Name
	defer func() {
		var u usageError
		if sh := (seeHelp{}); errors.As(err, &u) && !errors.As(err, &sh) {
			err = seeHelp{err, cmd}
		}
	}()
	f := pflag.NewFlagSet(cmd, pflag.ContinueOnError)
	f.SetOutput(io.Discard)
	f.SortFlags = false
	var c importer.Common
	var t termOptions
	run := kindFlags(f, &c, k)
	t.registerGlobal(f)
	p, err := parseFlags(f, cmd, args, nil)
	att := newAttempt()
	setLog(t, "") // help and a usage error are no attempt
	if errors.Is(err, pflag.ErrHelp) {
		s := styleFor(stdout, t.color, p.longHelp)
		var b strings.Builder
		kindHelp(k).write(&b, s)
		writeGroups(&b, f, s, func(*pflag.Flag) bool { return true })
		fmt.Fprint(stdout, b.String())
		return res, err
	}
	switch {
	case err != nil:
		return res, err
	case len(p.operands) != 1:
		return res, usageError{fmt.Errorf("swath %s takes one %s", cmd, k.Help.Operand)}
	case c.Out == "":
		return res, usageError{fmt.Errorf("swath %s needs -o OUT, a dataset directory or a bucket prefix", cmd)}
	}
	if err := t.validate(); err != nil {
		return res, usageError{err}
	}
	cli.AcceptTenant(f, p.operands[0])
	if err := schemeTypo(p.operands[0]); err != nil {
		return res, usageError{fmt.Errorf("%s %w", k.Help.Operand, err)}
	}
	if err := checkImportOutput(c.Out); err != nil {
		return res, usageError{err}
	}
	if err := c.Resolve(); err != nil {
		return res, usageError{err}
	}
	if c.Report != "" && c.Report != "-" { // - is stdout
		// As swath list's --report (checkSidePaths): never a file of the
		// local output (written after its commit, it would replace it),
		// nor inside another dataset, nor the local SOURCE, an existing
		// file inside it or another the import reads; a bucket -o has no
		// local output.
		side := options{}
		side.protectInputs(f)
		side.protectLocalOperands(p.operands)
		at, _ := sideDest(c.Report)
		if _, err := os.Lstat(at); err == nil && k.Inputs != nil { // else it is no input
			side.protectLocalOperands(k.Inputs(p.operands[0], f))
		}
		if c.Remote == nil {
			side.out = c.Out
		}
		if err := cli.CheckLocal("--report", c.Report); err != nil {
			return res, usageError{err}
		}
		dest, err := checkSideFile(side, c.Report, false)
		if err != nil {
			return res, usageError{fmt.Errorf("--report %s: %w", registry.RedactPlace(c.Report), err)}
		}
		c.Report = dest
	}
	setLog(t, att.ID)
	l, src := elog(), p.operands[0]
	if scheme, rest, ok := strings.Cut(src, "://"); ok && slices.Contains(k.Schemes, strings.ToLower(scheme)) {
		src = strings.ToLower(scheme) + "://" + rest // S3://b is s3://b, as it is to swath list
	}
	c.Log = func(msg string) { l.event(lvInfo, evProgress, msg, struct{}{}) }
	c.Warn = l.warn
	start := startFields{registry.RedactPlace(src), modeDataset, registry.RedactPlace(c.Out)}
	res.output = start.Destination
	if abs, err := filepath.Abs(src); err == nil && !strings.Contains(src, "://") {
		start.Source = registry.RedactPlace(abs) // as a listing's
	}
	var rep importer.Report
	runErr := sorted.CheckFlags(ctx, f)
	switch {
	case runErr == nil:
		l.start("importing", start)
		rep, runErr = run(ctx, src, c)
		if ue := (importer.UsageError{}); errors.As(runErr, &ue) {
			return res, usageError{runErr}
		}
	case !errors.Is(runErr, context.Cause(ctx)): // a signal is no usage error
		return res, usageError{runErr}
	}

	// From here an import ends as a listing does: one classification of its
	// error, in the report, the outcome event and the exit code.
	env := importer.Envelope{ReportVersion: inventory.ReportVersion, Kind: k.Name, Build: buildinfo.Read(), Attempt: att, Report: rep}
	if runErr == nil {
		res.committed = true
		res.summary = rep.Summary()
		cov := &res.summary.Meta.Coverage
		env.Outcome = inventory.Outcome{Status: inventory.StatusCommitted, Complete: cov.Complete, StopReason: cov.StopReason}
		if !cov.Complete {
			// As a listing that committed less than its scope.
			runErr = &incompleteError{"the dataset is partial: it lacks entries of the source (" + cov.StopReason + ")"}
		}
	} else {
		env.Outcome.Status = inventory.StatusFailed
	}
	o := classify(runErr, context.Cause(ctx), "")
	o.Attempt = att
	account(&env.Outcome, o)
	o = o.withCoverage(env.Outcome)
	if runErr != nil {
		if o.Class == inventory.ClassRefused {
			runErr = explain(runErr) // what to do about -o
		}
		runErr = &exitError{error: runErr, code: o.ExitCode, out: o}
	}
	err = reportFailed(runErr, writeImportReport(c.Report, env, stdout))
	if !res.committed || err != nil && o.Class == inventory.ClassOK {
		return res, err
	}
	l.ended(o)
	switch {
	case l.quiet > 0:
	case l.json && res.summary.Note != "":
		l.print(lvInfo, evProgress, res.summary.Note, struct{}{}) // no closing lines have it
	case !l.json:
		tty, _ := stderrTerminal()
		writeStats(errOut, importStats(res.summary, start.Destination), palette(colorEnabled(t.color, os.LookupEnv, tty)), false)
	}
	return res, err
}

// importStats is a committed import's closing block: a listing's result line
// (statsLines), then what the dataset was made from, as swath show says it,
// and what the kind adds.
func importStats(s importer.Summary, out string) []string {
	m := &s.Meta
	r := inventory.Report{Invocation: inventory.Invocation{Out: out},
		Outcome: inventory.Outcome{Status: inventory.StatusCommitted, Complete: m.Coverage.Complete, StopReason: m.Coverage.StopReason},
		Timings: inventory.Timings{WallMs: s.WallMs},
		Output:  inventory.Output{RowsCommitted: s.Rows, CommittedObjectBytes: m.CommittedObjectBytes, PartsWritten: s.Parts, OutputBytes: s.ParquetBytes}}
	from := "from " + originText(m.Origin, m.SourceTime)
	if s.Note != "" {
		from += "; " + s.Note
	}
	return []string{statsLines(&r, false, datasetNouns(m.SchemaID), false)[0], escapeControl(from)}
}

// writeImportReport writes the report to path, or stdout for -.
func writeImportReport(path string, r importer.Envelope, stdout io.Writer) error {
	switch path {
	case "":
		return nil
	case "-":
		return printReport(stdout, r)
	}
	if err := writeReportFile(path, r); err != nil {
		return fmt.Errorf("the report is not written to %s: %w", path, err)
	}
	return nil
}
