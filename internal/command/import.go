// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package command

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"slices"
	"strings"

	"github.com/spf13/pflag"

	"github.com/varveio/swath/internal/cli"
	"github.com/varveio/swath/internal/dataset"
	"github.com/varveio/swath/internal/importer"
	"github.com/varveio/swath/internal/importer/gcsinsights"
	"github.com/varveio/swath/internal/importer/gcsinventory"
	"github.com/varveio/swath/internal/importer/hdfsfsimage"
	"github.com/varveio/swath/internal/importer/listingfile"
	"github.com/varveio/swath/internal/importer/s3inventory"
	"github.com/varveio/swath/internal/importer/s3metadata"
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

// runImport is swath import KIND, args what follows KIND. A usage error,
// the kind's own included (importer.UsageError), sees the kind's help and
// writes no report.
func runImport(ctx context.Context, k importer.Kind, args []string, stdout io.Writer) (err error) {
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
	setLog(t, "")
	if errors.Is(err, pflag.ErrHelp) {
		s := styleFor(stdout, t.color, p.longHelp)
		var b strings.Builder
		kindHelp(k).write(&b, s)
		writeGroups(&b, f, s, func(*pflag.Flag) bool { return true })
		fmt.Fprint(stdout, b.String())
		return err
	}
	switch {
	case err != nil:
		return err
	case len(p.operands) != 1:
		return usageError{fmt.Errorf("swath %s takes one %s", cmd, k.Help.Operand)}
	case c.Out == "":
		return usageError{fmt.Errorf("swath %s needs -o OUT, a dataset directory or a bucket prefix", cmd)}
	}
	if err := t.validate(); err != nil {
		return usageError{err}
	}
	if err := c.Resolve(); err != nil {
		return usageError{fmt.Errorf("-o %s: %w", registry.Redact(c.Out), err)}
	}
	if c.Report != "" && c.Report != "-" { // - is stdout
		// As swath list's --report (checkSidePaths): never a file of the
		// local output (written after its commit, it would replace it),
		// nor inside another dataset, nor the local SOURCE or an existing
		// file inside it; a bucket -o has no local output.
		side := options{}
		side.protectLocalOperands(p.operands)
		if c.Remote == nil {
			side.out = c.Out
		}
		dest, err := checkSideFile(side, c.Report, false)
		if err != nil {
			return usageError{fmt.Errorf("--report %s: %w", c.Report, err)}
		}
		c.Report = dest
	}
	c.Log = func(msg string) { elog().event(lvInfo, evProgress, msg, struct{}{}) }
	rep, runErr := run(ctx, p.operands[0], c)
	if ue := (importer.UsageError{}); errors.As(runErr, &ue) {
		return usageError{runErr}
	}
	if rerr := writeImportReport(c.Report, importer.Envelope{Kind: k.Name, Report: rep}, stdout); rerr != nil {
		return errors.Join(runErr, rerr)
	}
	if runErr != nil {
		return runErr
	}
	if l := elog(); l.quiet == 0 {
		s := rep.Summary()
		msg := fmt.Sprintf("imported %d rows into %s: %d parts, %d bytes", s.Rows, registry.Redact(c.Out), s.Parts, s.ParquetBytes)
		if s.Note != "" {
			msg += " (" + s.Note + ")"
		}
		l.print(lvInfo, evOutcome, msg+fmt.Sprintf(" in %.1fs", float64(s.WallMs)/1000), struct{}{})
	}
	return nil
}

// writeImportReport writes the report to path, or stdout for -; a
// stream (streamed) is written in place, as swath list's report is.
func writeImportReport(path string, r importer.Envelope, stdout io.Writer) error {
	switch path {
	case "":
		return nil
	case "-":
		enc := json.NewEncoder(stdout)
		enc.SetIndent("", "  ")
		return enc.Encode(r)
	}
	write := func() error { return dataset.ReplaceJSON(path, r, dataset.Durable) }
	if streamed(path) {
		write = func() error { return writeStream(path, r) }
	}
	if err := write(); err != nil {
		return fmt.Errorf("the report is not written to %s: %w", path, err)
	}
	return nil
}
