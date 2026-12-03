// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package command

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strings"

	"github.com/spf13/pflag"

	"github.com/varveio/swath/internal/dataset"
	s3inv "github.com/varveio/swath/internal/importer/s3"
	"github.com/varveio/swath/internal/registry"
)

// importHelp is swath import's help text before its flags: the import
// package's own (it names the store it reads).
var importHelp = commandHelp{usage: s3inv.Usage, about: s3inv.About, detail: s3inv.Detail, examples: s3inv.Examples}

// runImport is swath import.
func runImport(ctx context.Context, args []string, stdout io.Writer) error {
	f := pflag.NewFlagSet("import", pflag.ContinueOnError)
	f.SetOutput(io.Discard)
	f.SortFlags = false
	var o s3inv.Flags
	var t termOptions
	s3inv.Define(f, &o)
	t.registerGlobal(f)
	p, err := parseFlags(f, "import", args, nil)
	setLog(t, "")
	if errors.Is(err, pflag.ErrHelp) {
		s := styleFor(stdout, t.color, p.longHelp)
		var b strings.Builder
		importHelp.write(&b, s)
		writeGroups(&b, f, s, func(*pflag.Flag) bool { return true })
		fmt.Fprint(stdout, b.String())
		return err
	}
	switch {
	case err != nil:
		return err
	case len(p.operands) != 1:
		return seeHelp{usageError{errors.New("swath import takes one SOURCE, a manifest.json or its directory")}, "import"}
	case o.Out == "":
		return seeHelp{usageError{errors.New("swath import needs -o OUT, a dataset directory or a bucket prefix")}, "import"}
	}
	if err := t.validate(); err != nil {
		return usageError{err}
	}
	o.Source = p.operands[0]
	opt, err := o.Resolve()
	if err != nil {
		return usageError{fmt.Errorf("-o %s: %w", registry.Redact(o.Out), err)}
	}
	if o.Report != "" && o.Report != "-" { // - is stdout
		// As swath list's --report (checkSidePaths): never a file of the
		// local output (written after its commit, it would replace it),
		// nor inside another dataset; a bucket -o has no local output.
		side := options{}
		if opt.Remote == nil {
			side.out = opt.Out
		}
		dest, err := checkSideFile(side, o.Report, false)
		if err != nil {
			return usageError{fmt.Errorf("--report %s: %w", o.Report, err)}
		}
		o.Report = dest
	}
	opt.Log = func(msg string) { elog().event(lvInfo, evProgress, msg, struct{}{}) }
	rep, runErr := s3inv.Run(ctx, opt)
	if rerr := writeImportReport(o.Report, rep, stdout); rerr != nil {
		return errors.Join(runErr, rerr)
	}
	if runErr != nil {
		return runErr
	}
	if l := elog(); l.quiet == 0 {
		msg := fmt.Sprintf("imported %d rows into %s: %d parts, %d bytes (%s mode%s) in %.1fs", rep.Rows, registry.Redact(o.Out), rep.Parts, rep.ParquetBytes,
			rep.ModeUsed, fallbackNote(rep.Fallback), float64(rep.Timings.WallMs)/1000)
		l.print(lvInfo, evOutcome, msg, struct{}{})
	}
	return nil
}

func fallbackNote(reason string) string {
	if reason == "" {
		return ""
	}
	return ", after the stream mode: " + reason
}

// writeImportReport writes the report to path, or stdout for -.
func writeImportReport(path string, r *s3inv.Report, stdout io.Writer) error {
	switch path {
	case "":
		return nil
	case "-":
		enc := json.NewEncoder(stdout)
		enc.SetIndent("", "  ")
		return enc.Encode(r)
	}
	if err := dataset.ReplaceJSON(path, r, dataset.Durable); err != nil {
		return fmt.Errorf("the report is not written to %s: %w", path, err)
	}
	return nil
}
