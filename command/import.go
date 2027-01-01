// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package command

import (
	"context"
	"errors"
	"io"
	"strconv"

	"github.com/varveio/swath/internal/command"
	"github.com/varveio/swath/internal/inventory"
	"github.com/varveio/swath/reader"
	"github.com/varveio/swath/report"
	"github.com/varveio/swath/source"
)

// ImportOptions describes one run of swath import in this process.
//
// Format, Source, and Options are validated through report.Validate against
// Policy (default zero value is fail-closed) before touching any filesystem or
// cloud client. Output, Overwrite, Prefix, Report, WorkDir, DuckDBPath,
// Workers, and PartSize are trusted runner-controlled settings passed
// separately from caller Options (so WorkDir and DuckDBPath work even when
// Policy.AllowLocal is false).
type ImportOptions struct {
	// Format is the report format name (reader.Origin*, such as "s3-inventory").
	Format string
	// Source is the report location: a remote URI or local filesystem path.
	Source string
	// Output is the destination dataset directory or bucket prefix (required).
	Output string
	// Overwrite replaces an existing local dataset at Output when true.
	Overwrite bool
	// Prefix restricts the dataset to keys starting with Prefix.
	Prefix string
	// Report is the optional JSON report destination ("-" writes to Stdout).
	Report string
	// WorkDir is the trusted runner scratch directory (--work-dir),
	// permitted even when Policy.AllowLocal is false.
	WorkDir string
	// DuckDBPath is the trusted operator-controlled DuckDB command path, passed
	// to formats that use DuckDB separately from caller Options (permitted even
	// when Policy.AllowLocal is false). Ignored for formats that do not use DuckDB.
	DuckDBPath string
	// Workers sets concurrency (0 uses swath's default).
	Workers int
	// PartSize sets the target Parquet part size in bytes (0 uses swath's default).
	PartSize int64
	// Options are caller-supplied format options keyed by report.Option.Name.
	Options map[string]string
	// Policy controls privileged sources and options in report.Validate.
	// The zero value is fail-closed.
	Policy report.ValidationPolicy

	// Stdout takes --report - output; Stderr takes logs and closing statistics.
	// Nil discards output.
	Stdout, Stderr io.Writer
}

// ImportResult is the structured outcome of a call to Import.
//
// Committed reports whether this call committed its dataset at Output; true is
// certain, whatever the error. False with Class "usage" or "refused" means the
// call published nothing. Other false results do not prove that: Class
// "unresolved" (ExitCode 75) means a bucket's manifest may have been written or
// may still appear, and a local disk error during the commit can leave the new
// manifest under another Class. Output may also hold an older dataset or another
// run's, so do not delete or overwrite it on false alone.
//
// When Committed is true, SchemaID, Rows, Parts, ParquetBytes, WallMs, Note,
// Complete, and StopReason reflect the committed dataset, and the error is one
// of three:
//
//   - nil: the dataset is complete;
//   - one that matches ErrIncomplete: the dataset lacks entries of its source
//     (option partial). Complete is false, StopReason says why, Class is
//     incomplete and ExitCode 3. If the report could not be written either,
//     the error also wraps that failure;
//   - any other: the dataset is complete, and a step after its commit (writing
//     Report) failed.
type ImportResult struct {
	Status       ListStatus
	Format       string
	Output       string
	Committed    bool
	SchemaID     reader.SchemaID
	Rows         int64
	Parts        int
	ParquetBytes int64
	WallMs       int64
	Note         string
	Class        string // ok, incomplete, usage, refused, fatal, ...
	Cause        string
	ExitCode     int
	Complete     bool
	StopReason   string
}

// ImportError is the error of an Import that did not complete, or that
// committed a dataset and did not end with exit 0 (ImportResult.Committed). It
// matches ErrIncomplete, ErrUsage, ErrOutputInUse, ErrSourceNotFound, ErrSourceDenied,
// listing.ErrInvalidRequest, and *report.OptionError with errors.Is/errors.As,
// and for a canceled run matches the context's error.
type ImportError struct {
	Result ImportResult
	err    error
	reason error
	ctx    error
}

func (e *ImportError) Error() string { return e.err.Error() }

// Unwrap returns the run's error, its reason, and, for a canceled run, its
// context's error.
func (e *ImportError) Unwrap() []error {
	errs := []error{e.err}
	for _, r := range []error{e.reason, e.ctx} {
		if r != nil {
			errs = append(errs, r)
		}
	}
	return errs
}

// Import runs swath import in this process from opts, sharing the same
// implementation as swath import and the same in-process admission queue as
// List and Resume.
//
// It validates Format, Source, and Options via report.Validate and checks
// runner fields before touching any filesystem or cloud client, failing with
// ErrUsage on refusal. Unlike Main, Import installs no signal handlers and no
// forced exit: cancellation flows through ctx.
//
// A dataset committed with option partial is returned with an error that
// matches ErrIncomplete, as swath import exits 3:
//
//	res, err := command.Import(ctx, opts)
//	if err != nil && !(res.Committed && errors.Is(err, command.ErrIncomplete)) {
//		return err
//	}
func Import(ctx context.Context, opts ImportOptions) (ImportResult, error) {
	v, err := report.Validate(opts.Format, opts.Source, opts.Options, opts.Policy)
	if err != nil {
		return importResult("", command.ImportEnd{ListEnd: command.Refused(ctx, err)})
	}
	if err := validateRunnerImportOptions(opts, v); err != nil {
		return importResult(v.Format.Name, command.ImportEnd{ListEnd: command.Refused(ctx, err)})
	}

	args := importArgs(opts, v)
	stdout, stderr := listWriters(opts.Stdout, opts.Stderr)
	end := command.Import(ctx, v.Format.Name, args, stdout, stderr)
	return importResult(v.Format.Name, end)
}

func validateRunnerImportOptions(opts ImportOptions, v report.Validated) error {
	switch {
	case opts.Output == "":
		return errors.New("output is required")
	case opts.Workers < 0:
		return errors.New("workers cannot be negative")
	case opts.PartSize < 0:
		return errors.New("part size cannot be negative")
	case opts.DuckDBPath != "" && v.Options["duckdb"] != "":
		return errors.New("option duckdb conflicts with DuckDBPath")
	}
	return nil
}

func importArgs(opts ImportOptions, v report.Validated) []string {
	args := []string{"--output=" + opts.Output}
	if opts.Overwrite {
		args = append(args, "--overwrite")
	}
	if opts.Prefix != "" {
		args = append(args, "--prefix="+opts.Prefix)
	}
	if opts.Report != "" {
		args = append(args, "--report="+opts.Report)
	}
	if opts.WorkDir != "" {
		args = append(args, "--work-dir="+opts.WorkDir)
	}
	if opts.Workers > 0 {
		args = append(args, "--workers="+strconv.Itoa(opts.Workers))
	}
	if opts.PartSize > 0 {
		args = append(args, "--part-size="+strconv.FormatInt(opts.PartSize, 10))
	}
	if opts.DuckDBPath != "" {
		if _, hasDuckDB := v.Format.Option("duckdb"); hasDuckDB {
			args = append(args, "--duckdb="+opts.DuckDBPath)
		}
	}

	for _, opt := range v.Format.Options {
		val, present := v.Options[opt.Name]
		if !present {
			continue
		}
		flag := opt.Flag()
		if opt.Type == source.OptionBool {
			if val == "true" {
				args = append(args, "--"+flag)
			} else {
				args = append(args, "--"+flag+"=false")
			}
			continue
		}
		args = append(args, "--"+flag+"="+val)
	}
	return append(args, "--", v.Source)
}

func importResult(format string, end command.ImportEnd) (ImportResult, error) {
	r := ImportResult{
		Status:    ListCompleted,
		Format:    format,
		Output:    end.Output,
		Committed: end.Committed,
		Class:     end.Class,
		Cause:     end.Cause,
		ExitCode:  end.ExitCode,
		Complete:  end.Complete,
	}
	if end.Committed {
		r.SchemaID = reader.SchemaID(end.Summary.Meta.SchemaID)
		r.Rows = end.Summary.Rows
		r.Parts = end.Summary.Parts
		r.ParquetBytes = end.Summary.ParquetBytes
		r.WallMs = end.Summary.WallMs
		r.Note = end.Summary.Note
		r.Complete = end.Summary.Meta.Coverage.Complete
		r.StopReason = end.Summary.Meta.Coverage.StopReason
	}
	if end.Err == nil {
		return r, nil
	}
	e := &ImportError{err: end.Err}
	switch end.Reason {
	case command.ReasonOutputInUse:
		e.reason = ErrOutputInUse
	case command.ReasonSourceNotFound:
		e.reason = ErrSourceNotFound
	case command.ReasonSourceDenied:
		e.reason = ErrSourceDenied
	}
	switch end.Class {
	case inventory.ClassUsage:
		e.reason = ErrUsage
	case inventory.ClassIncomplete:
		e.reason = ErrIncomplete
	}
	r.Status = ListFailed
	if end.Canceled != nil {
		r.Status, e.ctx = ListCanceled, end.Canceled
	}
	e.Result = r
	return r, e
}
