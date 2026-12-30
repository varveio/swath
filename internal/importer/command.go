// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package importer

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"runtime"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/spf13/pflag"

	"github.com/varveio/swath/internal/cli"
	"github.com/varveio/swath/internal/dataset"
	"github.com/varveio/swath/internal/inventory"
	"github.com/varveio/swath/internal/parquetout"
	"github.com/varveio/swath/internal/registry"
)

// A Kind is one kind of SOURCE swath import converts, named by its
// command word: swath import KIND SOURCE -o OUT. The command takes the
// shared flags (DefineCommon) and the kind's own, and nothing else; it
// hands SOURCE on as given, for the kind to check (it need not be a file).
type Kind struct {
	// Name is the command word, and the origin kind the dataset's
	// manifest and the import's report record: "s3-inventory".
	Name string
	// Summary is the kind's line in swath import --help: what it
	// converts, a phrase.
	Summary string
	// Schemes are the URL schemes SOURCE may take besides a local path,
	// which shell completion offers ("s3" for s3://); none is local files
	// only.
	Schemes []string
	Help    Help
	// Define adds the kind's own flags to f and returns its run, which
	// imports source with those flags and the shared ones. A flag without
	// a help group is shown in the kind's (Help.Group).
	Define func(f *pflag.FlagSet) RunFunc
	// Inputs, if set, are the local files an import of source with the flags f
	// reads that source neither is nor holds, as far as they are there, before
	// anything checks source: --report must not replace one.
	Inputs func(source string, f *pflag.FlagSet) []string
	// Origin words the origin an import recorded, for swath show: what the
	// dataset was made from, up to the time that dates it, zero if none
	// does. What it cannot read of raw it leaves out.
	Origin func(raw json.RawMessage) (what string, at time.Time)
}

// RunFunc imports source with a kind's own flags and the shared ones, c.
// It refuses a command line it cannot run (its flags, the form of source)
// with a UsageError before it reads anything.
type RunFunc func(ctx context.Context, source string, c Common) (Report, error)

// Help is a kind's swath import KIND --help.
type Help struct {
	Operand  string // SOURCE's name in the usage line: "SOURCE", "IMAGE"
	Group    string // the help group of the kind's own flags: "S3 Inventory"
	About    string // what the kind reads, and what Operand may be
	Detail   string // the long form's paragraph
	Prefix   string // what --prefix is for this kind, a sentence
	Examples []string
}

// UsageError is a command line a kind refuses before it reads anything:
// its own flags missing, conflicting or malformed, or a SOURCE of a form
// it does not read. swath import exits 2 for it, with the kind's help to
// read, and writes no report.
type UsageError struct{ Err error }

func (e UsageError) Error() string { return e.Err.Error() }
func (e UsageError) Unwrap() error { return e.Err }

// Report is an import's account: written as JSON (--report, in an
// Envelope), and summed up in the command's closing line. A run returns
// one also when it fails.
type Report interface{ Summary() Summary }

// Envelope is the JSON --report writes: what every kind's report has, by the
// names and meanings of a listing's (inventory.Report), then the members of
// the kind's own, which must encode as an object without any of these. A run
// that returned no report (nil, or a nil pointer) is these alone.
type Envelope struct {
	ReportVersion int                `json:"report_version"`
	Kind          string             `json:"kind"` // the kind's Name
	Build         inventory.Build    `json:"build"`
	Attempt       *inventory.Attempt `json:"attempt,omitempty"`
	Outcome       inventory.Outcome  `json:"outcome"`
	Report        Report             `json:"-"`
}

// MarshalJSON writes the envelope's members first, then the report's.
func (e Envelope) MarshalJSON() ([]byte, error) {
	r, err := json.Marshal(e.Report)
	if err != nil {
		return nil, err
	}
	if string(r) == "null" {
		r = []byte("{}")
	}
	// encoding/json compacts what a MarshalJSON returns: an object starts
	// with its brace.
	if len(r) < 2 || r[0] != '{' {
		return nil, fmt.Errorf("a %s report is not a JSON object", e.Kind)
	}
	type members Envelope // without this method
	b, err := json.Marshal(members(e))
	if err != nil || len(r) == 2 {
		return b, err
	}
	return append(append(b[:len(b)-1], ','), r[1:]...), nil
}

// Summary is what the command's closing line says of an import.
type Summary struct {
	Rows         int64
	Parts        int
	ParquetBytes int64
	WallMs       int64
	Meta         dataset.Meta // as the manifest has it
	Note         string       // what the kind adds, if anything is worth saying ("sorted by duckdb: ...")
}

// Common is the command line every kind shares: DefineCommon fills
// it, Resolve completes it. A kind's options embed it whole.
type Common struct {
	Destination
	// Prefix is the dataset's scope: only the keys under it are
	// imported, and the manifest records it; "" is everything the source
	// holds.
	Prefix   string
	Workers  int   // 0 until Complete: one per CPU
	PartSize int64 // 0 until Complete: parquetout.DefaultPartSize
	Report   string
	Log      func(string)           // progress lines, if set
	Warn     func(code, msg string) // warnings, by their source.Warn* code, if set
	store    cli.OutputStore        // a bucket -o's options
}

// DefineCommon adds the shared flags to f, filling c; prefix is --prefix's
// long help: the kind's Help.Prefix, or nothing for swath import --help.
func DefineCommon(f *pflag.FlagSet, c *Common, prefix string) {
	cli.DefineAll(f, nil,
		cli.OutputFlag(&c.Out, cli.Said{Usage: "the dataset: a local DIR, or a bucket prefix (s3://, gs://, az://)"}),
		cli.OverwriteFlag(&c.Overwrite),
		cli.Flag{Name: "prefix", Value: cli.Text(&c.Prefix), Metavar: "PREFIX", Group: cli.GroupOutput,
			Usage: "only the keys under PREFIX (default: everything the source holds)", Long: prefix},
		cli.WorkDirFlag(&c.WorkDir, cli.Said{Usage: "the local directory for temporary files",
			Long: "Default: in the output's workspace, or for a bucket -o the system's temporary directory (TMPDIR). The import makes a directory of its own there and removes it at the end: an import is not resumed."}))
	cli.DefineAll(f, nil, c.store.Flags()...)
	cli.DefineAll(f, nil,
		cli.WorkersFlag(&c.Workers, cli.Said{Usage: "goroutines reading files, sorting and encoding at once (default: one per CPU)"}),
		cli.PartSizeFlag(&c.PartSize),
		cli.ReportFlag(&c.Report, "Written on success or failure, not when the command line does not parse. Refused before the import (exit 2) where swath list refuses it: a directory, a missing parent, a file of the SOURCE or of the output."))
}

// RemoteOutput is the bucket at location as an output, reached as s says: a
// listing's too.
func RemoteOutput(location string, s cli.OutputStore) inventory.RemoteOutput {
	return inventory.RemoteOutput{Location: location, Endpoint: s.Endpoint, CredentialsFile: s.CredentialsFile, Profile: s.Profile, SAS: s.SAS, Region: s.Region}
}

// Resolve completes c from the flags given: a bucket -o's destination
// options, checked; the --output-* options are refused
// with a local -o, --overwrite with a bucket -o (Destination.Check).
func (c *Common) Resolve() error {
	switch {
	case strings.Contains(c.Out, "://"): // a bucket, or a scheme Check refuses
		r := RemoteOutput(c.Out, c.store)
		if err := r.Check(); err != nil {
			return fmt.Errorf("-o %s: %w", registry.RedactPlace(c.Out), err)
		}
		c.Remote = &r
	case c.store != cli.OutputStore{}:
		return errors.New("the --output-* options are for a bucket -o")
	}
	if err := c.Check(); err != nil { // refused before any work
		return fmt.Errorf("-o %s: %w", registry.RedactPlace(c.Out), err)
	}
	return c.Complete()
}

// Complete refuses what no kind can run with, and sets what c leaves to the
// import: the workers and the part size.
func (c *Common) Complete() error {
	if c.Workers < 0 || c.PartSize < 0 {
		return errors.New("--workers and --part-size cannot be negative")
	}
	if !utf8.ValidString(c.Prefix) {
		return errors.New("--prefix: not UTF-8, as every key is")
	}
	c.Workers = cmp.Or(c.Workers, runtime.GOMAXPROCS(0))
	c.PartSize = cmp.Or(c.PartSize, parquetout.DefaultPartSize)
	return nil
}
