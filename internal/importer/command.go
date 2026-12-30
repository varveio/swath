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
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/spf13/pflag"

	"github.com/varveio/swath/internal/cli"
	"github.com/varveio/swath/internal/dataset"
	"github.com/varveio/swath/internal/filter"
	"github.com/varveio/swath/internal/inventory"
	"github.com/varveio/swath/internal/parquetout"
	"github.com/varveio/swath/internal/source"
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
	output   inventory.RemoteOutput // a bucket -o's options, Location aside
}

// DefineCommon adds the shared flags to f, filling c; prefix is --prefix's
// long help: the kind's Help.Prefix, or nothing for swath import --help.
func DefineCommon(f *pflag.FlagSet, c *Common, prefix string) {
	g := cli.GroupOutput
	cli.Define(f, cli.Flag{Name: "output", Short: "o", Familiar: []string{"out"}, Shown: cli.ShownPlace, Value: cli.Text(&c.Out), Metavar: "PATH", Group: g,
		Usage: "the dataset: a local DIR, or a bucket prefix (s3://, gs://, az://)"})
	cli.Define(f, cli.Flag{Name: "overwrite", Familiar: []string{"force"}, Value: cli.Switch(&c.Overwrite), Group: g,
		Usage: "replace a previous dataset in a local -o"})
	cli.Define(f, cli.Flag{Name: "prefix", Value: cli.Text(&c.Prefix), Metavar: "PREFIX", Group: g,
		Usage: "only the keys under PREFIX (default: everything the source holds)", Long: prefix})

	g = cli.GroupOutputStore
	cli.Define(f, cli.Flag{Name: "output-gcs-credentials-file", Value: cli.Text(&c.output.CredentialsFile), Metavar: "FILE", Group: g,
		Usage: "credentials for a GCS -o (default: Application Default Credentials)"})
	cli.Define(f, cli.Flag{Name: "output-s3-region", Value: cli.Text(&c.output.Region), Metavar: "NAME", Group: g, Usage: "the region of an S3 -o"})
	cli.Define(f, cli.Flag{Name: "output-s3-profile", Value: cli.Text(&c.output.Profile), Metavar: "NAME", Group: g,
		Usage: "the shared config profile an S3 -o takes credentials (and region) from"})
	cli.Define(f, cli.Flag{Name: "output-azure-sas-token", Shown: cli.ShownNever, Value: cli.Text(&c.output.SAS), Metavar: "TOKEN", Group: g,
		Usage: "a shared access signature for an Azure -o"})
	cli.Define(f, cli.Flag{Name: "output-endpoint-url", Shown: cli.ShownURL, Value: cli.Text(&c.output.Endpoint), Metavar: "URL", Group: g,
		Usage: "the endpoint of a bucket -o (default: the provider's)"})

	g = cli.GroupPerformance
	cli.Define(f, cli.Flag{Name: "workers", Short: "j", Value: cli.Count(&c.Workers, 1), Metavar: "N", Group: g,
		Usage: "goroutines reading files, sorting and encoding at once (default: one per CPU)"})
	cli.Define(f, cli.Flag{Name: "part-size", Value: Size(&c.PartSize), Metavar: "SIZE", Default: strconv.Itoa(parquetout.DefaultPartSize>>20) + "MiB", Group: g,
		Usage: "the encoded size a part is cut at"})
	cli.Define(f, cli.Flag{Name: "scratch", Value: cli.Text(&c.Scratch), Metavar: "DIR", Group: g,
		Usage: "where temporary files go (default: in the output's workspace, or the system's for a bucket -o)"})

	cli.Define(f, cli.Flag{Name: "report", Value: cli.Text(&c.Report), Metavar: "FILE", Group: cli.GroupReporting,
		Usage: "write the import's JSON report to FILE (- for stdout)"})
}

// Resolve completes c from the flags given: a bucket -o's destination
// options, checked; the --output-* options are refused
// with a local -o, --overwrite with a bucket -o (Destination.Check).
func (c *Common) Resolve() error {
	r := c.output
	switch {
	case strings.Contains(c.Out, "://"): // a bucket, or a scheme Check refuses
		r.Location = c.Out
		if err := r.Check(); err != nil {
			return fmt.Errorf("-o %s: %w", source.RedactURI(c.Out), err)
		}
		c.Remote = &r
	case r.CredentialsFile != "" || r.Region != "" || r.Profile != "" || r.SAS != "" || r.Endpoint != "":
		return errors.New("the --output-* options are for a bucket -o")
	}
	if err := c.Check(); err != nil { // refused before any work
		return fmt.Errorf("-o %s: %w", source.RedactURI(c.Out), err)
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

// Size is a flag's value of a number of bytes above 0, such as 64MiB, kept
// in p.
func Size(p *int64) pflag.Value { return (*partSize)(p) }

// partSize is --part-size's value: a size such as 64MiB.
type partSize int64

func (s *partSize) String() string { return strconv.FormatInt(int64(*s), 10) }
func (s *partSize) Type() string   { return "size" }
func (s *partSize) Set(v string) error {
	n, err := filter.ParseSize(v)
	if err != nil {
		return err
	}
	if n <= 0 {
		return errors.New("want a size above 0, such as 64MiB")
	}
	*s = partSize(n)
	return nil
}
