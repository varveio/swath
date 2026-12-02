// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package s3

import (
	"errors"
	"runtime"
	"strconv"
	"strings"

	"github.com/spf13/pflag"

	"github.com/varveio/swath/internal/cli"
	"github.com/varveio/swath/internal/filter"
	"github.com/varveio/swath/internal/inventory"
	"github.com/varveio/swath/internal/parquetout"
)

// The command's help: its usage line, what it does, the long form's
// detail and examples (swath import --help).
var (
	Usage = []string{"import SOURCE -o OUT [OPTIONS]"}
	About = "Convert an AWS S3 Inventory report (CSV, Parquet or ORC) into a sorted Parquet dataset: the bucket's current objects, or every version with --all-versions. " +
		"SOURCE is the report's manifest.json (or its directory), local or s3://BUCKET/PATH; OUT a dataset directory or a bucket prefix."
	Detail = "The dataset is a listing's: the same schema (s3-objects/v1, s3-versions/v1), with the inventory's own fields (replication, encryption, object lock, tiering) as extra columns, " +
		"and a cuts.txt that swath list --seed-from takes. Its manifest records the report it came from, not a listing time. " +
		"The stream mode reads every file at once and repairs order locally; the range and direct modes sort with the duckdb command line (ORC always needs it, with its orc extension)."
	Examples = []string{
		"swath import ./inventory/manifest.json -o bucket-inventory",
		"swath import s3://logs-inventory/logs/config/2026-12-01T01-00Z/manifest.json -o bucket-inventory --all-versions",
		"swath import ./inventory -o bucket-inventory --mode range --seed-from previous-inventory",
	}
)

// Flags are swath import's command line: Define fills them, Options
// turns them into an import's Options.
type Flags struct {
	Options
	Report   string // --report: the report's file, or - for stdout
	partSize partSize
	output   inventory.RemoteOutput // a bucket -o's options, Location aside
}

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

// Define adds swath import's own flags to f, filling o.
func Define(f *pflag.FlagSet, o *Flags) {
	g := cli.GroupOutput
	cli.Define(f, cli.Flag{Name: "output", Short: "o", Familiar: []string{"out"}, Shown: cli.ShownURL, Value: cli.Text(&o.Out), Metavar: "PATH", Group: g,
		Usage: "the dataset: a local DIR, or a bucket prefix (s3://, gs://, az://)"})
	cli.Define(f, cli.Flag{Name: "overwrite", Familiar: []string{"force"}, Value: cli.Switch(&o.Overwrite), Group: g,
		Usage: "replace a previous dataset in a local -o"})
	cli.Define(f, cli.Flag{Name: "all-versions", Familiar: []string{"versions"}, Value: cli.Switch(&o.AllVersions), Group: g,
		Usage: "every version and delete marker (s3-versions/v1), not the current objects",
		Long:  "Needs a report of all versions (its VersionId, IsLatest and IsDeleteMarker fields). Without it, a key's latest version that is not a delete marker is its row."})
	cli.Define(f, cli.Flag{Name: "prefix", Value: cli.Text(&o.Prefix), Metavar: "PREFIX", Group: g,
		Usage: "the report configuration's prefix filter: the dataset's scope",
		Long:  "The manifest does not record it. Every key must start with it, or the import fails; without it the dataset covers the whole bucket."})
	cli.Define(f, cli.Flag{Name: "output-gcs-credentials-file", Value: cli.Text(&o.output.CredentialsFile), Metavar: "FILE", Group: g,
		Usage: "credentials for a GCS -o (default: Application Default Credentials)"})
	cli.Define(f, cli.Flag{Name: "output-s3-region", Value: cli.Text(&o.output.Region), Metavar: "NAME", Group: g, Usage: "the region of an S3 -o"})
	cli.Define(f, cli.Flag{Name: "output-s3-profile", Value: cli.Text(&o.output.Profile), Metavar: "NAME", Group: g,
		Usage: "the shared config profile an S3 -o takes credentials (and region) from"})
	cli.Define(f, cli.Flag{Name: "output-azure-sas-token", Shown: cli.ShownNever, Value: cli.Text(&o.output.SAS), Metavar: "TOKEN", Group: g,
		Usage: "a shared access signature for an Azure -o"})
	cli.Define(f, cli.Flag{Name: "output-endpoint-url", Shown: cli.ShownURL, Value: cli.Text(&o.output.Endpoint), Metavar: "URL", Group: g,
		Usage: "the endpoint of a bucket -o (default: the provider's)"})

	g = cli.GroupStores
	cli.Define(f, cli.Flag{Name: "anonymous", Familiar: []string{"no-sign-request"}, Value: cli.Switch(&o.Read.Anonymous), Group: g,
		Usage: "read an s3:// SOURCE unsigned (a public bucket)"})
	cli.Define(f, cli.Flag{Name: "s3-region", Familiar: []string{"region"}, Value: cli.Text(&o.Read.Region), Metavar: "NAME", Group: g,
		Usage: "the region of an s3:// SOURCE's bucket (default: us-east-1)"})
	cli.Define(f, cli.Flag{Name: "endpoint-url", Shown: cli.ShownURL, Value: cli.Text(&o.Read.Endpoint), Metavar: "URL", Group: g,
		Usage: "an S3-compatible endpoint for an s3:// SOURCE (path-style)"})

	g = cli.GroupPerformance
	cli.Define(f, cli.Flag{Name: "mode", Value: cli.Text(&o.Mode), Metavar: strings.Join(Modes, "|"), Default: ModeAuto, Group: g,
		Usage: "how rows are put in order: auto streams, and sorts by range when it must",
		Long: "stream reads every file at once and repairs local disorder (a file out of order, files overlapping at a seam); it fails where disorder is widespread, which auto then sorts by range. " +
			"range sorts with duckdb in key ranges, direct in one sort. ORC is read through duckdb in every mode."})
	cli.Define(f, cli.Flag{Name: "seed-from", Value: cli.Text(&o.SeedFrom), Metavar: "PATH", Group: g,
		Usage: "the range mode's key ranges from a dataset of the bucket (its cuts.txt), not a sample"})
	cli.Define(f, cli.Flag{Name: "workers", Short: "j", Value: cli.Count(&o.Workers, 1), Metavar: "N", Default: strconv.Itoa(runtime.GOMAXPROCS(0)), Group: g,
		Usage: "files read, runs encoded and duckdb threads at once"})
	cli.Define(f, cli.Flag{Name: "part-size", Value: &o.partSize, Metavar: "SIZE", Default: strconv.Itoa(parquetout.DefaultPartSize>>20) + "MiB", Group: g,
		Usage: "the encoded size a part is cut at"})
	cli.Define(f, cli.Flag{Name: "buckets", Value: cli.Count(&o.Buckets, 1), Metavar: "N", Group: g,
		Usage: "the range mode's key ranges (default: by the report's size, at least 16)"})
	cli.Define(f, cli.Flag{Name: "duckdb", Value: cli.Text(&o.DuckDB), Metavar: "COMMAND", Default: "duckdb", Group: g,
		Usage: "the duckdb command line (1.5 or later) the range, direct and ORC paths run"})
	cli.Define(f, cli.Flag{Name: "scratch", Value: cli.Text(&o.Scratch), Metavar: "DIR", Group: g,
		Usage: "where staged files and sort spill go (default: in the output's workspace)"})

	cli.Define(f, cli.Flag{Name: "report", Value: cli.Text(&o.Report), Metavar: "FILE", Group: cli.GroupReporting,
		Usage: "write the import's JSON report to FILE (- for stdout)"})
}

// Resolve completes the Options from the flags given: the part size, and
// a bucket -o's destination options, checked; the --output-* options are
// refused with a local -o.
func (o *Flags) Resolve() (Options, error) {
	opt := o.Options
	opt.PartSize = int64(o.partSize)
	if opt.PartSize == 0 {
		opt.PartSize = parquetout.DefaultPartSize
	}
	r := o.output
	if _, err := inventory.ParseDestination(opt.Out); err == nil || strings.Contains(opt.Out, "://") {
		r.Location = opt.Out
		if err := r.Check(); err != nil {
			return opt, err
		}
		opt.Remote = &r
		return opt, nil
	}
	if r.CredentialsFile != "" || r.Region != "" || r.Profile != "" || r.SAS != "" || r.Endpoint != "" {
		return opt, errors.New("the --output-* options are for a bucket -o")
	}
	return opt, nil
}
