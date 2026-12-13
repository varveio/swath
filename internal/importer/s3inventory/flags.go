// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package s3inventory

import (
	"context"
	"strings"

	"github.com/spf13/pflag"

	"github.com/varveio/swath/internal/cli"
	"github.com/varveio/swath/internal/importer"
	"github.com/varveio/swath/reader"
)

// Name is the kind's command word and the origin kind its datasets record.
const Name = reader.OriginS3Inventory

// Kind is swath import s3-inventory.
var Kind = importer.Kind{
	Name:    Name,
	Summary: "an AWS S3 Inventory report (CSV, Parquet or ORC)",
	Schemes: []string{"s3"},
	Help: importer.Help{
		Operand: "SOURCE",
		Group:   "S3 Inventory",
		About:   "Convert an AWS S3 Inventory report into a sorted Parquet dataset of the bucket, as a listing writes it, without listing the bucket. SOURCE is the report's manifest.json (or its directory), local or s3://BUCKET/PATH; OUT a dataset directory or a bucket prefix.",
		Detail: "The report (CSV, Parquet or ORC) becomes the bucket's current objects (s3-objects/v1), or every version with --all-versions (s3-versions/v1), " +
			"with the inventory's own fields (replication, encryption, object lock, tiering) as extra columns. " +
			"The stream mode reads every file at once and repairs order locally; the range and direct modes sort with the duckdb command line (ORC always needs it, with its orc extension). " +
			"The manifest records the report it was made from, not a listing time.",
		Prefix: "A key prefix (logs/): the dataset holds the report's keys that start with it, and the manifest records it as the scope. Every entry is checked, also one outside it.",
		Examples: []string{
			"swath import s3-inventory ./inventory/manifest.json -o bucket-inventory",
			"swath import s3-inventory s3://logs-inventory/logs/config/2026-12-01T01-00Z/manifest.json -o bucket-inventory --all-versions",
			"swath import s3-inventory ./inventory -o bucket-inventory --mode range --seed-from previous-inventory",
		},
	},
	Define: define,
}

// define adds the S3 Inventory flags to f; its run completes the Options
// with SOURCE and the shared flags.
func define(f *pflag.FlagSet) importer.RunFunc {
	var o Options
	cli.Define(f, cli.Flag{Name: "all-versions", Familiar: []string{"versions"}, Value: cli.Switch(&o.AllVersions),
		Usage: "every version and delete marker (s3-versions/v1), not the current objects",
		Long:  "Needs a report of all versions (its VersionId, IsLatest and IsDeleteMarker fields). Without it, a key's latest version that is not a delete marker is its row."})
	cli.Define(f, cli.Flag{Name: "anonymous", Familiar: []string{"no-sign-request"}, Value: cli.Switch(&o.Read.Anonymous),
		Usage: "read an s3:// SOURCE unsigned (a public bucket)"})
	cli.Define(f, cli.Flag{Name: "s3-region", Familiar: []string{"region"}, Value: cli.Text(&o.Read.Region), Metavar: "NAME",
		Usage: "the region of an s3:// SOURCE's bucket", Long: cli.S3RegionLong})
	cli.Define(f, cli.Flag{Name: "s3-profile", Familiar: []string{"profile"}, Value: cli.Text(&o.Read.Profile), Metavar: "NAME",
		Usage: cli.S3ProfileUsage, Long: cli.S3ProfileLong})
	cli.Define(f, cli.Flag{Name: "endpoint-url", Shown: cli.ShownURL, Value: cli.Text(&o.Read.Endpoint), Metavar: "URL",
		Usage: "an S3-compatible endpoint for an s3:// SOURCE (path-style)"})

	g := cli.GroupPerformance
	cli.Define(f, cli.Flag{Name: "mode", Value: cli.Text(&o.Mode), Metavar: strings.Join(Modes, "|"), Default: ModeAuto, Group: g,
		Usage: "how rows are put in order: auto streams, and sorts by range when it must",
		Long: "stream reads every file at once and repairs local disorder (a file out of order, files overlapping at a seam); it fails where disorder is widespread, which auto then sorts by range. " +
			"range sorts with duckdb in key ranges, direct in one sort. ORC is read through duckdb in every mode."})
	cli.Define(f, cli.Flag{Name: "seed-from", Value: cli.Text(&o.SeedFrom), Metavar: "PATH", Group: g,
		Usage: "the range mode's key ranges from a dataset of the bucket (its cuts.txt), not a sample"})
	cli.Define(f, cli.Flag{Name: "ranges", Value: cli.Count(&o.Ranges, 1), Metavar: "N", Group: g,
		Usage: "the range mode's key ranges (default: by the report's size, at least 16)"})
	cli.Define(f, cli.Flag{Name: "duckdb", Value: cli.Text(&o.DuckDB), Metavar: "COMMAND", Default: "duckdb", Group: g,
		Usage: "the duckdb command line (1.5 or later) the range, direct and ORC paths run"})
	return func(ctx context.Context, source string, c importer.Common) (importer.Report, error) {
		o.Source, o.Common = source, c
		return Run(ctx, o)
	}
}

// Summary is the closing line's account, with the mode that put the rows
// in order.
func (r *Report) Summary() importer.Summary {
	note := r.ModeUsed + " mode"
	if r.Fallback != "" {
		note += ", after the stream mode: " + r.Fallback
	}
	return importer.Summary{Rows: r.Rows, Parts: r.Parts, ParquetBytes: r.ParquetBytes, WallMs: r.Timings.WallMs, Note: note}
}
