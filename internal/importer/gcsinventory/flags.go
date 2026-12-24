// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package gcsinventory

import (
	"context"

	"github.com/spf13/pflag"

	"github.com/varveio/swath/internal/cli"
	"github.com/varveio/swath/internal/importer"
	"github.com/varveio/swath/reader"
)

// Name is the kind's command word and the origin kind its datasets record.
const Name = reader.OriginGCSInventory

// Kind is swath import gcs-inventory.
var Kind = importer.Kind{
	Name:    Name,
	Summary: "a GCS inventory report in Parquet (experimental)",
	Schemes: []string{"gs"},
	Help: importer.Help{
		Operand: "MANIFEST",
		Group:   "GCS inventory report",
		About:   "Convert a Google Cloud Storage inventory report into a sorted Parquet dataset of the bucket, as a listing writes it, without listing the bucket. Experimental. MANIFEST is the report's _manifest.json, local with the report's files beside it, or gs://BUCKET/PATH; OUT a dataset directory or a bucket prefix.",
		Detail: "The report, which Storage Insights writes as Parquet files, becomes the bucket's live objects (gcs-objects/v1), with the report's own fields (content encoding, retention) as extra columns. " +
			"Noncurrent generations are left out. A CSV report is refused. " +
			"The report's files, each in key order, are merged as they are read; more than about a hundred, or any far out of order, are sorted with the duckdb command line. " +
			"The manifest records the report's snapshot, not a listing time.",
		Prefix: "A name prefix (logs/): the dataset holds the report's names that start with it, and the manifest records it as the scope.",
		Examples: []string{
			"swath import gcs-inventory gs://logs-reports/daily/report_manifest.json -o logs-inventory",
			"swath import gcs-inventory ./report/report_manifest.json -o logs-inventory --report import.json",
		},
	},
	Define: define,
}

func define(f *pflag.FlagSet) importer.RunFunc {
	var o Options
	cli.Define(f, cli.Flag{Name: "gcs-credentials-file", Familiar: []string{"gcs-credentials"}, Value: cli.Text(&o.CredentialsFile), Metavar: "FILE",
		Usage: "a service-account or authorized-user JSON file (default: ADC)", Long: "For a gs:// MANIFEST. Without it, Application Default Credentials."})
	cli.Define(f, cli.Flag{Name: "duckdb", Value: cli.Text(&o.DuckDB), Metavar: "COMMAND", Default: "duckdb", Group: cli.GroupPerformance,
		Usage: "the duckdb command line that sorts a report too large to merge"})
	return func(ctx context.Context, source string, c importer.Common) (importer.Report, error) {
		o.Source, o.Common = source, c
		return Run(ctx, o)
	}
}

// Summary is the closing line's account, with the snapshot imported.
func (r *Report) Summary() importer.Summary {
	return importer.Summary{Rows: r.Rows, Parts: r.Parts, ParquetBytes: r.ParquetBytes, WallMs: r.Timings.WallMs, Note: "snapshot of " + r.SnapshotTime}
}
