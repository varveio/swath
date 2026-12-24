// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package gcsinventory

import (
	"context"
	"encoding/json"
	"time"

	"github.com/spf13/pflag"

	"github.com/varveio/swath/internal/cli"
	"github.com/varveio/swath/internal/importer"
	"github.com/varveio/swath/internal/importer/sorted"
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
	Origin: origin,
}

// origin dates a report by its snapshot's time.
func origin(raw json.RawMessage) (string, time.Time) {
	var o struct {
		At time.Time `json:"snapshot_time"`
	}
	_ = json.Unmarshal(raw, &o)
	if o.At.IsZero() {
		return "a GCS inventory report", o.At
	}
	return "a GCS inventory report, snapshot of", o.At
}

func define(f *pflag.FlagSet) importer.RunFunc {
	var o Options
	cli.Define(f, cli.Flag{Name: "gcs-credentials-file", Familiar: []string{"gcs-credentials"}, Value: cli.Text(&o.CredentialsFile), Metavar: "FILE",
		Usage: "a service-account or authorized-user JSON file (default: ADC)", Long: "For a gs:// MANIFEST. Without it, Application Default Credentials."})
	sorted.DefineMode(f, &o.Mode, "")
	sorted.DefineSeedFrom(f, &o.SeedFrom)
	sorted.DefineDuckDB(f, &o.DuckDB, "")
	return func(ctx context.Context, source string, c importer.Common) (importer.Report, error) {
		o.Source, o.Common = source, c
		return Run(ctx, o)
	}
}

// Summary is the closing line's account, with the snapshot imported.
func (r *Report) Summary() importer.Summary {
	return r.Published.Summary(r.Timings.WallMs, "snapshot of "+r.SnapshotTime)
}
