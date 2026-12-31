// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package gcsinsights

import (
	"context"
	"encoding/json"
	"strconv"
	"time"

	"github.com/spf13/pflag"

	"github.com/varveio/swath/internal/cli"
	"github.com/varveio/swath/internal/importer"
	"github.com/varveio/swath/internal/importer/sorted"
	"github.com/varveio/swath/internal/textout"
	"github.com/varveio/swath/reader"
)

// Name is the kind's command word and the origin kind its datasets record.
const Name = reader.OriginGCSInsights

// Kind is swath import gcs-insights.
var Kind = importer.Kind{
	Name:    Name,
	Summary: "a bucket in a GCS Storage Insights dataset (experimental)",
	Schemes: []string{"bq"},
	Help: importer.Help{
		Operand: "SOURCE",
		Group:   "GCS Storage Insights",
		About:   "Convert one bucket's rows of a Google Cloud Storage Insights dataset into a sorted Parquet dataset of the bucket, as a listing writes it, without listing the bucket. Experimental. SOURCE is bq://PROJECT.DATASET, the linked BigQuery dataset; OUT a dataset directory or a bucket prefix.",
		Detail: "The dataset's latest snapshot, usually one to two days old, becomes the bucket's live objects (gcs-objects/v1), or live and noncurrent generations with --all-versions (gcs-generations/v1), " +
			"with the dataset's own fields (encryption, holds, retention) as extra columns. Soft-deleted objects are left out. " +
			"BigQuery sorts the rows and bills the bytes its queries scan, to --bigquery-billing-project; --max-bytes-billed caps them. " +
			"The manifest records the snapshot, not a listing time.",
		Prefix: "A name prefix (logs/): the dataset holds the names that start with it, and the manifest records it as the scope. Do not count on it to lower what BigQuery bills.",
		Examples: []string{
			"swath import gcs-insights bq://my-project.my_insights --bucket logs -o logs-inventory",
			"swath import gcs-insights bq://my-project.my_insights --bucket logs -o logs-versions --all-versions --report import.json",
		},
	},
	Define: define,
	Origin: origin,
}

// origin dates a dataset by its snapshot's time.
func origin(raw json.RawMessage) (string, time.Time) {
	var o struct {
		At time.Time `json:"snapshot_time"`
	}
	_ = json.Unmarshal(raw, &o)
	if o.At.IsZero() {
		return "a GCS Storage Insights dataset", o.At
	}
	return "a GCS Storage Insights dataset, snapshot of", o.At
}

func define(f *pflag.FlagSet) importer.RunFunc {
	var o Options
	cli.Define(f, cli.Flag{Name: "bucket", Value: cli.Text(&o.Bucket), Metavar: "NAME",
		Usage: "the bucket to import (required)",
		Long:  "Its name alone, without gs://. A Storage Insights dataset can cover many buckets; a Swath dataset holds one."})
	cli.Define(f, cli.Flag{Name: "all-versions", Familiar: []string{"versions"}, Value: cli.Switch(&o.AllVersions),
		Usage: "live and noncurrent generations (gcs-generations/v1), not the live objects",
		Long:  "Soft-deleted generations are left out with it too."})
	cli.Define(f, cli.Flag{Name: "bigquery-billing-project", Familiar: []string{"billing-project", "gcs-billing-project"}, Value: cli.Text(&o.BillingProject), Metavar: "NAME",
		Usage: "run the BigQuery jobs in this project, which pays (default: SOURCE's)"})
	cli.Define(f, cli.Flag{Name: "max-bytes-billed", Value: cli.Size(&o.MaxBytesBilled, 1), Metavar: "SIZE", Default: strconv.Itoa(DefaultMaxBytesBilled>>30) + "GiB",
		Usage: "fail rather than have BigQuery bill more bytes than this",
		Long:  "It caps the import's queries together, by BigQuery's estimate of each, which can be many times the bill."})
	cli.Define(f, cli.Flag{Name: "location", Value: cli.Text(&o.Location), Metavar: "NAME",
		Usage: "the dataset's BigQuery location (default: BigQuery finds it)"})
	cli.Define(f, cli.Flag{Name: "staging", Shown: cli.ShownPlace, Written: true, Value: cli.Text(&o.Staging), Metavar: "gs://BUCKET/PREFIX",
		Usage: "have BigQuery export the rows as Parquet files under this prefix, and import those: for large buckets",
		Long:  "The files go to a directory of their own, and swath deletes what it finds there afterward. The bucket must be in the dataset's location."})
	cli.DefineAll(f, nil, cli.CredentialsFlag(&o.CredentialsFile))
	cli.DefineAll(f, nil, cli.TrustFlags(&o.Trust)...)
	cli.Define(f, cli.Flag{Name: "bigquery-endpoint-url", Familiar: []string{"endpoint-url", "endpoint"}, Shown: cli.ShownURL, Value: cli.Text(&o.Endpoint), Metavar: "URL",
		Usage: "the BigQuery API's base URL, in place of Google's",
		Long:  "Such as a private endpoint's: https://HOST/bigquery/v2/. It is sent the credentials' token. It does not move Cloud Storage's, where --staging is."})
	sorted.DefineDuckDB(f, &o.DuckDB, "With --staging, for exported files that cannot be merged.")
	return func(ctx context.Context, source string, c importer.Common) (importer.Report, error) {
		o.Source, o.Common = source, c
		return Run(ctx, o)
	}
}

// Summary adds what the import cost, why duckdb had to sort an export and
// what of it is left.
func (r *Report) Summary() importer.Summary {
	s := r.Result.Summary()
	s.Note = textout.Size(r.BytesBilled) + " billed"
	if c := r.Conversion; c != nil && c.Note() != "" {
		s.Note += "; " + c.Note()
	}
	if r.StagingLeft {
		s.Note += "; delete what is under " + r.Staging + ", which swath could not"
	}
	return s
}
