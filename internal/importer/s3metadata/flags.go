// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package s3metadata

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
const Name = reader.OriginS3Metadata

// Kind is swath import s3-metadata.
var Kind = importer.Kind{
	Name:    Name,
	Summary: "an AWS S3 Metadata live inventory table",
	Schemes: []string{"s3"},
	Help: importer.Help{
		Operand: "SOURCE",
		Group:   "S3 Metadata",
		About:   "Convert a bucket's AWS S3 Metadata live inventory table into a sorted Parquet dataset of the bucket, as a listing writes it, without listing the bucket. SOURCE is s3://BUCKET, or a local copy of the table's directory; OUT a dataset directory or a bucket prefix.",
		Detail: "One snapshot of the table becomes the bucket's current objects (s3-objects/v1), or every version with --all-versions (s3-versions/v1), " +
			"with the table's own fields (encryption, multipart, sequence number) as extra columns. " +
			"The duckdb command line reads the table, with its iceberg extension (and httpfs and aws for s3://BUCKET), and sorts it in key ranges. " +
			"The table follows the bucket, usually within an hour; the manifest records the snapshot, not a listing time.",
		Prefix: "A key prefix (logs/): the dataset holds the table's keys that start with it, and the manifest records it as the scope. The rows of other keys are not checked.",
		Examples: []string{
			"swath import s3-metadata s3://logs -o logs-inventory",
			"swath import s3-metadata s3://logs -o logs-versions --all-versions --report import.json",
			"swath import s3-metadata ./table -o logs-inventory --seed-from previous-inventory",
		},
	},
	Define: define,
	Origin: origin,
}

// origin dates a table by when AWS committed the snapshot read.
func origin(raw json.RawMessage) (string, time.Time) {
	var o struct {
		ID string    `json:"snapshot_id"`
		At time.Time `json:"snapshot_committed_at"`
	}
	_ = json.Unmarshal(raw, &o)
	if o.ID == "" || o.At.IsZero() {
		return "an S3 Metadata inventory table", time.Time{}
	}
	return "an S3 Metadata inventory table, snapshot " + o.ID + " committed", o.At
}

func define(f *pflag.FlagSet) importer.RunFunc {
	var o Options
	cli.Define(f, cli.Flag{Name: "all-versions", Familiar: []string{"versions"}, Value: cli.Switch(&o.AllVersions),
		Usage: "every version and delete marker (s3-versions/v1), not the current objects",
		Long:  "Without it, a key's most recent version is its row, and a key whose most recent version is a delete marker has none."})
	cli.Define(f, cli.Flag{Name: "snapshot", Value: cli.Text(&o.Snapshot), Metavar: "ID",
		Usage: "the table's snapshot to read (default: the current one)",
		Long:  "The current one or one it was made from: another is refused, as AWS stages unfinished work beside the table's main branch. AWS expires a table's snapshots, so an ID an earlier import recorded may be gone; the import then fails."})
	cli.Define(f, cli.Flag{Name: "s3-region", Familiar: []string{"region"}, Value: cli.Text(&o.Region), Metavar: "NAME",
		Usage: "the region of an s3:// SOURCE's bucket", Long: cli.S3RegionLong})
	cli.Define(f, cli.Flag{Name: "s3-profile", Familiar: []string{"profile"}, Value: cli.Text(&o.Profile), Metavar: "NAME",
		Usage: cli.S3ProfileUsage, Long: cli.S3ProfileLong})
	sorted.DefineSeedFrom(f, &o.SeedFrom)
	sorted.DefineDuckDB(f, &o.DuckDB, "It also reads the table, with its iceberg extension; s3://BUCKET needs 2.0 or later, with httpfs and aws too.")
	return func(ctx context.Context, source string, c importer.Common) (importer.Report, error) {
		o.Source, o.Common = source, c
		return Run(ctx, o)
	}
}

// Summary is the closing line's account, with the snapshot imported.
func (r *Report) Summary() importer.Summary {
	note := "an empty table"
	if s := r.Snapshot; s != nil {
		note = "snapshot " + s.ID + ", committed " + s.CommittedAt
	}
	return r.Published.Summary(r.Timings.WallMs, note)
}
