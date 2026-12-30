// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package listingfile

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
const Name = reader.OriginListing

// Kind is swath import listing.
var Kind = importer.Kind{
	Name:    Name,
	Summary: "a listing in Parquet of a source swath does not list (experimental)",
	Help: importer.Help{
		Operand: "FILE",
		Group:   "Listing",
		About:   "Convert a listing made by another tool, of a source swath does not list, into a sorted Parquet dataset. Experimental. FILE is a Parquet file, or a directory of them, with a row per entry; OUT a dataset directory or a bucket prefix.",
		Detail: "The key column, a path in UTF-8, is the one a listing must have. size, last_modified, kind and link_target are read when it has them (external-entries/v1), and any other column of strings, bytes, integers, times, dates or booleans is kept as an extra column. " +
			"Rows need not be in order: files that overlap are merged and those out of order sorted in memory. More than 102 files that overlap, or 5 million rows or 4 GiB of them in a group with one out of order, need the duckdb command line. " +
			"The manifest records the listing as made elsewhere, not a listing time.",
		Prefix: "A path prefix (docs/): the dataset holds the paths that start with it, and the manifest records it as the scope.",
		Examples: []string{
			"swath import listing mirror.parquet --source-uri https://example.org/pub/ -o mirror-inventory",
			"swath import listing ./parts --source-uri https://example.org/pub/ --listed-at 2026-12-01T00:00:00Z -o mirror-inventory --report import.json",
		},
	},
	Define: define,
	Inputs: func(source string, _ *pflag.FlagSet) []string { // those in a directory may be links
		files, _, _ := find(source)
		return files
	},
	// The origin records no time: source_time has --listed-at's.
	Origin: func(json.RawMessage) (string, time.Time) { return "a listing another tool made", time.Time{} },
}

func define(f *pflag.FlagSet) importer.RunFunc {
	var o Options
	cli.Define(f, cli.Flag{Name: "source-uri", Shown: cli.ShownURL, Value: cli.Text(&o.URI), Metavar: "URI",
		Usage: "what was listed, which the manifest records (required)", Long: "An address with a scheme, such as https://example.org/pub/. swath does not read it."})
	cli.Define(f, cli.Flag{Name: "listed-at", Value: cli.Text(&o.ListedAt), Metavar: "TIME",
		Usage: "when the source was listed (default: not recorded)",
		Long:  "An RFC 3339 time (2026-12-01T12:00:00Z), a date, which is its start in UTC, or now-DURATION (now-2h)."})
	cli.Define(f, cli.Flag{Name: "partial", Value: cli.Switch(&o.Partial),
		Usage: "record that the listing is known to lack entries of the source"})
	sorted.DefineMode(f, &o.Mode, "")
	sorted.DefineDuckDB(f, &o.DuckDB, "")
	return func(ctx context.Context, source string, c importer.Common) (importer.Report, error) {
		o.Source, o.Common = source, c
		return Run(ctx, o)
	}
}

// Summary adds why duckdb had to sort the rows.
func (r *Report) Summary() importer.Summary {
	s := r.Result.Summary()
	s.Note = r.Conversion.Note()
	return s
}
