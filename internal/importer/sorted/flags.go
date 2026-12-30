// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package sorted

import (
	"context"
	"fmt"
	"slices"
	"strings"

	"github.com/spf13/pflag"

	"github.com/varveio/swath/internal/cli"
	"github.com/varveio/swath/internal/importer"
	"github.com/varveio/swath/internal/inventory"
	"github.com/varveio/swath/internal/registry"
)

// The flags of how rows are put in key order. A kind defines those it takes,
// with what is its own to say of one as also.

// DefineMode adds --mode, Encoder.Convert's.
func DefineMode(f *pflag.FlagSet, mode *string, also string) {
	cli.Define(f, cli.Flag{Name: "mode", Value: cli.Text(mode), Metavar: strings.Join(Modes, "|"), Default: ModeAuto, Group: cli.GroupPerformance,
		Usage: "how rows are put in order: auto streams, and sorts by range when it must",
		Long: strings.TrimSpace("stream reads the files in parallel and repairs disorder (files that overlap are merged, files out of order sorted in memory); it fails where there is too much of either, which auto then sorts by range. " +
			"range sorts with duckdb in key ranges. " + also)})
}

// DefineSeedFrom adds --seed-from, Source.SeedFrom.
func DefineSeedFrom(f *pflag.FlagSet, path *string) {
	cli.Define(f, cli.Flag{Name: "seed-from", Shown: cli.ShownPlace, Value: cli.Text(path), Metavar: "PATH", Group: cli.GroupPerformance,
		Usage: "a previous dataset of the bucket, a local directory, whose key distribution sets the range sort's key ranges",
		Long:  "It is read from the dataset's cuts.txt, or from its key page index when that file is missing or refused. Without --seed-from, swath samples the input."})
}

// DefineDuckDB adds --duckdb, the command importer.FindDuckDB takes.
func DefineDuckDB(f *pflag.FlagSet, command *string, also string) {
	cli.Define(f, cli.Flag{Name: "duckdb", Shown: cli.ShownPlace, Value: cli.File(command), Metavar: "COMMAND", Default: "duckdb", Group: cli.GroupPerformance,
		Usage: "the duckdb command line (1.5 or later) that sorts by range", Long: also})
}

// CheckFlags refuses a --seed-from or --duckdb given in f that a range sort
// could not use, before the import reads anything: whether it must sort can
// show only once every row is read. A command not given is looked for when it
// is needed.
func CheckFlags(ctx context.Context, f *pflag.FlagSet) error {
	if f.Changed("seed-from") {
		dir := f.Lookup("seed-from").Value.String()
		if err := cli.CheckLocal("--seed-from", dir); err != nil {
			return err
		}
		if err := inventory.CheckDataset(dir, nil); err != nil {
			return fmt.Errorf("--seed-from %s: %w", registry.RedactPlace(dir), err)
		}
	}
	if f.Changed("duckdb") {
		if _, err := importer.FindDuckDB(ctx, f.Lookup("duckdb").Value.String()); err != nil {
			return err // which names --duckdb
		}
	}
	return nil
}

// CheckMode refuses a --mode there is not, and a --seed-from it does not use.
func CheckMode(mode, seedFrom string) error {
	switch {
	case !slices.Contains(Modes, mode):
		return fmt.Errorf("--mode %q: want one of %s", mode, strings.Join(Modes, ", "))
	case seedFrom != "" && mode == ModeStream:
		return fmt.Errorf("--seed-from: --mode %s does not route by range", mode)
	}
	return nil
}
