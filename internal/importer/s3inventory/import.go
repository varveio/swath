// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

// Package s3inventory converts an AWS S3 Inventory report (its manifest.json
// and CSV, Parquet or ORC files) into a Swath dataset: the current objects
// (swath/s3-objects/v1) or every version (swath/s3-versions/v1), with the
// inventory's own fields as extra columns, written as a listing writes
// its dataset (the same part writer, manifest, publication and cut file),
// locally or to a bucket.
//
// An inventory promises no order: its files are put in key order by
// sorted.Encoder.Convert, in the way Mode says.
package s3inventory

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/varveio/swath/internal/cli"
	"github.com/varveio/swath/internal/dataset"
	"github.com/varveio/swath/internal/importer"
	"github.com/varveio/swath/internal/importer/sorted"
	"github.com/varveio/swath/internal/jsontime"
	"github.com/varveio/swath/internal/registry"
	"github.com/varveio/swath/internal/schema"
	"github.com/varveio/swath/internal/source"
	"github.com/varveio/swath/internal/source/s3/client"
	"github.com/varveio/swath/objfile"
	"github.com/varveio/swath/reader"
)

// Options configure an import: the shared ones (importer.Common: the
// output, the dataset's scope, workers, part size, progress) and the
// kind's own.
type Options struct {
	// Common's Prefix, if set, restricts the dataset to the keys that
	// start with it (every entry is checked all the same) and is its
	// scope; "" is the whole bucket.
	importer.Common
	Source      string // a manifest.json, its directory, or s3://BUCKET/PATH[/manifest.json]
	AllVersions bool
	Mode        string       // sorted.ModeAuto when ""
	SeedFrom    string       // a prior dataset of the bucket: the range path's splitters
	DuckDB      string       // the duckdb command (default "duckdb" on PATH)
	Read        cli.S3Access // how an s3:// Source is reached
}

// Report is an import's account, the --report file. Source and Output
// are as given, any credentials in them redacted (registry.RedactPlace).
type Report struct {
	Source         string   `json:"source"`
	Manifest       string   `json:"manifest"`
	Format         string   `json:"format"`
	Bucket         string   `json:"bucket"`
	InventoryTaken string   `json:"inventory_created,omitempty"`
	Files          int      `json:"files"`
	InputBytes     int64    `json:"input_bytes"`
	SchemaID       string   `json:"schema_id"`
	ExtraColumns   []string `json:"extra_columns"`
	Dropped        []string `json:"dropped_columns"`
	Counts         Counts   `json:"counts"`
	ModeRequested  string   `json:"mode_requested"`
	sorted.Conversion
	importer.Result
}

// Counts account for the report's entries.
type Counts struct {
	// RowsRead is every entry, those a current-objects import and --prefix
	// leave out included; absent when duckdb sorted the rows and left some
	// out itself, uncounted, or failed before they were read back.
	RowsRead    *int64 `json:"rows_read,omitempty"`
	RowsEmitted int64  `json:"rows_emitted"`
}

// job is one import's state.
type job struct {
	opt     Options
	inv     *Inventory
	rules   rules
	schema  *schema.Schema[Object]
	root    string         // s3://BUCKET, an s3:// Source's
	bucket  objfile.Opener // at root; nil: a local Source
	scratch string         // copied, spooled and temporary files
	duck    *importer.Duck
	duckMu  sync.Mutex
	rep     *Report
}

// errNoVersions refuses --all-versions of an inventory of current
// versions only.
var errNoVersions = errors.New("--all-versions needs an inventory of all versions (version_id, is_latest and is_delete_marker columns)")

// Run imports opt.Source into opt.Out. The report accounts as far as the
// import got, also when it fails.
func Run(ctx context.Context, opt Options) (*Report, error) {
	opt.Mode = cmp.Or(opt.Mode, sorted.ModeAuto)
	rep := &Report{Source: registry.RedactPlace(opt.Source), ModeRequested: opt.Mode}
	defer rep.Start(opt.Destination)()
	bucket, err := opt.check()
	if err != nil {
		return rep, importer.UsageError{Err: err}
	}
	base := objectsSchema
	if opt.AllVersions {
		base = versionsSchema
	}
	if err := opt.Preflight(ctx, base.ID); err != nil {
		return rep, err
	}
	im := &job{opt: opt, rep: rep}
	if bucket != "" {
		im.root = scheme + bucket
		if im.bucket, err = openBucket(ctx, bucket, opt.Read); err != nil {
			return rep, err
		}
		if opt.Read.NoVerify && opt.Warn != nil {
			opt.Warn(source.WarnTLSUnverified, source.NoVerifyWarning)
		}
	} else if _, err := importer.Stat("SOURCE", opt.Source); err != nil {
		return rep, err
	}
	inv, err := load(ctx, opt.Source, im.root, im.bucket)
	if err != nil {
		return rep, importer.WrapSource(err)
	}
	im.inv = inv
	rep.Manifest = inv.Manifest
	rep.Format = inv.Format
	rep.Bucket = inv.Bucket
	rep.Files = len(inv.Files)
	rep.InputBytes = importer.TotalBytes(inv.Files)
	if !inv.Created.IsZero() {
		rep.InventoryTaken = inv.Created.Format(time.RFC3339Nano)
	}
	rep.Dropped = inv.Dropped()
	if opt.AllVersions && !inv.HasVersions() {
		return rep, errNoVersions
	}
	im.rules = rules{bucket: inv.Bucket, prefix: opt.Prefix, versions: opt.AllVersions}
	im.schema = newSchema(base, inv.present)
	rep.SchemaID = im.schema.ID
	rep.ExtraColumns = []string{}
	for _, c := range im.schema.Columns[len(base.Columns):] {
		rep.ExtraColumns = append(rep.ExtraColumns, c.Name)
	}
	return rep, rep.Publish(ctx, opt.Destination, im.schema.ID, im.produce)
}

// check refuses options no import can run with, and a SOURCE of a form
// the kind does not read, before anything is read; it returns an s3://
// Source's bucket, "" for a local one.
func (opt *Options) check() (bucket string, err error) {
	if err := sorted.CheckMode(opt.Mode, opt.SeedFrom); err != nil {
		return "", err
	}
	switch {
	case opt.Read.Check() != nil:
		return "", opt.Read.Check()
	case importer.HasScheme(opt.Source, "s3"):
		if _, err := client.BaseEndpoint(opt.Read.Endpoint); err != nil {
			return "", fmt.Errorf("--endpoint-url: %w", err)
		}
		bucket, _, err := source.ParseObjectURL(opt.Source, "s3")
		return bucket, err
	case strings.Contains(opt.Source, "://"):
		return "", fmt.Errorf("SOURCE %s: want a local path or s3://BUCKET/PATH", registry.RedactPlace(opt.Source))
	case opt.Read != cli.S3Access{}:
		return "", errors.New("--anonymous, --endpoint-url, --ca-bundle, --no-verify-ssl and the --s3-* options are for an s3:// SOURCE")
	}
	return "", nil
}

// duckdb finds the duckdb command line that reads ORC once, safe for
// concurrent callers (the parallel workers of the stream mode).
func (im *job) duckdb(ctx context.Context) (*importer.Duck, error) {
	im.duckMu.Lock()
	defer im.duckMu.Unlock()
	if im.duck != nil {
		return im.duck, nil
	}
	d, err := importer.FindDuckDB(ctx, im.opt.DuckDB)
	if err != nil {
		return nil, err
	}
	d.Temp = filepath.Join(im.scratch, "duckdb")
	if err := d.CheckORC(ctx); err != nil {
		return nil, err
	}
	im.duck = d
	im.rep.DuckDB = &d.DuckDBInfo
	return d, nil
}

// meta is the manifest's description of the dataset: the bucket (or the
// prefix it holds) as the source, complete for its scope, without listing
// times (no listing made it), its origin, and the time the report states.
func (im *job) meta(parts []dataset.Part) (dataset.Meta, error) {
	m, err := importer.Meta(dataset.Source{Kind: "s3", URI: scheme + im.inv.Bucket, Container: im.inv.Bucket}, im.opt.Prefix, im.schema.Info, parts, struct {
		Kind     string `json:"kind"`
		Format   string `json:"format"`
		Manifest string `json:"manifest"`
		Created  string `json:"creation_timestamp,omitempty"`
		Files    int    `json:"source_files"`
	}{Name, im.inv.Format, im.inv.Manifest, im.rep.InventoryTaken, len(im.inv.Files)})
	m.Coverage.Consistency = reader.ConsistencyEventual
	if !im.inv.Created.IsZero() {
		m.SourceTime = &dataset.SourceTime{Basis: reader.SourceTimeReport, At: jsontime.Of(im.inv.Created)}
	}
	return m, err
}

// produce is the import's importer.Produce.
func (im *job) produce(ctx context.Context, out importer.Output, scratch string) ([]dataset.Part, dataset.Meta, error) {
	im.scratch = scratch
	parts, err := im.convert(ctx, out)
	if err != nil {
		return nil, dataset.Meta{}, err
	}
	meta, err := im.meta(parts)
	return parts, meta, err
}

// convert puts the inventory's rows in order as the dataset's parts.
func (im *job) convert(ctx context.Context, out importer.Output) ([]dataset.Part, error) {
	start := time.Now()
	files, err := sorted.NewFiles[Object](im.root, im.bucket, im.inv.Files, im.opt.Common, im.scratch, im.opt.DuckDB)
	if err != nil {
		return nil, err
	}
	defer im.rep.Timings.Convert(start, files.From)
	files.SeedFrom, files.Seed = im.opt.SeedFrom, source.Locator{Kind: "s3", Root: scheme + im.inv.Bucket, Container: im.inv.Bucket}
	read := sorted.NewTallies[atomic.Int64](len(files.Files))
	files.Open = func(ctx context.Context, i int) (sorted.Input[Object], error) {
		return im.openInput(ctx, i, im.rules.counted(read.File(i)))
	}
	if im.inv.Format == FormatORC { // duckdb reads it in every mode
		if err := importer.CheckPaths(im.inv.Files); err != nil {
			return nil, err
		}
		if im.bucket != nil && len(im.inv.Files) > 0 {
			if err := importer.CheckScratch(im.scratch); err != nil { // read_orc reads the copies
				return nil, err
			}
		}
		files.Duck = im.duckdb
	}
	if im.inv.Format == FormatParquet && im.opt.Mode != sorted.ModeRange {
		if _, err := files.ReadFooters(ctx, "key"); err != nil {
			return nil, err
		}
	}
	enc := &sorted.Encoder[Object]{Out: out, Schema: im.schema, PartSize: im.opt.PartSize, Order: im.newOrder}
	var ranged atomic.Int64
	parts, err := enc.Convert(ctx, im.opt.Mode, files, func(paths []string) (sorted.Source[Object], error) {
		return im.source(ctx, paths, im.rules.counted(&ranged))
	}, &im.rep.Conversion)
	n := &im.rep.Counts
	n.RowsEmitted = sorted.Rows(parts)
	var streamed int64
	read.Each(func(c *atomic.Int64) { streamed += c.Load() })
	switch {
	case im.rep.ModeUsed == sorted.ModeStream || err != nil && streamed > 0: // a range sort failed: what the stream read first
		n.RowsRead = &streamed
	case err == nil && !im.rules.drops(im.inv):
		n.RowsRead = new(ranged.Load())
	}
	return parts, err
}
