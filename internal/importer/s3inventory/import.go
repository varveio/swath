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
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/varveio/swath/internal/dataset"
	"github.com/varveio/swath/internal/importer"
	"github.com/varveio/swath/internal/importer/sorted"
	"github.com/varveio/swath/internal/jsontime"
	"github.com/varveio/swath/internal/parquetout"
	"github.com/varveio/swath/internal/registry"
	"github.com/varveio/swath/internal/schema"
	"github.com/varveio/swath/internal/source"
	"github.com/varveio/swath/reader"
)

// The modes (Options.Mode).
const (
	ModeAuto   = sorted.ModeAuto
	ModeStream = sorted.ModeStream
	ModeRange  = sorted.ModeRange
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
	Mode        string // ModeAuto when ""
	SeedFrom    string // a prior dataset of the bucket: the range path's splitters
	DuckDB      string // the duckdb command (default "duckdb" on PATH)
	Read        SourceOptions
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
	ModeRequested  string   `json:"mode_requested"`
	sorted.Conversion
	DuckDB *importer.DuckDBInfo `json:"duckdb,omitempty"`
	Output string               `json:"output"`
	importer.Published
	Timings importer.Timings `json:"timings"`
}

// job is one import's state.
type job struct {
	opt     Options
	inv     *Inventory
	rules   rules
	schema  *schema.Schema[Object]
	enc     *sorted.Encoder[Object]
	scratch string // staged, spooled and temporary files
	workers int
	duck    *importer.Duck
	duckMu  sync.Mutex
	seq     atomic.Int64
	rep     *Report
}

// errNoVersions refuses --all-versions of an inventory of current
// versions only.
var errNoVersions = errors.New("--all-versions needs an inventory of all versions (version_id, is_latest and is_delete_marker columns)")

// Run imports opt.Source into opt.Out. The report accounts as far as the
// import got, also when it fails.
func Run(ctx context.Context, opt Options) (*Report, error) {
	start := time.Now()
	if opt.Mode == "" {
		opt.Mode = ModeAuto
	}
	rep := &Report{Source: registry.RedactPlace(opt.Source), ModeRequested: opt.Mode, Output: registry.RedactPlace(opt.Out),
		Timings: importer.Timings{StartedAt: jsontime.Of(start)}}
	defer func() { rep.Timings.WallMs = time.Since(start).Milliseconds() }()
	if err := opt.check(); err != nil {
		return rep, importer.UsageError{Err: err}
	}
	if !importer.IsS3(opt.Source) {
		if _, err := os.Stat(opt.Source); err != nil {
			return rep, fmt.Errorf("SOURCE: %w", err)
		}
	}
	dest := opt.Destination
	if err := dest.Check(); err != nil {
		return rep, err
	}
	im := &job{opt: opt, rep: rep, workers: opt.Workers}
	if im.workers == 0 {
		im.workers = runtime.GOMAXPROCS(0)
	}
	inv, rs, err := load(ctx, opt.Source, opt.Read)
	if err != nil {
		return rep, err
	}
	im.inv = inv
	rep.Manifest = inv.Manifest
	rep.Format = inv.Format
	rep.Bucket = inv.Bucket
	rep.Files = len(inv.Files)
	rep.InputBytes = inv.Bytes()
	if !inv.Created.IsZero() {
		rep.InventoryTaken = inv.Created.Format(time.RFC3339Nano)
	}
	rep.Dropped = inv.Dropped()
	if opt.AllVersions && !inv.HasVersions() {
		return rep, errNoVersions
	}
	im.rules = rules{bucket: inv.Bucket, prefix: opt.Prefix, versions: opt.AllVersions}
	im.schema = newSchema(opt.AllVersions, inv.present)
	rep.SchemaID = im.schema.ID
	rep.ExtraColumns = []string{}
	base := objectsSchema
	if opt.AllVersions {
		base = versionsSchema
	}
	for _, c := range im.schema.Columns[len(base.Columns):] {
		rep.ExtraColumns = append(rep.ExtraColumns, c.Name)
	}
	dest.Uploads = min(8, im.workers)
	pub, err := importer.Publish(ctx, dest, im.schema.ID, func(ctx context.Context, work, scratch string) ([]dataset.Part, dataset.Meta, error) {
		im.scratch = scratch
		im.enc = &sorted.Encoder[Object]{Work: work, Schema: im.schema, PartSize: cmp.Or(opt.PartSize, parquetout.DefaultPartSize), Order: im.newOrder}
		if err := im.stage(ctx, rs); err != nil {
			return nil, dataset.Meta{}, err
		}
		t := time.Now()
		runs, err := im.enc.Convert(ctx, opt.Mode, im.files(), im.source, &rep.Conversion)
		rep.Timings.ConvertMs = time.Since(t).Milliseconds()
		if err != nil {
			return nil, dataset.Meta{}, err
		}
		parts, err := sorted.Place(runs)
		if err != nil {
			return nil, dataset.Meta{}, err
		}
		meta, err := im.meta(parts)
		return parts, meta, err
	})
	if err != nil {
		return rep, err
	}
	rep.Published, rep.Timings.PublishMs = pub, pub.PublishMs
	return rep, nil
}

// check refuses options no import can run with, and a SOURCE of a form
// the kind does not read, before anything is read.
func (opt *Options) check() error {
	switch {
	case !slices.Contains(sorted.Modes, opt.Mode):
		return fmt.Errorf("--mode %q: want one of %s", opt.Mode, strings.Join(sorted.Modes, ", "))
	case opt.Workers < 0, opt.PartSize < 0:
		return errors.New("--workers and --part-size cannot be negative")
	case opt.SeedFrom != "" && opt.Mode == ModeStream:
		return fmt.Errorf("--seed-from: --mode %s does not route by range", opt.Mode)
	case opt.Read.Anonymous && opt.Read.Profile != "":
		return source.AnonymousConflict("--s3-profile")
	case importer.IsS3(opt.Source):
		_, _, err := importer.SplitURI(opt.Source)
		return err
	case strings.Contains(opt.Source, "://"):
		return fmt.Errorf("SOURCE %s: want a local path or s3://BUCKET/PATH", registry.RedactPlace(opt.Source))
	case opt.Read != SourceOptions{}:
		return errors.New("--anonymous, --s3-region, --s3-profile and --endpoint-url are for an s3:// SOURCE")
	}
	return nil
}

// duckdb finds the duckdb command line once, safe for concurrent callers
// (e.g. parallel ORC workers in stream mode).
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
	if im.inv.Format == FormatORC {
		if err := d.CheckORC(ctx); err != nil {
			return nil, err
		}
	}
	im.duck = d
	im.rep.DuckDB = &importer.DuckDBInfo{Path: d.Path, Version: d.Version}
	return d, nil
}

// meta is the manifest's description of the dataset: the bucket (or the
// prefix it holds) as the source, complete for its scope, without listing
// times (no listing made it), its origin, and the time the report states.
func (im *job) meta(parts []dataset.Part) (dataset.Meta, error) {
	m, err := importer.Meta(dataset.Source{Kind: "s3", URI: "s3://" + im.inv.Bucket, Container: im.inv.Bucket}, im.opt.Prefix, im.schema.Info, parts, struct {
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

// stage copies a remote inventory's files into the scratch directory.
func (im *job) stage(ctx context.Context, rs *remoteSource) error {
	if rs == nil {
		return nil
	}
	t := time.Now()
	defer func() { im.rep.Timings.StageMs = time.Since(t).Milliseconds() }()
	if im.opt.Log != nil {
		im.opt.Log(fmt.Sprintf("staging %d files (%d bytes) from s3://%s", len(im.inv.Files), im.inv.Bytes(), rs.bucket))
	}
	return rs.stage(ctx, im.inv, filepath.Join(im.scratch, "staged"), min(16, max(4, im.workers)))
}
