// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

// Package s3metadata converts an AWS S3 Metadata live inventory table (an
// Apache Iceberg table AWS keeps of a bucket) into a Swath dataset: the
// current objects (swath/s3-objects/v1) or every version
// (swath/s3-versions/v1), with the table's own fields as extra columns,
// written as a listing writes its dataset, locally or to a bucket.
//
// The table holds a row for every version and delete marker, in no order.
// One snapshot of it is read, through the duckdb command line, and sorted
// by the range path (sorted.Encoder.ByRange), a key's rows most recent
// first; which row is a key's current one is decided there (reducer), once
// its rows are together, never by a filter on the table.
package s3metadata

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"time"

	"github.com/varveio/swath/internal/dataset"
	"github.com/varveio/swath/internal/importer"
	"github.com/varveio/swath/internal/importer/sorted"
	"github.com/varveio/swath/internal/jsontime"
	"github.com/varveio/swath/internal/parquetout"
	"github.com/varveio/swath/internal/registry"
	"github.com/varveio/swath/internal/schema"
	"github.com/varveio/swath/internal/source"
)

// Options configure an import: the shared ones (importer.Common) and the
// kind's own.
type Options struct {
	importer.Common
	Source      string // s3://BUCKET, or a local copy of the table's directory
	AllVersions bool
	Snapshot    string // the snapshot's ID in decimal; "" is the current one
	Region      string
	Profile     string
	SeedFrom    string // a prior dataset of the bucket, for the key ranges
	DuckDB      string // the duckdb command (default "duckdb" on PATH)
}

// Report is an import's account, the --report file. Places are redacted
// (registry.RedactPlace).
type Report struct {
	Source       string               `json:"source"`
	Bucket       string               `json:"bucket"`
	Table        TableID              `json:"table"`
	Snapshot     *SnapshotID          `json:"snapshot,omitempty"` // absent: an empty table
	SchemaID     string               `json:"schema_id"`
	ExtraColumns []string             `json:"extra_columns"`
	Dropped      []string             `json:"dropped_columns"`
	Counts       Counts               `json:"counts"`
	Range        *sorted.RangeStats   `json:"range,omitempty"`
	DuckDB       *importer.DuckDBInfo `json:"duckdb,omitempty"`
	Output       string               `json:"output"`
	Replaced     bool                 `json:"replaced,omitempty"`
	Rows         int64                `json:"rows"`
	Parts        int                  `json:"parts"`
	ParquetBytes int64                `json:"parquet_bytes"`
	ObjectBytes  *int64               `json:"committed_object_bytes,omitempty"`
	Cuts         string               `json:"cuts_file"` // written, or why not
	Timings      importer.Timings     `json:"timings"`
}

// TableID names the table read, in the report and the manifest's origin.
type TableID struct {
	ARN       string `json:"table_arn,omitempty"`
	UUID      string `json:"table_uuid,omitempty"` // a local copy's
	Namespace string `json:"namespace,omitempty"`  // an s3:// SOURCE's, as the table's name
	Name      string `json:"table,omitempty"`
	Location  string `json:"location,omitempty"` // a local copy's directory
}

// SnapshotID is the snapshot every read was pinned to: its ID in decimal
// (it uses all 64 bits) and when AWS committed it, RFC 3339 in UTC.
type SnapshotID struct {
	ID          string `json:"snapshot_id"`
	CommittedAt string `json:"snapshot_committed_at"`
}

// job is one import's state.
type job struct {
	opt     Options
	rep     *Report
	table   *table
	duck    *importer.Duck
	pinned  *snapshot // nil: an empty table
	cols    []column
	schema  *schema.Schema[Object]
	workers int
	total   tally
}

// Run imports opt.Source into opt.Out. The report accounts as far as the
// import got, also when it fails.
func Run(ctx context.Context, opt Options) (*Report, error) {
	return run(ctx, opt, openSource)
}

// openSource is the table opt.Source names.
func openSource(ctx context.Context, opt Options) (*table, error) {
	if !importer.IsS3(opt.Source) {
		if _, err := os.Stat(opt.Source); err != nil {
			return nil, fmt.Errorf("SOURCE: %w", err)
		}
		return openLocal(opt.Source)
	}
	bucket, _, err := importer.SplitS3(opt.Source)
	if err != nil {
		return nil, err
	}
	return openLive(ctx, bucket, opt.Region, opt.Profile)
}

// run is Run with the table open finds.
func run(ctx context.Context, opt Options, open func(context.Context, Options) (*table, error)) (*Report, error) {
	start := time.Now()
	rep := &Report{Source: registry.RedactPlace(opt.Source), Output: registry.RedactPlace(opt.Out), ExtraColumns: []string{}, Dropped: []string{},
		Timings: importer.Timings{StartedAt: jsontime.Of(start)}}
	defer func() { rep.Timings.WallMs = time.Since(start).Milliseconds() }()
	want, err := opt.check()
	if err != nil {
		return rep, importer.UsageError{Err: err}
	}
	dest := opt.Destination
	if err := dest.Preflight(ctx, baseSchema(opt.AllVersions).ID); err != nil {
		return rep, err
	}
	im := &job{opt: opt, rep: rep, workers: opt.Workers}
	if im.workers == 0 {
		im.workers = runtime.GOMAXPROCS(0)
	}
	if im.table, err = open(ctx, opt); err != nil {
		return rep, err
	}
	rep.Bucket = im.table.bucket
	rep.Table = im.table.id()
	if err := im.pin(ctx, want); err != nil {
		return rep, err
	}
	dest.Uploads = min(8, im.workers)
	pub, err := importer.Publish(ctx, dest, im.schema.ID, im.produce)
	if err != nil {
		return rep, err
	}
	rep.Replaced = pub.Replaced
	rep.Rows = pub.Rows
	rep.Parts = pub.Parts
	rep.ParquetBytes = pub.ParquetBytes
	rep.ObjectBytes = pub.ObjectBytes
	rep.Cuts = pub.Cuts
	rep.Timings.PublishMs = pub.PublishMs
	return rep, nil
}

// check refuses options no import can run with, and a SOURCE of a form
// the kind does not read, before anything is read; it returns the
// snapshot asked for, 0 for the current one.
func (opt *Options) check() (int64, error) {
	var id int64
	if opt.Snapshot != "" {
		var err error
		if id, err = strconv.ParseInt(opt.Snapshot, 10, 64); err != nil || id <= 0 {
			return 0, fmt.Errorf("--snapshot %q: want a snapshot's ID, a decimal number", opt.Snapshot)
		}
	}
	switch {
	case opt.Workers < 0, opt.PartSize < 0:
		return 0, errors.New("--workers and --part-size cannot be negative")
	case importer.IsS3(opt.Source):
		bucket, key, err := importer.SplitS3(opt.Source)
		if err != nil {
			return 0, err
		}
		if key != "" {
			return 0, fmt.Errorf("SOURCE %s: want s3://%s alone; --prefix keeps the keys under a prefix", registry.RedactPlace(opt.Source), bucket)
		}
	case strings.Contains(opt.Source, "://"):
		return 0, fmt.Errorf("SOURCE %s: want s3://BUCKET or a local copy of the table's directory", registry.RedactPlace(opt.Source))
	case opt.Region != "" || opt.Profile != "":
		return 0, errors.New("--s3-region and --s3-profile are for an s3:// SOURCE")
	}
	return id, nil
}

func (t *table) id() TableID {
	return TableID{ARN: t.arn, UUID: t.uuid, Namespace: t.namespace, Name: t.name, Location: registry.RedactPlace(t.location)}
}

// pin finds duckdb with the extensions the table needs, resolves the
// snapshot every later read is pinned to, and reads its columns.
func (im *job) pin(ctx context.Context, want int64) error {
	t := im.table
	d, err := importer.FindDuckDB(ctx, im.opt.DuckDB)
	if err != nil {
		return err
	}
	im.duck = d
	im.rep.DuckDB = &importer.DuckDBInfo{Path: d.Path, Version: d.Version}
	d.Setup = importer.NoInstall
	if err := d.Require(ctx, "an S3 Metadata table", t.extensions...); err != nil {
		return err
	}
	d.Setup += t.setup
	d.Env = t.env
	if im.pinned, err = t.pin(ctx, d, want); err != nil {
		return err
	}
	if s := im.pinned; s != nil {
		im.rep.Snapshot = &SnapshotID{strconv.FormatInt(s.id, 10), s.committed.Format(time.RFC3339Nano)}
		if im.opt.Log != nil {
			im.opt.Log(fmt.Sprintf("reading snapshot %s of the inventory table of bucket %s, committed %s", im.rep.Snapshot.ID, t.bucket, im.rep.Snapshot.CommittedAt))
		}
	}
	have, err := t.columns(ctx, d, im.from())
	if err != nil {
		return err
	}
	if im.cols, im.rep.Dropped, err = match(have); err != nil {
		return err
	}
	im.schema, im.rep.ExtraColumns = newSchema(im.opt.AllVersions, im.cols)
	im.rep.SchemaID = im.schema.ID
	return nil
}

// from is the FROM item of the rows imported.
func (im *job) from() string {
	if im.pinned == nil {
		return im.table.at(0)
	}
	return im.table.at(im.pinned.id)
}

// produce is the import's importer.Produce.
func (im *job) produce(ctx context.Context, work, scratch string) ([]dataset.Part, dataset.Meta, error) {
	var parts []dataset.Part
	if im.pinned != nil { // else an empty table, an empty dataset
		runs, err := im.convert(ctx, work, scratch)
		if err != nil {
			return nil, dataset.Meta{}, err
		}
		if parts, err = sorted.Place(runs); err != nil {
			return nil, dataset.Meta{}, err
		}
	}
	meta, err := im.meta(parts)
	return parts, meta, err
}

// convert sorts the snapshot's rows by range and reduces them to the
// dataset's.
func (im *job) convert(ctx context.Context, work, scratch string) ([]*sorted.Run, error) {
	t := time.Now()
	defer func() { im.rep.Timings.ConvertMs = time.Since(t).Milliseconds() }()
	im.duck.Temp = filepath.Join(scratch, "duckdb")
	enc := &sorted.Encoder[Object]{Work: work, Schema: im.schema, PartSize: cmp.Or(im.opt.PartSize, parquetout.DefaultPartSize),
		Order: func(emit func([]Row) error) sorted.Order[Object] {
			r := &reducer{versions: im.opt.AllVersions, emit: emit, total: &im.total}
			return sorted.Order[Object]{Add: r.add, Flush: r.flush}
		}}
	unique := ""
	if im.opt.AllVersions { // a noncurrent version repeated is not in the current objects
		unique = versionID
	}
	runs, st, err := enc.ByRange(ctx, sorted.Source[Object]{
		Duck:   im.duck,
		Select: selectSQL(im.from(), im.cols, im.opt.Prefix),
		Within: []string{within},
		Unique: unique,
		Bytes:  im.pinned.bytes,
		Open: func(path string) (sorted.File[Object], error) {
			r, err := openStaged(path, im.table.bucket)
			if err != nil {
				return nil, err
			}
			return r, nil
		},
		SeedFrom: im.opt.SeedFrom,
		Seed:     source.Locator{Kind: "s3", Root: "s3://" + im.table.bucket, Container: im.table.bucket},
		Workers:  im.workers,
		Scratch:  scratch,
	})
	im.rep.Range, im.rep.Counts = st, im.total.n
	if err != nil {
		return nil, err
	}
	var written int64
	for _, r := range runs {
		for _, p := range r.Parts {
			written += p.Rows
		}
	}
	return runs, im.rep.Counts.check(im.opt.AllVersions, st.RowsRead, written)
}

// meta is the manifest's description of the dataset: the bucket (or the
// prefix it holds) as the source, complete for its scope, without listing
// times (no listing made it), and its origin, the table and the snapshot.
func (im *job) meta(parts []dataset.Part) (dataset.Meta, error) {
	origin, err := json.Marshal(struct {
		Kind string `json:"kind"`
		TableID
		*SnapshotID
	}{Name, im.rep.Table, im.rep.Snapshot})
	if err != nil {
		return dataset.Meta{}, err
	}
	m := dataset.Meta{SchemaID: im.schema.ID, Groups: im.schema.Groups,
		Source:               dataset.Source{Kind: "s3", URI: "s3://" + im.table.bucket, Container: im.table.bucket},
		Scope:                dataset.Scope{Kind: "whole"},
		Coverage:             dataset.Coverage{Complete: true, StopReason: source.StopEndOfScope},
		Collected:            dataset.Collected{Columns: []string{}},
		CommittedObjectBytes: dataset.ObjectBytes(parts, true),
		Origin:               origin,
	}
	if p := im.opt.Prefix; p != "" {
		m.Source.URI += "/" + p
		m.Scope = dataset.Scope{Kind: "prefix", Prefix: p}
	}
	return m, nil
}
