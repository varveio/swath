// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

// Package gcsinventory converts a Google Cloud Storage inventory report (a
// manifest and the Parquet files, its shards, that Storage Insights writes
// for a report configuration) into a Swath dataset of the bucket's live
// objects (swath/gcs-objects/v1), as a GCS listing writes them, with the
// report's own fields as extra columns.
//
// Each shard is sorted by name, but each has names of the whole bucket: a
// few are merged as they are read, more are sorted by range
// (sorted.Encoder.Convert). A row with a timeDeleted is a noncurrent
// generation and is left out; no report with one has been seen, so whether
// a report has them all is not known, and a dataset of every generation is
// not offered.
package gcsinventory

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"time"

	"github.com/varveio/swath/internal/dataset"
	"github.com/varveio/swath/internal/importer"
	"github.com/varveio/swath/internal/importer/gcsobject"
	"github.com/varveio/swath/internal/importer/sorted"
	"github.com/varveio/swath/internal/jsontime"
	"github.com/varveio/swath/internal/registry"
	"github.com/varveio/swath/internal/schema"
	"github.com/varveio/swath/objfile"
	"github.com/varveio/swath/objfile/remote"
	"github.com/varveio/swath/reader"
)

// Object and Row are an object, as every GCS import has it.
type (
	Object = gcsobject.Object
	Row    = gcsobject.Row
)

// Options configure an import: the shared ones (importer.Common) and the
// kind's own.
type Options struct {
	importer.Common
	Source          string // the manifest: a local path or gs://BUCKET/KEY
	CredentialsFile string // of a gs:// Source; "": Application Default Credentials
	DuckDB          string // the duckdb command (default "duckdb" on PATH), of a report sorted by range

	mode string // sorted.ModeAuto when "": tests choose
}

// Report is an import's account, the --report file. Places are redacted
// (registry.RedactPlace).
type Report struct {
	Source       string   `json:"source"`
	Bucket       string   `json:"bucket"`
	SnapshotTime string   `json:"snapshot_time,omitempty"` // RFC 3339, UTC
	Files        int      `json:"files"`
	InputBytes   int64    `json:"input_bytes"`
	SchemaID     string   `json:"schema_id"`
	ExtraColumns []string `json:"extra_columns"`
	Dropped      []string `json:"dropped_columns"`
	Counts       Counts   `json:"counts"`
	sorted.Conversion
	importer.Result
}

// Counts account for the report's rows.
type Counts struct {
	RowsRead          int64 `json:"rows_read"`          // the report's, --prefix aside: as many as its manifest says
	NoncurrentSkipped int64 `json:"noncurrent_skipped"` // of --prefix's names, as rows_emitted
	RowsEmitted       int64 `json:"rows_emitted"`
}

// job is one import's state.
type job struct {
	opt    Options
	rep    *Report
	inv    *inventory
	schema *schema.Schema[Object]
	root   string         // gs://BUCKET, a gs:// Source's
	bucket objfile.Opener // at root; nil: a local Source
}

// Run imports opt.Source into opt.Out. The report accounts as far as the
// import got, also when it fails.
func Run(ctx context.Context, opt Options) (*Report, error) {
	rep := &Report{Source: registry.RedactPlace(opt.Source), SchemaID: string(reader.GCSObjectsV1),
		ExtraColumns: []string{}, Dropped: []string{}}
	defer rep.Start(opt.Destination)()
	bucket, err := opt.check()
	if err != nil {
		return rep, importer.UsageError{Err: err}
	}
	if err := opt.Preflight(ctx, rep.SchemaID); err != nil {
		return rep, err
	}
	im := &job{opt: opt, rep: rep}
	if bucket != "" {
		im.root = scheme + bucket
		store, err := remote.OpenWith(ctx, im.root, remote.Options{CredentialsFile: opt.CredentialsFile})
		if err != nil {
			return rep, err
		}
		defer store.Close()
		im.bucket = store
	}
	if im.inv, err = load(ctx, opt.Source, im.root, im.bucket); err != nil {
		return rep, err
	}
	rep.Bucket, rep.SnapshotTime = im.inv.bucket, im.inv.taken.Format(time.RFC3339Nano)
	rep.Files, rep.Dropped = len(im.inv.shards), im.inv.dropped
	return rep, rep.Publish(ctx, opt.Destination, rep.SchemaID, im.produce)
}

// check refuses options no import can run with, before anything is read; it
// returns a gs:// Source's bucket, "" for a local one.
func (opt *Options) check() (bucket string, err error) {
	if err := opt.Complete(); err != nil {
		return "", err
	}
	switch {
	case strings.HasPrefix(opt.Source, scheme):
		bucket, key, err := importer.SplitURI(opt.Source)
		if err == nil && key == "" {
			err = fmt.Errorf("MANIFEST %s: want gs://BUCKET/PATH, the report's _manifest.json", opt.Source)
		}
		return bucket, err
	case strings.Contains(opt.Source, "://"):
		return "", fmt.Errorf("MANIFEST %s: want a local path or gs://BUCKET/PATH", registry.RedactPlace(opt.Source))
	case opt.CredentialsFile != "":
		return "", errors.New("--gcs-credentials-file is for a gs:// MANIFEST")
	}
	return "", nil
}

// produce is the import's importer.Produce.
func (im *job) produce(ctx context.Context, out importer.Output, scratch string) ([]dataset.Part, dataset.Meta, error) {
	parts, err := im.convert(ctx, out, scratch)
	if err != nil {
		return nil, dataset.Meta{}, err
	}
	meta, err := im.meta(parts)
	return parts, meta, err
}

// convert puts the report's rows in order as the dataset's parts.
func (im *job) convert(ctx context.Context, out importer.Output, scratch string) ([]dataset.Part, error) {
	start := time.Now()
	inv, rep, n := im.inv, im.rep, &im.rep.Counts
	from, err := importer.NewFetcher(im.root, im.bucket, inv.shards, filepath.Join(scratch, "copies"))
	if err != nil {
		return nil, err
	}
	defer rep.Timings.Convert(start, from)
	files := sorted.Files[Object]{Files: inv.shards, From: from, Workers: im.opt.Workers, Log: im.opt.Log, DuckDB: im.opt.DuckDB, Scratch: scratch}
	if n.RowsRead, err = files.ReadFooters(ctx, "name"); err != nil {
		return nil, err
	}
	files.Bytes = importer.TotalBytes(inv.shards)
	rep.InputBytes = files.Bytes
	if n.RowsRead != inv.rows {
		return nil, fmt.Errorf("manifest %s: recordsProcessed is %d, the report's files have %d rows", inv.manifest, inv.rows, n.RowsRead)
	}
	im.schema, rep.ExtraColumns = gcsobject.NewSchema(false, inv.fields)
	enc := &sorted.Encoder[Object]{Out: out, Schema: im.schema, PartSize: im.opt.PartSize, Order: gcsobject.Checked}
	rows := gcsobject.Reader{Bucket: inv.bucket, Fields: inv.fields, Prefix: im.opt.Prefix}
	var parts []dataset.Part
	parts, n.RowsEmitted, n.NoncurrentSkipped, err = rows.Convert(ctx, enc, cmp.Or(im.opt.mode, sorted.ModeAuto), files, im.source, &rep.Conversion)
	if err != nil {
		return nil, err
	}
	if im.opt.Prefix == "" && n.RowsEmitted+n.NoncurrentSkipped != n.RowsRead {
		return nil, &dataset.InvariantError{Reason: fmt.Sprintf("%d rows in the report, %d noncurrent, %d to import", n.RowsRead, n.NoncurrentSkipped, n.RowsEmitted)}
	}
	return parts, nil
}

// meta is the manifest's description of the dataset: the bucket (or the
// prefix it holds) as the source, its origin, and the report's snapshot.
func (im *job) meta(parts []dataset.Part) (dataset.Meta, error) {
	inv, rep := im.inv, im.rep
	m, err := importer.Meta(dataset.Source{Kind: "gcs", URI: scheme + inv.bucket, Container: inv.bucket}, im.opt.Prefix, im.schema.Info, parts, struct {
		Kind         string `json:"kind"`
		Manifest     string `json:"manifest"`
		SnapshotTime string `json:"snapshot_time"`
		Files        int    `json:"source_files"`
	}{Name, inv.manifest, rep.SnapshotTime, rep.Files})
	m.Coverage.Consistency = reader.ConsistencyEventual
	m.SourceTime = &dataset.SourceTime{Basis: reader.SourceTimeReport, At: jsontime.Of(inv.taken)}
	return m, err
}

// source is the report as the range path sorts it: --prefix's rows, as the
// shards have them, with the name, which a null must not take from the sort,
// as key. They are checked as the shards' are (gcsobject.Reader).
func (im *job) source(paths []string) (sorted.Source[Object], error) {
	exprs, columns := []string{"coalesce(name, '') AS key", "bucket"}, []string{"bucket"}
	for _, f := range im.inv.fields {
		columns = append(columns, f.Name)
		if f.Name != "name" {
			exprs = append(exprs, importer.Ident(f.Name))
		}
	}
	sel := "SELECT " + strings.Join(exprs, ", ") + " FROM " + importer.ReadParquet(paths)
	if p := im.opt.Prefix; p != "" {
		sel += " WHERE coalesce(name, '') = '' OR " + importer.UnderPrefix("name", p)
	}
	return sorted.Source[Object]{Select: sel, Columns: columns}, nil
}
