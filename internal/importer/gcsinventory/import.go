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
// (sorted.Encoder.Convert). A row
// with a timeDeleted is a noncurrent generation and is left out; no report
// with one has been seen, so whether a report has them all is not known,
// and a dataset of every generation is not offered.
package gcsinventory

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"runtime"
	"strings"
	"time"

	"github.com/varveio/swath/internal/dataset"
	"github.com/varveio/swath/internal/importer"
	"github.com/varveio/swath/internal/importer/gcsobject"
	"github.com/varveio/swath/internal/importer/sorted"
	"github.com/varveio/swath/internal/jsontime"
	"github.com/varveio/swath/internal/parquetout"
	"github.com/varveio/swath/internal/registry"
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
	DuckDB *importer.DuckDBInfo `json:"duckdb,omitempty"`
	Output string               `json:"output"`
	importer.Published
	Timings importer.Timings `json:"timings"`
}

// Counts account for the report's rows.
type Counts struct {
	RowsRead          int64 `json:"rows_read"`          // the report's, --prefix aside: as many as its manifest says
	NoncurrentSkipped int64 `json:"noncurrent_skipped"` // of --prefix's names, as rows_emitted
	RowsEmitted       int64 `json:"rows_emitted"`
}

// job is one import's state.
type job struct {
	opt     Options
	rep     *Report
	inv     *inventory
	root    string        // gs://BUCKET, a gs:// Source's
	bucket  *remote.Store // at root; nil: a local Source
	workers int
}

// Run imports opt.Source into opt.Out. The report accounts as far as the
// import got, also when it fails.
func Run(ctx context.Context, opt Options) (*Report, error) {
	start := time.Now()
	rep := &Report{Source: registry.RedactPlace(opt.Source), Output: registry.RedactPlace(opt.Out), SchemaID: string(reader.GCSObjectsV1),
		ExtraColumns: []string{}, Dropped: []string{}, Timings: importer.Timings{StartedAt: jsontime.Of(start)}}
	defer func() { rep.Timings.WallMs = time.Since(start).Milliseconds() }()
	bucket, err := opt.check()
	if err != nil {
		return rep, importer.UsageError{Err: err}
	}
	dest := opt.Destination
	if err := dest.Preflight(ctx, rep.SchemaID); err != nil {
		return rep, err
	}
	im := &job{opt: opt, rep: rep, workers: cmp.Or(opt.Workers, runtime.GOMAXPROCS(0))}
	if bucket != "" {
		im.root = scheme + bucket
		if im.bucket, err = remote.OpenWith(ctx, im.root, remote.Options{CredentialsFile: opt.CredentialsFile}); err != nil {
			return rep, err
		}
		defer im.bucket.Close()
	}
	if im.inv, err = load(ctx, opt.Source, im.root, im.bucket); err != nil {
		return rep, err
	}
	rep.Bucket, rep.SnapshotTime = im.inv.bucket, im.inv.taken.Format(time.RFC3339Nano)
	rep.Files, rep.Dropped = len(im.inv.shards), im.inv.dropped
	dest.Uploads = min(8, im.workers)
	pub, err := importer.Publish(ctx, dest, rep.SchemaID, im.produce)
	if err != nil {
		return rep, err
	}
	rep.Published, rep.Timings.PublishMs = pub, pub.PublishMs
	return rep, nil
}

// check refuses options no import can run with, before anything is read; it
// returns a gs:// Source's bucket, "" for a local one.
func (opt *Options) check() (bucket string, err error) {
	switch {
	case opt.Workers < 0, opt.PartSize < 0:
		return "", errors.New("--workers and --part-size cannot be negative")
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
func (im *job) produce(ctx context.Context, work, scratch string) ([]dataset.Part, dataset.Meta, error) {
	inv, rep := im.inv, im.rep
	if im.bucket != nil {
		t := time.Now()
		if im.opt.Log != nil {
			im.opt.Log(fmt.Sprintf("staging %d files from %s", len(inv.shards), im.root))
		}
		err := importer.Stage(ctx, im.root, im.bucket, inv.shards, filepath.Join(scratch, "staged"), min(16, max(4, im.workers)))
		rep.Timings.StageMs = time.Since(t).Milliseconds()
		if err != nil {
			return nil, dataset.Meta{}, err
		}
	}
	for _, f := range inv.shards {
		rep.InputBytes += f.Size
	}
	t := time.Now()
	defer func() { rep.Timings.ConvertMs = time.Since(t).Milliseconds() }()
	footers, err := im.footers()
	if err != nil {
		return nil, dataset.Meta{}, err
	}
	sch, extra := gcsobject.NewSchema(false, inv.fields)
	rep.ExtraColumns = extra
	enc := &sorted.Encoder[Object]{Work: work, Schema: sch, PartSize: cmp.Or(im.opt.PartSize, parquetout.DefaultPartSize), Order: gcsobject.Checked}
	counts := make([]*tally, len(inv.shards)) // of each shard's last reading
	files := sorted.Files[Object]{
		Open: func(_ context.Context, i int) (sorted.Input[Object], error) {
			counts[i] = &tally{}
			return im.open(inv.shards[i].Path, "name", counts[i])
		},
		Span:    func(i int) (lo, hi string, ok bool) { return footers[i].Min, footers[i].Max, footers[i].Known },
		Workers: im.workers,
		Log:     im.opt.Log,
	}
	for _, f := range inv.shards {
		files.Names = append(files.Names, f.Key)
	}
	runs, err := enc.Convert(ctx, cmp.Or(im.opt.mode, sorted.ModeAuto), files, func(ctx context.Context) (sorted.Source[Object], error) {
		counts = []*tally{{}} // of the rows sorted, in place of the shards'
		return im.source(ctx, scratch, counts[0])
	}, &rep.Conversion)
	if err != nil {
		return nil, dataset.Meta{}, err
	}
	parts, err := sorted.Place(runs)
	if err != nil {
		return nil, dataset.Meta{}, err
	}
	if err := im.account(counts, parts); err != nil {
		return nil, dataset.Meta{}, err
	}
	m, err := importer.Meta(dataset.Source{Kind: "gcs", URI: scheme + inv.bucket, Container: inv.bucket}, im.opt.Prefix, sch.Info, parts, struct {
		Kind         string `json:"kind"`
		Manifest     string `json:"manifest"`
		SnapshotTime string `json:"snapshot_time"`
		Files        int    `json:"source_files"`
	}{Name, inv.manifest, rep.SnapshotTime, rep.Files})
	m.Coverage.Consistency = reader.ConsistencyEventual
	m.SourceTime = &dataset.SourceTime{Basis: reader.SourceTimeReport, At: jsontime.Of(inv.taken)}
	return parts, m, err
}

// footers reads the shards' footers, refusing a report without as many rows
// as its manifest says.
func (im *job) footers() ([]sorted.Footer, error) {
	out := make([]sorted.Footer, len(im.inv.shards))
	n := &im.rep.Counts.RowsRead
	for i, f := range im.inv.shards {
		var err error
		if out[i], err = sorted.ReadFooter(f.Path, "name"); err != nil {
			return nil, err
		}
		*n += out[i].Rows
	}
	if *n != im.inv.rows {
		return nil, fmt.Errorf("manifest %s: recordsProcessed is %d, the report's files have %d rows", im.inv.manifest, im.inv.rows, *n)
	}
	return out, nil
}

// account reports the rows counted as they were read, which must be the
// dataset's and, without a prefix, all the report's.
func (im *job) account(counts []*tally, parts []dataset.Part) error {
	c := &im.rep.Counts
	for _, t := range counts {
		c.RowsEmitted += t.kept.Load()
		c.NoncurrentSkipped += t.noncurrent.Load()
	}
	var written int64
	for _, p := range parts {
		written += p.Rows
	}
	if written != c.RowsEmitted || im.opt.Prefix == "" && c.RowsEmitted+c.NoncurrentSkipped != c.RowsRead {
		return &dataset.InvariantError{Reason: fmt.Sprintf("%d rows in the report, %d noncurrent, %d to import, %d written", c.RowsRead, c.NoncurrentSkipped, c.RowsEmitted, written)}
	}
	return nil
}

// source is the report as the range path sorts it: --prefix's rows, as the
// shards have them, with the name, which a null must not take from the sort,
// as key. open checks them.
func (im *job) source(ctx context.Context, scratch string, n *tally) (src sorted.Source[Object], err error) {
	d, err := importer.FindDuckDB(ctx, im.opt.DuckDB)
	if err != nil {
		return src, err
	}
	d.Temp = filepath.Join(scratch, "duckdb")
	im.rep.DuckDB = &importer.DuckDBInfo{Path: d.Path, Version: d.Version}
	exprs, paths := []string{"coalesce(name, '') AS key", "bucket"}, make([]string, len(im.inv.shards))
	for _, f := range im.inv.fields {
		if f.Name != "name" {
			exprs = append(exprs, importer.Ident(f.Name))
		}
	}
	for i, f := range im.inv.shards {
		paths[i] = f.Path
		// duckdb casts a shard's columns to the first's types: each is
		// checked as it is.
		rd, err := im.open(f.Path, "name", &tally{})
		if err != nil {
			return src, err
		}
		_ = rd.Close()
	}
	// DuckDB would read a column, bucket among them, from a NAME=VALUE
	// directory on a file's path.
	sel := "SELECT " + strings.Join(exprs, ", ") + " FROM read_parquet(" + importer.List(paths) + ", hive_partitioning=false)"
	if p := im.opt.Prefix; p != "" {
		sel += " WHERE coalesce(name, '') = '' OR " + importer.UnderPrefix("name", p)
	}
	return sorted.Source[Object]{
		Duck:    d,
		Select:  sel,
		Bytes:   im.rep.InputBytes,
		Open:    func(path string) (sorted.File[Object], error) { return im.open(path, "key", n) },
		Workers: im.workers,
		Scratch: scratch,
	}, nil
}
