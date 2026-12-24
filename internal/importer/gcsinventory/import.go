// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

// Package gcsinventory converts a Google Cloud Storage inventory report (a
// manifest and the Parquet files, its shards, that Storage Insights writes
// for a report configuration) into a Swath dataset of the bucket's live
// objects (swath/gcs-objects/v1), as a GCS listing writes them, with the
// report's own fields as extra columns.
//
// Each shard is sorted by name, but each has names of the whole bucket, so
// the rows are sorted by the range path (sorted.Encoder.ByRange). A row
// with a timeDeleted is a noncurrent generation and is left out; no report
// with one has been seen, so whether a report has them all is not known,
// and a dataset of every generation is not offered.
package gcsinventory

import (
	"bytes"
	"cmp"
	"context"
	"encoding/csv"
	"errors"
	"fmt"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/parquet-go/parquet-go"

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
	DuckDB          string // the duckdb command (default "duckdb" on PATH)
}

// Report is an import's account, the --report file. Places are redacted
// (registry.RedactPlace).
type Report struct {
	Source       string               `json:"source"`
	Bucket       string               `json:"bucket"`
	SnapshotTime string               `json:"snapshot_time,omitempty"` // RFC 3339, UTC
	Files        int                  `json:"files"`
	InputBytes   int64                `json:"input_bytes"`
	SchemaID     string               `json:"schema_id"`
	ExtraColumns []string             `json:"extra_columns"`
	Dropped      []string             `json:"dropped_columns"`
	Counts       Counts               `json:"counts"`
	Range        *sorted.RangeStats   `json:"range,omitempty"`
	DuckDB       *importer.DuckDBInfo `json:"duckdb,omitempty"`
	Output       string               `json:"output"`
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
	duck    *importer.Duck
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
	if im.duck, err = importer.FindDuckDB(ctx, opt.DuckDB); err != nil {
		return rep, err
	}
	rep.DuckDB = &importer.DuckDBInfo{Path: im.duck.Path, Version: im.duck.Version}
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
	im.duck.Temp = filepath.Join(scratch, "duckdb")
	t := time.Now()
	defer func() { rep.Timings.ConvertMs = time.Since(t).Milliseconds() }()
	want, err := im.survey(ctx)
	if err != nil {
		return nil, dataset.Meta{}, err
	}
	sch, extra := gcsobject.NewSchema(false, inv.fields)
	rep.ExtraColumns = extra
	enc := &sorted.Encoder[Object]{Work: work, Schema: sch, PartSize: cmp.Or(im.opt.PartSize, parquetout.DefaultPartSize), Order: gcsobject.Checked}
	runs, st, err := enc.ByRange(ctx, sorted.Source[Object]{
		Duck:    im.duck,
		Select:  selectSQL(inv, im.opt.Prefix),
		Bytes:   rep.InputBytes,
		Open:    openStaged,
		Workers: im.workers,
		Scratch: scratch,
	})
	rep.Range = st
	if err != nil {
		return nil, dataset.Meta{}, err
	}
	if rep.Counts.RowsEmitted = st.RowsRead; st.RowsRead != want {
		return nil, dataset.Meta{}, &dataset.InvariantError{Reason: fmt.Sprintf("%d rows to import, %d sorted", want, st.RowsRead)}
	}
	parts, err := sorted.Place(runs)
	if err != nil {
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

// survey counts the report's rows, refusing a report without as many as its
// manifest says, and returns how many are to be imported.
func (im *job) survey(ctx context.Context) (int64, error) {
	under := underPrefix(im.opt.Prefix)
	out, err := im.duck.Run(ctx, importer.Session{Threads: im.workers, Memory: sorted.DuckBudget}, "SELECT count(*) AS n, "+
		"count(*) FILTER (WHERE "+under+" AND timeDeleted IS NOT NULL) AS noncurrent, "+
		"count(*) FILTER (WHERE "+under+" AND timeDeleted IS NULL) AS live FROM "+from(im.inv)+";\n")
	if err != nil {
		return 0, err
	}
	var n [3]int64
	cr := csv.NewReader(bytes.NewReader(out))
	cr.FieldsPerRecord = len(n)
	recs, err := cr.ReadAll()
	if err != nil || len(recs) != 2 { // the header, and the counts
		return 0, fmt.Errorf("%w: the survey printed %q", importer.ErrDuckDB, out)
	}
	for i := range n {
		if n[i], err = strconv.ParseInt(recs[1][i], 10, 64); err != nil {
			return 0, fmt.Errorf("%w: the survey: %w", importer.ErrDuckDB, err)
		}
	}
	im.rep.Counts.RowsRead, im.rep.Counts.NoncurrentSkipped = n[0], n[1]
	if n[0] != im.inv.rows {
		return 0, fmt.Errorf("manifest %s: recordsProcessed is %d, the report's files have %d rows", im.inv.manifest, im.inv.rows, n[0])
	}
	return n[2], nil
}

// from is the FROM item of the report's rows. DuckDB would read a column,
// bucket among them, from a NAME=VALUE directory on a file's path.
func from(inv *inventory) string {
	paths := make([]string, len(inv.shards))
	for i, f := range inv.shards {
		paths[i] = f.Path
	}
	return "read_parquet(" + importer.List(paths) + ", hive_partitioning=false)"
}

// underPrefix is the condition of the rows imported; one without a name is
// kept, to be refused.
func underPrefix(prefix string) string {
	if prefix == "" {
		return "true"
	}
	return "(name IS NULL OR " + importer.UnderPrefix("name", prefix) + ")"
}

// selectSQL is the SELECT the range path sorts: the live objects, each of
// the report's fields under its own name, the name as key, a time as
// microseconds. A row of another bucket is refused.
func selectSQL(inv *inventory, prefix string) string {
	var exprs []string
	for _, f := range inv.fields {
		e, as := importer.Ident(f.Name), f.Name
		switch {
		case f.Name == gcsobject.TimeDeleted: // null
			continue
		case f.Name == "name": // openStaged refuses an empty key
			e, as = "CASE WHEN bucket = "+importer.Quote(inv.bucket)+" THEN coalesce(name, '') ELSE "+
				importer.Refuse("'object ' || left(coalesce(name, ''), 64) || ': of bucket ' || coalesce(bucket, 'null')")+" END", "key"
		case f.Time:
			e = "epoch_us(" + e + ")"
		case f.Int != nil:
			e = "CAST(" + e + " AS BIGINT)"
		}
		if as != "key" && slices.Contains(needed, f.Name) {
			e = "coalesce(" + e + ", " + importer.Refuse("'object ' || left(name, 64) || "+importer.Quote(": no "+f.Name)) + ")"
		}
		exprs = append(exprs, e+" AS "+importer.Ident(as))
	}
	return "SELECT " + strings.Join(exprs, ", ") + " FROM " + from(inv) + " WHERE timeDeleted IS NULL AND " + underPrefix(prefix)
}

// openStaged reads a file duckdb sorted (selectSQL's columns).
func openStaged(path string) (sorted.File[Object], error) {
	return sorted.OpenStaged(path, func(column string) sorted.Setter[Row] {
		if column == "key" {
			column = "name"
		}
		f := gcsobject.Fields[slices.IndexFunc(gcsobject.Fields, func(f gcsobject.Field) bool { return f.Name == column })]
		return func(r *Row, v parquet.Value, ar *sorted.Arena) {
			switch {
			case f.Text != nil:
				f.Text(r, ar.Str(v.ByteArray()))
			case f.Int != nil:
				f.Int(r, v.Int64())
			default:
				f.Flag(r, v.Boolean())
			}
		}
	}, checkRow)
}

// checkRow refuses a row no object can have.
func checkRow(r *Row) (Row, error) {
	if r.Data.Size < 0 {
		return Row{}, fmt.Errorf("%w: object %.64q: size %d", importer.ErrMalformed, r.Key, r.Data.Size)
	}
	return *r, importer.CheckKey(r.Key)
}
