// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

// Package gcsinsights converts a bucket's rows of a Google Cloud Storage
// Insights dataset (a BigQuery dataset Storage Intelligence keeps of
// buckets) into a Swath dataset: the live objects (swath/gcs-objects/v1) or
// every generation (swath/gcs-generations/v1), as a GCS listing writes
// them, with the dataset's own fields as extra columns.
//
// BigQuery sorts: its order of a STRING is that of its UTF-8 bytes, a
// dataset's key order. The rows are streamed from the query's result into
// the dataset's parts, their order checked and never repaired. A query is
// billed by the bytes of the columns it reads, so the import names each
// column it needs, and caps what it may be billed.
package gcsinsights

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"runtime"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/varveio/swath/internal/dataset"
	"github.com/varveio/swath/internal/importer"
	"github.com/varveio/swath/internal/importer/sorted"
	"github.com/varveio/swath/internal/inventory"
	"github.com/varveio/swath/internal/jsontime"
	"github.com/varveio/swath/internal/parquetout"
	"github.com/varveio/swath/internal/registry"
	"github.com/varveio/swath/internal/schema"
	"github.com/varveio/swath/internal/source"
	"github.com/varveio/swath/internal/source/objhttp"
	"github.com/varveio/swath/internal/textout"
)

// DefaultMaxBytesBilled is --max-bytes-billed's default.
const DefaultMaxBytesBilled = 20 << 30

// Options configure an import: the shared ones (importer.Common) and the
// kind's own.
type Options struct {
	importer.Common
	Source          string // bq://PROJECT.DATASET
	Bucket          string
	AllVersions     bool
	BillingProject  string // "": the dataset's
	Location        string // "": BigQuery finds it
	MaxBytesBilled  int64  // of all the import's queries; 0: DefaultMaxBytesBilled
	CredentialsFile string // "": Application Default Credentials
	Endpoint        string // "": DefaultEndpoint

	retry objhttp.Retry // zero values take the defaults; tests shorten the waits
}

func (opt *Options) endpoint() string {
	return strings.TrimSuffix(cmp.Or(opt.Endpoint, DefaultEndpoint), "/") + "/"
}

// DatasetID names the Storage Insights dataset.
type DatasetID struct {
	Project string `json:"project"`
	Dataset string `json:"dataset"`
	View    string `json:"view"`
}

// Report is an import's account, the --report file. Places are redacted
// (registry.RedactPlace).
type Report struct {
	Source         string           `json:"source"`
	Bucket         string           `json:"bucket"`
	Dataset        DatasetID        `json:"dataset"`
	SnapshotTime   string           `json:"snapshot_time,omitempty"` // RFC 3339, UTC
	SchemaID       string           `json:"schema_id"`
	ExtraColumns   []string         `json:"extra_columns"`
	Dropped        []string         `json:"dropped_columns"` // never read
	BillingProject string           `json:"billing_project"`
	JobID          string           `json:"job_id,omitempty"` // of the query of the rows; absent when no row was asked for
	MaxBytesBilled int64            `json:"max_bytes_billed"`
	BytesProcessed int64            `json:"bytes_processed"` // of all the queries, as bytes_billed
	BytesBilled    int64            `json:"bytes_billed"`
	Queries        []*QueryReport   `json:"queries"`
	Attempts       int64            `json:"attempts"` // requests sent to BigQuery
	Retries        int64            `json:"retries"`
	Counts         Counts           `json:"counts"`
	Output         string           `json:"output"`
	Replaced       bool             `json:"replaced,omitempty"`
	Rows           int64            `json:"rows"`
	Parts          int              `json:"parts"`
	ParquetBytes   int64            `json:"parquet_bytes"`
	ObjectBytes    *int64           `json:"committed_object_bytes,omitempty"`
	Cuts           string           `json:"cuts_file"` // written, or why not
	Timings        importer.Timings `json:"timings"`   // stage_ms: until the first page of the rows
}

// Counts account for the bucket's rows in the snapshot. The skipped rows
// are counted, and left out, by BigQuery: they are never read. The rows
// read are those the survey counted, or the import fails.
type Counts struct {
	BucketRows         int64 `json:"bucket_rows"` // of every kind, --prefix aside
	RowsRead           int64 `json:"rows_read"`
	NoncurrentSkipped  int64 `json:"noncurrent_skipped"` // of --prefix's names, as the ones below
	SoftDeletedSkipped int64 `json:"soft_deleted_skipped"`
	RowsEmitted        int64 `json:"rows_emitted"`
}

// job is one import's state.
type job struct {
	opt     Options
	rep     *Report
	bq      *bq
	schema  *schema.Schema[Object]
	workers int
	started time.Time
	// Set before the output is made: the rows to import, and the finished
	// query of them, nil when there are none.
	want int64
	rows *result
}

// Run imports opt.Bucket's rows of opt.Source into opt.Out. The report
// accounts as far as the import got, also when it fails.
func Run(ctx context.Context, opt Options) (*Report, error) {
	start := time.Now()
	opt.MaxBytesBilled = cmp.Or(opt.MaxBytesBilled, DefaultMaxBytesBilled)
	im := &job{opt: opt, started: start, workers: opt.Workers, schema: objectsSchema}
	if opt.AllVersions {
		im.schema = generationsSchema
	}
	if im.workers == 0 {
		im.workers = runtime.GOMAXPROCS(0)
	}
	rep := &Report{Source: registry.RedactPlace(opt.Source), Bucket: opt.Bucket, Output: registry.RedactPlace(opt.Out),
		SchemaID: im.schema.ID, ExtraColumns: []string{}, Dropped: dropped, MaxBytesBilled: opt.MaxBytesBilled, Queries: []*QueryReport{},
		Timings: importer.Timings{StartedAt: jsontime.Of(start)}}
	im.rep = rep
	for _, c := range extraColumns {
		rep.ExtraColumns = append(rep.ExtraColumns, c.Name)
	}
	defer func() { rep.Timings.WallMs = time.Since(start).Milliseconds() }()
	id, err := opt.check()
	if err != nil {
		return rep, importer.UsageError{Err: err}
	}
	rep.Dataset, rep.BillingProject = id, cmp.Or(opt.BillingProject, id.Project)
	if im.bq, err = openBQ(ctx, &opt, rep.BillingProject); err != nil {
		return rep, err
	}
	defer func() {
		n := im.bq.tally.Load()
		rep.Attempts, rep.Retries = n.Attempts, n.Retries
	}()
	dest := opt.Destination
	dest.Uploads = min(8, im.workers)
	// A destination that cannot be written is refused before anything is
	// billed, and what BigQuery refuses is before Publish makes the output:
	// only the pages of a finished query are read inside.
	if err := usable(ctx, dest, im.schema.ID); err != nil {
		return rep, err
	}
	if err := im.ask(ctx); err != nil {
		return rep, err
	}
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

// usable applies the refusals of a destination that importer.Publish makes
// on what is already there, which Check does not look at, without changing
// anything. Publish makes them again.
func usable(ctx context.Context, d importer.Destination, schemaID string) error {
	if err := d.Check(); err != nil {
		return err
	}
	if d.Remote == nil {
		if d.Overwrite && dataset.InstallPending(d.Out) {
			return nil // Publish finishes that installation first
		}
		if _, err := dataset.Usable(d.Out, "", schemaID, d.Overwrite); err != nil {
			return fmt.Errorf("-o: %w", err)
		}
		return nil
	}
	rem, _, closeFn, err := inventory.OpenRemote(ctx, d.Remote)
	if err != nil {
		return fmt.Errorf("-o %s: %w", registry.RedactPlace(d.Out), err)
	}
	defer closeFn()
	switch state, _, _, err := dataset.ResolveManifest(ctx, rem, nil); {
	case err != nil:
		return fmt.Errorf("destination: %w", err)
	case state != dataset.ManifestAbsent:
		return fmt.Errorf("-o %s: the destination already holds a dataset (manifest.json); write to another prefix", rem.URI())
	}
	return nil
}

const scheme = "bq://"

var (
	// projectName is a project ID, a domain-scoped one (example.com:logs)
	// included; datasetName a BigQuery dataset's. Neither needs an escape
	// in a quoted SQL name or a URL's path.
	projectName = regexp.MustCompile(`^([a-z0-9.-]+:)?[a-z][a-z0-9-]*[a-z0-9]$`)
	datasetName = regexp.MustCompile(`^[A-Za-z0-9_]+$`)
	bucketName  = regexp.MustCompile(`^[a-z0-9][a-z0-9._-]*[a-z0-9]$`)
	location    = regexp.MustCompile(`^[A-Za-z0-9-]+$`)
)

// parseSource is the dataset bq://PROJECT.DATASET names.
func parseSource(src string) (DatasetID, error) {
	rest, ok := strings.CutPrefix(src, scheme)
	i := strings.LastIndexByte(rest, '.')
	if !ok || i < 0 || !projectName.MatchString(rest[:i]) || !datasetName.MatchString(rest[i+1:]) {
		return DatasetID{}, fmt.Errorf("SOURCE %s: want bq://PROJECT.DATASET, the linked BigQuery dataset", registry.RedactPlace(src))
	}
	return DatasetID{Project: rest[:i], Dataset: rest[i+1:], View: objectsView}, nil
}

// check refuses options no import can run with, before anything is read.
func (opt *Options) check() (DatasetID, error) {
	id, err := parseSource(opt.Source)
	switch {
	case err != nil:
		return id, err
	case opt.Bucket == "":
		return id, errors.New("--bucket NAME is required: the dataset can cover many buckets, a Swath dataset holds one")
	case !bucketName.MatchString(opt.Bucket):
		return id, fmt.Errorf("--bucket %q: want a bucket's name alone (logs); --prefix keeps the names under a prefix", registry.RedactPlace(opt.Bucket))
	case opt.BillingProject != "" && !projectName.MatchString(opt.BillingProject):
		return id, fmt.Errorf("--billing-project %q: want a project ID", opt.BillingProject)
	case opt.Location != "" && !location.MatchString(opt.Location):
		return id, fmt.Errorf("--location %q: want a BigQuery location, such as US or europe-west1", opt.Location)
	case !utf8.ValidString(opt.Prefix):
		return id, errors.New("--prefix: not UTF-8, as every object name is")
	case opt.Workers < 0, opt.PartSize < 0, opt.MaxBytesBilled < 0:
		return id, errors.New("--workers, --part-size and --max-bytes-billed cannot be negative")
	}
	if opt.Endpoint != "" {
		if _, err := objhttp.ParseEndpoint(opt.Endpoint, "http(s)://host[:port]/bigquery/v2/"); err != nil {
			return id, fmt.Errorf("--endpoint-url: %w", err)
		}
	}
	return id, nil
}

func (im *job) log(format string, a ...any) {
	if im.opt.Log != nil {
		im.opt.Log(fmt.Sprintf(format, a...))
	}
}

// ask runs the queries: the survey, and unless it found no row to import,
// the query of the rows, waited for.
func (im *job) ask(ctx context.Context) error {
	s, err := im.survey(ctx)
	if err != nil {
		return err
	}
	n := &im.rep.Counts
	n.BucketRows, n.SoftDeletedSkipped = s.bucketRows, s.softDeleted
	im.want = s.live
	if im.opt.AllVersions {
		im.want += s.noncurrent
	} else {
		n.NoncurrentSkipped = s.noncurrent
	}
	im.rep.SnapshotTime = s.snapshot.Format(time.RFC3339Nano)
	im.log("reading %d rows of bucket %s from its snapshot of %s", im.want, im.opt.Bucket, im.rep.SnapshotTime)
	if im.want == 0 { // an empty dataset, at no more cost
		return nil
	}
	cols := selected(im.opt.AllVersions)
	res, err := im.query(ctx, "objects", objectsSQL(im.rep.Dataset, im.opt.Bucket, im.opt.Prefix, s.snapshot, im.opt.AllVersions, cols), names(cols))
	im.rep.Timings.StageMs = time.Since(im.started).Milliseconds()
	if err != nil {
		return err
	}
	im.rep.JobID = res.rep.JobID
	if res.total != im.want {
		// A newer snapshot replaced the one surveyed, most likely.
		return fmt.Errorf("the snapshot of %s has %d rows of bucket %s to read, and had %d a moment before: the dataset changed under the import; run it again", im.rep.SnapshotTime, res.total, im.opt.Bucket, im.want)
	}
	im.log("job %s sorted the rows, %s billed", res.rep.JobID, textout.Size(im.rep.BytesBilled))
	im.rows = res
	return nil
}

// produce is the import's importer.Produce, of the rows asked for.
func (im *job) produce(ctx context.Context, work, _ string) ([]dataset.Part, dataset.Meta, error) {
	var parts []dataset.Part
	if im.rows != nil {
		var err error
		if parts, err = im.convert(ctx, work); err != nil {
			return nil, dataset.Meta{}, err
		}
	}
	meta, err := im.meta(parts)
	return parts, meta, err
}

// convert streams the query's rows into parts.
func (im *job) convert(ctx context.Context, work string) ([]dataset.Part, error) {
	res := im.rows
	t := time.Now()
	n := &im.rep.Counts
	defer func() {
		im.rep.Timings.ConvertMs = time.Since(t).Milliseconds()
		n.RowsRead = res.rep.RowsRead
	}()
	enc := &sorted.Encoder[Object]{Work: work, Schema: im.schema, PartSize: cmp.Or(im.opt.PartSize, parquetout.DefaultPartSize),
		Order: func(emit func([]Row) error) sorted.Order[Object] {
			c := &checker{emit: emit, n: &n.RowsEmitted}
			return sorted.Order[Object]{Add: c.add, Flush: c.flush}
		}}
	run, err := enc.Encode(ctx, &pages{ctx: ctx, res: res, cols: selected(im.opt.AllVersions), bucket: im.opt.Bucket}, im.workers)
	if err != nil {
		return nil, err
	}
	if n.RowsEmitted != im.want {
		return nil, &dataset.InvariantError{Reason: fmt.Sprintf("%d rows of the snapshot, %d emitted", im.want, n.RowsEmitted)}
	}
	return sorted.Place([]*sorted.Run{run})
}

// meta is the manifest's description of the dataset: the bucket (or the
// prefix it holds) as the source, as a GCS listing records it, complete for
// its scope, without listing times (no listing made it), and its origin.
func (im *job) meta(parts []dataset.Part) (dataset.Meta, error) {
	origin, err := json.Marshal(struct {
		Kind string `json:"kind"`
		DatasetID
		SnapshotTime string `json:"snapshot_time"`
		JobID        string `json:"job_id,omitempty"`
		BytesBilled  int64  `json:"bytes_billed"`
	}{Name, im.rep.Dataset, im.rep.SnapshotTime, im.rep.JobID, im.rep.BytesBilled})
	if err != nil {
		return dataset.Meta{}, err
	}
	m := dataset.Meta{SchemaID: im.schema.ID, Groups: im.schema.Groups,
		Source:               dataset.Source{Kind: "gcs", URI: "gs://" + im.opt.Bucket, Container: im.opt.Bucket},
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
