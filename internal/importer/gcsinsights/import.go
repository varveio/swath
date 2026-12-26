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
// the dataset's parts, their order checked and never repaired, or, with
// Options.Staging, converted from the files BigQuery exports it to, as an
// inventory report's are. A query is billed by the bytes of the columns it
// reads, so the import names each column it needs, and caps what it may be
// billed.
package gcsinsights

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"regexp"
	"strings"
	"time"

	"github.com/varveio/swath/internal/dataset"
	"github.com/varveio/swath/internal/importer"
	"github.com/varveio/swath/internal/importer/gcsobject"
	"github.com/varveio/swath/internal/importer/sorted"
	"github.com/varveio/swath/internal/jsontime"
	"github.com/varveio/swath/internal/registry"
	"github.com/varveio/swath/internal/schema"
	"github.com/varveio/swath/internal/source/objhttp"
	"github.com/varveio/swath/internal/textout"
	"github.com/varveio/swath/reader"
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
	Staging         string // gs://BUCKET[/PREFIX] to export the rows under; "": they are read from the query's result
	DuckDB          string // the duckdb command (default "duckdb" on PATH), of an export sorted by range

	storage  string        // an emulator's URL, for Staging, "": Google; tests give one
	retry    objhttp.Retry // zero values take the defaults; tests shorten the waits
	pageRows int64         // 0 takes the default; tests shorten the pages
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
	Source         string         `json:"source"`
	Bucket         string         `json:"bucket"`
	Dataset        DatasetID      `json:"dataset"`
	SnapshotTime   string         `json:"snapshot_time,omitempty"` // RFC 3339, UTC
	SchemaID       string         `json:"schema_id"`
	ExtraColumns   []string       `json:"extra_columns"`
	Dropped        []string       `json:"dropped_columns"` // never read
	BillingProject string         `json:"billing_project"`
	JobID          string         `json:"job_id,omitempty"` // of the query of the rows; absent when no row was asked for
	MaxBytesBilled int64          `json:"max_bytes_billed"`
	BytesProcessed int64          `json:"bytes_processed"` // of all the queries, as bytes_billed
	BytesBilled    int64          `json:"bytes_billed"`
	Queries        []*QueryReport `json:"queries"`
	Attempts       int64          `json:"attempts"` // requests sent to BigQuery
	Retries        int64          `json:"retries"`
	QuotaThrottles int64          `json:"quota_throttles"` // attempts refused for the project's quota on reading results, retried (after quotaWait) or not
	Counts         Counts         `json:"counts"`
	// Staging is where the rows were exported to, and StagingLeft that files
	// there could not be deleted, or may yet be written.
	Staging            string `json:"staging,omitempty"`
	StagingLeft        bool   `json:"staging_left,omitempty"`
	Files              int    `json:"files,omitempty"` // exported, as input_bytes
	InputBytes         int64  `json:"input_bytes,omitempty"`
	*sorted.Conversion        // of the export's files
	importer.Result           // its stage_ms: until the rows were sorted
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
	staging *staging // nil: the rows are read from the query's result
	// Set before the output is made: the snapshot's time, how many rows to
	// import, and the finished query of them, nil when there are none.
	snapshot time.Time
	want     int64
	rows     *result
}

// Run imports opt.Bucket's rows of opt.Source into opt.Out. The report
// accounts as far as the import got, also when it fails.
func Run(ctx context.Context, opt Options) (_ *Report, err error) {
	opt.MaxBytesBilled = cmp.Or(opt.MaxBytesBilled, DefaultMaxBytesBilled)
	sch, extra := gcsobject.NewSchema(opt.AllVersions, columns)
	rep := &Report{Source: registry.RedactPlace(opt.Source), Bucket: opt.Bucket,
		SchemaID: sch.ID, ExtraColumns: extra, Dropped: dropped, MaxBytesBilled: opt.MaxBytesBilled, Queries: []*QueryReport{}}
	defer rep.Start(opt.Destination)()
	id, err := opt.check()
	if err != nil {
		return rep, importer.UsageError{Err: err}
	}
	rep.Dataset, rep.BillingProject = id, cmp.Or(opt.BillingProject, id.Project)
	im := &job{opt: opt, rep: rep, schema: sch}
	if im.bq, err = openBQ(ctx, &opt, rep.BillingProject, im.log); err != nil {
		return rep, err
	}
	defer func() {
		n := im.bq.tally.Load()
		rep.Attempts, rep.Retries, rep.QuotaThrottles = n.Attempts, n.Retries, im.bq.quotaThrottles.Load()
	}()
	// A destination that cannot be written is refused before anything is
	// billed, and what BigQuery refuses is before Publish makes the output:
	// only the pages of a finished query are read inside.
	if err := opt.Preflight(ctx, sch.ID); err != nil {
		return rep, err
	}
	if opt.Staging != "" {
		if im.staging, err = openStaging(ctx, &opt); err != nil {
			return rep, err
		}
		rep.Staging = im.staging.at.String()
		defer func() {
			uerr := im.unstage(ctx)
			if errors.Is(err, errStillRunning) {
				rep.StagingLeft = true
				uerr = errors.Join(uerr, fmt.Errorf("once the job has ended, delete what it wrote under %s", rep.Staging))
			}
			if err != nil { // a dataset made stands: Summary says what is left
				err = errors.Join(err, uerr)
			}
		}()
	}
	if err := im.ask(ctx); err != nil {
		return rep, err
	}
	return rep, rep.Publish(ctx, opt.Destination, sch.ID, im.produce)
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
	case opt.MaxBytesBilled < 0:
		return id, errors.New("--max-bytes-billed cannot be negative")
	}
	if opt.Staging != "" {
		if _, err := parseStaging(opt.Staging); err != nil {
			return id, fmt.Errorf("--staging: %w", err)
		}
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
	im.snapshot = s.snapshot
	im.rep.SnapshotTime = s.snapshot.Format(time.RFC3339Nano)
	im.log("reading %d rows of bucket %s from its snapshot of %s", im.want, im.opt.Bucket, im.rep.SnapshotTime)
	if im.want == 0 { // an empty dataset, at no more cost
		return nil
	}
	cols := selected(im.opt.AllVersions)
	st, answer := objectsSQL(im.rep.Dataset, im.opt.Bucket, im.opt.Prefix, s.snapshot, im.opt.AllVersions, cols), names(cols)
	if im.staging != nil {
		im.log("BigQuery exports them to files under %s, which swath deletes afterward", im.rep.Staging)
		st, answer = exported(st, im.rep.Staging), nil
	}
	res, err := im.query(ctx, "objects", st, answer)
	im.rep.Staged()
	if err != nil {
		return err
	}
	im.rep.JobID = res.rep.JobID
	if im.staging == nil { // an export's files say how many they have
		if err := im.unchanged(res.total); err != nil {
			return err
		}
	}
	im.log("job %s sorted the rows, %s billed", res.rep.JobID, textout.Size(im.rep.BytesBilled))
	im.rows = res
	return nil
}

// unchanged refuses a result of other than the rows the survey counted.
func (im *job) unchanged(rows int64) error {
	if rows != im.want {
		return fmt.Errorf("the snapshot of %s has %d rows of bucket %s to read, and had %d a moment before: %w", im.rep.SnapshotTime, rows, im.opt.Bucket, im.want, errChanged)
	}
	return nil
}

// produce is the import's importer.Produce, of the rows asked for.
func (im *job) produce(ctx context.Context, out importer.Output, scratch string) ([]dataset.Part, dataset.Meta, error) {
	var parts []dataset.Part
	if im.rows != nil {
		t := time.Now()
		defer func() { im.rep.Timings.ConvertMs = time.Since(t).Milliseconds() }()
		enc := &sorted.Encoder[Object]{Out: out, Schema: im.schema, PartSize: im.opt.PartSize, Order: gcsobject.Checked}
		var err error
		if im.staging != nil {
			parts, err = im.convertExport(ctx, enc, scratch)
		} else {
			parts, err = im.convert(ctx, enc)
		}
		if err != nil {
			return nil, dataset.Meta{}, err
		}
		n := sorted.Rows(parts)
		if im.rep.Counts.RowsEmitted = n; n != im.want {
			return nil, dataset.Meta{}, &dataset.InvariantError{Reason: fmt.Sprintf("%d rows of the snapshot, %d emitted", im.want, n)}
		}
	}
	meta, err := im.meta(parts)
	return parts, meta, err
}

// convert streams the query's rows into parts.
func (im *job) convert(ctx context.Context, enc *sorted.Encoder[Object]) ([]dataset.Part, error) {
	n := &im.rep.Counts
	defer func() { n.RowsRead = im.rows.rep.RowsRead }()
	enc.Order = func(emit func([]Row) error) sorted.Order[Object] {
		return gcsobject.Checked(func(rows []Row) error {
			n.RowsEmitted += int64(len(rows))
			return emit(rows)
		})
	}
	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	enc.Fail = cancel // a part that fails ends the requests for the rows after it
	rows := newPages(ctx, im.rows, selected(im.opt.AllVersions), im.opt.Bucket)
	defer rows.close()
	run, err := enc.Encode(ctx, rows, im.opt.Workers)
	if err != nil {
		return nil, err
	}
	return run.Parts, nil
}

// meta is the manifest's description of the dataset: the bucket (or the
// prefix it holds) as the source, as a GCS listing records it, complete for
// its scope, without listing times (no listing made it), its origin, and
// the snapshot's time.
func (im *job) meta(parts []dataset.Part) (dataset.Meta, error) {
	m, err := importer.Meta(dataset.Source{Kind: "gcs", URI: "gs://" + im.opt.Bucket, Container: im.opt.Bucket}, im.opt.Prefix, im.schema.Info, parts, struct {
		Kind string `json:"kind"`
		DatasetID
		SnapshotTime string `json:"snapshot_time"`
		JobID        string `json:"job_id,omitempty"`
	}{Name, im.rep.Dataset, im.rep.SnapshotTime, im.rep.JobID})
	m.Coverage.Consistency = reader.ConsistencyEventual
	m.SourceTime = &dataset.SourceTime{Basis: reader.SourceTimeReport, At: jsontime.Of(im.snapshot)}
	return m, err
}
