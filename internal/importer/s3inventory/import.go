// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

// Package s3inventory converts an AWS S3 Inventory report (its manifest.json
// and CSV, Parquet or ORC files) into a Swath dataset: the current objects
// (swath/s3-objects/v1) or every version (swath/s3-versions/v1), with the
// inventory's own fields as extra columns, written as a listing writes
// its dataset (the same part writer, manifest, publication and cut file),
// locally or to a bucket.
//
// An inventory promises no order. The stream path (Mode "stream") reads
// each file in parallel and encodes it as it comes, checking every row's
// order, and repairs locally what is out of order; the range path sorts
// with the duckdb command line. Mode "auto" streams, and sorts by range
// when streaming cannot finish (importer.FallbackError).
package s3inventory

import (
	"context"
	"encoding/json"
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
	"github.com/varveio/swath/internal/jsontime"
	"github.com/varveio/swath/internal/parquetout"
	"github.com/varveio/swath/internal/registry"
	"github.com/varveio/swath/internal/schema"
	"github.com/varveio/swath/internal/source"
	"github.com/varveio/swath/reader"
)

// The modes (Options.Mode).
const (
	ModeAuto   = "auto"
	ModeStream = "stream"
	ModeRange  = "range"
)

// modes are the modes Options.Mode takes.
var modes = []string{ModeAuto, ModeStream, ModeRange}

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
	Source         string               `json:"source"`
	Manifest       string               `json:"manifest"`
	Format         string               `json:"format"`
	Bucket         string               `json:"bucket"`
	InventoryTaken string               `json:"inventory_created,omitempty"`
	Files          int                  `json:"files"`
	InputBytes     int64                `json:"input_bytes"`
	SchemaID       string               `json:"schema_id"`
	ExtraColumns   []string             `json:"extra_columns"`
	Dropped        []string             `json:"dropped_columns"`
	ModeRequested  string               `json:"mode_requested"`
	ModeUsed       string               `json:"mode_used"`
	Fallback       string               `json:"fallback_reason,omitempty"`
	Stream         *StreamStats         `json:"stream,omitempty"`
	Range          *RangeStats          `json:"range,omitempty"`
	DuckDB         *importer.DuckDBInfo `json:"duckdb,omitempty"`
	Output         string               `json:"output"`
	Replaced       bool                 `json:"replaced,omitempty"`
	Rows           int64                `json:"rows"`
	Parts          int                  `json:"parts"`
	ParquetBytes   int64                `json:"parquet_bytes"`
	ObjectBytes    *int64               `json:"committed_object_bytes,omitempty"`
	Cuts           string               `json:"cuts_file"` // written, or why not
	Timings        importer.Timings     `json:"timings"`
}

// job is one import's state.
type job struct {
	opt      Options
	inv      *Inventory
	rules    rules
	schema   *schema.Schema[Object]
	work     string // where runs are encoded
	scratch  string // staged, spooled and temporary files
	workers  int
	partSize int64
	duck     *importer.Duck
	duckMu   sync.Mutex
	memory   chan struct{} // one in-memory sort at a time
	seq      atomic.Int64
	rep      *Report
	logMu    sync.Mutex
}

func (im *job) logf(format string, a ...any) {
	if im.opt.Log == nil {
		return
	}
	im.logMu.Lock()
	defer im.logMu.Unlock()
	im.opt.Log(fmt.Sprintf(format, a...))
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
	if !isS3(opt.Source) {
		if _, err := os.Stat(opt.Source); err != nil {
			return rep, fmt.Errorf("SOURCE: %w", err)
		}
	}
	dest := opt.Destination
	if err := dest.Check(); err != nil {
		return rep, err
	}
	im := &job{opt: opt, rep: rep, workers: opt.Workers, partSize: opt.PartSize, memory: make(chan struct{}, 1)}
	if im.workers == 0 {
		im.workers = runtime.GOMAXPROCS(0)
	}
	if im.partSize == 0 {
		im.partSize = parquetout.DefaultPartSize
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
		im.work, im.scratch = work, scratch
		if err := im.stage(ctx, rs); err != nil {
			return nil, dataset.Meta{}, err
		}
		runs, err := im.convert(ctx)
		if err != nil {
			return nil, dataset.Meta{}, err
		}
		parts, err := place(runs)
		if err != nil {
			return nil, dataset.Meta{}, err
		}
		meta, err := im.meta(parts)
		return parts, meta, err
	})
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
// the kind does not read, before anything is read.
func (opt *Options) check() error {
	switch {
	case !slices.Contains(modes, opt.Mode):
		return fmt.Errorf("--mode %q: want one of %s", opt.Mode, strings.Join(modes, ", "))
	case opt.Workers < 0, opt.PartSize < 0:
		return errors.New("--workers and --part-size cannot be negative")
	case opt.SeedFrom != "" && opt.Mode == ModeStream:
		return fmt.Errorf("--seed-from: --mode %s does not route by range", opt.Mode)
	case opt.Read.Anonymous && opt.Read.Profile != "":
		return source.AnonymousConflict("--s3-profile")
	case isS3(opt.Source):
		_, _, err := splitS3(opt.Source)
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

// convert runs the mode asked for: auto streams and, when streaming cannot
// finish, sorts by range.
func (im *job) convert(ctx context.Context) ([]*run, error) {
	t := time.Now()
	defer func() { im.rep.Timings.ConvertMs = time.Since(t).Milliseconds() }()
	mode := im.opt.Mode
	if len(im.inv.Files) == 0 { // an empty bucket's report: no runs, an empty dataset
		if mode == ModeAuto {
			im.rep.ModeUsed = ModeStream
		} else {
			im.rep.ModeUsed = mode
		}
		return nil, nil
	}
	if mode == ModeAuto || mode == ModeStream {
		im.rep.ModeUsed = ModeStream
		runs, st, err := im.stream(ctx)
		im.rep.Stream = st
		var fb *importer.FallbackError
		if err == nil || !errors.As(err, &fb) || mode == ModeStream {
			return runs, err
		}
		im.rep.Fallback = fb.Reason
		im.logf("stream: %s; sorting by range", fb.Reason)
		mode = ModeRange
	}
	im.rep.ModeUsed = mode
	runs, st, err := im.sortByRange(ctx)
	im.rep.Range = st
	return runs, err
}

// place lays the runs (sorted by first key) end to end as the dataset's
// parts: each run must end before the next begins (PART-4: no key, and so
// no key's versions, in two parts; importer.Publish checks the parts).
func place(runs []*run) ([]dataset.Part, error) {
	var parts []dataset.Part
	for i, r := range runs {
		if i > 0 && !(runs[i-1].max < r.min) {
			return nil, &dataset.InvariantError{Reason: fmt.Sprintf("runs overlap: %.64q !< %.64q", runs[i-1].max, r.min)}
		}
		parts = append(parts, r.parts...)
	}
	return parts, nil
}

// meta is the manifest's description of the dataset: the bucket (or the
// prefix it holds) as the source, complete for its scope, without listing
// times (no listing made it), its origin, and the time the report states.
func (im *job) meta(parts []dataset.Part) (dataset.Meta, error) {
	origin, err := json.Marshal(struct {
		Kind     string `json:"kind"`
		Format   string `json:"format"`
		Manifest string `json:"manifest"`
		Created  string `json:"creation_timestamp,omitempty"`
		Files    int    `json:"source_files"`
	}{Name, im.inv.Format, im.inv.Manifest, im.rep.InventoryTaken, len(im.inv.Files)})
	if err != nil {
		return dataset.Meta{}, err
	}
	m := dataset.Meta{SchemaID: im.schema.ID, Groups: im.schema.Groups,
		Source:               dataset.Source{Kind: "s3", URI: "s3://" + im.inv.Bucket, Container: im.inv.Bucket},
		Scope:                dataset.Scope{Kind: "whole"},
		Coverage:             dataset.Coverage{Complete: true, StopReason: source.StopEndOfScope, Consistency: reader.ConsistencyEventual},
		Collected:            dataset.Collected{Columns: []string{}},
		CommittedObjectBytes: dataset.ObjectBytes(parts, true),
		Origin:               origin,
	}
	if !im.inv.Created.IsZero() {
		m.SourceTime = &dataset.SourceTime{Basis: reader.SourceTimeReport, At: jsontime.Of(im.inv.Created)}
	}
	if p := im.opt.Prefix; p != "" {
		m.Source.URI += "/" + p
		m.Scope = dataset.Scope{Kind: "prefix", Prefix: p}
	}
	return m, nil
}

// stage copies a remote inventory's files into the scratch directory.
func (im *job) stage(ctx context.Context, rs *remoteSource) error {
	if rs == nil {
		return nil
	}
	t := time.Now()
	defer func() { im.rep.Timings.StageMs = time.Since(t).Milliseconds() }()
	dir := filepath.Join(im.scratch, "staged")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	im.logf("staging %d files (%d bytes) from s3://%s", len(im.inv.Files), im.inv.Bytes(), rs.bucket)
	return rs.stage(ctx, im.inv, dir, min(16, max(4, im.workers)))
}
