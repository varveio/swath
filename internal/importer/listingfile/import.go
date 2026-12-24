// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

// Package listingfile converts a listing another tool made, in Parquet, of a
// source Swath has no provider for, into a Swath dataset
// (swath/external-entries/v1). The columns named as the schema's are its;
// the others are kept as extra columns, by the names and types they have.
package listingfile

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/varveio/swath/internal/dataset"
	"github.com/varveio/swath/internal/external"
	"github.com/varveio/swath/internal/importer"
	"github.com/varveio/swath/internal/importer/sorted"
	"github.com/varveio/swath/internal/jsontime"
	"github.com/varveio/swath/internal/registry"
	"github.com/varveio/swath/internal/schema"
	"github.com/varveio/swath/reader"
)

// StopPartial is the coverage.stop_reason of a dataset whose listing is
// known to lack entries of its source (--partial).
const StopPartial = "source_partial"

// Options configure an import: the shared ones (importer.Common) and the
// kind's own.
type Options struct {
	importer.Common
	Source   string // a Parquet file, or a directory of them
	URI      string // what was listed: the manifest's source.uri
	ListedAt string // RFC 3339; "": not known
	Partial  bool   // the listing is known to lack entries
	DuckDB   string // the duckdb command (default "duckdb" on PATH), of rows sorted by range

	mode string // sorted.ModeAuto when "": tests choose
}

// Report is an import's account, the --report file. Places are redacted
// (registry.RedactPlace).
type Report struct {
	Source       string     `json:"source"`
	SourceURI    string     `json:"source_uri"`
	ListedAt     *time.Time `json:"listed_at,omitempty"`
	Files        int        `json:"files"`
	InputBytes   int64      `json:"input_bytes"`
	SchemaID     string     `json:"schema_id"`
	ExtraColumns []string   `json:"extra_columns"`
	Dropped      []string   `json:"dropped_columns"`
	RowsRead     int64      `json:"rows_read"` // --prefix aside
	sorted.Conversion
	DuckDB *importer.DuckDBInfo `json:"duckdb,omitempty"`
	Output string               `json:"output"`
	importer.Published
	Timings importer.Timings `json:"timings"`
}

// job is one import's state.
type job struct {
	opt   Options
	rep   *Report
	paths []string
	cols  columns
}

// Run imports opt.Source into opt.Out. The report accounts as far as the
// import got, also when it fails.
func Run(ctx context.Context, opt Options) (*Report, error) {
	start := time.Now()
	rep := &Report{Source: registry.RedactPlace(opt.Source), SourceURI: registry.RedactPlace(opt.URI), Output: registry.RedactPlace(opt.Out),
		SchemaID: string(reader.ExternalV1), ExtraColumns: []string{}, Dropped: []string{}, Timings: importer.Timings{StartedAt: jsontime.Of(start)}}
	defer func() { rep.Timings.WallMs = time.Since(start).Milliseconds() }()
	var err error
	if rep.ListedAt, err = opt.check(); err != nil {
		return rep, importer.UsageError{Err: err}
	}
	if err := opt.Preflight(ctx, rep.SchemaID); err != nil {
		return rep, err
	}
	im := &job{opt: opt, rep: rep}
	if im.paths, err = files(opt.Source); err != nil {
		return rep, err
	}
	rep.Files = len(im.paths)
	// The files are one table: a value of a column is of one type.
	if err := sorted.SameColumns(im.paths); err != nil {
		return rep, err
	}
	if im.cols, err = readColumns(im.paths[0]); err != nil {
		return rep, err
	}
	for _, c := range im.cols.extra {
		rep.ExtraColumns = append(rep.ExtraColumns, c.Name)
	}
	rep.Dropped = append(rep.Dropped, im.cols.dropped...)
	if len(rep.Dropped) > 0 && opt.Log != nil {
		opt.Log("left out, of a type a dataset does not hold: column " + strings.Join(rep.Dropped, ", "))
	}
	pub, err := importer.Publish(ctx, opt.Destination, rep.SchemaID, im.produce)
	if err != nil {
		return rep, err
	}
	rep.Published, rep.Timings.PublishMs = pub, pub.PublishMs
	return rep, nil
}

// check refuses options no import can run with, before anything is read; it
// returns the time of ListedAt, nil without one.
func (opt *Options) check() (*time.Time, error) {
	if err := opt.Complete(); err != nil {
		return nil, err
	}
	if strings.Contains(opt.Source, "://") {
		return nil, fmt.Errorf("FILE %s: want a local path", registry.RedactPlace(opt.Source))
	}
	if opt.URI == "" {
		return nil, errors.New("--source-uri is required: what was listed, such as https://example.org/pub/")
	}
	u, err := url.Parse(opt.URI)
	switch {
	case err != nil || u.Scheme == "":
		return nil, fmt.Errorf("--source-uri %s: want an address with a scheme, such as https://example.org/pub/", registry.RedactPlace(opt.URI))
	case u.User != nil || u.RawQuery != "" || u.Fragment != "":
		return nil, errors.New("--source-uri: want an address without credentials, a query or a fragment: the manifest records it")
	}
	if _, err := registry.Lookup(opt.URI); err == nil {
		return nil, fmt.Errorf("--source-uri %s: swath lists this itself (swath list)", registry.RedactPlace(opt.URI))
	}
	if opt.ListedAt == "" {
		return nil, nil
	}
	at, err := time.Parse(time.RFC3339, opt.ListedAt)
	if err != nil {
		return nil, fmt.Errorf("--listed-at %q: want a time in RFC 3339, such as 2026-12-01T00:00:00Z", opt.ListedAt)
	}
	at = at.UTC()
	return &at, nil
}

// files is the Parquet file at path, or those in the directory there, by
// name.
func files(path string) ([]string, error) {
	fi, err := os.Stat(path)
	if err != nil {
		return nil, err
	}
	if !fi.IsDir() {
		return []string{path}, nil
	}
	entries, err := os.ReadDir(path)
	if err != nil {
		return nil, err
	}
	var out []string
	for _, e := range entries {
		if !e.IsDir() && strings.HasSuffix(e.Name(), ".parquet") {
			out = append(out, filepath.Join(path, e.Name()))
		}
	}
	if len(out) == 0 {
		return nil, fmt.Errorf("%s: no .parquet file in the directory", path)
	}
	return out, nil
}

// produce is the import's importer.Produce.
func (im *job) produce(ctx context.Context, work, scratch string) ([]dataset.Part, dataset.Meta, error) {
	rep := im.rep
	t := time.Now()
	defer func() { rep.Timings.ConvertMs = time.Since(t).Milliseconds() }()
	footers := make([]sorted.Footer, len(im.paths))
	for i, path := range im.paths {
		fi, err := os.Stat(path)
		if err != nil {
			return nil, dataset.Meta{}, err
		}
		if footers[i], err = sorted.ReadFooter(path, "key"); err != nil {
			return nil, dataset.Meta{}, err
		}
		rep.InputBytes += fi.Size()
		rep.RowsRead += footers[i].Rows
	}
	sch := external.NewSchema(im.cols.extra)
	enc := &sorted.Encoder[external.Entry]{Work: work, Schema: sch, PartSize: im.opt.PartSize, Order: ordered}
	in := sorted.Files[external.Entry]{
		Names:   im.paths,
		Open:    func(_ context.Context, i int) (sorted.Input[external.Entry], error) { return im.open(im.paths[i]) },
		Span:    func(i int) (lo, hi string, ok bool) { return footers[i].Min, footers[i].Max, footers[i].Known },
		Workers: im.opt.Workers,
		Log:     im.opt.Log,
	}
	parts, err := enc.Convert(ctx, cmp.Or(im.opt.mode, sorted.ModeAuto), in, func(ctx context.Context) (sorted.Source[external.Entry], error) {
		return im.source(ctx, scratch)
	}, &rep.Conversion)
	if err != nil {
		return nil, dataset.Meta{}, err
	}
	var written int64
	for _, p := range parts {
		written += p.Rows
	}
	if im.opt.Prefix == "" && written != rep.RowsRead {
		return nil, dataset.Meta{}, &dataset.InvariantError{Reason: fmt.Sprintf("%d rows in the listing, %d written", rep.RowsRead, written)}
	}
	m, err := importer.Meta(dataset.Source{Kind: external.SourceKind, URI: strings.TrimSuffix(im.opt.URI, "/")}, im.opt.Prefix, sch.Info, parts, struct {
		Kind  string        `json:"kind"`
		Files int           `json:"source_files"`
		Extra []extraColumn `json:"extra_columns"`
	}{Name, rep.Files, im.cols.described()})
	if im.opt.Prefix == "" {
		m.Source.URI = im.opt.URI
	}
	m.Coverage.Consistency = reader.ConsistencyEventual
	if im.opt.Partial {
		m.Coverage.Complete, m.Coverage.StopReason = false, StopPartial
	}
	if rep.ListedAt != nil {
		m.SourceTime = &dataset.SourceTime{Basis: reader.SourceTimeStated, At: jsontime.Of(*rep.ListedAt)}
	}
	return parts, m, err
}

// source is the listing as the range path sorts it. open checks its rows.
func (im *job) source(ctx context.Context, scratch string) (src sorted.Source[external.Entry], err error) {
	d, err := importer.FindDuckDB(ctx, im.opt.DuckDB)
	if err != nil {
		return src, err
	}
	d.Temp = filepath.Join(scratch, "duckdb")
	im.rep.DuckDB = &importer.DuckDBInfo{Path: d.Path, Version: d.Version}
	exprs := []string{"coalesce(key, '') AS key"} // a null must not take the key from the sort
	for _, name := range im.cols.read {
		if name != "key" {
			exprs = append(exprs, importer.Ident(name))
		}
	}
	sel := "SELECT " + strings.Join(exprs, ", ") + " FROM read_parquet(" + importer.List(im.paths) + ", hive_partitioning=false)"
	if p := im.opt.Prefix; p != "" {
		sel += " WHERE coalesce(key, '') = '' OR " + importer.UnderPrefix("key", p)
	}
	return sorted.Source[external.Entry]{Duck: d, Select: sel, Bytes: im.rep.InputBytes, Open: im.open, Workers: im.opt.Workers, Scratch: scratch}, nil
}

// ordered hands on the batches as they come, having checked that every key
// sorts after the one before it.
func ordered(emit func([]external.Row) error) sorted.Order[external.Entry] {
	started, last := false, ""
	return sorted.Order[external.Entry]{
		Add: func(rows []external.Row) error {
			for i := range rows {
				if k := rows[i].Key; started && k <= last {
					return fmt.Errorf("%w: %w", importer.ErrMalformed, &importer.OrderError{Prev: last, Key: k, Repeat: k == last})
				}
				started, last = true, rows[i].Key
			}
			if len(rows) == 0 {
				return nil
			}
			return emit(rows)
		},
		Flush: func() error { return nil },
	}
}

// extraColumn is an extra column as the manifest's origin names it.
type extraColumn struct {
	Name string `json:"name"`
	Type string `json:"type"`
}

// described is c's extra columns for the manifest.
func (c columns) described() []extraColumn {
	out := make([]extraColumn, len(c.extra))
	for i, e := range c.extra {
		out[i] = extraColumn{e.Name, typeNames[e.Type]}
	}
	return out
}

// typeNames are docs/format/schemas.md's names of the types an extra column has.
var typeNames = map[schema.Type]string{schema.String: "string", schema.Binary: "binary", schema.Int64: "int64", schema.TimestampMicros: "timestamp", schema.Bool: "bool"}

// coreColumns are the schema's columns, the key first.
var coreColumns = func() []string {
	spec, _ := reader.Schema(reader.ExternalV1)
	return slices.Concat([]string{spec.Key.Name}, spec.ColumnNames())
}()
