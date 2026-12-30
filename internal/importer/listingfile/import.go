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
	"io/fs"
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
	"github.com/varveio/swath/internal/source"
	"github.com/varveio/swath/internal/units"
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
	ListedAt string // a TIME (units.ParseTime); "": not known
	Partial  bool   // the listing is known to lack entries
	Mode     string // sorted.ModeAuto when ""
	DuckDB   string // the duckdb command (default "duckdb" on PATH)
}

// Report is an import's account, the --report file. Places are redacted
// (registry.RedactPlace).
type Report struct {
	Source        string     `json:"source"`
	SourceURI     string     `json:"source_uri"`
	ListedAt      *time.Time `json:"listed_at,omitempty"`
	Files         int        `json:"files"`
	InputBytes    int64      `json:"input_bytes"`
	SchemaID      string     `json:"schema_id"`
	ExtraColumns  []string   `json:"extra_columns"`
	Dropped       []string   `json:"dropped_columns"`
	Skipped       []string   `json:"skipped"` // what SOURCE, a directory, holds besides its files
	Counts        Counts     `json:"counts"`
	ModeRequested string     `json:"mode_requested"`
	sorted.Conversion
	importer.Result
}

// Counts account for the listing's rows.
type Counts struct {
	RowsRead    int64 `json:"rows_read"` // --prefix aside
	RowsEmitted int64 `json:"rows_emitted"`
	Symlinks    int64 `json:"symlinks"` // of the rows emitted
	Hardlinks   int64 `json:"hardlinks"`
}

// job is one import's state.
type job struct {
	opt   Options
	rep   *Report
	files []importer.File
	cols  columns
}

// Run imports opt.Source into opt.Out. The report accounts as far as the
// import got, also when it fails.
func Run(ctx context.Context, opt Options) (*Report, error) {
	opt.Mode = cmp.Or(opt.Mode, sorted.ModeAuto)
	rep := &Report{Source: registry.RedactPlace(opt.Source), SchemaID: string(reader.ExternalV1),
		ModeRequested: opt.Mode, ExtraColumns: []string{}, Dropped: []string{}, Skipped: []string{}}
	defer rep.Start(opt.Destination)()
	var err error
	if rep.ListedAt, err = opt.check(); err != nil {
		return rep, importer.UsageError{Err: err}
	}
	rep.SourceURI = opt.URI // checked: it carries no credential
	if err := opt.Preflight(ctx, rep.SchemaID); err != nil {
		return rep, err
	}
	im := &job{opt: opt, rep: rep}
	paths, others, err := find(opt.Source)
	if err != nil {
		return rep, err
	}
	if rep.Skipped, err = checkDir(opt.Source, opt.Out, others); err != nil {
		return rep, err
	}
	if len(paths) == 0 {
		return rep, fmt.Errorf("%s: no .parquet file in the directory", opt.Source)
	}
	if len(rep.Skipped) > 0 && opt.Warn != nil {
		opt.Warn(source.WarnSourceSkipped, fmt.Sprintf("%s: only its .parquet files are imported; left out %s", rep.Source, some(rep.Skipped)))
	}
	for _, path := range paths {
		fi, err := os.Stat(path)
		if err != nil {
			return rep, importer.WrapSource(err)
		}
		im.files = append(im.files, importer.File{Key: path, Size: fi.Size(), Path: path})
	}
	if err := importer.CheckPaths(im.files); err != nil { // in every mode, for the range path may follow
		return rep, importer.UsageError{Err: fmt.Errorf("FILE %w", err)}
	}
	rep.Files, rep.InputBytes = len(im.files), importer.TotalBytes(im.files)
	if im.cols, err = readColumns(paths); err != nil {
		return rep, importer.WrapSource(err)
	}
	for _, c := range im.cols.extra {
		rep.ExtraColumns = append(rep.ExtraColumns, c.Name)
	}
	rep.Dropped = append(rep.Dropped, im.cols.dropped...)
	if opt.Log != nil {
		for _, name := range rep.Dropped {
			why := "type"
			if slices.Contains(im.cols.unnamed, name) {
				why = "name"
			}
			opt.Log(fmt.Sprintf("left out column %.64q: its %s is one a dataset does not hold", name, why))
		}
	}
	return rep, rep.Publish(ctx, opt.Destination, rep.SchemaID, im.produce)
}

// check refuses options no import can run with, before anything is read; it
// returns the time of ListedAt, nil without one.
func (opt *Options) check() (*time.Time, error) {
	if err := sorted.CheckMode(opt.Mode, ""); err != nil {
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
	case err != nil || u.Scheme == "" || !strings.HasPrefix(opt.URI[len(u.Scheme):], "://"):
		// user:SECRET@host parses, user as its scheme.
		return nil, fmt.Errorf("--source-uri %s: want an address with a scheme, such as https://example.org/pub/", registry.RedactURL(opt.URI))
	case u.User != nil || u.RawQuery != "" || u.Fragment != "" || registry.RedactPlace(opt.URI) != opt.URI:
		return nil, errors.New("--source-uri: want an address without credentials, a query or a fragment: the manifest records it")
	}
	if _, err := registry.Lookup(opt.URI); err == nil {
		return nil, fmt.Errorf("--source-uri %s: swath lists this itself (swath list)", registry.RedactPlace(opt.URI))
	}
	if opt.ListedAt == "" {
		return nil, nil
	}
	t, err := units.ParseTime(opt.ListedAt, time.Now())
	if err != nil {
		return nil, fmt.Errorf("--listed-at %q: %w", opt.ListedAt, err)
	}
	if !importer.StatesTime(t.Start) {
		return nil, fmt.Errorf("--listed-at %q: want a time from 1970 to 9999", opt.ListedAt)
	}
	if t.Relative {
		t.Start = t.Start.Truncate(time.Second)
	}
	return &t.Start, nil
}

// find is the Parquet file at path, or those in the directory there, by name,
// with what else the directory holds, a subdirectory's name ending in /.
func find(path string) (files, others []string, err error) {
	fi, err := importer.Stat("FILE", path)
	if err != nil {
		return nil, nil, err
	}
	if !fi.IsDir() {
		return []string{path}, []string{}, nil
	}
	entries, err := os.ReadDir(path)
	if err != nil {
		return nil, nil, importer.WrapSource(err)
	}
	others = []string{}
	for _, e := range entries {
		switch {
		case e.IsDir():
			others = append(others, e.Name()+"/")
		case strings.HasSuffix(e.Name(), ".parquet"):
			files = append(files, filepath.Join(path, e.Name()))
		default:
			others = append(others, e.Name())
		}
	}
	return files, others, nil
}

// checkDir is what an import of the directory at path into out leaves out: the
// others find gives but out itself, which an earlier import may have made. A
// .parquet file below a subdirectory is refused: its rows would be missed, and
// read they would lack what a partition's directory says of them (day=1).
func checkDir(path, out string, others []string) (skipped []string, err error) {
	made, err := os.Stat(out)
	if err != nil {
		made = nil // not there, or in a bucket
	}
	skipped = []string{}
	for _, name := range others {
		if strings.HasSuffix(name, "/") {
			at := filepath.Join(path, name)
			if fi, err := os.Lstat(at); err == nil && os.SameFile(fi, made) {
				continue
			}
			if below := parquetBelow(at, made); below != "" {
				return nil, importer.UsageError{Err: fmt.Errorf("FILE %s: %s is in a subdirectory, which this import does not read: put the .parquet files in one directory, or write them as one file", path, below)}
			}
		}
		skipped = append(skipped, name)
	}
	return skipped, nil
}

// parquetBelow is the first .parquet file in dir, at any depth; "" for none.
// It does not enter the output, made, nor a directory whose name starts with _
// or ., which readers of Parquet directories pass over: a table's own files are
// there (_delta_log), nor another dataset, such as an earlier import's. What it cannot read it passes over too: the directory is
// named as left out then.
func parquetBelow(dir string, made fs.FileInfo) (file string) {
	_ = filepath.WalkDir(dir, func(path string, d fs.DirEntry, err error) error {
		switch {
		case err != nil:
		case d.IsDir():
			if strings.HasPrefix(d.Name(), "_") || strings.HasPrefix(d.Name(), ".") {
				return fs.SkipDir
			}
			if fi, err := d.Info(); err == nil && os.SameFile(fi, made) || dataset.Committed(path) {
				return fs.SkipDir
			}
		case strings.HasSuffix(d.Name(), ".parquet"):
			file = path
			return fs.SkipAll
		}
		return nil
	})
	return file
}

// some names up to five of names, and how many more there are.
func some(names []string) string {
	const most = 5
	if len(names) <= most {
		return strings.Join(names, ", ")
	}
	return fmt.Sprintf("%s and %d more", strings.Join(names[:most], ", "), len(names)-most)
}

// produce is the import's importer.Produce.
func (im *job) produce(ctx context.Context, out importer.Output, scratch string) ([]dataset.Part, dataset.Meta, error) {
	sch := external.NewSchema(im.cols.extra)
	parts, err := im.convert(ctx, &sorted.Encoder[external.Entry]{Out: out, Schema: sch, PartSize: im.opt.PartSize, Order: sorted.Ascending[external.Entry]}, scratch)
	if err != nil {
		return nil, dataset.Meta{}, err
	}
	meta, err := im.meta(sch.Info, parts)
	return parts, meta, err
}

// convert puts the listing's rows in order as the dataset's parts.
func (im *job) convert(ctx context.Context, enc *sorted.Encoder[external.Entry], scratch string) ([]dataset.Part, error) {
	start := time.Now()
	rep, n := im.rep, &im.rep.Counts
	files, err := sorted.NewFiles[external.Entry]("", nil, im.files, im.opt.Common, scratch, im.opt.DuckDB)
	if err != nil {
		return nil, err
	}
	defer rep.Timings.Convert(start, files.From)
	if n.RowsRead, err = files.ReadFooters(ctx, "key"); err != nil {
		return nil, err
	}
	counts := sorted.NewTallies[tally](len(im.files))
	files.Open = func(_ context.Context, i int) (sorted.Input[external.Entry], error) {
		return im.open(im.files[i].Path, counts.File(i))
	}
	parts, err := enc.Convert(ctx, im.opt.Mode, files, func(paths []string) (sorted.Source[external.Entry], error) {
		n := counts.Sorted()
		return sorted.Source[external.Entry]{Select: im.query(paths),
			Open: func(path string) (sorted.File[external.Entry], error) { return im.open(path, n) }}, nil
	}, &rep.Conversion)
	if err != nil {
		return nil, err
	}
	var kept int64
	counts.Each(func(c *tally) {
		kept += c.kept.Load()
		n.Symlinks += c.symlinks.Load()
		n.Hardlinks += c.hardlinks.Load()
	})
	n.RowsEmitted = sorted.Rows(parts)
	if n.RowsEmitted != kept || im.opt.Prefix == "" && kept != n.RowsRead {
		return nil, &dataset.InvariantError{Reason: fmt.Sprintf("%d rows in the listing, %d to import, %d written", n.RowsRead, kept, n.RowsEmitted)}
	}
	return parts, nil
}

// query is the files at paths as the range path sorts them: --prefix's rows,
// the key a VARCHAR whatever it was. A null key, which must not take the row
// from the sort, is "": check, which reads the rows back, refuses it.
func (im *job) query(paths []string) string {
	key := "coalesce(key::VARCHAR, '')"
	if !im.cols.text { // a cast would escape the bytes
		key = "CASE WHEN key IS NULL THEN '' ELSE coalesce(try(decode(key)), " + importer.Refuse("'key ' || left(hex(key), 64) || ' (hex): not UTF-8'") + ") END"
	}
	exprs := []string{key + " AS key"}
	for _, name := range im.cols.read {
		if name != "key" {
			exprs = append(exprs, importer.Ident(name))
		}
	}
	q := "SELECT " + strings.Join(exprs, ", ") + " FROM " + importer.ReadParquet(paths)
	if p := im.opt.Prefix; p != "" {
		q = "SELECT * FROM (" + q + ") WHERE key = '' OR " + importer.UnderPrefix("key", p)
	}
	return q
}

// extraColumn is an extra column as the manifest's origin names it.
type extraColumn struct {
	Name string `json:"name"`
	Type string `json:"type"`
}

// meta is the manifest's description of the dataset: what was listed (or the
// prefix of it the dataset holds) as the source, its origin, and what the
// command line says of the listing's time and coverage.
func (im *job) meta(info schema.Info, parts []dataset.Part) (dataset.Meta, error) {
	extra := make([]extraColumn, len(im.cols.extra))
	for i, c := range im.cols.extra {
		extra[i] = extraColumn{c.Name, extraTypes[c.Type].name}
	}
	uri := im.opt.URI
	if im.opt.Prefix != "" {
		uri = strings.TrimSuffix(uri, "/") // Meta adds one
	}
	m, err := importer.Meta(dataset.Source{Kind: external.SourceKind, URI: uri}, im.opt.Prefix, info, parts, struct {
		Kind  string        `json:"kind"`
		Files int           `json:"source_files"`
		Extra []extraColumn `json:"extra_columns"`
	}{Name, im.rep.Files, extra})
	m.Coverage.Consistency = reader.ConsistencyEventual
	if im.opt.Partial {
		m.Coverage.Complete, m.Coverage.StopReason = false, StopPartial
	}
	if im.rep.ListedAt != nil {
		m.SourceTime = &dataset.SourceTime{Basis: reader.SourceTimeStated, At: jsontime.Of(*im.rep.ListedAt)}
	}
	return m, err
}
