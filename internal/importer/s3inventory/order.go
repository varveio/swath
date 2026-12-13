// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package s3inventory

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"

	"github.com/varveio/swath/internal/dataset"
	"github.com/varveio/swath/internal/importer"
	"github.com/varveio/swath/internal/parquetout"
	"github.com/varveio/swath/internal/schema"
)

// orderer checks a run's rows are in the dataset's order and hands them on
// in batches: keys strictly ascending for current objects; for versions
// nondecreasing, each key's rows gathered and put in compareVersions'
// order (whatever order the input gave them), a version ID at most once
// a key.
type orderer struct {
	versions bool
	emit     func([]Row) error
	out      []Row
	group    []Row
	prev     string
	started  bool
	rows     int64
}

func (o *orderer) add(rows []Row) error {
	for i := range rows {
		r := &rows[i]
		if o.started {
			switch c := strings.Compare(r.Key, o.prev); {
			case c < 0:
				return &importer.OrderError{Prev: o.prev, Key: r.Key}
			case c == 0 && !o.versions:
				return &importer.OrderError{Prev: o.prev, Key: r.Key, Repeat: true}
			case c > 0 && o.versions:
				if err := o.closeGroup(); err != nil {
					return err
				}
			}
		}
		o.started, o.prev = true, r.Key
		if o.versions {
			o.group = append(o.group, *r)
			continue
		}
		if err := o.push(*r); err != nil {
			return err
		}
	}
	return nil
}

func (o *orderer) push(r Row) error {
	if o.out == nil {
		o.out = make([]Row, 0, batchRows)
	}
	o.out = append(o.out, r)
	o.rows++
	if len(o.out) == batchRows {
		out := o.out
		o.out = nil
		return o.emit(out)
	}
	return nil
}

func (o *orderer) closeGroup() error {
	g := o.group
	if len(g) > 1 {
		if id, ok := repeatedVersion(g); ok {
			return fmt.Errorf("%w: key %.64q, version ID %q", importer.ErrDuplicateVersion, g[0].Key, id)
		}
		slices.SortStableFunc(g, func(a, b Row) int { return compareVersions(&a.Data, &b.Data) })
	}
	for _, r := range g {
		if err := o.push(r); err != nil {
			return err
		}
	}
	clear(g)
	o.group = g[:0]
	return nil
}

// repeatedVersion is a version ID two of a key's rows share, wherever
// they are among its rows: compareVersions puts two rows of one ID apart
// when their times or latest flags differ.
func repeatedVersion(g []Row) (string, bool) {
	if len(g) <= 8 {
		for i := range g {
			for j := range i {
				if g[i].Data.VersionID == g[j].Data.VersionID {
					return g[i].Data.VersionID, true
				}
			}
		}
		return "", false
	}
	seen := make(map[string]struct{}, len(g))
	for i := range g {
		id := g[i].Data.VersionID
		if _, ok := seen[id]; ok {
			return id, true
		}
		seen[id] = struct{}{}
	}
	return "", false
}

// flush hands on the rows held back: the last group and the last batch.
func (o *orderer) flush() error {
	if err := o.closeGroup(); err != nil {
		return err
	}
	if len(o.out) > 0 {
		out := o.out
		o.out = nil
		return o.emit(out)
	}
	return nil
}

// run is a sorted run of the dataset: its parts, in key order, encoded
// into dir (each at dir/part-%05d.parquet), and its key range.
type run struct {
	parts    []dataset.Part
	dir      string
	min, max string
	rows     int64
	files    []int // the input files it holds, by index
}

// sink encodes one sorted run into parts through its own router: the
// parts go to dir, named as the router numbers them, and are renamed into
// the dataset once every run is placed.
type sink struct {
	router *parquetout.Router[Object]
	dir    string
	ord    orderer
}

// newSink starts a run's encoding into dir: parts of partSize encoded
// bytes, with encoders column goroutines when it runs alone.
func newSink(ctx context.Context, dir string, s *schema.Schema[Object], partSize int64, encoders int) (*sink, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	r, err := parquetout.NewRouter(parquetout.Options{
		PartSize: partSize, Encoders: max(1, encoders),
		Open: func(p string) (*os.File, error) {
			return os.OpenFile(filepath.Join(dir, filepath.Base(p)), os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o644)
		},
	}, s)
	if err != nil {
		return nil, err
	}
	k := &sink{router: r, dir: dir}
	k.ord = orderer{versions: s.Groups, emit: func(rows []Row) error {
		return r.Write(ctx, [][]schema.Row[Object]{rows})
	}}
	return k, nil
}

// write adds rows, which continue the run in order.
func (k *sink) write(rows []Row) error { return k.ord.add(rows) }

// close ends the run and returns it; an empty run has no parts.
func (k *sink) close() (*run, error) {
	if err := k.ord.flush(); err != nil {
		k.abort()
		return nil, err
	}
	parts, err := k.router.Close()
	if err != nil {
		k.abort()
		return nil, err
	}
	r := &run{parts: parts, dir: k.dir, rows: k.ord.rows}
	if len(parts) > 0 {
		r.min, r.max = string(parts[0].MinKey), string(parts[len(parts)-1].MaxKey)
	}
	return r, nil
}

// abort stops the encoding and removes what it wrote.
func (k *sink) abort() {
	k.router.Abort()
	_ = os.RemoveAll(k.dir)
}

// drain reads every row of rd into k.
func drain(ctx context.Context, rd rowReader, k *sink) error {
	for {
		if err := ctx.Err(); err != nil {
			return context.Cause(ctx)
		}
		rows, err := rd.Read()
		if err != nil {
			if errors.Is(err, io.EOF) {
				return nil
			}
			return err
		}
		if err := k.write(rows); err != nil {
			return err
		}
	}
}
