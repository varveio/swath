// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

// Package sorted turns an import's rows, of whatever payload P the kind
// reads, into a dataset's parts: sorted runs, each encoded through a
// router of its own (Encoder.Encode), laid end to end in key order (Place).
// A kind's files go through Encoder.Convert: the stream path reads files
// already in order, merging those that overlap, and the range path
// (Encoder.ByRange) sorts any others with the duckdb command line, a run
// for each key range. What a key's rows are and
// how they are reduced is the kind's (Order); key order is always the
// unsigned order of the key's UTF-8 bytes.
package sorted

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"

	"github.com/varveio/swath/internal/dataset"
	"github.com/varveio/swath/internal/importer"
	"github.com/varveio/swath/internal/parquetout"
	"github.com/varveio/swath/internal/schema"
)

// BatchRows is the entries a Reader reads at once, and the rows of a batch
// the encoders are handed.
const BatchRows = 4096

// Reader reads one input's kept rows in input order. Each Read returns
// the kept rows of at most BatchRows entries, none when it keeps none of
// them, so its caller can stop between Reads; the rows are its own: their
// strings view memory the reader never reuses.
type Reader[P any] interface {
	Read() ([]schema.Row[P], error) // io.EOF after the last
}

// Order is a kind's rule for a run's rows: Add takes them as read, checks
// they are in the dataset's order (importer.OrderError when a key sorts
// before the last), orders or reduces each key's, and hands on what the
// dataset holds; Flush hands on what it held back, at the input's end.
type Order[P any] struct {
	Add   func([]schema.Row[P]) error
	Flush func() error
}

// Ascending is the Order of rows each of a key of its own: it hands the
// batches on as they come, having checked that every key is past the last.
func Ascending[P any](emit func([]schema.Row[P]) error) Order[P] {
	last := "" // no key is empty
	return Order[P]{
		Add: func(rows []schema.Row[P]) error {
			for i := range rows {
				if k := rows[i].Key; k <= last {
					return fmt.Errorf("%w: %w", importer.ErrMalformed, &importer.OrderError{Prev: last, Key: k, Repeat: k == last})
				}
				last = rows[i].Key
			}
			return emit(rows)
		},
		Flush: func() error { return nil },
	}
}

// Batch gathers the rows an Order hands on into batches of BatchRows.
type Batch[P any] struct{ rows []schema.Row[P] }

// Push adds r, and hands the batch to emit when it is full.
func (b *Batch[P]) Push(r schema.Row[P], emit func([]schema.Row[P]) error) error {
	if b.rows == nil {
		b.rows = make([]schema.Row[P], 0, BatchRows)
	}
	b.rows = append(b.rows, r)
	if len(b.rows) == BatchRows {
		return b.Flush(emit)
	}
	return nil
}

// Flush hands the rows held, if any, to emit, which keeps them.
func (b *Batch[P]) Flush(emit func([]schema.Row[P]) error) error {
	if len(b.rows) == 0 {
		return nil
	}
	out := b.rows
	b.rows = nil
	return emit(out)
}

// Run is a sorted run of the dataset: its parts, in key order, encoded
// into Dir (each at Dir/part-%05d.parquet) or, Dir "", uploaded, and its key
// range.
type Run struct {
	Parts    []dataset.Part
	Dir      string
	Min, Max string

	files    []int // the files the stream path read it from
	inMemory bool  // their rows sorted in memory
}

// SortByKey orders runs by their first keys.
func SortByKey(runs []*Run) {
	slices.SortFunc(runs, func(a, b *Run) int { return cmp.Or(strings.Compare(a.Min, b.Min), strings.Compare(a.Max, b.Max)) })
}

// NonEmpty drops runs with no parts (a range whose rows were all
// dropped), removing their directories.
func NonEmpty(runs []*Run) []*Run {
	out := runs[:0]
	for _, r := range runs {
		if len(r.Parts) == 0 {
			_ = os.RemoveAll(r.Dir)
			continue
		}
		out = append(out, r)
	}
	return out
}

// Place lays the runs (sorted by first key) end to end as the dataset's
// parts: each run must end before the next begins (PART-4: no key, and so
// no key's versions, in two parts; importer.Publish checks the parts).
func Place(runs []*Run) ([]dataset.Part, error) {
	var parts []dataset.Part
	for i, r := range runs {
		if i > 0 && !(runs[i-1].Max < r.Min) {
			return nil, &dataset.InvariantError{Reason: fmt.Sprintf("runs overlap: %.64q !< %.64q", runs[i-1].Max, r.Min)}
		}
		parts = append(parts, r.Parts...)
	}
	return parts, nil
}

// Rows is how many rows parts hold.
func Rows(parts []dataset.Part) int64 {
	var n int64
	for _, p := range parts {
		n += p.Rows
	}
	return n
}

// Encoder encodes sorted inputs into runs. Its methods may be called at
// once.
type Encoder[P any] struct {
	Out      importer.Output
	Schema   *schema.Schema[P]
	PartSize int64
	// Order makes a run's Order, which hands its rows to emit.
	Order func(emit func([]schema.Row[P]) error) Order[P]
	// Fail, if set, is told of a part's failure, an upload's say, when it
	// happens: it can stop a Reader that is waiting for rows.
	Fail func(error)

	seq atomic.Int64
}

// Encode reads every row of rd, in order, into a new run: parts of
// PartSize encoded bytes, with encoders column goroutines when it runs
// alone. A run of no rows has no parts.
func (e *Encoder[P]) Encode(ctx context.Context, rd Reader[P], encoders int) (*Run, error) {
	k, err := e.newSink(ctx, encoders)
	if err != nil {
		return nil, err
	}
	for {
		if ctx.Err() != nil {
			k.abort()
			return nil, context.Cause(ctx)
		}
		rows, err := rd.Read()
		if errors.Is(err, io.EOF) {
			return k.close()
		}
		if err == nil {
			err = k.order.Add(rows)
		}
		if err != nil {
			if cause := context.Cause(k.ctx); cause != nil {
				err = cause // a part failed first, or the import was cancelled
			}
			k.abort()
			return nil, err
		}
	}
}

// sink encodes one sorted run into parts through its own router, named as
// it numbers them: they go to dir, and are renamed into the dataset once
// every run is placed, or, dir "", are uploaded as they are encoded.
type sink[P any] struct {
	router *parquetout.Router[P]
	ctx    context.Context         // the uploads'; its cause is a part's failure
	cancel context.CancelCauseFunc // ends the uploads
	dir    string
	order  Order[P]
	rows   int64 // handed to router
}

func (e *Encoder[P]) newSink(ctx context.Context, encoders int) (*sink[P], error) {
	name := fmt.Sprintf("r%06d", e.seq.Add(1))
	k := &sink[P]{}
	ctx, k.cancel = context.WithCancelCause(ctx)
	k.ctx = ctx
	opt := parquetout.Options{PartSize: e.PartSize, Encoders: max(1, encoders), Fail: func(err error) {
		k.cancel(err)
		if e.Fail != nil {
			e.Fail(err)
		}
	}}
	if e.Out.Create != nil {
		opt.Create = func(ordinal int) (dataset.Artifact, error) { return e.Out.Create(ctx, name, ordinal) }
	} else {
		k.dir = filepath.Join(e.Out.Dir, name)
		if err := os.MkdirAll(k.dir, 0o755); err != nil {
			k.cancel(nil)
			return nil, err
		}
		opt.Open = func(p string) (*os.File, error) {
			return os.OpenFile(filepath.Join(k.dir, filepath.Base(p)), os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o644)
		}
	}
	r, err := parquetout.NewRouter(opt, e.Schema)
	if err != nil {
		k.cancel(nil)
		return nil, err
	}
	k.router = r
	k.order = e.Order(func(rows []schema.Row[P]) error {
		k.rows += int64(len(rows))
		return r.Write(ctx, [][]schema.Row[P]{rows})
	})
	return k, nil
}

// close ends the run and returns it, its parts holding every row the order
// handed on.
func (k *sink[P]) close() (*Run, error) {
	if err := k.order.Flush(); err != nil {
		k.abort()
		return nil, err
	}
	parts, err := k.router.Close()
	if err != nil {
		k.abort()
		return nil, err
	}
	k.cancel(nil)
	if written := Rows(parts); written != k.rows {
		_ = os.RemoveAll(k.dir)
		return nil, &dataset.InvariantError{Reason: fmt.Sprintf("a run of %d rows has %d in its parts", k.rows, written)}
	}
	r := &Run{Parts: parts, Dir: k.dir}
	if len(parts) > 0 {
		r.Min, r.Max = string(parts[0].MinKey), string(parts[len(parts)-1].MaxKey)
	}
	return r, nil
}

// abort stops the encoding and removes what it wrote (importer.Publish, what
// it uploaded).
func (k *sink[P]) abort() {
	k.cancel(nil)
	k.router.Abort()
	_ = os.RemoveAll(k.dir)
}
