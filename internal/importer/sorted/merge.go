// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package sorted

import (
	"container/heap"
	"context"
	"errors"
	"io"

	"github.com/varveio/swath/internal/importer"
	"github.com/varveio/swath/internal/schema"
)

// merge reads inputs that are each sorted by key as one that is; a key's
// rows come input by input, for the kind's Order to arrange.
type merge[P any] struct {
	in   []Input[P]
	h    mergeHeap[P]
	open bool
}

func (m *merge[P]) Read() ([]schema.Row[P], error) {
	if len(m.in) == 1 {
		return m.in[0].Read()
	}
	if !m.open {
		m.open = true
		for i, rd := range m.in {
			c := &cursor[P]{rd: rd, at: i}
			switch err := c.fill(); {
			case err == nil:
				m.h = append(m.h, c)
			case !errors.Is(err, io.EOF):
				return nil, err
			}
		}
		heap.Init(&m.h)
	}
	switch len(m.h) {
	case 0:
		return nil, io.EOF
	case 1: // the last input's batches as they are
		c := m.h[0]
		if c.i < len(c.rows) {
			rows := c.rows[c.i:]
			c.i = len(c.rows)
			return rows, nil
		}
		return c.rd.Read()
	}
	out := make([]schema.Row[P], 0, BatchRows)
	for len(out) < BatchRows && len(m.h) > 1 {
		c := m.h[0]
		out = append(out, c.rows[c.i])
		c.i++
		switch err := c.fill(); {
		case err == nil:
			heap.Fix(&m.h, 0)
		case errors.Is(err, io.EOF):
			heap.Pop(&m.h)
		default:
			return nil, err
		}
	}
	return out, nil
}

func (m *merge[P]) Close() error {
	var errs []error
	for _, rd := range m.in {
		errs = append(errs, rd.Close())
	}
	return errors.Join(errs...)
}

// cursor is an input's next row, rows[i].
type cursor[P any] struct {
	rd   Reader[P]
	at   int // its place among the inputs
	rows []schema.Row[P]
	i    int
}

// fill reads on until there is a next row; io.EOF after the last.
func (c *cursor[P]) fill() (err error) {
	for c.i == len(c.rows) && err == nil {
		c.i = 0
		c.rows, err = c.rd.Read()
	}
	return err
}

type mergeHeap[P any] []*cursor[P]

func (h mergeHeap[P]) Len() int { return len(h) }
func (h mergeHeap[P]) Less(a, b int) bool {
	ka, kb := h[a].rows[h[a].i].Key, h[b].rows[h[b].i].Key
	return ka < kb || ka == kb && h[a].at < h[b].at
}
func (h mergeHeap[P]) Swap(a, b int) { h[a], h[b] = h[b], h[a] }
func (h *mergeHeap[P]) Push(x any)   { *h = append(*h, x.(*cursor[P])) }
func (h *mergeHeap[P]) Pop() any {
	old := *h
	x := old[len(old)-1]
	*h = old[:len(old)-1]
	return x
}

// checked is a file whose keys must not descend.
type checked[P any] struct {
	Input[P]
	file int
	last string
}

// descent is file's rows not sorted by key.
type descent struct {
	file int
	err  *importer.OrderError
}

func (d *descent) Error() string { return d.err.Error() }

func (c *checked[P]) Read() ([]schema.Row[P], error) {
	rows, err := c.Input.Read()
	for i := range rows {
		if rows[i].Key < c.last {
			return nil, &descent{c.file, &importer.OrderError{Prev: c.last, Key: rows[i].Key}}
		}
		c.last = rows[i].Key
	}
	return rows, err
}

// ahead reads an input on a goroutine of its own, so that files merged are
// decoded at once.
type ahead[P any] struct {
	ctx     context.Context
	stop    context.CancelFunc
	batches chan batch[P] // closed once the input is
	closed  error         // what closing it said
}

type batch[P any] struct {
	rows []schema.Row[P]
	err  error
}

func readAhead[P any](ctx context.Context, rd Input[P]) *ahead[P] {
	a := &ahead[P]{batches: make(chan batch[P], 1)}
	a.ctx, a.stop = context.WithCancel(ctx)
	go func() {
		defer close(a.batches)
		defer func() { a.closed = rd.Close() }()
		for a.ctx.Err() == nil {
			rows, err := rd.Read()
			select {
			case a.batches <- batch[P]{rows, err}:
			case <-a.ctx.Done():
				return
			}
			if err != nil {
				return
			}
		}
	}()
	return a
}

func (a *ahead[P]) Read() ([]schema.Row[P], error) {
	select {
	case b, ok := <-a.batches:
		if !ok { // canceled, as no Read follows the last batch's error
			return nil, context.Cause(a.ctx)
		}
		return b.rows, b.err
	case <-a.ctx.Done():
		return nil, context.Cause(a.ctx)
	}
}

// Close, which no Read may follow, stops the reading and closes the file.
func (a *ahead[P]) Close() error {
	a.stop()
	for range a.batches {
	}
	return a.closed
}

// rowsReader reads rows held in memory.
type rowsReader[P any] struct{ rows []schema.Row[P] }

func (r *rowsReader[P]) Read() ([]schema.Row[P], error) {
	if len(r.rows) == 0 {
		return nil, io.EOF
	}
	n := min(BatchRows, len(r.rows))
	out := r.rows[:n]
	r.rows = r.rows[n:]
	return out, nil
}

func (r *rowsReader[P]) Close() error { return nil }
