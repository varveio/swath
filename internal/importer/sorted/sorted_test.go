// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package sorted

import (
	"errors"
	"os"
	"slices"
	"testing"

	"github.com/varveio/swath/internal/dataset"
	"github.com/varveio/swath/internal/importer"
	"github.com/varveio/swath/internal/schema"
)

// TestRunRows: a run whose parts do not hold every row handed on is refused,
// and removed.
func TestRunRows(t *testing.T) {
	e := newEncoder(t)
	for lost := range int64(2) {
		k, err := e.newSink(t.Context(), 1)
		if err != nil {
			t.Fatal(err)
		}
		if err := k.order.Add([]row{{Key: "a"}, {Key: "b"}}); err != nil {
			t.Fatal(err)
		}
		k.rows += lost
		r, err := k.close()
		var ie *dataset.InvariantError
		if errors.As(err, &ie) != (lost > 0) || lost == 0 && (err != nil || r.Parts[0].Rows != 2) {
			t.Errorf("%d rows lost: %v", lost, err)
		}
		if _, err := os.Stat(k.dir); os.IsNotExist(err) != (lost > 0) {
			t.Errorf("%d rows lost: %v", lost, err)
		}
	}
}

// TestAscending: rows are handed on while every key is past the last, also
// from one batch to the next; one that is not is an importer.OrderError,
// and malformed.
func TestAscending(t *testing.T) {
	for _, c := range []struct {
		batches [][]string
		want    error
	}{
		{[][]string{{"a", "a-", "a/"}, {"a/b"}}, nil},
		{[][]string{{"b", "a"}}, &importer.OrderError{Prev: "b", Key: "a"}},
		{[][]string{{"a", "b"}, {"b"}}, &importer.OrderError{Prev: "b", Key: "b", Repeat: true}},
	} {
		var emitted []string
		o := Ascending(func(rows []schema.Row[int]) error {
			for i := range rows {
				emitted = append(emitted, rows[i].Key)
			}
			return nil
		})
		var err error
		for _, b := range c.batches {
			rows := make([]schema.Row[int], len(b))
			for i := range b {
				rows[i].Key = b[i]
			}
			if err = o.Add(rows); err != nil {
				break
			}
		}
		var got *importer.OrderError
		if c.want == nil {
			if err != nil || !slices.Equal(emitted, slices.Concat(c.batches...)) {
				t.Errorf("%q: %v, handed on %q", c.batches, err, emitted)
			}
		} else if !errors.As(err, &got) || got.Error() != c.want.Error() || !errors.Is(err, importer.ErrMalformed) {
			t.Errorf("%q: %v, want %v", c.batches, err, c.want)
		}
	}
}
