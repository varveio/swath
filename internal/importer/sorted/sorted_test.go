// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package sorted

import (
	"errors"
	"os"
	"testing"

	"github.com/varveio/swath/internal/dataset"
)

// TestRunRows: a run whose parts do not hold every row handed on is refused,
// and removed.
func TestRunRows(t *testing.T) {
	e := &Encoder[from]{Work: t.TempDir(), Schema: &fromSchema, PartSize: 1 << 20, Order: func(emit func([]row) error) Order[from] {
		return Order[from]{Add: emit, Flush: func() error { return nil }}
	}}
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
