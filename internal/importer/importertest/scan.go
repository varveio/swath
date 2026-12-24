// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package importertest

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	seekparquet "github.com/varveio/seekparquet/go"

	"github.com/varveio/swath/internal/schema"
	"github.com/varveio/swath/reader"
)

// Scan is the dataset in dir read with the public reader, its schema
// checked: each row as KEY then COLUMN=VALUE for every column of cols that
// is not null, a time in RFC 3339.
func Scan(t *testing.T, dir string, cols []schema.Spec) []string {
	t.Helper()
	ctx := context.Background()
	d, err := reader.OpenDir(ctx, dir, seekparquet.OpenOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	if err := d.CheckSchema(ctx); err != nil {
		t.Fatalf("CheckSchema: %v", err)
	}
	var names []string
	types := map[string]schema.Type{}
	for _, c := range cols {
		names = append(names, c.Name)
		types[c.Name] = c.Type
	}
	var out []string
	err = d.SeekParquet().Scan(ctx, seekparquet.Query{Columns: names}, nil, func(b *seekparquet.Batch) error {
		for i := range b.Len() {
			r := b.Row(i)
			f := []string{string(r.Key)}
			for j, c := range r.Columns {
				v := r.Values[j]
				if v.IsNull() {
					continue
				}
				s := ""
				switch types[c] {
				case schema.String:
					s = string(v.Bytes())
				case schema.Bool:
					s = fmt.Sprint(v.Boolean())
				case schema.TimestampMicros:
					s = time.UnixMicro(v.Int64()).UTC().Format(time.RFC3339Nano)
				default:
					s = fmt.Sprint(v.Int64())
				}
				f = append(f, c+"="+s)
			}
			out = append(out, strings.Join(f, " "))
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	return out
}

// SameRows fails the test at the first row of got, a Scan, that is not want's.
func SameRows(t *testing.T, got, want []string) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("%d rows, want %d: %q", len(got), len(want), got[:min(len(got), 20)])
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("row %d:\n got %q\nwant %q", i, got[i], want[i])
		}
	}
}
