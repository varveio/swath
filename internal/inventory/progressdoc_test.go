// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package inventory

import (
	"os"
	"reflect"
	"strings"
	"testing"

	"github.com/varveio/swath/docs"
)

// TestDocsProgressSchema checks the lookup column for every JSON field,
// including the full paths of the ordering gauges and their peaks.
func TestDocsProgressSchema(t *testing.T) {
	b, err := os.ReadFile(docs.Path(t, "reference/progress.md"))
	if err != nil {
		t.Fatal(err)
	}
	fields := make(map[string]bool)
	for line := range strings.SplitSeq(string(b), "\n") {
		row, ok := strings.CutPrefix(line, "| ")
		if !ok {
			continue
		}
		cell, _, _ := strings.Cut(row, "|")
		for name := range strings.SplitSeq(strings.TrimSpace(cell), ", ") {
			fields[name] = true
		}
	}
	check := func(prefix string, ty reflect.Type) {
		for i := range ty.NumField() {
			field := ty.Field(i)
			name, _, _ := strings.Cut(field.Tag.Get("json"), ",")
			if name == "" {
				continue
			}
			path := prefix + name
			if !fields["`"+path+"`"] {
				t.Errorf("progress field %q is missing from the field tables", path)
			}
		}
	}
	var sample ProgressSnapshot
	check("", reflect.TypeOf(sample))
	check("order.", reflect.TypeOf(sample.Order).Elem())
}
