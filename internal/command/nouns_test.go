// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package command

import (
	"slices"
	"testing"

	"github.com/varveio/swath/internal/registry"
	"github.com/varveio/swath/internal/schema"
)

// TestRowNounsByProvider: a run counts entries where its schema's rows
// include directories (runWith), which is a local or an HDFS listing
// only: every object store's rows stay objects (or rows, with
// --all-versions), as before HDFS, when the rule was the local scheme.
func TestRowNounsByProvider(t *testing.T) {
	var schemes []string
	for _, f := range registry.Factories() {
		schemes = append(schemes, f.Scheme)
		if len(f.Schemas) == 0 {
			t.Errorf("provider %q declares no schema", f.Scheme)
			continue
		}
		tree := f.Schemas[0].Containers != (schema.Match{})
		if want := f.Scheme == "" || f.Scheme == "hdfs"; tree != want {
			t.Errorf("provider %q: counts entries %v, want %v", f.Scheme, tree, want)
		}
	}
	// The check sees every provider (not vacuous).
	for _, s := range []string{"", "s3", "gs", "az", "vercel", "hdfs"} {
		if !slices.Contains(schemes, s) {
			t.Errorf("no provider %q registered: %q", s, schemes)
		}
	}
}
