// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package inventory

import (
	"bytes"
	"encoding/json"
	"testing"
	"time"

	seekparquet "github.com/varveio/seekparquet/go"
	"github.com/varveio/swath/internal/dataset"
	"github.com/varveio/swath/internal/source"
	"github.com/varveio/swath/internal/source/localfs"
	"github.com/varveio/swath/reader"
)

// The provider's count survives the manifest writer and both metadata readers.
// Zero is measured; nil is unknown (older datasets or a non-local source).
func TestVanishedDirectoryCoverage(t *testing.T) {
	zero, one := int64(0), int64(1)
	for _, want := range []*int64{nil, &zero, &one} {
		rep := source.Report{Coverage: source.Coverage{Complete: true, StopReason: source.StopEndOfScope, VanishedDirs: want}}
		meta := manifestMeta(localfs.Schema.Info, source.Locator{Kind: "local", Root: "/data"}, &rep, time.Now(), time.Now())
		m := dataset.Manifest{FormatVersion: int(seekparquet.FormatVersion), DraftRevision: int(seekparquet.DraftRevision), SchemaID: meta.SchemaID, Key: seekparquet.Key{Column: "key", Unique: true},
			Coverage: meta.Coverage, Source: meta.Source, Scope: meta.Scope}
		b, err := json.Marshal(m)
		if err != nil {
			t.Fatal(err)
		}
		if bytes.Contains(b, []byte(`"vanished_dirs"`)) != (want != nil) {
			t.Fatalf("vanished_dirs must be present only when measured: %s", b)
		}
		var back dataset.Manifest
		if err := json.Unmarshal(b, &back); err != nil {
			t.Fatal(err)
		}
		sm, err := seekparquet.ParseManifest(b, dataset.ManifestLimits)
		if err != nil {
			t.Fatal(err)
		}
		rm, err := reader.ParseMetadata(seekparquet.Metadata{SchemaID: sm.SchemaID, Extensions: sm.Extensions})
		if err != nil {
			t.Fatal(err)
		}
		for _, got := range []*int64{back.Coverage.VanishedDirs, rm.Coverage.VanishedDirs} {
			if (got == nil) != (want == nil) || got != nil && *got != *want {
				t.Fatalf("vanished_dirs got %v, want %v; manifest %s", got, want, b)
			}
		}
	}
}
