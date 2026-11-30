// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package localfs

import (
	"testing"

	"github.com/varveio/swath/reader"
)

// TestRecorded: the options a saved local listing's metadata records are
// its tier and its link targets; a listing that is not a local one, or
// records no tier, no list of columns, an unknown tier or a column its
// tier does not read, is refused.
func TestRecorded(t *testing.T) {
	local, s3 := "local", "s3"
	tier := func(s string) *string { return &s }
	meta := func(kind *string, c *reader.Collected) reader.Metadata {
		return reader.Metadata{SchemaID: reader.LocalV1, Source: &reader.SourceInfo{Kind: kind}, Collected: c}
	}

	for _, tc := range []struct {
		c    reader.Collected
		want Options
	}{
		{reader.Collected{Metadata: tier("stat"), Columns: []string{"link_target"}}, Options{Fields: Stat, LinkTarget: true}},
		{reader.Collected{Metadata: tier("stat"), Columns: []string{}}, Options{Fields: Stat}},
		{reader.Collected{Metadata: tier("statx"), Columns: []string{"link_target"}}, Options{Fields: Statx, LinkTarget: true}},
		{reader.Collected{Metadata: tier("names"), Columns: []string{}}, Options{Fields: Names}},
	} {
		got, err := Recorded(meta(&local, &tc.c))
		if err != nil || got.Fields != tc.want.Fields || got.LinkTarget != tc.want.LinkTarget {
			t.Errorf("%s %q: %+v, %v; want %+v", *tc.c.Metadata, tc.c.Columns, got, err, tc.want)
		}
	}

	for name, m := range map[string]reader.Metadata{
		"another kind of source": meta(&s3, &reader.Collected{Metadata: tier("stat"), Columns: []string{}}),
		"no source":              {SchemaID: reader.LocalV1, Collected: &reader.Collected{Metadata: tier("stat"), Columns: []string{}}},
		"another schema":         {SchemaID: reader.S3ObjectsV1, Source: &reader.SourceInfo{Kind: &local}, Collected: &reader.Collected{Metadata: tier("stat"), Columns: []string{}}},
		"nothing collected":      meta(&local, nil),
		"no tier":                meta(&local, &reader.Collected{Columns: []string{}}),
		"no list of columns":     meta(&local, &reader.Collected{Metadata: tier("stat")}),
		"an unknown tier":        meta(&local, &reader.Collected{Metadata: tier("deep"), Columns: []string{}}),
		"another column":         meta(&local, &reader.Collected{Metadata: tier("stat"), Columns: []string{"link_target", "owner_id"}}),
		"link targets at names":  meta(&local, &reader.Collected{Metadata: tier("names"), Columns: []string{"link_target"}}),
	} {
		if _, err := Recorded(m); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
}
