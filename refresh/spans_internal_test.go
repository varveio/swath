// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package refresh

import (
	"errors"
	"fmt"
	"slices"
	"testing"

	"github.com/varveio/swath/internal/schema"
	"github.com/varveio/swath/internal/source/localfs"
	"github.com/varveio/swath/reader"
	"github.com/varveio/swath/reader/listing"
)

// TestReplaced: the key ranges a prefix names under each key rule. An
// object prefix names every key that begins with it, or, listed from
// inside a directory, every such key after its own; a local directory
// names its file key and its subtree, and both keys of each directory
// above it. A prefix of the wrong form for the rule is
// listing.ErrInvalidRequest, and a schema this build does not know
// ErrIncompatibleDataset.
func TestReplaced(t *testing.T) {
	keys := func(rs []keyRange) []string {
		var out []string
		for _, r := range rs {
			out = append(out, fmt.Sprintf("%q-%q", r.Start, r.End))
		}
		return out
	}
	for _, tc := range []struct {
		id     reader.SchemaID
		prefix string
		below  bool
		want   []string
	}{
		{reader.S3ObjectsV1, "logs/2026", false, []string{`"logs/2026"-"logs/2027"`}},
		{reader.GCSObjectsV1, "a/ÿ", false, []string{`"a/ÿ"-"a/\xc3\xc0"`}},
		{reader.AzureObjectsV1, "a/b/", true, []string{`"a/b/\x00"-"a/b0"`}},
		{reader.LocalV1, "f/", false, []string{`"f"-"f\x00"`, `"f/"-"f0"`}},
		{reader.LocalV1, "a/b/c/", false, []string{`"a"-"a\x00"`, `"a/"-"a/\x00"`, `"a/b"-"a/b\x00"`, `"a/b/"-"a/b/\x00"`, `"a/b/c"-"a/b/c\x00"`, `"a/b/c/"-"a/b/c0"`}},
		{reader.LocalV1, "\xff/", false, []string{`"\xff"-"\xff\x00"`, `"\xff/"-"\xff0"`}},
	} {
		rule, err := ruleOf(tc.id)
		if err == nil {
			err = rule.checkPrefix(tc.prefix)
		}
		if err != nil {
			t.Errorf("%s %q: %v", tc.id, tc.prefix, err)
			continue
		}
		if got := keys(rule.replaced(tc.prefix, tc.below)); !slices.Equal(got, tc.want) {
			t.Errorf("%s %q: %q, want %q", tc.id, tc.prefix, got, tc.want)
		}
	}

	for _, tc := range []struct {
		id     reader.SchemaID
		prefix string
	}{
		{reader.S3ObjectsV1, "a/\xff"},
		{reader.LocalV1, "f"},
		{reader.LocalV1, "/"},
		{reader.LocalV1, "a//b/"},
		{reader.LocalV1, "a/../b/"},
		{reader.LocalV1, "./"},
	} {
		rule, err := ruleOf(tc.id)
		if err != nil {
			t.Fatal(err)
		}
		if err := rule.checkPrefix(tc.prefix); !errors.Is(err, listing.ErrInvalidRequest) {
			t.Errorf("%s %q: %v, want listing.ErrInvalidRequest", tc.id, tc.prefix, err)
		}
	}
	if _, err := ruleOf("swath/unknown/v9"); !errors.Is(err, ErrIncompatibleDataset) {
		t.Errorf("an unknown schema: %v, want ErrIncompatibleDataset", err)
	}
}

// TestLinkCheck: in a listing that collected link targets, a symbolic
// link's row without its target is found missing; a link with one, an
// entry of another kind, and any row of a listing that collected none
// are not.
func TestLinkCheck(t *testing.T) {
	s, ref := schema.Erased(&localfs.Schema)
	rows := ref([]localfs.Row{
		{Key: "l", Data: localfs.Entry{Kind: localfs.KindSymlink}},
		{Key: "m", Data: localfs.Entry{Kind: localfs.KindSymlink, LinkTarget: "f", Present: localfs.HasLink}},
		{Key: "f", Data: localfs.Entry{Kind: localfs.KindFile}},
	})

	c := linksOf(s, []string{"link_target"})
	if c == nil {
		t.Fatal("no link check for a listing that collected link_target")
	}
	for i, want := range []bool{true, false, false} {
		if got := c.missing(&rows[i]); got != want {
			t.Errorf("row %q: missing %v, want %v", rows[i].Key, got, want)
		}
	}
	if linksOf(s, nil) != nil {
		t.Error("a link check for a listing that collected no column")
	}
}
