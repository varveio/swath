// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package refresh

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"testing"

	"github.com/varveio/swath/internal/bind"
	"github.com/varveio/swath/internal/dataset"
	"github.com/varveio/swath/internal/order"
	"github.com/varveio/swath/internal/schema"
	"github.com/varveio/swath/internal/source"
	"github.com/varveio/swath/internal/source/localfs"
	"github.com/varveio/swath/reader"
	"github.com/varveio/swath/reader/listing"
)

// TestReplaced: the key ranges a prefix names under each key rule. An
// object prefix names every key that begins with it; a tree's directory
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
		want   []string
	}{
		{reader.S3ObjectsV1, "logs/2026", []string{`"logs/2026"-"logs/2027"`}},
		{reader.GCSObjectsV1, "a/ÿ", []string{`"a/ÿ"-"a/\xc3\xc0"`}},
		{reader.AzureObjectsV1, "a/b/", []string{`"a/b/"-"a/b0"`}},
		{reader.LocalV1, "f/", []string{`"f"-"f\x00"`, `"f/"-"f0"`}},
		{reader.LocalV1, "a/b/c/", []string{`"a"-"a\x00"`, `"a/"-"a/\x00"`, `"a/b"-"a/b\x00"`, `"a/b/"-"a/b/\x00"`, `"a/b/c"-"a/b/c\x00"`, `"a/b/c/"-"a/b/c0"`}},
		{reader.LocalV1, "\xff/", []string{`"\xff"-"\xff\x00"`, `"\xff/"-"\xff0"`}},
		{reader.HDFSEntriesV1, "a/b/", []string{`"a"-"a\x00"`, `"a/"-"a/\x00"`, `"a/b"-"a/b\x00"`, `"a/b/"-"a/b0"`}},
	} {
		rule, err := ruleOf(tc.id)
		if err == nil {
			err = rule.checkPrefix(tc.prefix)
		}
		if err != nil {
			t.Errorf("%s %q: %v", tc.id, tc.prefix, err)
			continue
		}
		if got := keys(rule.replaced("", tc.prefix)); !slices.Equal(got, tc.want) {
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
		{reader.HDFSEntriesV1, "a"},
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

// emptyDirectory is a keyed listing of a directory that is there and
// holds nothing: its lookup answers the directory's row, and its run
// lists no row.
type emptyDirectory struct {
	s   *schema.Schema[schema.Ref]
	row schema.Row[schema.Ref]
}

func (l emptyDirectory) Schema() *schema.Schema[schema.Ref] { return l.s }

func (l emptyDirectory) Run(context.Context, bind.Env, bind.Output) (order.Stats, error) {
	return order.Stats{}, nil
}

func (l emptyDirectory) Report() source.Report {
	return source.Report{Coverage: source.Coverage{Prefix: l.row.Key, Complete: true, StopReason: source.StopEndOfScope}}
}

func (l emptyDirectory) Workers() int { return 1 }

func (l emptyDirectory) Lookup(context.Context, string) (bind.Found, error) {
	return bind.Found{State: listing.LookupPresent, Row: l.row, Entry: listing.Entry{Key: []byte(l.row.Key), Kind: listing.KindDir}}, nil
}

// TestKeyedEmptyDirectoryIsPresent: under object keys, a directory its
// listing's lookup finds and whose listing holds nothing is not absent:
// its own row is the one part written, and its entry is handed on.
func TestKeyedEmptyDirectoryIsPresent(t *testing.T) {
	s, ref := schema.Erased(&localfs.Schema)
	row := ref([]localfs.Row{{Key: "d/", Data: localfs.Entry{Kind: localfs.KindDir}}})[0]
	ds := t.TempDir()
	dir, err := dataset.OpenDir(ds)
	if err != nil {
		t.Fatal(err)
	}
	defer dir.Close()

	r := &reading{l: emptyDirectory{s: s, row: row}, rule: objectKeys, prefix: "d/", budget: 1 << 20, st: newStaging(dir, ds)}
	defer r.st.remove()
	got, err := r.run(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if got.absent || len(got.parts) != 1 || got.parts[0].Rows != 1 || got.summary.Entries != 1 || len(got.windows) != 1 {
		t.Fatalf("an empty directory that is there: absent %v, %d parts, %d entries, %d windows; want its own row written and it present",
			got.absent, len(got.parts), got.summary.Entries, len(got.windows))
	}
}

// TestAdmitScope: a tree's listing of a directory admits a refresh of a
// directory below it, and replaces no key at or above its own; a local
// listing must be of the whole root, whatever its scope; an object
// listing of a prefix admits any prefix that begins with it.
func TestAdmitScope(t *testing.T) {
	str := func(s string) *string { return &s }
	whole, of := &reader.Scope{Kind: str("whole")}, func(p string) *reader.Scope { return &reader.Scope{Kind: str("prefix"), Prefix: &p} }
	for _, tc := range []struct {
		id       reader.SchemaID
		scope    *reader.Scope
		prefix   string
		root     string   // admitted, the directory below which ranges are restated
		replaced []string // their starts
	}{
		{reader.HDFSEntriesV1, whole, "a/b/", "", []string{"a", "a/", "a/b", "a/b/"}},
		{reader.HDFSEntriesV1, of("a/"), "a/b/", "a/", []string{"a/b", "a/b/"}},
		{reader.HDFSEntriesV1, of("a/"), "a/b/c/", "a/", []string{"a/b", "a/b/", "a/b/c", "a/b/c/"}},
		{reader.LocalV1, whole, "a/b/", "", []string{"a", "a/", "a/b", "a/b/"}},
		{reader.S3ObjectsV1, of("a/"), "a/b", "", []string{"a/b"}},
	} {
		rule, _ := ruleOf(tc.id)
		root, err := rule.admitScope(tc.id, tc.scope, tc.prefix)
		var starts []string
		for _, r := range rule.replaced(root, tc.prefix) {
			starts = append(starts, string(r.Start))
		}
		if err != nil || root != tc.root || !slices.Equal(starts, tc.replaced) {
			t.Errorf("%s %+v %q: %q, %q, %v; want %q, %q", tc.id, tc.scope, tc.prefix, root, starts, err, tc.root, tc.replaced)
		}
	}
	for _, tc := range []struct {
		id     reader.SchemaID
		scope  *reader.Scope
		prefix string
	}{
		{reader.LocalV1, of("a/"), "a/b/"},
		{reader.LocalV1, of(""), "a/"},
		{reader.HDFSEntriesV1, of("a/"), "a/"},
		{reader.HDFSEntriesV1, of("a/"), "ab/"},
		{reader.HDFSEntriesV1, of("a"), "a/b/"},
		{reader.HDFSEntriesV1, of(""), "a/"},
		{reader.HDFSEntriesV1, &reader.Scope{Kind: str("other")}, "a/"},
		{reader.HDFSEntriesV1, nil, "a/"},
		{reader.S3ObjectsV1, of("a/"), "b"},
	} {
		rule, _ := ruleOf(tc.id)
		if _, err := rule.admitScope(tc.id, tc.scope, tc.prefix); !errors.Is(err, ErrIncompatibleDataset) {
			t.Errorf("%s %+v %q: %v, want ErrIncompatibleDataset", tc.id, tc.scope, tc.prefix, err)
		}
	}
}
