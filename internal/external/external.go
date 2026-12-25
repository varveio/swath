// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

// Package external is the rows of a listing Swath did not make, of a source
// it has no provider for: swath/external-entries/v1, a tree's entries by
// path, with whatever else the listing says of each as extra columns. No
// provider writes them, so the package stands beside the providers':
// swath import listing writes the schema, and registry reads it.
package external

import (
	"slices"

	"github.com/varveio/swath/internal/schema"
	"github.com/varveio/swath/reader"
)

// SourceKind is the source.kind of a dataset of these rows.
const SourceKind = "external"

// The kinds of an entry, the values of the kind column.
const (
	KindFile     = "file"
	KindDir      = "dir"
	KindSymlink  = "symlink"
	KindHardlink = "hardlink"
	KindOther    = "other"
)

// Kinds are the values the kind column takes.
var Kinds = []string{KindFile, KindDir, KindSymlink, KindHardlink, KindOther}

// Value is a column's value: Str for strings and bytes, Int for integers,
// times (UTC epoch microseconds) and booleans (0 or 1). The zero Value is
// null.
type Value struct {
	Str string
	Int int64
	Set bool
}

// Entry is a row's payload.
type Entry struct {
	Size       Value
	Modified   Value
	Kind       string
	LinkTarget Value
	// Extra are the values of the extra columns, in NewSchema's order; nil
	// when the row has none.
	Extra []Value
}

// Row is one entry.
type Row = schema.Row[Entry]

// linkMax is the longest link target, Linux's PATH_MAX as a listed tree's.
const linkMax = 4096

// Schema is swath/external-entries/v1 without extra columns.
var Schema = schema.Bind(reader.ExternalV1, schema.Schema[Entry]{
	Info: schema.Info{Name: "swath_listing", Containers: schema.Match{Column: "kind", Value: KindDir},
		Links: schema.Match{Column: "kind", Value: KindSymlink}},
	Columns: []schema.Column[Entry]{
		{Int: func(e *Entry) (int64, bool) { return e.Size.Int, e.Size.Set }},
		{Int: func(e *Entry) (int64, bool) { return e.Modified.Int, e.Modified.Set }},
		{Str: func(e *Entry) (string, bool) { return e.Kind, true }, Values: Kinds[:3]},
		{Spec: schema.Spec{MaxBytes: linkMax}, Str: func(e *Entry) (string, bool) { return e.LinkTarget.Str, e.LinkTarget.Set }},
	},
	Bytes: func(e *Entry) int64 { return int64(len(e.Kind)) + 16 + textBytes(e) + 8*int64(len(e.Extra)) },
	Heap:  func(e *Entry) int64 { return textBytes(e) + valueBytes*int64(len(e.Extra)) },
})

// valueBytes is the memory of a Value.
const valueBytes = 32

func textBytes(e *Entry) int64 {
	n := len(e.LinkTarget.Str)
	for i := range e.Extra {
		n += len(e.Extra[i].Str)
	}
	return int64(n)
}

// NewSchema is Schema with the columns extra after its own, the i-th read
// from Entry.Extra[i]; none is a name of the schema's.
func NewSchema(extra []schema.Spec) *schema.Schema[Entry] {
	s := Schema
	s.Columns = slices.Clone(s.Columns)
	for i, spec := range extra {
		c := schema.Column[Entry]{Spec: spec}
		get := func(e *Entry) Value {
			if e.Extra == nil {
				return Value{}
			}
			return e.Extra[i]
		}
		switch spec.Type {
		case schema.String, schema.Binary:
			c.Str = func(e *Entry) (string, bool) { v := get(e); return v.Str, v.Set }
		case schema.Bool:
			c.Bool = func(e *Entry) (bool, bool) { v := get(e); return v.Int != 0, v.Set }
		default:
			c.Int = func(e *Entry) (int64, bool) { v := get(e); return v.Int, v.Set }
		}
		s.Columns = append(s.Columns, c)
	}
	return &s
}
