// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

//go:build linux || darwin

package refresh_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"
	"os"
	"path"
	"path/filepath"
	"testing"

	"github.com/parquet-go/parquet-go"
	seekparquet "github.com/varveio/seekparquet/go"
	"github.com/varveio/seekparquet/go/write"

	"github.com/varveio/swath/refresh"
)

// TestApplyPatchRefusesUntrustedParts: a part whose first and last rows
// lie in the walked range but whose middle rows do not, one without a
// column of the listing's schema, one with a page of values that does not
// decode, one with no rows, one a reader of SeekParquet does not read, or
// one whose rows a reader of the listing refuses though SeekParquet reads
// them (a negative size, a kind swath does not write) is ErrInvalidPatch,
// though what a replacement of the ranges reads of it (its footer and the
// keys at its ends) is sound; and the listing's directory holds nothing of
// it after.
func TestApplyPatchRefusesUntrustedParts(t *testing.T) {
	root := filepath.Join(t.TempDir(), "tree")
	mk(t, root, baseTree...)
	ds := listTree(t, root)
	first := initialDigest(t, ds)
	mk(t, root, "f/mmmm", "f/zz")
	src := openSource(t, root)

	// tampered is set by a case's tamper once it has changed a part.
	var tampered bool
	for _, tc := range []struct {
		name   string
		tamper func(t *testing.T, dir string, part refresh.PatchPart) refresh.PatchPart
	}{
		{"middle rows outside the prefix", func(t *testing.T, dir string, part refresh.PatchPart) refresh.PatchPart {
			return rewritePart(t, dir, part, rewrite{rekey: map[string]string{"f/sub/y": "g/sub/y"}, rekeyed: &tampered})
		}},
		{"a column of the schema missing", func(t *testing.T, dir string, part refresh.PatchPart) refresh.PatchPart {
			tampered = true
			return rewritePart(t, dir, part, rewrite{drop: "uid"})
		}},
		{"a page of values that does not decode", func(t *testing.T, dir string, part refresh.PatchPart) refresh.PatchPart {
			return rewritePart(t, dir, part, rewrite{edit: func(b []byte) []byte {
				end := columnChunkEnd(t, b, "size")
				b[end-1] ^= 0xff
				tampered = true
				return b
			}})
		}},
		{"no rows", func(t *testing.T, dir string, part refresh.PatchPart) refresh.PatchPart {
			if tampered {
				return part // one part emptied: two would be one part named twice
			}
			tampered = true
			return rewritePart(t, dir, part, rewrite{empty: true})
		}},
		{"a part that says it is encrypted", func(t *testing.T, dir string, part refresh.PatchPart) refresh.PatchPart {
			return rewritePart(t, dir, part, rewrite{edit: func(b []byte) []byte {
				copy(b[len(b)-4:], "PARE")
				tampered = true
				return b
			}})
		}},
		{"a negative size", func(t *testing.T, dir string, part refresh.PatchPart) refresh.PatchPart {
			tampered = true
			return rewritePart(t, dir, part, rewrite{set: map[string]parquet.Value{"size": parquet.Int64Value(-1)}})
		}},
		{"a kind swath does not write", func(t *testing.T, dir string, part refresh.PatchPart) refresh.PatchPart {
			tampered = true
			return rewritePart(t, dir, part, rewrite{set: map[string]parquet.Value{"kind": parquet.ByteArrayValue([]byte("socket?"))}})
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p, _, dir := readPatch(t, src, ds, first, "f/")
			tampered = false
			for i := range p.Parts {
				p.Parts[i] = tc.tamper(t, dir, p.Parts[i])
			}
			if !tampered {
				t.Fatal("no part was changed")
			}
			_, err := refresh.ApplyPatch(context.Background(), applyRequest(ds, first, p, dir))
			if !errors.Is(err, refresh.ErrInvalidPatch) {
				t.Fatalf("ApplyPatch: %v, want ErrInvalidPatch", err)
			}
			assertNothingStaged(t, ds)
		})
	}

	// The same part, written again plainly, is applied: what refuses each
	// case above is its tamper alone.
	p, _, dir := readPatch(t, src, ds, first, "f/")
	for i := range p.Parts {
		p.Parts[i] = rewritePart(t, dir, p.Parts[i], rewrite{})
	}
	if _, err := refresh.ApplyPatch(context.Background(), applyRequest(ds, first, p, dir)); err != nil {
		t.Fatalf("ApplyPatch of the part written again: %v", err)
	}
}

// rewrite is how rewritePart changes a part: drop names a column to
// leave out; set gives a column a value in every row; empty writes no
// row; rekey gives keys a new key after the writer has checked their
// order, setting rekeyed when it does; edit changes the bytes written,
// when it is not nil.
type rewrite struct {
	drop    string
	set     map[string]parquet.Value
	empty   bool
	rekey   map[string]string
	rekeyed *bool
	edit    func([]byte) []byte
}

// rewritePart writes the rows of part, a file of a patch in dir, again as
// a new part beside it, a row to a page, changed as how says, and returns
// the new part, named by its bytes.
func rewritePart(t *testing.T, dir string, part refresh.PatchPart, how rewrite) refresh.PatchPart {
	t.Helper()
	b, err := os.ReadFile(filepath.Join(dir, filepath.FromSlash(part.Path)))
	if err != nil {
		t.Fatal(err)
	}
	pf, err := parquet.OpenFile(bytes.NewReader(b), int64(len(b)))
	if err != nil {
		t.Fatal(err)
	}
	schemaID, _ := pf.Lookup(seekparquet.StampSchemaID)
	keyColumn, _ := pf.Lookup(seekparquet.StampKeyColumn)

	group := parquet.Group{}
	for _, f := range pf.Schema().Fields() {
		if f.Name() != how.drop {
			group[f.Name()] = f
		}
	}
	schema := parquet.NewSchema(pf.Schema().Name(), group)
	key, _ := schema.Lookup(keyColumn)
	var rows []parquet.Row
	for _, rg := range pf.RowGroups() {
		r := rg.Rows()
		buf := make([]parquet.Row, rg.NumRows())
		n, err := r.ReadRows(buf)
		if err != nil && !errors.Is(err, io.EOF) {
			t.Fatal(err)
		}
		r.Close()
		for _, old := range buf[:n] {
			row := make(parquet.Row, 0, len(schema.Columns()))
			for i, columnPath := range schema.Columns() {
				leaf, _ := pf.Schema().Lookup(columnPath...)
				v := old[leaf.ColumnIndex].Clone()
				if set, ok := how.set[columnPath[0]]; ok {
					v = set.Level(v.RepetitionLevel(), v.DefinitionLevel(), i)
				}
				row = append(row, v.Level(v.RepetitionLevel(), v.DefinitionLevel(), i))
			}
			rows = append(rows, row)
		}
	}

	var out bytes.Buffer
	if how.empty {
		// SeekParquet's writer writes no part without rows: parquet-go
		// writes it, stamped as the part was.
		var opts []parquet.WriterOption
		for _, kv := range pf.Metadata().KeyValueMetadata {
			opts = append(opts, parquet.KeyValueMetadata(kv.Key, kv.Value))
		}
		w := parquet.NewWriter(&out, append(opts, schema)...)
		if err := w.Close(); err != nil {
			t.Fatal(err)
		}
		return writePart(t, dir, out.Bytes())
	}
	w, err := write.NewPart(nopSync{&out}, schema, write.PartOptions{Key: seekparquet.Key{Column: keyColumn, Unique: true}, SchemaID: schemaID, PageRows: 1})
	if err != nil {
		t.Fatal(err)
	}
	for _, row := range rows {
		// The writer checks the key first, then fills the other columns,
		// in their order, and encodes each: a key's bytes changed in the
		// fill of a column before it are what the part holds.
		k := row[key.ColumnIndex].ByteArray()
		to, rekey := how.rekey[string(k)]
		err := w.WritePage(1, func(column int, values []parquet.Value) {
			values[0] = row[column]
			if rekey && column != key.ColumnIndex {
				copy(k, to)
				*how.rekeyed = true
			}
		})
		if err != nil {
			t.Fatal(err)
		}
	}
	if _, err := w.Seal(); err != nil {
		t.Fatal(err)
	}
	written := out.Bytes()
	if how.edit != nil {
		written = how.edit(written)
	}
	return writePart(t, dir, written)
}

// writePart writes the part file written into dir, named by its bytes.
func writePart(t *testing.T, dir string, written []byte) refresh.PatchPart {
	t.Helper()
	sum := sha256.Sum256(written)
	digest := hex.EncodeToString(sum[:])
	name := path.Join("patches", digest+".parquet")
	if err := os.WriteFile(filepath.Join(dir, filepath.FromSlash(name)), written, 0o644); err != nil {
		t.Fatal(err)
	}
	return refresh.PatchPart{Path: name, SHA256: digest}
}

// columnChunkEnd is the offset just past the chunk of the column named in
// the first row group of the part file b.
func columnChunkEnd(t *testing.T, b []byte, name string) int {
	t.Helper()
	pf, err := parquet.OpenFile(bytes.NewReader(b), int64(len(b)))
	if err != nil {
		t.Fatal(err)
	}
	leaf, ok := pf.Schema().Lookup(name)
	if !ok {
		t.Fatalf("no column %s", name)
	}
	md := pf.Metadata().RowGroups[0].Columns[leaf.ColumnIndex].MetaData
	start := md.DataPageOffset
	if md.DictionaryPageOffset > 0 && md.DictionaryPageOffset < start {
		start = md.DictionaryPageOffset
	}
	return int(start + md.TotalCompressedSize)
}

// nopSync is a buffer as a part file, whose sync does nothing.
type nopSync struct{ *bytes.Buffer }

func (nopSync) Sync() error  { return nil }
func (nopSync) Close() error { return nil }
