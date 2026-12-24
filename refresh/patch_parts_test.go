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
	"slices"
	"testing"
	"time"

	"github.com/parquet-go/parquet-go"
	seekparquet "github.com/varveio/seekparquet/go"
	"github.com/varveio/seekparquet/go/write"

	"github.com/varveio/swath/reader/listing"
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
// it after. So it is with the parts from a directory and from a source.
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
		for _, way := range filesWays {
			t.Run(tc.name+", "+way.name, func(t *testing.T) {
				p, _, dir := readPatch(t, src, ds, first, "f/")
				tampered = false
				for i := range p.Parts {
					p.Parts[i] = tc.tamper(t, dir, p.Parts[i])
				}
				if !tampered {
					t.Fatal("no part was changed")
				}
				_, err := refresh.ApplyPatch(context.Background(), way.from(t, applyRequest(ds, first, p, dir)))
				if !errors.Is(err, refresh.ErrInvalidPatch) {
					t.Fatalf("ApplyPatch: %v, want ErrInvalidPatch", err)
				}
				assertNothingStaged(t, ds)
			})
		}
	}

	// The same part, written again plainly, is applied: what refuses each
	// case above is its tamper alone.
	for _, way := range filesWays {
		p, _, dir := readPatch(t, src, ds, first, "f/")
		for i := range p.Parts {
			p.Parts[i] = rewritePart(t, dir, p.Parts[i], rewrite{})
		}
		if _, err := refresh.ApplyPatch(context.Background(), way.from(t, applyRequest(ds, first, p, dir))); err != nil {
			t.Fatalf("ApplyPatch of the part written again, %s: %v", way.name, err)
		}
	}
}

// TestApplyPatchOpensFilesOnce: ApplyPatch opens the patch's parts from
// PatchFiles once each, in their order, and nothing else, and never one
// that is not named as a part is.
func TestApplyPatchOpensFilesOnce(t *testing.T) {
	ds, first, p, dir := addedPatch(t)
	want := []string{p.Parts[0].Path, p.Parts[1].Path}

	req := fromSource(t, applyRequest(ds, first, p, dir))
	files := req.PatchFiles.(*partFiles)
	misnamed := req
	misnamed.Patch.Parts = slices.Clone(p.Parts)
	misnamed.Patch.Parts[1].Path = "../" + p.Parts[1].Path
	if _, err := refresh.ApplyPatch(context.Background(), misnamed); !errors.Is(err, refresh.ErrInvalidPatch) {
		t.Fatalf("ApplyPatch with a part named otherwise: %v, want ErrInvalidPatch", err)
	}
	if !slices.Equal(files.opened, want[:1]) {
		t.Fatalf("with its second part named otherwise, ApplyPatch opened %q, want %q", files.opened, want[:1])
	}

	files.opened = nil
	if _, err := refresh.ApplyPatch(context.Background(), req); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(files.opened, want) {
		t.Fatalf("ApplyPatch opened %q, want %q", files.opened, want)
	}
}

// TestApplyPatchFilesRequest: a request with both PatchDir and PatchFiles,
// or neither, is listing.ErrInvalidRequest, and opens no file.
func TestApplyPatchFilesRequest(t *testing.T) {
	ds, first, p, dir := addedPatch(t)
	files := &partFiles{files: map[string][]byte{}}
	for _, tc := range []struct {
		name  string
		dir   string
		files seekparquet.Source
	}{
		{"both", dir, files},
		{"neither", "", nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			req := applyRequest(ds, first, p, tc.dir)
			req.PatchFiles = tc.files
			if _, err := refresh.ApplyPatch(context.Background(), req); !errors.Is(err, listing.ErrInvalidRequest) {
				t.Fatalf("ApplyPatch: %v, want listing.ErrInvalidRequest", err)
			}
			if len(files.opened) > 0 {
				t.Fatalf("ApplyPatch opened %q, want nothing", files.opened)
			}
			assertNothingStaged(t, ds)
		})
	}
}

// TestApplyPatchSourceError: an error PatchFiles returns stays in the
// chain of ApplyPatch's: as ErrInvalidPatch from an open, whatever it is,
// and not from a read. An open that fails once the context has ended
// returns the context's error. Nothing is left in the listing's directory.
func TestApplyPatchSourceError(t *testing.T) {
	ds, first, p, dir := addedPatch(t)
	req := fromSource(t, applyRequest(ds, first, p, dir))
	errSource := errors.New("the source failed")
	for _, tc := range []struct {
		name       string
		open, read error
		end        bool // the context ends before the open returns
		want       error
		invalid    bool
	}{
		{"an open", errSource, nil, false, errSource, true},
		{"a read", nil, errSource, false, errSource, false},
		{"an open once the context has ended", errSource, nil, true, context.Canceled, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			req.PatchFiles.(*partFiles).fail = func() (open, read error) {
				if tc.end {
					cancel()
				}
				return tc.open, tc.read
			}
			_, err := refresh.ApplyPatch(ctx, req)
			if !errors.Is(err, tc.want) {
				t.Fatalf("ApplyPatch: %v, want %v in its chain", err, tc.want)
			}
			if errors.Is(err, refresh.ErrInvalidPatch) != tc.invalid {
				t.Fatalf("ApplyPatch: %v, is ErrInvalidPatch %v, want %v", err, !tc.invalid, tc.invalid)
			}
			assertNothingStaged(t, ds)
		})
	}
}

// TestApplyPatchCancelsRead: a read of a part that is blocked when the
// context is canceled ends with it, when the file PatchFiles opens can bind
// its reads to a context, and ApplyPatch returns the context's error.
// Nothing is left in the listing's directory.
func TestApplyPatchCancelsRead(t *testing.T) {
	ds, first, p, dir := addedPatch(t)
	req := fromSource(t, applyRequest(ds, first, p, dir))
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	req.PatchFiles = blockedFiles{req.PatchFiles, cancel}
	_, err := refresh.ApplyPatch(ctx, req)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("ApplyPatch: %v, want context.Canceled in its chain", err)
	}
	if errors.Is(err, refresh.ErrInvalidPatch) {
		t.Fatalf("ApplyPatch: %v, want no ErrInvalidPatch", err)
	}
	assertNothingStaged(t, ds)
}

// blockedFiles is a source whose files' reads, once begun, call reading
// and then block until the context they are bound to ends.
type blockedFiles struct {
	seekparquet.Source
	reading func()
}

func (s blockedFiles) Open(ctx context.Context, name string) (seekparquet.SourceFile, error) {
	f, err := s.Source.Open(ctx, name)
	if err != nil {
		return nil, err
	}
	return blockedFile{f, context.Background(), s.reading}, nil
}

// blockedFile is a file of blockedFiles, its reads bound to ctx. A read
// whose context does not end fails after a time, so that a test of one
// fails and does not hang.
type blockedFile struct {
	seekparquet.SourceFile
	ctx     context.Context
	reading func()
}

func (f blockedFile) WithContext(ctx context.Context) io.ReaderAt {
	f.ctx = ctx
	return f
}

func (f blockedFile) ReadAt([]byte, int64) (int, error) {
	f.reading()
	select {
	case <-f.ctx.Done():
		return 0, f.ctx.Err()
	case <-time.After(10 * time.Second):
		return 0, errors.New("the read was still blocked after 10s")
	}
}

// addedPatch lists baseTree, adds f/new to it and reads f/ again: it
// returns the listing's directory and version, and the patch, which has
// two parts (f/'s own row and the rows under it), with its directory.
func addedPatch(t *testing.T) (ds, first string, p refresh.Patch, dir string) {
	t.Helper()
	root := filepath.Join(t.TempDir(), "tree")
	mk(t, root, baseTree...)
	ds = listTree(t, root)
	first = initialDigest(t, ds)
	mk(t, root, "f/new")
	p, _, dir = readPatch(t, openSource(t, root), ds, first, "f/")
	if len(p.Parts) != 2 {
		t.Fatalf("the patch has %d parts, want 2", len(p.Parts))
	}
	return ds, first, p, dir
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
