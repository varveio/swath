// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package hdfsfsimage

import (
	"context"
	"fmt"
	"math/rand/v2"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	seekparquet "github.com/varveio/seekparquet/go"
	"github.com/varveio/swath/internal/importer"
	ft "github.com/varveio/swath/internal/importer/hdfsfsimage/fsimage/fsimagetest"
	"github.com/varveio/swath/reader"
)

// TestRandomPrefixes: an import of any directory of a random namespace
// (--prefix) lists exactly the rows of the naive reference below it, in
// the same order, the directory's own row left out: an empty directory
// lists nothing, and a directory reached through a rename reference is
// found under the name it is listed by.
func TestRandomPrefixes(t *testing.T) {
	small := tuning{frameBytes: 64, chunk: 3}
	for seed := range uint64(40) {
		r := rand.New(rand.NewPCG(seed, 911))
		m := randomModel(r)
		path := filepath.Join(t.TempDir(), "fsimage")
		if _, err := m.img.WriteFile(path); err != nil {
			t.Fatal(err)
		}
		var dirs []string
		for _, w := range m.want {
			if key, kind := split(w); kind == "dir" {
				dirs = append(dirs, key)
			}
		}
		// Five directories a namespace, the deepest among them.
		r.Shuffle(len(dirs), func(i, j int) { dirs[i], dirs[j] = dirs[j], dirs[i] })
		if deepest := slices.MaxFunc(append([]string{""}, dirs...), func(a, b string) int { return strings.Count(a, "/") - strings.Count(b, "/") }); deepest != "" {
			dirs = append(dirs[:min(len(dirs), 4)], deepest)
		}
		for _, d := range dirs {
			o, err := load(context.Background(), Options{Image: path, Nameservice: "ns", Common: importer.Common{Prefix: d, Workers: 1 + int(seed%3)}}, small)
			if err != nil {
				t.Fatalf("seed %d prefix %+q: %v", seed, d, err)
			}
			var want []string
			for _, w := range m.want {
				if key, _ := split(w); strings.HasPrefix(key, d) && key != d {
					want = append(want, w)
				}
			}
			got := list(t, context.Background(), o)
			lines := make([]string, len(got))
			for i := range got {
				lines[i] = fmt.Sprintf("%s %s %d", got[i].Key, got[i].Data.Kind, got[i].Data.Inode)
			}
			if !slices.Equal(lines, want) {
				t.Fatalf("seed %d prefix %+q: listed\n%q\nwant\n%q", seed, d, lines, want)
			}
			if st := o.report(); st.Rows != int64(len(want)) || st.Selected.Entries() != int64(len(want)) {
				t.Fatalf("seed %d prefix %+q: %d rows, %d selected, want %d", seed, d, st.Rows, st.Selected.Entries(), len(want))
			}
		}
	}
}

// split is the key and kind of a model's line "key kind inode", whose key
// may hold spaces.
func split(line string) (key, kind string) {
	line = line[:strings.LastIndexByte(line, ' ')]
	i := strings.LastIndexByte(line, ' ')
	return line[:i], line[i+1:]
}

// TestEmptyImports: a namespace that is its root alone, with or without
// a directory entry for it, and an empty directory of a namespace
// (--prefix) import as complete datasets of no rows.
func TestEmptyImports(t *testing.T) {
	root := ft.INode{ID: ft.RootID, Type: ft.Directory, Perm: ft.Perm(1, 1, 0o755)}
	empty := ft.INode{ID: ft.RootID + 1, Type: ft.Directory, Name: []byte("e"), Perm: ft.Perm(1, 1, 0o755)}
	for _, c := range []struct {
		name, prefix string
		img          *ft.Image
	}{
		{"root without an entry", "", &ft.Image{INodes: []ft.INode{root}}},
		{"root with an empty entry", "", &ft.Image{INodes: []ft.INode{root}, Dirs: []ft.DirEntry{{Parent: ft.RootID}}}},
		{"empty directory", "e/", &ft.Image{INodes: []ft.INode{root, empty}, Dirs: []ft.DirEntry{{Parent: ft.RootID, Children: []uint64{empty.ID}}}}},
	} {
		t.Run(c.name, func(t *testing.T) {
			image := filepath.Join(t.TempDir(), "fsimage")
			if _, err := c.img.WriteFile(image); err != nil {
				t.Fatal(err)
			}
			out := filepath.Join(t.TempDir(), "ds")
			rep, err := Run(context.Background(), Options{Image: image, Nameservice: "ns", Common: importer.Common{Prefix: c.prefix, Destination: importer.Destination{Out: out}}})
			if err != nil || rep.Rows != 0 {
				t.Fatalf("report %+v, %v", rep, err)
			}
			d, err := reader.OpenDir(context.Background(), out, seekparquet.OpenOptions{})
			if err != nil {
				t.Fatal(err)
			}
			defer d.Close()
			if m := d.Metadata(); m.SchemaID != reader.HDFSEntriesV1 || m.Coverage == nil || !*m.Coverage.Complete || len(d.SeekParquet().Metadata().Parts) != 0 {
				t.Fatalf("metadata %+v, %d parts", m, len(d.SeekParquet().Metadata().Parts))
			}
		})
	}
}
