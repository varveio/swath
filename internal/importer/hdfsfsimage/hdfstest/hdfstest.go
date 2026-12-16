// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

// Package hdfstest reads the oracle of the HDFS fixtures (test support;
// nothing in the tool imports it): a variant directory written by
// scripts/ci/hdfs-local.sh, whose live-listing.jsonl is a WebHDFS walk of
// the namespace its fsimage holds (internal/importer/hdfsfsimage/testdata). Want
// turns it into the rows an import of that image must hold, in key order.
package hdfstest

import (
	"bufio"
	"bytes"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
)

// Variants are the variants scripts/ci/hdfs-local.sh writes, each a
// directory of its name. The checked-in fixtures keep plain and parallel
// (and unsupported-codec, which no listing test reads); Dirs skips the
// variants a directory lacks.
var Variants = []string{"plain", "compressed", "parallel", "ec"}

// EmulatorEnv names a directory scripts/ci/hdfs-local.sh wrote, whose
// variants the emulator tests read in place of the checked-in fixtures.
const EmulatorEnv = "SWATH_HDFS_EMULATOR"

// Row is an hdfs-entries row reduced to comparable values: nil for null,
// times in epoch microseconds.
type Row struct {
	Key         string
	Kind        string
	Size        *int64
	Mtime       int64
	Atime       *int64
	Mode        uint32
	Owner       *string
	Group       *string
	Replication *uint32
	Blocks      *int64
	Inode       uint64
	Link        *string
}

func (r Row) String() string {
	show := func(p any) string {
		switch v := p.(type) {
		case *int64:
			if v != nil {
				return strconv.FormatInt(*v, 10)
			}
		case *uint32:
			if v != nil {
				return strconv.FormatUint(uint64(*v), 10)
			}
		case *string:
			if v != nil {
				return strconv.Quote(*v)
			}
		}
		return "null"
	}
	return fmt.Sprintf("%+q %s size=%s mtime=%d atime=%s mode=%o owner=%s group=%s repl=%s blocks=%s inode=%d link=%s",
		r.Key, r.Kind, show(r.Size), r.Mtime, show(r.Atime), r.Mode, show(r.Owner), show(r.Group), show(r.Replication), show(r.Blocks), r.Inode, show(r.Link))
}

// record is one line of live-listing.jsonl.
type record struct {
	Path      string   `json:"path"`
	Type      string   `json:"type"`
	Length    int64    `json:"length"`
	MtimeMs   int64    `json:"mtime_ms"`
	AtimeMs   int64    `json:"atime_ms"`
	Perm      string   `json:"perm"`
	Owner     string   `json:"owner"`
	Group     string   `json:"group"`
	Repl      uint32   `json:"repl"`
	BlockSize int64    `json:"block_size"`
	FileID    uint64   `json:"file_id"`
	Symlink   *string  `json:"symlink"`
	Flags     []string `json:"flags"`
}

// meta is what Want reads of meta.json: the open files' block counts.
type meta struct {
	OpenFiles []struct {
		Path   string `json:"path"`
		Blocks int64  `json:"oiv_blocks"`
	} `json:"open_files"`
}

// Want is the rows an import of dir's fsimage must hold below prefix
// ("" or "a/b/"), in key order, sorted here by the keys' bytes. The
// oracle has no block counts: a closed contiguous file has its length over
// its block size rounded up (every fixture file was written whole), an
// open file what meta.json records, and an erasure-coded file is checked
// only for having one.
func Want(t testing.TB, dir, prefix string) []Row {
	t.Helper()
	var m meta
	b, err := os.ReadFile(filepath.Join(dir, "meta.json"))
	if err == nil {
		err = json.Unmarshal(b, &m)
	}
	if err != nil {
		t.Fatal(err)
	}
	open := map[string]int64{}
	for _, f := range m.OpenFiles {
		open[f.Path] = f.Blocks
	}
	f, err := os.Open(filepath.Join(dir, "live-listing.jsonl"))
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	var rows []Row
	s := bufio.NewScanner(f)
	s.Buffer(nil, 1<<20)
	for s.Scan() {
		var r record
		if err := json.Unmarshal(s.Bytes(), &r); err != nil {
			t.Fatal(err)
		}
		if r.Path == "/" {
			continue
		}
		key, ok := strings.CutPrefix(r.Path[1:], prefix)
		if !ok {
			continue
		}
		mode, err := strconv.ParseUint(r.Perm, 8, 32)
		if err != nil {
			t.Fatalf("%s: perm %q", r.Path, r.Perm)
		}
		row := Row{Key: prefix + key, Mtime: r.MtimeMs * 1000, Mode: uint32(mode), Owner: &r.Owner, Group: &r.Group, Inode: r.FileID}
		if r.AtimeMs != 0 {
			row.Atime = ptr(r.AtimeMs * 1000)
		}
		switch r.Type {
		case "DIRECTORY":
			row.Kind, row.Key = "dir", row.Key+"/"
		case "SYMLINK":
			row.Kind, row.Size, row.Link = "symlink", ptr[int64](0), r.Symlink
		case "FILE":
			row.Kind, row.Size = "file", ptr(r.Length)
			blocks, ok := open[r.Path]
			if !ok && r.BlockSize > 0 {
				blocks = (r.Length + r.BlockSize - 1) / r.BlockSize
			}
			row.Blocks = ptr(blocks)
			if slices.Contains(r.Flags, "ec") {
				row.Blocks = nil
			} else {
				row.Replication = ptr(r.Repl)
			}
		default:
			t.Fatalf("%s: type %q", r.Path, r.Type)
		}
		rows = append(rows, row)
	}
	if err := s.Err(); err != nil {
		t.Fatal(err)
	}
	slices.SortFunc(rows, func(a, b Row) int { return bytes.Compare([]byte(a.Key), []byte(b.Key)) })
	return rows
}

// Compare fails t at the first difference of got from want. An
// erasure-coded file's block count (nil in want) need only be positive
// exactly when the file has bytes.
func Compare(t testing.TB, got, want []Row) {
	t.Helper()
	for i := range min(len(got), len(want)) {
		g, w := got[i], want[i]
		if w.Kind == "file" && w.Blocks == nil && g.Blocks != nil && (*g.Blocks > 0) == (*w.Size > 0) {
			w.Blocks = g.Blocks // erasure-coded: blocks exactly when bytes
		}
		if g.String() != w.String() {
			t.Fatalf("row %d:\n got %s\nwant %s", i, g, w)
		}
	}
	if len(got) != len(want) {
		t.Fatalf("%d rows, want %d", len(got), len(want))
	}
}

// Dirs returns the variant directories to import: those under the
// directory EmulatorEnv names when emulator is set (skipping t without
// it), else the checked-in fixtures under testdata.
func Dirs(t testing.TB, testdata string, emulator bool) []string {
	t.Helper()
	base := filepath.Join(testdata, "emulator")
	if emulator {
		base = os.Getenv(EmulatorEnv)
		if base == "" {
			t.Skip("set " + EmulatorEnv + " to a directory scripts/ci/hdfs-local.sh wrote")
		}
	}
	var dirs []string
	for _, v := range Variants {
		if _, err := os.Stat(filepath.Join(base, v, "fsimage")); err == nil {
			dirs = append(dirs, filepath.Join(base, v))
		}
	}
	if len(dirs) == 0 {
		t.Fatalf("no variant with an fsimage under %s", base)
	}
	return dirs
}

func ptr[T any](v T) *T { return &v }
