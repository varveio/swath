// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"time"

	"github.com/parquet-go/parquet-go"
	seekparquet "github.com/varveio/seekparquet/go"

	"github.com/varveio/swath/reader"
)

// readDataset validates the dataset in dir (every part's structure, keys and
// digest, swath's schema, a complete coverage verdict) and returns its rows
// as they are stored: the manifest's parts in the manifest's order, each
// file's rows in the file's, decoded by parquet-go alone.
// The schema must be s's; the content's MD5 is taken from the column that
// holds it there, and is noMD5 for a row without one.
func readDataset(ctx context.Context, dir string, s store) ([]row, error) {
	for _, level := range []seekparquet.ValidationLevel{seekparquet.LevelFull, seekparquet.LevelDigest} {
		rep, err := seekparquet.ValidateDir(ctx, dir, seekparquet.ValidateOptions{Level: level, Limits: reader.Limits()})
		if err != nil {
			return nil, err
		}
		for _, l := range rep.Levels {
			switch {
			case l.Failure != nil:
				return nil, fmt.Errorf("the dataset is not valid: %s level: %w", l.Level, l.Failure)
			case l.Result != seekparquet.ResultComplete:
				return nil, fmt.Errorf("the dataset's %s validation is %s: %s", l.Level, l.Result, l.Reason)
			}
		}
	}
	ds, err := reader.OpenDir(ctx, dir, seekparquet.OpenOptions{Limits: reader.Limits()})
	if err != nil {
		return nil, err
	}
	defer ds.Close()
	if err := ds.CheckSchema(ctx); err != nil {
		return nil, err
	}
	m := ds.Metadata()
	if m.SchemaID != s.schema {
		return nil, fmt.Errorf("the dataset's schema is %s, want %s", m.SchemaID, s.schema)
	}
	if c := m.Coverage; c == nil || c.Complete == nil || !*c.Complete {
		return nil, errors.New("the dataset's coverage is not complete")
	}

	var rows []row
	for _, p := range ds.SeekParquet().Metadata().Parts {
		if p.Sliced() {
			return nil, fmt.Errorf("%s: a listing's manifest names a slice of a part", p.File.Path)
		}
		if rows, err = partRows(filepath.Join(dir, filepath.FromSlash(p.File.Path)), s.md5, rows); err != nil {
			return nil, fmt.Errorf("%s: %w", p.File.Path, err)
		}
	}
	return rows, nil
}

// noMD5 stands for the MD5 of a row whose column is null: an empty value is
// another difference.
const noMD5 = "NULL"

// hexOf is a Base64 value in hex, or the value itself if it is not exactly
// how its bytes are written: the decoder passes over line breaks.
func hexOf(b64 string) string {
	sum, err := base64.StdEncoding.DecodeString(b64)
	if err != nil || base64.StdEncoding.EncodeToString(sum) != b64 {
		return b64
	}
	return hex.EncodeToString(sum)
}

// partRows appends the rows of one part to rows. The column md5 holds the
// content's MD5: "etag" in hex, any other in Base64.
func partRows(path, md5 string, rows []row) ([]row, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	fi, err := f.Stat()
	if err != nil {
		return nil, err
	}
	pf, err := parquet.OpenFile(f, fi.Size())
	if err != nil {
		return nil, err
	}
	names := [...]string{"key", "size", "last_modified", md5}
	var col [len(names)]int
	for i, n := range names {
		leaf, ok := pf.Schema().Lookup(n)
		if !ok {
			return nil, fmt.Errorf("no column %s", n)
		}
		col[i] = leaf.ColumnIndex
	}
	r := parquet.NewReader(pf)
	defer r.Close()
	buf := make([]parquet.Row, 512)
	for {
		n, err := r.ReadRows(buf)
		for _, values := range buf[:n] {
			var v [len(names)]parquet.Value
			for i := range names {
				if v[i] = values[col[i]]; v[i].IsNull() && names[i] != md5 {
					return nil, fmt.Errorf("row %d has no %s", len(rows)+1, names[i])
				}
			}
			r := row{key: string(v[0].ByteArray()), size: v[1].Int64(), modified: time.UnixMicro(v[2].Int64()).UTC()}
			switch {
			case v[3].IsNull():
				r.md5 = noMD5
			case md5 == "etag":
				r.md5 = string(v[3].ByteArray())
			default:
				r.md5 = hexOf(string(v[3].ByteArray()))
			}
			rows = append(rows, r)
		}
		if errors.Is(err, io.EOF) {
			return rows, nil
		}
		if err != nil {
			return nil, err
		}
	}
}
