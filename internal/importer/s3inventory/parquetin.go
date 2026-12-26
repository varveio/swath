// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package s3inventory

import (
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/parquet-go/parquet-go"

	"github.com/varveio/swath/internal/importer/sorted"
)

// openParquet opens a Parquet file of the inventory's entries; its columns that
// are no field are ignored. inv, for an inventory's own file, names the columns
// read, by the names its manifest gives them, as it names the SQL path's: any
// other column is not read, whatever field its name could be, and a field the
// file has no column of is refused, not read as nulls. A time must carry a
// timestamp annotation (or be INT96). nil is a file duckdb wrote, its columns
// named as fieldOf reads them, its times plain INT64 epoch microseconds.
func openParquet(path string, r *rules, inv *Inventory) (sorted.File[Object], error) {
	field := fieldOf
	if inv != nil {
		field = func(name string) int {
			i := slices.IndexFunc(inv.Columns, func(c string) bool { return strings.EqualFold(c, name) }) // as duckdb
			if i < 0 {
				return -1
			}
			return inv.fieldAt[i]
		}
	}
	var seen [nFields]bool
	rd, err := sorted.OpenParquet(path, func(leaf parquet.LeafColumn) (sorted.Setter[entry], error) {
		f := field(leaf.Path[0])
		if f < 0 {
			return nil, nil
		}
		if seen[f] {
			return nil, fmt.Errorf("another column is %s too", fields[f].name)
		}
		seen[f] = true
		num, err := sorted.Int64s(leaf.Node.Type(), fields[f].kind, inv == nil)
		if err != nil {
			return nil, err
		}
		return func(e *entry, v parquet.Value, ar *sorted.Arena) error { return e.set(f, num, v, ar) }, nil
	}, func(e *entry) (*Row, error) {
		e.hasLatestCol, e.hasMarkerCol = seen[fIsLatest], seen[fIsDeleteMarker]
		if keep, err := r.apply(e); err != nil || !keep {
			return nil, err
		}
		return &e.row, nil
	})
	if err != nil {
		return nil, err
	}
	switch {
	case !seen[fKey]:
		err = errors.New("no key column")
	case inv != nil:
		for f, d := range inv.present {
			if d && !seen[f] {
				err = fmt.Errorf("no %s column, which the manifest's schema has", fields[f].name)
				break
			}
		}
	}
	if err != nil {
		_ = rd.Close()
		return nil, fmt.Errorf("%s: %w", path, err)
	}
	return rd, nil
}

// set sets field f to v, not null; num reads a number or a time.
func (e *entry) set(f int, num func(parquet.Value) (int64, error), v parquet.Value, ar *sorted.Arena) (err error) {
	o := &e.row.Data
	switch f {
	case fKey:
		e.row.Key = ar.Str(v.ByteArray())
	case fBucket:
		e.bucket = v.ByteArray()
	case fETag:
		o.ETag = ar.Str(stripQuotes(v.ByteArray()))
	case fVersionID:
		o.VersionID = ar.Str(v.ByteArray())
	case fStorageClass:
		o.StorageClass = ar.Str(v.ByteArray())
	case fChecksumAlgorithm:
		o.ChecksumAlgorithm = ar.Str(v.ByteArray())
	case fReplication:
		o.Replication = ar.Str(v.ByteArray())
	case fEncryption:
		o.Encryption = ar.Str(v.ByteArray())
	case fLockMode:
		o.LockMode = ar.Str(v.ByteArray())
	case fLegalHold:
		o.LegalHold = ar.Str(v.ByteArray())
	case fTiering:
		o.TieringTier = ar.Str(v.ByteArray())
	case fBucketKey:
		o.BucketKeyState = ar.Str(v.ByteArray())
	case fIsLatest:
		o.IsLatest, e.hasLatest = v.Boolean(), true
	case fIsDeleteMarker:
		o.DeleteMarker, e.hasMarker = v.Boolean(), true
	case fMultipart:
		o.Multipart, o.HasMultipart = v.Boolean(), true
	case fSize:
		o.Size, err = num(v)
		o.HasSize = true
	case fLastModified:
		o.Mtime, err = num(v)
		o.HasMtime = true
	case fRetainUntil:
		o.RetainUntil, err = num(v)
		o.HasRetainUntil = true
	case fTieringRefDate:
		o.TieringRefDate, err = num(v)
		o.HasTieringRefDate = true
	}
	return err
}
