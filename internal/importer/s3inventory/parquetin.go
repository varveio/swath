// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package s3inventory

import (
	"errors"
	"fmt"

	"github.com/parquet-go/parquet-go"

	"github.com/varveio/swath/internal/importer/sorted"
)

// openParquet opens a Parquet file of the inventory's entries, its columns
// matched to the inventory's fields by name (fieldOf); other columns are
// ignored. declared, for an inventory's own file, is the fields the
// manifest's schema has: it names the columns read, as it names the SQL
// path's (a column of another field is not read, and a field the file has no
// column of is refused, not read as nulls), and a time must carry a timestamp
// annotation (or be INT96). nil is a file duckdb wrote, its times plain INT64
// epoch microseconds.
func openParquet(path string, r *rules, declared *[nFields]bool) (sorted.File[Object], error) {
	var seen [nFields]bool
	rd, err := sorted.OpenParquet(path, func(leaf parquet.LeafColumn) (sorted.Setter[entry], error) {
		f := fieldOf(leaf.Path[0])
		if f < 0 {
			return nil, nil
		}
		if seen[f] {
			return nil, fmt.Errorf("another column is %s too", fields[f].name)
		}
		seen[f] = true
		num, err := sorted.Int64s(leaf.Node.Type(), fields[f].kind, declared == nil)
		if err != nil || declared != nil && !declared[f] {
			return nil, err
		}
		return func(e *entry, v parquet.Value, ar *sorted.Arena) error { return e.set(f, num, v, ar) }, nil
	}, func(e *entry) (*Row, error) {
		has := func(f int) bool { return seen[f] && (declared == nil || declared[f]) }
		e.hasLatestCol, e.hasMarkerCol = has(fIsLatest), has(fIsDeleteMarker)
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
	case declared != nil:
		for f, d := range declared {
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
