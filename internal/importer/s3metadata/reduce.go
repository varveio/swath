// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package s3metadata

import (
	"fmt"
	"strings"
	"sync"

	"github.com/varveio/swath/internal/dataset"
	"github.com/varveio/swath/internal/importer"
	"github.com/varveio/swath/internal/importer/sorted"
)

// Counts account what became of the table's rows (of --prefix's keys):
// RowsRead is NoncurrentSuppressed, LatestDeleteMarkers and RowsEmitted
// together for current objects, and RowsEmitted alone with --all-versions,
// or the import fails.
type Counts struct {
	RowsRead int64 `json:"rows_read"`
	// NoncurrentSuppressed is the rows left out because their key has a
	// more recent one (current objects).
	NoncurrentSuppressed int64 `json:"noncurrent_suppressed"`
	// LatestDeleteMarkers is the keys whose most recent row is a delete
	// marker: left out for current objects, rows with --all-versions.
	LatestDeleteMarkers int64 `json:"latest_delete_markers"`
	RowsEmitted         int64 `json:"rows_emitted"`
}

// check refuses counts that lose or repeat a row, or that are not of the
// rows read back from the sorted files and those written to the parts.
func (c Counts) check(versions bool, read, written int64) error {
	want := c.RowsEmitted
	if !versions {
		want += c.NoncurrentSuppressed + c.LatestDeleteMarkers
	}
	switch {
	case c.RowsRead != want:
		return &dataset.InvariantError{Reason: fmt.Sprintf("%d rows read, %d accounted for: %+v", c.RowsRead, want, c)}
	case c.RowsRead != read || c.RowsEmitted != written:
		return &dataset.InvariantError{Reason: fmt.Sprintf("%d rows read back, %d written: %+v", read, written, c)}
	}
	return nil
}

// tally adds up the counts of the runs encoded at once.
type tally struct {
	mu sync.Mutex
	n  Counts
}

func (t *tally) add(c Counts) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.n.RowsRead += c.RowsRead
	t.n.NoncurrentSuppressed += c.NoncurrentSuppressed
	t.n.LatestDeleteMarkers += c.LatestDeleteMarkers
	t.n.RowsEmitted += c.RowsEmitted
}

// reducer turns a run's rows, sorted by key and most recent first within
// one, into the dataset's: for current objects a key's most recent row,
// none when that is a delete marker; with versions every row, the first
// of its key the latest. It holds the last row's key and sequence number
// only, never a key's rows.
type reducer struct {
	versions bool
	emit     func([]Row) error
	total    *tally // the run's counts are added at its end

	out       sorted.Batch[Object]
	keep      sorted.Arena // the kept rows' strings (current objects)
	started   bool
	key, prev string // the last row's key and sequence number
	n         Counts
}

func (r *reducer) add(rows []Row) error {
	for i := range rows {
		row := &rows[i]
		latest := true
		if r.started {
			switch c := strings.Compare(row.Key, r.key); {
			case c < 0:
				return &importer.OrderError{Prev: r.key, Key: row.Key}
			case c == 0:
				latest = false
				switch c := strings.Compare(row.Data.Sequence, r.prev); {
				case c == 0:
					return fmt.Errorf("%w: key %.64q: two rows of sequence_number %s", importer.ErrMalformed, row.Key, r.prev)
				case c > 0: // duckdb sorted by it
					return &dataset.InvariantError{Reason: fmt.Sprintf("key %.64q: sequence_number %s after %s in a sorted range", row.Key, row.Data.Sequence, r.prev)}
				}
			}
		}
		r.started, r.key, r.prev = true, row.Key, row.Data.Sequence
		r.n.RowsRead++
		if latest && row.Data.DeleteMarker {
			r.n.LatestDeleteMarkers++
		}
		if !r.versions {
			if !latest {
				r.n.NoncurrentSuppressed++
				continue
			}
			if row.Data.DeleteMarker {
				continue
			}
		}
		row.Data.IsLatest = latest
		r.n.RowsEmitted++
		if !r.versions {
			// A read batch's strings view one arena: a kept row would hold the whole of it,
			// its key's suppressed versions included, until the part is written.
			r.own(row)
		}
		if err := r.out.Push(*row, r.emit); err != nil {
			return err
		}
	}
	return nil
}

// own copies row's strings into the reducer's arena, which holds kept rows only.
func (r *reducer) own(row *Row) {
	d := &row.Data
	for _, s := range []*string{&row.Key, &d.Sequence, &d.VersionID, &d.ETag, &d.StorageClass, &d.ChecksumAlgorithm, &d.Encryption, &d.KMSKey} {
		*s = r.keep.Copy(*s)
	}
}

func (r *reducer) flush() error {
	r.total.add(r.n)
	return r.out.Flush(r.emit)
}
