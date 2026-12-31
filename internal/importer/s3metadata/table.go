// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package s3metadata

import (
	"bytes"
	"cmp"
	"context"
	"encoding/csv"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/varveio/swath/internal/importer"
)

// table is an S3 Metadata inventory table: what names it, and how a
// duckdb session reads it (openLive, openLocal).
type table struct {
	bucket    string // the bucket it inventories
	arn       string
	uuid      string // "": not known
	namespace string // "" for a local copy, which does not record it
	name      string
	location  string // a local copy's directory

	extensions []importer.Extension
	setup      string                                  // the session setup after the extensions load
	env        func(context.Context) ([]string, error) // what setup reads in the environment
	// at is the SQL FROM item of the table's rows as of a snapshot; of 0,
	// a table without one (its columns, no row).
	at func(snapshot int64) string
	// catalog is the argument of the iceberg extension's functions on the
	// table's metadata; "" when snapshots and current are already read.
	catalog   string
	snapshots []snapshot
	current   int64 // 0: the table has no snapshot
}

// snapshot is a state of the table: its ID, the one it was made from (0:
// none), when it was committed, and its files' bytes (0: not known).
type snapshot struct {
	id        int64
	parent    int64
	committed time.Time
	bytes     int64
}

// iceberg reads the table. Loading it loads avro, which is installed on its own.
var iceberg = importer.Extension{Name: "iceberg", Install: "INSTALL iceberg; INSTALL avro"}

// metadataSession is a session of a query that reads the table's metadata
// only.
var metadataSession = importer.Session{Threads: 1, Memory: 512 << 20}

// pin is the snapshot the import reads: want, or the current one for 0;
// nil for a table that has none.
func (t *table) pin(ctx context.Context, d *importer.Duck, want int64) (*snapshot, error) {
	if t.catalog != "" {
		if err := t.readHistory(ctx, d); err != nil {
			return nil, err
		}
	}
	if n := len(t.snapshots); n > 0 && t.current == 0 { // not an empty table: which state to read is not known
		return nil, fmt.Errorf("the table has %d snapshots and no current one", n)
	}
	id := cmp.Or(want, t.current)
	if id == 0 {
		return nil, nil
	}
	main := t.main()
	have := make([]string, len(main))
	for i, s := range main {
		if s.id == id {
			return s, nil
		}
		have[i] = strconv.FormatInt(s.id, 10)
	}
	why := fmt.Sprintf("the table has no snapshot %d", id)
	if t.find(id) != nil {
		why = fmt.Sprintf("snapshot %d is not on the table's main branch: AWS stages work on others, so it may not hold the whole bucket", id)
	}
	return nil, fmt.Errorf("%s; the main branch has %d: %s", why, len(have), strings.Join(have, ", "))
}

// find is the snapshot id, nil when the table does not have it.
func (t *table) find(id int64) *snapshot {
	if i := slices.IndexFunc(t.snapshots, func(s snapshot) bool { return s.id == id }); i >= 0 {
		return &t.snapshots[i]
	}
	return nil
}

// main is the main branch's snapshots: the current one, then its ancestors
// up to one the table no longer has.
func (t *table) main() []*snapshot {
	var out []*snapshot
	for s := t.find(t.current); s != nil && len(out) < len(t.snapshots); s = t.find(s.parent) { // bounded: a malformed table's parents can loop
		out = append(out, s)
	}
	return out
}

var historyColumns = []string{"id", "ms", "current", "parent", "bytes"}

// readHistory reads the table's snapshots through duckdb, and which is
// current: its main branch's, not the last committed one, which may be a
// branch AWS stages. One statement reads both, so they are of one state of
// the table. DuckDB has iceberg_refs from 2.0.
func (t *table) readHistory(ctx context.Context, d *importer.Duck) error {
	recs, err := query(ctx, d, fmt.Sprintf(`SELECT s.snapshot_id AS id, epoch_ms(s.timestamp_ms) AS ms, r.snapshot_id IS NOT NULL AS current,
	coalesce(s.parent_id, 0) AS parent, coalesce(TRY_CAST(s.summary['total-files-size'] AS BIGINT), 0) AS bytes
FROM iceberg_snapshots(%s) s LEFT JOIN (SELECT snapshot_id FROM iceberg_refs(%[1]s) WHERE name = 'main') r ON r.snapshot_id = s.snapshot_id
ORDER BY s.timestamp_ms, id;
`, t.catalog))
	if err != nil {
		return fmt.Errorf("the table's snapshots: %w", err)
	}
	if !slices.Equal(recs[0], historyColumns) { // every record has as many fields as the header
		return fmt.Errorf("%w: the table's snapshots: columns %q, want %q", importer.ErrDuckDB, recs[0], historyColumns)
	}
	for _, r := range recs[1:] {
		id, err1 := strconv.ParseInt(r[0], 10, 64)
		ms, err2 := strconv.ParseInt(r[1], 10, 64)
		current, err3 := strconv.ParseBool(r[2])
		parent, err4 := strconv.ParseInt(r[3], 10, 64)
		size, err5 := strconv.ParseInt(r[4], 10, 64)
		if err := errors.Join(err1, err2, err3, err4, err5); err != nil {
			return fmt.Errorf("%w: the table's snapshots: %w", importer.ErrDuckDB, err)
		}
		t.snapshots = append(t.snapshots, snapshot{id: id, parent: parent, committed: time.UnixMilli(ms).UTC(), bytes: size})
		if current {
			t.current = id
		}
	}
	return nil
}

// columns are the columns of the rows from (a FROM item) holds.
func (t *table) columns(ctx context.Context, d *importer.Duck, from string) ([]tableColumn, error) {
	recs, err := query(ctx, d, "DESCRIBE SELECT * FROM "+from+";\n")
	if err != nil {
		return nil, fmt.Errorf("the table's columns: %w", err)
	}
	var out []tableColumn
	for _, r := range recs[1:] {
		if len(r) < 2 {
			return nil, fmt.Errorf("%w: DESCRIBE printed %q", importer.ErrDuckDB, r)
		}
		out = append(out, tableColumn{r[0], r[1]})
	}
	return out, nil
}

// query runs sql and returns its records, the header first.
func query(ctx context.Context, d *importer.Duck, sql string) ([][]string, error) {
	out, err := d.Run(ctx, metadataSession, sql)
	if err != nil {
		return nil, err
	}
	recs, err := csv.NewReader(bytes.NewReader(out)).ReadAll()
	if err != nil {
		return nil, fmt.Errorf("%w: %w", importer.ErrDuckDB, err)
	}
	if len(recs) == 0 {
		return nil, fmt.Errorf("%w: a query printed nothing", importer.ErrDuckDB)
	}
	return recs, nil
}
