// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package gcsinsights

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/varveio/swath/internal/importer"
	"github.com/varveio/swath/internal/importer/gcsobject"
)

// The views of a Storage Insights dataset read, each the latest snapshot's
// rows of every bucket the dataset covers.
const (
	objectsView = "object_attributes_latest_snapshot_view"
	bucketsView = "bucket_attributes_latest_snapshot_view"
)

// What a row is, as conditions on the objects view.
const (
	notSoftDeleted = "softDeleteTime IS NULL"
	live           = notSoftDeleted + " AND timeDeleted IS NULL"
	noncurrent     = notSoftDeleted + " AND timeDeleted IS NOT NULL"
	softDeleted    = "softDeleteTime IS NOT NULL"
	// underPrefix compares bytes: both sides are UTF-8, and a view's
	// strings have no collation. A row without a name is kept, to be
	// refused.
	underPrefix = "(name IS NULL OR STARTS_WITH(name, @prefix))"
)

// view is a view of the dataset, quoted. Its names cannot be parameters:
// parseSource holds them to characters that need no escape.
func (d DatasetID) view(name string) string {
	return "`" + d.Project + "." + d.Dataset + "." + name + "`"
}

// surveyColumns are the survey's: a row for each snapshot of the bucket.
var surveyColumns = []string{"snapshotTime", "bucket_rows", "live_rows", "noncurrent_rows", "soft_deleted_rows"}

// survey is what the bucket's snapshot holds: its time, the bucket's rows,
// and those under the prefix by kind.
type survey struct {
	snapshot                                  time.Time
	bucketRows, live, noncurrent, softDeleted int64
}

// surveySQL counts the bucket's rows. The columns it scans are small, and
// what it finds bounds the query of the rows: which snapshot, and how many.
func surveySQL(d DatasetID, bucket, prefix string) statement {
	st := statement{params: []queryParameter{param("bucket", "STRING", bucket)}}
	and := ""
	if prefix != "" {
		and = " AND " + underPrefix
		st.params = append(st.params, param("prefix", "STRING", prefix))
	}
	st.sql = fmt.Sprintf(`SELECT snapshotTime,
  COUNT(*) AS bucket_rows,
  COUNTIF(%s) AS live_rows,
  COUNTIF(%s) AS noncurrent_rows,
  COUNTIF(%s) AS soft_deleted_rows
FROM %s
WHERE bucket = @bucket
GROUP BY snapshotTime
ORDER BY snapshotTime`, live+and, noncurrent+and, softDeleted+and, d.view(objectsView))
	return st
}

// bucketColumns are the bucket query's.
var bucketColumns = []string{"snapshotTime", "bucket_rows"}

// bucketSQL is the snapshot of the bucket's own row in the dataset, and in
// the same statement, so of the same moment, how many objects it has.
func bucketSQL(d DatasetID, bucket string) statement {
	return statement{sql: "SELECT snapshotTime,\n  (SELECT COUNT(*) FROM " + d.view(objectsView) + " WHERE bucket = @bucket) AS bucket_rows\nFROM " +
		d.view(bucketsView) + "\nWHERE name = @bucket",
		params: []queryParameter{param("bucket", "STRING", bucket)}}
}

// objectsSQL selects cols of the snapshot's rows in the dataset's order: by
// name, which BigQuery orders by its UTF-8 bytes, and within one by
// generation, ascending, as gcs-generations/v1 has them.
func objectsSQL(d DatasetID, bucket, prefix string, at time.Time, versions bool, cols []gcsobject.Field) statement {
	st := statement{params: []queryParameter{
		param("bucket", "STRING", bucket),
		param("snapshot", "TIMESTAMP", at.UTC().Format("2006-01-02 15:04:05.000000-07:00")),
	}}
	keep := live
	if versions {
		keep = notSoftDeleted
	}
	if prefix != "" {
		keep += " AND " + underPrefix
		st.params = append(st.params, param("prefix", "STRING", prefix))
	}
	exprs := names(cols)
	for i, name := range exprs {
		if c, ok := checksums[name]; ok {
			exprs[i] = c.sql + " AS " + name
		}
	}
	st.sql = "SELECT " + strings.Join(exprs, ", ") + "\nFROM " + d.view(objectsView) +
		"\nWHERE bucket = @bucket AND snapshotTime = @snapshot AND " + keep + "\nORDER BY name, generation"
	return st
}

// errChanged is a snapshot replaced between two queries, most likely.
var errChanged = errors.New("the dataset changed under the import; run it again")

// survey finds the bucket's one snapshot in the dataset, and what it holds.
func (im *job) survey(ctx context.Context) (*survey, error) {
	row, err := im.integers(ctx, "survey", surveySQL(im.rep.Dataset, im.opt.Bucket, im.opt.Prefix), surveyColumns)
	if err != nil {
		return nil, err
	}
	empty := row == nil // no object, or not a bucket of the dataset
	if empty {
		if row, err = im.integers(ctx, "bucket", bucketSQL(im.rep.Dataset, im.opt.Bucket), bucketColumns); err != nil {
			return nil, err
		}
		if row == nil {
			return nil, fmt.Errorf("bucket %s is not in dataset %s.%s: its latest snapshot has neither the bucket nor an object of it", im.opt.Bucket, im.rep.Dataset.Project, im.rep.Dataset.Dataset)
		}
	}
	s := &survey{snapshot: time.UnixMicro(row[0]).UTC(), bucketRows: row[1]}
	if !importer.StatesTime(s.snapshot) {
		return nil, fmt.Errorf("bucket %s: snapshotTime %s: want a time from 1970 to 9999", im.opt.Bucket, s.snapshot.Format(time.RFC3339Nano))
	}
	if empty {
		if s.bucketRows != 0 {
			return nil, fmt.Errorf("bucket %s had no object, and has %d a moment later: %w", im.opt.Bucket, s.bucketRows, errChanged)
		}
		return s, nil
	}
	s.live, s.noncurrent, s.softDeleted = row[2], row[3], row[4]
	return s, nil
}

// integers is the one row of a query that has a row for each snapshot, nil
// of none. Its columns are all integers (a time is its microseconds).
func (im *job) integers(ctx context.Context, name string, st statement, columns []string) ([]int64, error) {
	r, err := im.query(ctx, name, st, columns)
	if err != nil {
		return nil, err
	}
	r.rep.RowsRead = int64(len(r.first))
	switch {
	case r.total > 1:
		return nil, fmt.Errorf("%w: the latest snapshot of bucket %s has %d snapshot times", importer.ErrMalformed, im.opt.Bucket, r.total)
	case int64(len(r.first)) != r.total:
		return nil, fmt.Errorf("the %s query: BigQuery answered %d rows of %d", name, len(r.first), r.total)
	case r.more: // the count is wrong: there can be a second snapshot
		return nil, fmt.Errorf("the %s query: BigQuery answered %d rows, all it counted, and says there are more", name, len(r.first))
	case r.total == 0:
		return nil, nil
	}
	vals, err := cells(r.first[0], len(columns))
	if err != nil {
		return nil, err
	}
	out := make([]int64, len(vals))
	for i, v := range vals {
		if out[i], err = strconv.ParseInt(v, 10, 64); err != nil {
			return nil, fmt.Errorf("%w: %s %q of bucket %s", importer.ErrMalformed, columns[i], v, im.opt.Bucket)
		}
	}
	return out, nil
}

// query runs st, accounted in the report as name's.
func (im *job) query(ctx context.Context, name string, st statement, columns []string) (*result, error) {
	rep := &QueryReport{Name: name}
	im.rep.Queries = append(im.rep.Queries, rep)
	r, err := im.bq.query(ctx, st, columns, rep)
	im.rep.BytesProcessed += rep.BytesProcessed
	im.rep.BytesBilled += rep.BytesBilled
	if err != nil {
		return nil, fmt.Errorf("the %s query: %w", name, err)
	}
	return r, nil
}

// cells are a row's values as text, a null as "".
func cells(row tableRow, n int) ([]string, error) {
	if len(row.F) != n {
		return nil, errors.New("BigQuery answered with a row of another number of columns")
	}
	out := make([]string, n)
	for i, c := range row.F {
		if c.V != nil {
			out[i] = *c.V
		}
	}
	return out, nil
}
