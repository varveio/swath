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

	bigquery "google.golang.org/api/bigquery/v2"

	"github.com/varveio/swath/internal/importer"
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
	st := statement{params: []*bigquery.QueryParameter{param("bucket", "STRING", bucket)}}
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

// bucketSQL is the snapshot of the bucket's own row in the dataset.
func bucketSQL(d DatasetID, bucket string) statement {
	return statement{sql: "SELECT snapshotTime\nFROM " + d.view(bucketsView) + "\nWHERE name = @bucket",
		params: []*bigquery.QueryParameter{param("bucket", "STRING", bucket)}}
}

// objectsSQL selects cols of the snapshot's rows in the dataset's order: by
// name, which BigQuery orders by its UTF-8 bytes, and within one by
// generation, ascending, as gcs-generations/v1 has them.
func objectsSQL(d DatasetID, bucket, prefix string, at time.Time, versions bool, cols []column) statement {
	st := statement{params: []*bigquery.QueryParameter{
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
	st.sql = "SELECT " + strings.Join(names(cols), ", ") + "\nFROM " + d.view(objectsView) +
		"\nWHERE bucket = @bucket AND snapshotTime = @snapshot AND " + keep + "\nORDER BY name, generation"
	return st
}

// survey finds the bucket's one snapshot in the dataset, and what it holds.
func (im *job) survey(ctx context.Context) (*survey, error) {
	rows, err := im.rowsOf(ctx, "survey", surveySQL(im.rep.Dataset, im.opt.Bucket, im.opt.Prefix), surveyColumns)
	if err != nil {
		return nil, err
	}
	if len(rows) == 0 { // no object, or not a bucket of the dataset
		if rows, err = im.rowsOf(ctx, "bucket", bucketSQL(im.rep.Dataset, im.opt.Bucket), surveyColumns[:1]); err != nil {
			return nil, err
		}
		if len(rows) == 0 {
			return nil, fmt.Errorf("bucket %s is not in dataset %s.%s: its latest snapshot has neither the bucket nor an object of it", im.opt.Bucket, im.rep.Dataset.Project, im.rep.Dataset.Dataset)
		}
	}
	if len(rows) > 1 {
		return nil, fmt.Errorf("%w: the latest snapshot of bucket %s has %d snapshot times", importer.ErrMalformed, im.opt.Bucket, len(rows))
	}
	var s survey
	for i, v := range rows[0] {
		n, err := strconv.ParseInt(v, 10, 64)
		if err != nil {
			return nil, fmt.Errorf("%w: %s %q of bucket %s", importer.ErrMalformed, surveyColumns[i], v, im.opt.Bucket)
		}
		if i == 0 {
			s.snapshot = time.UnixMicro(n).UTC()
			continue
		}
		*[]*int64{&s.bucketRows, &s.live, &s.noncurrent, &s.softDeleted}[i-1] = n
	}
	return &s, nil
}

// rowsOf runs a query of few rows; a null is "".
func (im *job) rowsOf(ctx context.Context, name string, st statement, columns []string) ([][]string, error) {
	r, err := im.query(ctx, name, st, columns)
	if err != nil {
		return nil, err
	}
	rows, err := r.all(ctx)
	if err != nil {
		return nil, fmt.Errorf("the %s query: %w", name, err)
	}
	out := make([][]string, len(rows))
	for i, row := range rows {
		if out[i], err = cells(row, len(columns)); err != nil {
			return nil, err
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
func cells(row *bigquery.TableRow, n int) ([]string, error) {
	if row == nil || len(row.F) != n {
		return nil, errors.New("BigQuery answered with a row of another number of columns")
	}
	out := make([]string, n)
	for i, c := range row.F {
		if c == nil || c.V == nil {
			continue
		}
		s, ok := c.V.(string)
		if !ok {
			return nil, fmt.Errorf("BigQuery answered with a %T value", c.V)
		}
		out[i] = s
	}
	return out, nil
}
