// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package s3

import (
	"fmt"
	"io"
	"os"
	"strings"

	"github.com/varveio/swath/internal/importer"
)

// sourceSQL is a SELECT of the inventory's files as the dataset's
// columns, by their output names: the key (a CSV key percent-decoded once,
// a malformed escape an error), each time as UTC epoch microseconds, the
// rest as read with "" null. A current-objects import keeps only latest
// entries that are not delete markers. The Go side (rules) normalizes
// again and checks every value.
func sourceSQL(inv *Inventory, files []string, gzipped bool, versions bool) string {
	var from string
	col := func(i int) string { return importer.Ident(inv.Columns[i]) }
	switch inv.Format {
	case FormatCSV:
		col = func(i int) string { return fmt.Sprintf("c%d", i) }
		var types []string
		for i := range inv.Columns {
			types = append(types, fmt.Sprintf("'c%d': 'VARCHAR'", i))
		}
		comp := "none"
		if gzipped {
			comp = "gzip"
		}
		from = fmt.Sprintf("read_csv(%s, header=false, delim=',', quote='\"', escape='\"', auto_detect=false, columns={%s}, compression='%s')",
			importer.List(files), strings.Join(types, ", "), comp)
	case FormatParquet:
		from = fmt.Sprintf("read_parquet(%s)", importer.List(files))
	case FormatORC:
		// read_orc takes one path: a glob reads one file only.
		var parts []string
		for _, f := range files {
			parts = append(parts, "SELECT * FROM read_orc("+importer.Quote(f)+")")
		}
		from = "(" + strings.Join(parts, " UNION ALL BY NAME ") + ")"
	}
	csv := inv.Format == FormatCSV
	var exprs []string
	for i, f := range inv.fieldAt {
		if f < 0 {
			continue
		}
		c := col(i)
		var e, name string
		switch f {
		case fKey:
			name = "key"
			e = c
			if csv {
				e = fmt.Sprintf("CASE WHEN contains(regexp_replace(%[1]s, '%%[0-9A-Fa-f]{2}', '', 'g'), '%%') THEN error('malformed percent-encoding in key: ' || %[1]s) ELSE url_decode(%[1]s) END", c)
			}
		case fLastModified, fRetainUntil:
			name = "last_modified"
			if f == fRetainUntil {
				name = fields[f].extra
			}
			if csv {
				e = fmt.Sprintf("epoch_us(CAST(NULLIF(%s, '') AS TIMESTAMPTZ))", c)
			} else {
				e = fmt.Sprintf("epoch_us(%s)", c)
			}
		case fSize:
			name = "size"
			e = fmt.Sprintf("CAST(%s AS BIGINT)", nullEmpty(c, csv))
		case fIsLatest, fIsDeleteMarker, fMultipart:
			name = fields[f].name
			e = fmt.Sprintf("CAST(%s AS BOOLEAN)", nullEmpty(c, csv))
		case fETag:
			name, e = "etag", nullEmpty(c, true)
		default:
			name, e = fields[f].name, nullEmpty(c, true)
		}
		exprs = append(exprs, e+" AS "+importer.Ident(name))
	}
	sql := "SELECT " + strings.Join(exprs, ", ") + " FROM " + from
	if !versions && inv.present[fIsLatest] {
		cond := "is_latest"
		if inv.present[fIsDeleteMarker] {
			cond += " AND NOT coalesce(is_delete_marker, false)"
		}
		sql = "SELECT * FROM (" + sql + ") WHERE " + cond
	}
	return sql
}

// nullEmpty is c with "" null, for a string column (or a CSV field).
func nullEmpty(c string, str bool) string {
	if !str {
		return c
	}
	return "NULLIF(" + c + ", '')"
}

// gzipped reports whether path starts with the gzip magic.
func gzipped(path string) (bool, error) {
	f, err := os.Open(path)
	if err != nil {
		return false, err
	}
	defer f.Close()
	var m [2]byte
	if _, err := io.ReadFull(f, m[:]); err != nil {
		return false, nil
	}
	return m[0] == 0x1f && m[1] == 0x8b, nil
}
