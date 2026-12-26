// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package s3inventory

import (
	"fmt"
	"maps"
	"slices"
	"strings"

	"github.com/varveio/swath/internal/importer"
	"github.com/varveio/swath/internal/importer/sorted"
)

// sourceSQL is a SELECT of the inventory's files as the dataset's
// columns, by their output names: the key (a CSV key percent-decoded once,
// a malformed escape refused), each time as UTC epoch microseconds, the
// rest as read with "" null. A CSV value is read as the Go reader reads it
// (csvTypes): any other is refused. The Go side (rules) checks again every
// row the SELECT returns.
//
// r, when not nil, is the import's rules: the SELECT keeps only the
// entries they keep, a current-objects import's latest entries that are
// not delete markers, and the keys under the prefix. An entry it drops
// never reaches the Go side, so it is checked here as the Go reader and
// rules.apply would check it (dropped); an entry it keeps is checked as it
// is written (its values' casts) and read back.
//
// gzipped is, for a CSV inventory, whether each of files is gzipped.
func sourceSQL(inv *Inventory, files []string, gzipped []bool, r *rules) string {
	var from string
	col := func(i int) string { return importer.Ident(inv.Columns[i]) }
	switch inv.Format {
	case FormatCSV:
		col = func(i int) string { return fmt.Sprintf("c%d", i) }
		var types []string
		for i := range inv.Columns {
			types = append(types, fmt.Sprintf("'c%d': 'VARCHAR'", i))
		}
		// A read_csv reads files of one compression.
		byCompression := map[string][]string{}
		for i, f := range files {
			c := "none"
			if gzipped[i] {
				c = "gzip"
			}
			byCompression[c] = append(byCompression[c], f)
		}
		var parts []string
		for _, c := range slices.Sorted(maps.Keys(byCompression)) {
			parts = append(parts, fmt.Sprintf("SELECT * FROM read_csv(%s, header=false, delim=',', quote='\"', escape='\"', auto_detect=false, columns={%s}, compression='%s', max_line_size=%d, hive_partitioning=false)",
				importer.List(byCompression[c]), strings.Join(types, ", "), c, maxRecordBytes))
		}
		from = "(" + strings.Join(parts, " UNION ALL ") + ")"
	case FormatParquet:
		from = importer.ReadParquet(files)
	case FormatORC:
		// read_orc takes one path: a glob reads one file only. Each file
		// is read for the manifest's columns, a file without one refused.
		var cols []string
		for i, f := range inv.fieldAt {
			if f >= 0 {
				cols = append(cols, col(i))
			}
		}
		var parts []string
		for _, f := range files {
			parts = append(parts, "SELECT "+strings.Join(cols, ", ")+" FROM read_orc("+importer.Quote(f)+")")
		}
		from = "(" + strings.Join(parts, " UNION ALL ") + ")"
	}
	csv := inv.Format == FormatCSV
	var exprs []string
	var at [nFields]string // each field's expression, "" when absent
	var malformed []string // a CSV value's check (WHEN ... THEN refuse)
	for i, f := range inv.fieldAt {
		if f < 0 {
			continue
		}
		c := col(i)
		var e string
		name := fields[f].name
		switch k := fields[f].kind; {
		case f == fKey:
			name, e = "key", c
			if csv {
				// A malformed escape, or a key that decodes to bytes that
				// are not UTF-8 (url_decode's own failure, not an entry's).
				e = fmt.Sprintf("CASE WHEN contains(regexp_replace(%[1]s, '%%[0-9A-Fa-f]{2}', '', 'g'), '%%') THEN %[2]s "+
					"ELSE coalesce(TRY(url_decode(%[1]s)), CASE WHEN %[1]s IS NOT NULL THEN %[3]s END) END",
					c, importer.Refuse("'percent-encoding in key ' || "+c), importer.Refuse("'key is not UTF-8: ' || "+c))
			}
		case csv && k != sorted.Text:
			// Its shape, and a value of its type: 2023-02-30 has a time's
			// shape, a number past int64 an integer's.
			t := csvTypes[k]
			ok := fmt.Sprintf("%s AND TRY_CAST(%s AS %s) IS NOT NULL", fmt.Sprintf(t.shape, c), c, t.typ)
			e = fmt.Sprintf("CASE WHEN NULLIF(%[1]s, '') IS NULL THEN NULL WHEN %[2]s THEN CAST(%[1]s AS %[3]s) ELSE %[4]s END",
				c, ok, t.typ, refuseValue(name, c))
			malformed = append(malformed, fmt.Sprintf("WHEN NULLIF(%s, '') IS NOT NULL AND NOT (%s) THEN %s", c, ok, refuseValue(name, c)))
		case k != sorted.Text:
			// Read as it is, as the Go reader reads it: a cast would read
			// 1.5 as 2, or a TIMESTAMP in the session's time zone.
			e = c
		default:
			e = "NULLIF(" + c + ", '')"
		}
		at[f] = "(" + e + ")"
		switch f {
		case fLastModified:
			name = "last_modified"
		case fETag:
			name = "etag"
		}
		if fields[f].kind == sorted.Time {
			e = "epoch_us(" + e + ")"
		}
		exprs = append(exprs, e+" AS "+importer.Ident(name))
	}
	sql := "SELECT " + strings.Join(exprs, ", ") + " FROM " + from
	if r == nil || !r.drops(inv) {
		return sql
	}
	var keep []string
	if !r.versions && inv.present[fIsLatest] {
		k := at[fIsLatest]
		if m := at[fIsDeleteMarker]; m != "" {
			k += " AND NOT " + m
		}
		keep = append(keep, k)
	}
	if p := r.prefix; p != "" {
		keep = append(keep, importer.UnderPrefix(at[fKey], p))
	}
	return sql + " WHERE " + dropped(at, malformed, "("+strings.Join(keep, ") AND (")+")", r)
}

// dropped is the filter of an import that leaves entries out: true for an
// entry keep holds for; false for any other, once it passes what the Go
// reader and rules.apply check (in their order: its values, its key, its
// bucket, its size, its flags), refused when it does not. A CASE tries a row's WHENs
// in order and the first that holds decides: an entry kept is decided by
// the first (and checked downstream), every other is checked by the rest.
func dropped(at [nFields]string, malformed []string, keep string, r *rules) string {
	key := at[fKey]
	what := func(s string) string {
		return importer.Refuse(fmt.Sprintf("'key ' || left(%s, 64) || %s", key, importer.Quote(s)))
	}
	w := []string{"CASE WHEN " + keep + " THEN true"}
	w = append(w, malformed...)
	w = append(w,
		fmt.Sprintf("WHEN %[1]s IS NULL OR %[1]s = '' THEN %[2]s", key, importer.Refuse("'empty key'")),
		fmt.Sprintf("WHEN strlen(%s) > %d THEN %s", key, MaxKeyBytes, what(fmt.Sprintf(": over %d bytes", MaxKeyBytes))))
	if b := at[fBucket]; b != "" && r.bucket != "" {
		w = append(w, fmt.Sprintf("WHEN %s <> %s THEN %s", b, importer.Quote(r.bucket), what(" is listed in another bucket than the inventory's")))
	}
	if s := at[fSize]; s != "" {
		w = append(w, fmt.Sprintf("WHEN %s < 0 THEN %s", s, what(": a negative size")))
	}
	if l := at[fIsLatest]; l != "" {
		w = append(w, fmt.Sprintf("WHEN %s IS NULL THEN %s", l, what(": is_latest is null")))
	}
	if m := at[fIsDeleteMarker]; m != "" {
		w = append(w, fmt.Sprintf("WHEN %s IS NULL THEN %s", m, what(": is_delete_marker is null")))
	}
	return strings.Join(append(w, "ELSE false END"), " ")
}

// csvTypes are how a CSV value of each kind but a string is read, as the
// Go reader reads it (strconv.ParseInt, parseTime, parseBool): the shape
// its text must have (a format of the column), then its cast. "" is null;
// any other text is refused, where a cast alone would read 1.5 as 2, t as
// true, or a time without its offset in the session's time zone.
var csvTypes = map[sorted.ValueKind]struct{ shape, typ string }{
	sorted.Int:  {`regexp_full_match(%s, '[+-]?[0-9]+')`, "BIGINT"},
	sorted.Time: {`regexp_full_match(%s, '[0-9]{4}-[0-9]{2}-[0-9]{2}T([01][0-9]|2[0-3]):[0-5][0-9]:[0-5][0-9](\.[0-9]+)?(Z|[+-]([01][0-9]|2[0-3]):[0-5][0-9])')`, "TIMESTAMPTZ"},
	sorted.Flag: {`lower(%s) IN ('true', 'false')`, "BOOLEAN"},
}

// refuseValue refuses column c's value for field name.
func refuseValue(name, c string) string {
	return importer.Refuse(importer.Quote(name+" ") + " || " + c)
}
