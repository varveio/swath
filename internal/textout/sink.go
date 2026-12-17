// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package textout

import (
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/varveio/swath/internal/schema"
	"github.com/varveio/swath/reader/du/tree"
)

// KeyColumn is the key's column name, the first of every schema's.
const KeyColumn = "key"

// Base64Suffix names the JSONL member that carries a binary column's bytes
// in standard base64 when they are not UTF-8 (NAME_base64). Every row of
// a schema with a binary column has both members: NAME, null when the
// bytes are not UTF-8, and NAME_base64, null when they are. No schema
// column may end in it.
const Base64Suffix = "_base64"

// The columns the table reads by their dataset names, when the schema has
// them.
const (
	sizeColumn  = "size"
	mtimeColumn = "last_modified"
	kindColumn  = "kind"
	linkColumn  = "link_target"
)

// Sink writes the order stage's ascending segments, or a count's batches
// as they come (Config.Unordered), as text rows of the schema: the key,
// then the schema's columns in its order under the
// dataset's column names (or Config.Columns, in their order), each value as
// the schema stores it. TSV is one header line of the names and a line of
// fields per row (appendTSV); JSONL one object per row, its members in
// column order, a null JSON null, and a binary column as two members,
// NAME and NAME_base64 (Base64Suffix). The table, for people, is the size in binary units, the
// time in local time to the second, its heading naming the zone, the kind and version columns
// where the schema has them, and the key last; a missing time or size is "-".
type Sink[P any] struct {
	o     *Out
	cols  []column[P] // TSV and JSONL
	table *table[P]   // the table
	line  []byte
	pipe  *pipeline[P] // parallel formatters (Config.Formatters > 1), else nil
	bufs  sync.Pool    // *[]byte: an unordered sink's batches, formatted (Config.Unordered)
}

// column is one TSV or JSONL column: its name and its accessor (none for
// the key, which the row holds).
type column[P any] struct {
	typ  schema.Type
	str  func(*P) (string, bool)
	num  func(*P) (int64, bool)
	flag func(*P) (bool, bool)
	// member and member64 are the JSONL member openings: `"NAME":` and
	// `,"NAME_base64":`.
	name, member, member64 string
	key                    bool
}

// ProjectionError refuses a projection (Config.Columns) the schema cannot
// give: the caller's to fix, found before any row is listed.
type ProjectionError struct{ msg string }

func (e *ProjectionError) Error() string { return e.msg }

// NewSink binds o to schema s; a TSV output gets its header line here
// (unless Config.NoHeader). It
// refuses a projection (Config.Columns) that names a column s lacks, or
// names one twice, listing s's columns, before any row is written
// (ProjectionError).
func NewSink[P any](o *Out, s *schema.Schema[P]) (*Sink[P], error) {
	vers, err := schema.BindVersions(s)
	if err != nil {
		return nil, fmt.Errorf("text output: %w", err)
	}
	all := make([]column[P], 0, len(s.Columns)+1)
	names := make([]string, 0, len(s.Columns)+1)
	all = append(all, column[P]{typ: s.Key, key: true})
	names = append(names, KeyColumn)
	for _, c := range s.Columns {
		if strings.HasSuffix(c.Name, Base64Suffix) {
			return nil, fmt.Errorf("text output: schema %s: column %s ends in %s, which JSONL reserves", s.ID, c.Name, Base64Suffix)
		}
		all = append(all, column[P]{typ: c.Type, str: c.Str, num: c.Int, flag: c.Bool})
		names = append(names, c.Name)
	}
	for i, n := range names {
		all[i].name, all[i].member, all[i].member64 = n, `"`+n+`":`, `,"`+n+Base64Suffix+`":`
	}
	k := &Sink[P]{o: o}
	switch {
	case o.cfg.Format == Table && len(o.cfg.Columns) > 0:
		return nil, errors.New("text output: the table's columns are fixed; columns are chosen for TSV and JSONL")
	case o.cfg.Format == Table:
		k.table = newTable(s, vers, o.cfg.Loc)
		o.cfg.Formatters = 1 // its widths grow with the rows it formats
		if _, err := o.bw.Write(k.table.header(nil)); err != nil {
			return nil, err
		}
	case len(o.cfg.Columns) == 0:
		k.cols = all
	default:
		for i, n := range o.cfg.Columns {
			j := slices.Index(names, n)
			if j < 0 {
				return nil, &ProjectionError{fmt.Sprintf("no column %q in %s (its columns: %s)", n, s.ID, strings.Join(names, ", "))}
			}
			if slices.Contains(o.cfg.Columns[:i], n) {
				return nil, &ProjectionError{fmt.Sprintf("column %q named twice", n)}
			}
			k.cols = append(k.cols, all[j])
		}
	}
	if o.cfg.Format == TSV && !o.cfg.NoHeader {
		var h []byte
		for i := range k.cols {
			if i > 0 {
				h = append(h, '\t')
			}
			h = append(h, k.cols[i].name...)
		}
		if _, err := o.bw.Write(append(h, '\n')); err != nil {
			return nil, err
		}
	}
	if o.cfg.Formatters > 1 && !o.cfg.Unordered {
		k.pipe = startPipeline(k, s)
		o.pipe = k.pipe
	}
	return k, nil
}

// Write implements order.Sink, or with Config.Unordered a count's sink
// (order.CountWithSink: writeUnordered).
func (k *Sink[P]) Write(ctx context.Context, segs [][]schema.Row[P]) error {
	if k.o.cfg.Unordered {
		return k.writeUnordered(ctx, segs)
	}
	t := time.Now()
	defer func() { k.o.sink += time.Since(t) }()
	if k.pipe != nil {
		return k.pipe.send(ctx, segs)
	}
	for _, seg := range segs {
		for i := range seg {
			k.line = k.appendRow(k.line[:0], &seg[i])
			if _, err := k.o.bw.Write(k.line); err != nil {
				return err
			}
		}
		k.o.rows += int64(len(seg))
	}
	return k.o.endBatch()
}

// writeUnordered writes one batch of a count's (Config.Unordered), called
// concurrently by the listing's workers: the rows are formatted on the
// calling goroutine into a buffer of its own, as they are valid only
// during the call, and the lines are handed on whole under the output's
// lock, so no other batch's line comes between them. The table, whose
// widths grow with its rows, is formatted under the lock. A stop of ctx
// seen before the rows are formatted, or once the lock is held, writes
// nothing and returns its cause: batches waiting for the lock when the
// run stops are dropped, not written. A batch's rows count (Out.Rows) once
// all of it is handed on: written, and a stream flushed.
func (k *Sink[P]) writeUnordered(ctx context.Context, segs [][]schema.Row[P]) error {
	if err := context.Cause(ctx); err != nil {
		return err
	}
	t := time.Now()
	b, _ := k.bufs.Get().(*[]byte)
	if b == nil {
		b = new([]byte)
	}
	defer k.bufs.Put(b)
	buf, n := (*b)[:0], 0
	if k.table == nil {
		buf, n = k.appendRows(buf, segs)
	}
	*b = buf
	o := k.o
	o.mu.Lock()
	defer o.mu.Unlock()
	defer func() { o.sink += time.Since(t) }()
	if err := context.Cause(ctx); err != nil {
		return err
	}
	if k.table != nil {
		buf, n = k.appendRows(buf, segs)
		*b = buf
	}
	if _, err := o.bw.Write(buf); err != nil {
		return err
	}
	if err := o.endBatch(); err != nil {
		return err
	}
	o.rows += int64(n)
	return nil
}

// appendRows appends the lines of segs' rows to b and returns it with
// the rows' count.
func (k *Sink[P]) appendRows(b []byte, segs [][]schema.Row[P]) ([]byte, int) {
	n := 0
	for _, seg := range segs {
		for i := range seg {
			b = k.appendRow(b, &seg[i])
		}
		n += len(seg)
	}
	return b, n
}

// appendRow appends r's line to b. For TSV and JSONL it reads only what
// NewSink bound, so formatters call it at once; the table, whose widths
// grow, is formatted by the order stage alone (unordered, under the
// output's lock).
func (k *Sink[P]) appendRow(b []byte, r *schema.Row[P]) []byte {
	switch k.o.cfg.Format {
	case TSV:
		for i := range k.cols {
			if i > 0 {
				b = append(b, '\t')
			}
			b = k.cols[i].appendTSV(b, r)
		}
	case JSONL:
		b = append(b, '{')
		for i := range k.cols {
			if i > 0 {
				b = append(b, ',')
			}
			b = k.cols[i].appendJSON(b, r)
		}
		b = append(b, '}')
	case Table:
		b = k.table.row(b, r)
	}
	return append(b, '\n')
}

// nullTSV is a null value's TSV field.
const nullTSV = `\N`

func (c *column[P]) appendTSV(b []byte, r *schema.Row[P]) []byte {
	p := &r.Data
	switch {
	case c.key:
		return appendTSV(b, r.Key)
	case c.str != nil:
		v, ok := c.str(p)
		if !ok {
			return append(b, nullTSV...)
		}
		return appendTSV(b, v)
	case c.flag != nil:
		v, ok := c.flag(p)
		if !ok {
			return append(b, nullTSV...)
		}
		return strconv.AppendBool(b, v)
	default:
		v, ok := c.num(p)
		if !ok {
			return append(b, nullTSV...)
		}
		return appendNumber(b, c.typ, v)
	}
}

func (c *column[P]) appendJSON(b []byte, r *schema.Row[P]) []byte {
	p := &r.Data
	var v string
	switch {
	case c.key:
		v = r.Key
	case c.str != nil:
		var ok bool
		if v, ok = c.str(p); !ok {
			b = append(append(b, c.member...), "null"...)
			if c.typ == schema.Binary {
				b = append(append(b, c.member64...), "null"...)
			}
			return b
		}
	case c.flag != nil:
		f, ok := c.flag(p)
		if !ok {
			return append(append(b, c.member...), "null"...)
		}
		return strconv.AppendBool(append(b, c.member...), f)
	default:
		n, ok := c.num(p)
		b = append(b, c.member...)
		switch {
		case !ok:
			return append(b, "null"...)
		case c.typ == schema.TimestampMicros:
			return append(appendTime(append(b, '"'), n), '"')
		}
		return appendNumber(b, c.typ, n)
	}
	valid := utf8.ValidString(v)
	switch {
	case c.typ != schema.Binary && !valid: // UTF-8 by the schema; a stray byte reads as U+FFFD, as encoding/json writes it
		return appendJSONString(append(b, c.member...), strings.ToValidUTF8(v, "\uFFFD"))
	case c.typ != schema.Binary:
		return appendJSONString(append(b, c.member...), v)
	case valid:
		return append(append(appendJSONString(append(b, c.member...), v), c.member64...), "null"...)
	}
	b = append(append(append(b, c.member...), "null"...), c.member64...)
	return append(base64.StdEncoding.AppendEncode(append(b, '"'), []byte(v)), '"')
}

// appendNumber appends an integer or time column's value: an unsigned
// column's bit pattern unsigned, a time as appendTime.
func appendNumber(b []byte, t schema.Type, v int64) []byte {
	switch t {
	case schema.Uint32:
		return strconv.AppendUint(b, uint64(uint32(v)), 10)
	case schema.Uint64:
		return strconv.AppendUint(b, uint64(v), 10)
	case schema.TimestampMicros:
		return appendTime(b, v)
	}
	return strconv.AppendInt(b, v, 10)
}

// table is the table's layout, as swath du's: the size first, then the
// time, the kind and version columns when the schema has them, and the key
// last (headed path for a tree, whose keys are paths), two blanks apart,
// and after a symlink's key " -> " and its target. The time and size have
// fixed widths and the kind column the widest of the names its rows
// usually hold (schema.Column.Values), so the key does not move; a rarer
// kind (char_device), as the version ID column, widens its column from
// its row on (IDs have no fixed width across providers).
type table[P any] struct {
	mtime, size func(*P) (int64, bool)
	kind, link  func(*P) (string, bool)
	name        string // the key's heading: key, or path for a tree
	vers        *schema.Versions[P]
	idName      string
	kindW, idW  int
	loc         *time.Location
	timeHeading string // last_modified (CET): the zone's abbreviation
	timeW       int
}

// The table's headings beyond the schema's column names: a versions
// schema's latest and delete-marker roles.
const (
	headingLatest       = "latest"
	headingDeleteMarker = "delete_marker"
	// sizeWidth is the widest tree.Size value ("0.98 MiB").
	sizeWidth = 8
	// missingCell is a missing value in the table.
	missingCell = "-"
)

func newTable[P any](s *schema.Schema[P], vers *schema.Versions[P], loc *time.Location) *table[P] {
	t := &table[P]{vers: vers, kindW: len(kindColumn)}
	t.loc, t.timeHeading = tableClock(loc)
	t.timeW = max(len(t.timeHeading), len(tableTime))
	for _, c := range s.Columns {
		switch c.Name {
		case mtimeColumn:
			t.mtime = c.Int
		case sizeColumn:
			t.size = c.Int
		case kindColumn:
			t.kind = c.Str
			for _, v := range c.Values {
				t.kindW = max(t.kindW, len(v))
			}
		case linkColumn:
			t.link = c.Str
		}
	}
	t.name = KeyColumn
	if s.Info.Containers.Column != "" {
		t.name = headingPath // a tree's rows name directories: their keys are paths
	}
	if vers != nil {
		t.idName = s.Versions.ID
		t.idW = len(t.idName)
	}
	return t
}

func (t *table[P]) header(b []byte) []byte {
	b = appendPadded(b, []byte(sizeColumn), sizeWidth)
	b = appendLeft(append(b, "  "...), t.timeHeading, t.timeW)
	if t.kind != nil {
		b = appendLeft(append(b, "  "...), kindColumn, t.kindW)
	}
	if t.vers != nil {
		b = appendLeft(append(b, "  "...), t.idName, t.idW)
		b = appendLeft(append(b, "  "...), headingLatest, len(headingLatest))
		if t.vers.HasDeleteMarkers() {
			b = appendLeft(append(b, "  "...), headingDeleteMarker, len(headingDeleteMarker))
		}
	}
	return append(b, "  "+t.name+"\n"...)
}

func (t *table[P]) row(b []byte, r *schema.Row[P]) []byte {
	p := &r.Data
	var num [24]byte
	n := append(num[:0], missingCell...)
	if v, ok := get(t.size, p); ok {
		n = tree.AppendSize(num[:0], v)
	}
	b = appendPadded(b, n, sizeWidth)
	b = append(b, "  "...)
	start := len(b)
	if v, ok := get(t.mtime, p); ok {
		b = appendLocal(b, v, t.loc)
	} else {
		b = append(b, missingCell...)
	}
	b = pad(b, start, t.timeW)
	if t.kind != nil {
		v, _ := t.kind(p)
		t.kindW = max(t.kindW, len(v))
		start = len(b) + 2
		b = pad(appendTSV(append(b, "  "...), v), start, t.kindW)
	}
	if t.vers != nil {
		id, _ := t.vers.ID(p)
		start = len(b) + 2
		b = appendTSV(append(b, "  "...), id)
		t.idW = max(t.idW, len(b)-start)
		b = pad(b, start, t.idW)
		start = len(b) + 2
		b = pad(strconv.AppendBool(append(b, "  "...), t.vers.Latest(p)), start, len(headingLatest))
		if t.vers.HasDeleteMarkers() {
			start = len(b) + 2
			b = pad(strconv.AppendBool(append(b, "  "...), t.vers.Marker(p)), start, len(headingDeleteMarker))
		}
	}
	b = appendTSV(append(b, "  "...), r.Key)
	if t.link != nil {
		if v, ok := t.link(p); ok && v != "" {
			b = appendTSV(append(b, " -> "...), v)
		}
	}
	return b
}

// get is an integer accessor's value; false when the schema lacks the
// column or the value is null.
func get[P any](f func(*P) (int64, bool), p *P) (int64, bool) {
	if f == nil {
		return 0, false
	}
	return f(p)
}

// pad pads b with blanks until what follows start is width bytes.
func pad(b []byte, start, width int) []byte {
	for range width - (len(b) - start) {
		b = append(b, ' ')
	}
	return b
}

// appendLeft appends s left-aligned in width columns.
func appendLeft(b []byte, s string, width int) []byte {
	return pad(append(b, s...), len(b), width)
}
