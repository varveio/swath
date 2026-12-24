// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package gcsinsights

import (
	"context"
	"encoding/base64"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"io"
	"slices"
	"strconv"
	"sync"

	"github.com/varveio/swath/internal/importer"
	"github.com/varveio/swath/internal/importer/gcsobject"
	"github.com/varveio/swath/internal/importer/sorted"
)

// Object and Row are an object, as every GCS import has it.
type (
	Object = gcsobject.Object
	Row    = gcsobject.Row
)

// columns are the columns of the objects view selected: the bucket, which
// is checked and not kept, and the dataset's fields. A query is billed by
// the columns it reads, so each costs money: none is here that the dataset
// does not keep or the import does not check.
var columns = append([]gcsobject.Field{{Name: "bucket", Need: true}}, gcsobject.Fields...)

// dropped are the view's columns the dataset has no column for; they are
// not read, nor billed.
var dropped = []string{"contentDisposition", "contentLanguage", "contexts", "hardDeleteTime", "location", "mediaLink", "metadata",
	"project", "ref", "retainUntilTime", "retainUntilTimeLockStatus", "retentionExpirationTimeSource", "securityInsights", "selfLink"}

// selected are the columns an import selects.
func selected(versions bool) []gcsobject.Field {
	return slices.DeleteFunc(slices.Clone(columns), func(f gcsobject.Field) bool { return f.Name == gcsobject.TimeDeleted && !versions })
}

func names(cols []gcsobject.Field) []string {
	out := make([]string, len(cols))
	for i, c := range cols {
		out[i] = c.Name
	}
	return out
}

// set sets f's value in r from the answer's text of it.
func set(r *Row, f gcsobject.Field, v string) (err error) {
	switch {
	case f.Text != nil:
		switch f.Name {
		case "md5Hash":
			v, err = md5Listed(v)
		case "crc32c":
			v, err = crc32cListed(v)
		}
		f.Text(r, v)
	case f.Int != nil:
		var n int64
		n, err = strconv.ParseInt(v, 10, 64)
		f.Int(r, n)
	case f.Flag != nil:
		var b bool
		b, err = strconv.ParseBool(v)
		f.Flag(r, b)
	}
	return err
}

// md5Listed is an MD5 as the JSON API lists it, base64, of the view's
// hexadecimal.
func md5Listed(v string) (string, error) {
	b, err := hex.DecodeString(v)
	if err == nil && len(b) != 16 {
		err = fmt.Errorf("%d bytes, not 16", len(b))
	}
	return base64.StdEncoding.EncodeToString(b), err
}

// crc32cListed is a CRC32C as the JSON API lists it, the base64 of its four
// bytes, most significant first, of the view's integer.
func crc32cListed(v string) (string, error) {
	n, err := strconv.ParseUint(v, 10, 32)
	if err != nil {
		return "", err
	}
	return base64.StdEncoding.EncodeToString(binary.BigEndian.AppendUint32(nil, uint32(n))), nil
}

// parse is a row of cols, the first the bucket, checked: one no dataset can
// hold is refused (importer.ErrMalformed).
func parse(tr tableRow, cols []gcsobject.Field, bucket string) (Row, error) {
	vals, err := cells(tr, len(cols))
	if err != nil {
		return Row{}, err
	}
	var r Row
	refuse := func(format string, a ...any) (Row, error) {
		return Row{}, fmt.Errorf("%w: object %.64q: "+format, append([]any{importer.ErrMalformed, r.Key}, a...)...)
	}
	for i, c := range cols {
		if vals[i] == "" {
			if c.Need {
				return refuse("no %s", c.Name)
			}
			continue
		}
		if err := set(&r, c, vals[i]); err != nil {
			return refuse("%s %.64q: %w", c.Name, vals[i], err)
		}
	}
	if err := importer.CheckKey(r.Key); err != nil {
		return Row{}, err
	}
	switch {
	case vals[0] != bucket:
		return refuse("of bucket %q, not %q", vals[0], bucket)
	case r.Data.Size < 0:
		return refuse("size %d", r.Data.Size)
	}
	return r, nil
}

// pageRows is how many rows are asked for in a request, and readAhead how
// many such pages are asked for at once, or wait for those before them.
// Larger pages, or more of them, take more memory and use more of the
// project's quota on reading results (quotaWait).
const (
	pageRows  = 5000
	readAhead = 64
)

// page is a page of rows. What was read for it is counted also when one of
// them is refused.
type page struct {
	rows     []Row
	answers  int   // to its requests
	rowsRead int64 // of those, and of the query's own answer
	err      error
}

// pages reads a result's rows as an importer/sorted Reader: a page at a time
// in their order, the next readAhead of them at once.
type pages struct {
	ctx    context.Context
	cancel context.CancelFunc
	res    *result
	cols   []gcsobject.Field
	bucket string

	rows  []Row       // read, and not yet handed on
	ahead []chan page // asked for, in the rows' order
	next  int64       // the first row not asked for
	wg    sync.WaitGroup
}

func newPages(ctx context.Context, res *result, cols []gcsobject.Field, bucket string) *pages {
	p := &pages{res: res, cols: cols, bucket: bucket}
	p.ctx, p.cancel = context.WithCancel(ctx)
	return p
}

// close stops what is still being read, waits for it, and counts what was
// read ahead and not handed on.
func (p *pages) close() {
	p.cancel()
	p.wg.Wait()
	for _, c := range p.ahead {
		p.count(<-c)
	}
	p.ahead = nil
}

func (p *pages) count(pg page) {
	p.res.rep.PagesRead += pg.answers
	p.res.rep.RowsRead += pg.rowsRead
}

func (p *pages) Read() ([]Row, error) {
	if len(p.rows) == 0 {
		for len(p.ahead) < readAhead && p.next < p.res.total {
			p.ask()
		}
		if len(p.ahead) == 0 {
			return nil, io.EOF
		}
		pg := <-p.ahead[0]
		p.ahead = p.ahead[1:]
		p.count(pg)
		if pg.err != nil {
			return nil, pg.err
		}
		p.rows = pg.rows
	}
	n := min(len(p.rows), sorted.BatchRows)
	out := p.rows[:n:n]
	p.rows = p.rows[n:]
	return out, nil
}

// ask starts reading the next page.
func (p *pages) ask() {
	var read []tableRow
	if p.next == 0 {
		read, p.res.first = p.res.first, nil
	}
	start, n, c := p.next, min(p.res.c.pageRows, p.res.total-p.next), make(chan page, 1)
	p.next += n
	p.ahead = append(p.ahead, c)
	p.wg.Go(func() { c <- p.page(read, start, n) })
}

// page is the n rows from start on, of which read is what is already read;
// BigQuery can take several requests to give the rest.
func (p *pages) page(read []tableRow, start, n int64) (pg page) {
	pg.rows = make([]Row, 0, n)
	for {
		pg.rowsRead += int64(len(read))
		for _, r := range read {
			row, err := parse(r, p.cols, p.bucket)
			if err != nil {
				pg.err = err
				return pg
			}
			pg.rows = append(pg.rows, row)
		}
		got := int64(len(pg.rows))
		if got >= n { // more would not be the rows counted, nor in order
			return pg
		}
		if read, pg.err = p.res.from(p.ctx, start+got, n-got); pg.err != nil {
			return pg
		}
		pg.answers++
	}
}
