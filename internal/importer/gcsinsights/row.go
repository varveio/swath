// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package gcsinsights

import (
	"context"
	"encoding/base64"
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
var columns = func() []gcsobject.Field {
	out := append([]gcsobject.Field{{Name: "bucket", Need: true}}, gcsobject.Fields...)
	for i := range out {
		if c, ok := checksums[out[i].Name]; ok {
			out[i].Check = c.check
		}
	}
	return out
}()

// checksum is how one is asked for as the JSON API lists it, and an
// inventory report has it: the base64 of its bytes. A null stays one.
type checksum struct {
	sql   string
	bytes int
}

// checksums are the view's: a hexadecimal MD5, and the integer of a CRC32C's
// four bytes, most significant first. BigQuery converts one of any width.
var checksums = map[string]checksum{
	"md5Hash": {"TO_BASE64(FROM_HEX(md5Hash))", 16},
	"crc32c":  {"TO_BASE64(FROM_HEX(FORMAT('%08x', crc32c)))", 4},
}

// check refuses a checksum of another width.
func (c checksum) check(v string) error {
	b, err := base64.StdEncoding.DecodeString(v)
	if err == nil && len(b) != c.bytes {
		err = fmt.Errorf("%d bytes, not %d", len(b), c.bytes)
	}
	return err
}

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
		if f.Check != nil {
			err = f.Check(v)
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
		if got, left := int64(len(read)), n-int64(len(pg.rows)); got > left { // the next page's, which is asked for too
			pg.err = fmt.Errorf("the rows from %d on of job %s: BigQuery answered %d, asked for %d", start+n-left, p.res.job.JobID, got, left)
			return pg
		}
		for _, r := range read {
			row, err := parse(r, p.cols, p.bucket)
			if err != nil {
				pg.err = err
				return pg
			}
			pg.rows = append(pg.rows, row)
		}
		got := int64(len(pg.rows))
		if got == n {
			return pg
		}
		if read, pg.err = p.res.from(p.ctx, start+got, n-got); pg.err != nil {
			return pg
		}
		pg.answers++
	}
}
