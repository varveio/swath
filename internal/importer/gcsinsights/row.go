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

// pages reads a result's rows as an importer/sorted Reader.
type pages struct {
	ctx    context.Context
	res    *result
	cols   []gcsobject.Field
	bucket string
	rows   []tableRow
}

func (p *pages) Read() ([]Row, error) {
	if len(p.rows) == 0 {
		rows, err := p.res.page(p.ctx)
		if err != nil {
			return nil, err
		}
		if rows == nil {
			return nil, io.EOF
		}
		p.rows = rows
	}
	n := min(len(p.rows), sorted.BatchRows)
	out := make([]Row, n)
	for i, r := range p.rows[:n] {
		var err error
		if out[i], err = parse(r, p.cols, p.bucket); err != nil {
			return nil, err
		}
	}
	p.rows = p.rows[n:]
	return out, nil
}

func (p *pages) Close() error { return nil }
