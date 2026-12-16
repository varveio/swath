// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package s3inventory

import (
	"bufio"
	"bytes"
	"errors"
	"fmt"
	"io"
	"os"
	"strconv"
	"unsafe"

	"github.com/klauspost/compress/gzip"

	"github.com/varveio/swath/internal/importer"
)

// batchRows is the entries a reader reads at once, and the rows of a
// batch the encoders are handed.
const batchRows = 4096

// maxRecordBytes bounds a CSV record (its quoted line endings counted, its
// last not), in both paths (read_csv's max_line_size): far past any
// entry's, a key of MaxKeyBytes percent-encoded being three times as long.
const maxRecordBytes = 1 << 20

// rowReader reads one input's kept rows in input order. Each Read returns
// the kept rows of at most batchRows entries, none when it keeps none of
// them, so its caller can stop between Reads; the rows are its own: their
// strings view memory the reader never reuses.
type rowReader interface {
	Read() ([]Row, error) // io.EOF after the last
	Close() error
}

// csvReader reads an S3 Inventory CSV file, gzipped or not: one entry a
// line, every field in double quotes (RFC 4180, so a quote is doubled),
// in the manifest's column order. Keys are percent-encoded (RFC 3986) and
// decoded once (percentDecode).
type csvReader struct {
	name   string
	f      *os.File
	gz     *gzip.Reader
	br     *bufio.Reader
	inv    *Inventory
	rules  *rules
	line   int64
	buf    []byte   // the record's line(s)
	cr     bool     // the last line read ended in \r\n
	fields [][]byte // the record's fields, viewing buf (or an unescaped copy)
	dec    []byte   // the decoded key
}

func openCSV(path string, inv *Inventory, r *rules) (*csvReader, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	c := &csvReader{name: path, f: f, inv: inv, rules: r}
	br := bufio.NewReaderSize(f, 1<<20)
	if magic, _ := br.Peek(2); len(magic) == 2 && magic[0] == 0x1f && magic[1] == 0x8b {
		if c.gz, err = gzip.NewReader(br); err != nil {
			_ = f.Close()
			return nil, fmt.Errorf("%s: %w", path, err)
		}
		br = bufio.NewReaderSize(c.gz, 1<<20)
	}
	c.br = br
	return c, nil
}

func (c *csvReader) Close() error {
	if c.gz != nil {
		_ = c.gz.Close()
	}
	return c.f.Close()
}

// readLine appends the next line, without its line ending, to c.buf;
// io.EOF when none is left. A record over maxRecordBytes is malformed.
func (c *csvReader) readLine() error {
	start := len(c.buf)
	for {
		b, err := c.br.ReadSlice('\n')
		c.buf = append(c.buf, b...)
		if errors.Is(err, bufio.ErrBufferFull) {
			if len(c.buf) <= maxRecordBytes+1 { // +1: a \r of the line ending
				continue
			}
			break // the line goes on past maxRecordBytes: refused below
		}
		if err == io.EOF && len(c.buf) > start {
			err = nil // a last line without a line feed
		}
		if err != nil {
			return err
		}
		break
	}
	c.buf = bytes.TrimSuffix(c.buf, []byte{'\n'})
	n := len(c.buf)
	c.buf = bytes.TrimSuffix(c.buf, []byte{'\r'})
	if len(c.buf) > maxRecordBytes {
		return fmt.Errorf("%w: a record over %d bytes", importer.ErrMalformed, maxRecordBytes)
	}
	c.line++
	c.cr = len(c.buf) < n
	return nil
}

// record reads the next record's fields; io.EOF at the end.
func (c *csvReader) record() error {
	c.buf, c.fields = c.buf[:0], c.fields[:0]
	for {
		if err := c.readLine(); errors.Is(err, io.EOF) {
			return err
		} else if err != nil {
			return fmt.Errorf("%s: line %d: %w", c.name, c.line+1, err)
		}
		if len(c.buf) > 0 {
			break
		}
	}
	start := c.line
	i := 0
	for {
		if i < len(c.buf) && c.buf[i] == '"' {
			j, escaped := i+1, false
			for {
				k := bytes.IndexByte(c.buf[j:], '"')
				if k < 0 {
					// A quoted line ending, kept: the field goes on in
					// the next line, where the search resumes.
					j = len(c.buf)
					if c.cr {
						c.buf = append(c.buf, '\r')
					}
					c.buf = append(c.buf, '\n')
					if err := c.readLine(); errors.Is(err, io.EOF) {
						return fmt.Errorf("%w: %s: line %d: a quoted field is not closed", importer.ErrMalformed, c.name, start)
					} else if err != nil {
						return fmt.Errorf("%s: line %d: %w", c.name, start, err)
					}
					continue
				}
				j += k
				if j+1 < len(c.buf) && c.buf[j+1] == '"' {
					escaped, j = true, j+2
					continue
				}
				break
			}
			v := c.buf[i+1 : j]
			if escaped {
				v = bytes.ReplaceAll(v, []byte(`""`), []byte(`"`))
			}
			c.fields = append(c.fields, v)
			i = j + 1
			if i == len(c.buf) {
				return nil
			}
			if c.buf[i] != ',' {
				return fmt.Errorf("%w: %s: line %d: %q after a quoted field", importer.ErrMalformed, c.name, c.line, c.buf[i])
			}
			i++
			continue
		}
		k := bytes.IndexByte(c.buf[i:], ',')
		end := i + k
		if k < 0 {
			end = len(c.buf)
		}
		if bytes.IndexByte(c.buf[i:end], '"') >= 0 {
			return fmt.Errorf("%w: %s: line %d: a quote in a field that is not quoted", importer.ErrMalformed, c.name, c.line)
		}
		c.fields = append(c.fields, c.buf[i:end])
		if k < 0 {
			return nil
		}
		i = end + 1
	}
}

func (c *csvReader) Read() ([]Row, error) {
	rows := make([]Row, 0, batchRows)
	var ar arena
	for range batchRows {
		if err := c.record(); err == io.EOF {
			if len(rows) == 0 {
				return nil, io.EOF
			}
			return rows, nil
		} else if err != nil {
			return nil, err
		}
		if len(c.fields) != len(c.inv.fieldAt) {
			return nil, fmt.Errorf("%w: %s: line %d: %d fields, the manifest's schema has %d", importer.ErrMalformed, c.name, c.line, len(c.fields), len(c.inv.fieldAt))
		}
		e := entry{hasLatestCol: c.inv.present[fIsLatest], hasMarkerCol: c.inv.present[fIsDeleteMarker], latestNull: true, markerNull: true}
		if err := c.fill(&e, &ar); err != nil {
			return nil, fmt.Errorf("%s: line %d: %w", c.name, c.line, err)
		}
		keep, err := c.rules.apply(&e, false)
		if err != nil {
			return nil, fmt.Errorf("%s: line %d: %w", c.name, c.line, err)
		}
		if keep {
			rows = append(rows, e.row)
		}
	}
	return rows, nil
}

// view is b as a string without a copy, valid while b is.
func view(b []byte) string { return unsafe.String(unsafe.SliceData(b), len(b)) }

// fill sets e from the record's fields.
func (c *csvReader) fill(e *entry, ar *arena) error {
	o := &e.row.Data
	for i, v := range c.fields {
		f := c.inv.fieldAt[i]
		if f < 0 {
			continue
		}
		switch f {
		case fKey:
			k, err := percentDecode(c.dec, v)
			if err != nil {
				return err
			}
			if len(k) > 0 && &k[0] != &v[0] {
				c.dec = k
			}
			e.row.Key = ar.str(k)
			continue
		case fBucket:
			e.bucket = view(v) // compared at once, never kept
			continue
		case fETag:
			o.ETag = ar.str(stripQuotes(v))
			continue
		}
		if len(v) == 0 {
			continue // null
		}
		var err error
		switch f {
		case fVersionID:
			o.VersionID = ar.str(v)
		case fIsLatest:
			o.IsLatest, err = parseBool(v)
			e.latestNull = err != nil
		case fIsDeleteMarker:
			o.DeleteMarker, err = parseBool(v)
			e.markerNull = err != nil
		case fMultipart:
			o.Multipart, err = parseBool(v)
			o.HasMultipart = err == nil
		case fSize:
			o.Size, err = strconv.ParseInt(view(v), 10, 64)
			if err != nil {
				err = fmt.Errorf("%w: size %.24q", importer.ErrMalformed, v)
			}
			o.HasSize = err == nil
		case fLastModified:
			o.Mtime, err = parseTime(v)
			o.HasMtime = err == nil
		case fRetainUntil:
			o.RetainUntil, err = parseTime(v)
			o.HasRetainUntil = err == nil
		case fTieringRefDate:
			o.TieringRefDate, err = parseTime(v)
			o.HasTieringRefDate = err == nil
		case fStorageClass:
			o.StorageClass = ar.str(v)
		case fChecksumAlgorithm:
			o.ChecksumAlgorithm = ar.str(v)
		case fReplication:
			o.Replication = ar.str(v)
		case fEncryption:
			o.Encryption = ar.str(v)
		case fLockMode:
			o.LockMode = ar.str(v)
		case fLegalHold:
			o.LegalHold = ar.str(v)
		case fTiering:
			o.TieringTier = ar.str(v)
		case fBucketKey:
			o.BucketKeyState = ar.str(v)
		}
		if err != nil {
			return err
		}
	}
	return nil
}
