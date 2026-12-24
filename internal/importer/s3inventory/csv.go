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

	"github.com/klauspost/compress/gzip"

	"github.com/varveio/swath/internal/importer"
	"github.com/varveio/swath/internal/importer/sorted"
)

// maxRecordBytes bounds a CSV record (its quoted line endings counted, its
// last not), in both paths (read_csv's max_line_size): far past any
// entry's, a key of MaxKeyBytes percent-encoded being three times as long.
const maxRecordBytes = 1 << 20

// csvReader reads an S3 Inventory CSV file, gzipped or not: one entry a
// line, every field in double quotes (RFC 4180, so a quote is doubled),
// in the manifest's column order. Keys are percent-encoded (RFC 3986) and
// decoded once (percentDecode). Not encoding/csv: it reads a quoted \r\n
// as \n, where the SQL path's read_csv keeps it.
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
	gz, err := gzipped(path)
	if err != nil {
		return nil, err
	}
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	c := &csvReader{name: path, f: f, inv: inv, rules: r}
	var in io.Reader = f
	if gz {
		if c.gz, err = gzip.NewReader(f); err != nil {
			_ = f.Close()
			return nil, fmt.Errorf("%s: %w", path, err)
		}
		in = c.gz
	}
	c.br = bufio.NewReaderSize(in, 1<<20)
	return c, nil
}

// gzipped reports whether path starts with the gzip magic.
func gzipped(path string) (bool, error) {
	f, err := os.Open(path)
	if err != nil {
		return false, err
	}
	defer f.Close()
	var m [2]byte
	if _, err := io.ReadFull(f, m[:]); errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
		return false, nil
	} else if err != nil {
		return false, err
	}
	return m == [2]byte{0x1f, 0x8b}, nil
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
	rows := make([]Row, 0, sorted.BatchRows)
	var ar sorted.Arena
	for range sorted.BatchRows {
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
		e := entry{hasLatestCol: c.inv.present[fIsLatest], hasMarkerCol: c.inv.present[fIsDeleteMarker]}
		if err := c.fill(&e, &ar); err != nil {
			return nil, fmt.Errorf("%s: line %d: %w", c.name, c.line, err)
		}
		keep, err := c.rules.apply(&e)
		if err != nil {
			return nil, fmt.Errorf("%s: line %d: %w", c.name, c.line, err)
		}
		if keep {
			rows = append(rows, e.row)
		}
	}
	return rows, nil
}

// fill sets e from the record's fields.
func (c *csvReader) fill(e *entry, ar *sorted.Arena) error {
	o := &e.row.Data
	for i, v := range c.fields {
		f := c.inv.fieldAt[i]
		if f < 0 {
			continue
		}
		switch f {
		case fKey:
			if bytes.IndexByte(v, '%') >= 0 {
				var err error
				if c.dec, err = percentDecode(c.dec, v); err != nil {
					return err
				}
				v = c.dec
			}
			e.row.Key = ar.Str(v)
			continue
		case fBucket:
			e.bucket = v // compared at once, never kept
			continue
		case fETag:
			o.ETag = ar.Str(stripQuotes(v))
			continue
		}
		if len(v) == 0 {
			continue // null
		}
		var err error
		switch f {
		case fVersionID:
			o.VersionID = ar.Str(v)
		case fIsLatest:
			o.IsLatest, err = parseBool(v)
			e.hasLatest = err == nil
		case fIsDeleteMarker:
			o.DeleteMarker, err = parseBool(v)
			e.hasMarker = err == nil
		case fMultipart:
			o.Multipart, err = parseBool(v)
			o.HasMultipart = err == nil
		case fSize:
			o.Size, err = strconv.ParseInt(string(v), 10, 64)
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
			o.StorageClass = ar.Str(v)
		case fChecksumAlgorithm:
			o.ChecksumAlgorithm = ar.Str(v)
		case fReplication:
			o.Replication = ar.Str(v)
		case fEncryption:
			o.Encryption = ar.Str(v)
		case fLockMode:
			o.LockMode = ar.Str(v)
		case fLegalHold:
			o.LegalHold = ar.Str(v)
		case fTiering:
			o.TieringTier = ar.Str(v)
		case fBucketKey:
			o.BucketKeyState = ar.Str(v)
		}
		if err != nil {
			return err
		}
	}
	return nil
}
