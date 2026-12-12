// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package fsimage

import (
	"bufio"
	"compress/flate"
	"compress/gzip"
	"compress/zlib"
	"context"
	"errors"
	"io"
)

const (
	// readBuffer and inflateBuffer size the stored and inflated reads; a
	// small section gets a buffer no larger than itself.
	readBuffer    = 256 << 10
	inflateBuffer = 64 << 10
	// growStep bounds how far a record buffer grows ahead of the bytes
	// actually read, so a hostile length cannot force a large allocation.
	growStep = 1 << 20
	// checkEvery is how many records pass between context checks.
	checkEvery = 1024
)

// stream reads the delimited records of one section window.
type stream struct {
	name  string
	raw   *bufio.Reader // the window's stored bytes
	dec   *bufio.Reader // the decoded bytes (raw when uncompressed)
	left  int64         // bytes of an uncompressed window not yet consumed
	codec codecKind
	inf   io.ReadCloser
	max   int // record limit
}

// limitReader fails once more than left decoded bytes are read.
type limitReader struct {
	r    io.Reader
	left int64
}

func (l *limitReader) Read(p []byte) (int, error) {
	n, err := l.r.Read(p)
	l.left -= int64(n)
	if l.left < 0 {
		return n, limitErr("section decodes to more than the section byte limit")
	}
	return n, err
}

func (im *Image) open(s Section) (*stream, error) {
	st := &stream{
		name:  s.Name,
		raw:   bufio.NewReaderSize(io.NewSectionReader(im.r, s.Offset, s.Length), int(min(s.Length, readBuffer))),
		codec: im.codec,
		max:   im.limits.RecordBytes,
		left:  s.Length,
	}
	if im.codec == codecNone {
		if s.Length > im.limits.SectionBytes {
			return nil, limitErr("section %s of %d bytes exceeds the section byte limit", s.Name, s.Length)
		}
		st.dec = st.raw
		return st, nil
	}
	var err error
	switch im.codec {
	case codecZlib:
		st.inf, err = zlib.NewReader(st.raw)
	case codecGzip:
		var g *gzip.Reader
		if g, err = gzip.NewReader(st.raw); err == nil {
			g.Multistream(false)
			st.inf = g
		}
	}
	if err != nil {
		return nil, st.readErr(err)
	}
	st.dec = bufio.NewReaderSize(&limitReader{r: st.inf, left: im.limits.SectionBytes}, inflateBuffer)
	return st, nil
}

func (st *stream) close() {
	if st.inf != nil {
		st.inf.Close()
	}
}

// readErr classifies an error from reading the window. A short read or a
// codec failure is format damage; a limit error passes through, and so does
// any other error, which is the ReaderAt's own.
func (st *stream) readErr(err error) error {
	var corrupt flate.CorruptInputError
	switch {
	case errors.Is(err, ErrLimit):
		return err
	case errors.Is(err, io.EOF), errors.Is(err, io.ErrUnexpectedEOF):
		return formatErr("section %s: truncated", st.name)
	case errors.Is(err, zlib.ErrChecksum), errors.Is(err, gzip.ErrChecksum):
		return formatErr("section %s: compressed stream checksum mismatch", st.name)
	case errors.Is(err, zlib.ErrHeader), errors.Is(err, gzip.ErrHeader), errors.Is(err, zlib.ErrDictionary):
		return formatErr("section %s: bad compressed stream header", st.name)
	case errors.As(err, &corrupt):
		return formatErr("section %s: corrupt compressed stream at decoded byte %d", st.name, int64(corrupt))
	}
	return err
}

// next appends the next record's message bytes to dst. At a clean end of the
// window it returns io.EOF, after checking that nothing follows the codec
// stream.
func (st *stream) next(dst []byte) ([]byte, error) {
	var x uint64
	var i int
	for ; ; i++ {
		c, err := st.dec.ReadByte()
		if err != nil {
			if i == 0 && err == io.EOF {
				return dst, st.end()
			}
			return dst, st.readErr(err)
		}
		if i == 9 && c > 1 {
			return dst, formatErr("section %s: record length overflows", st.name)
		}
		x |= uint64(c&0x7f) << (7 * i)
		if c < 0x80 {
			i++
			break
		}
	}
	if x > uint64(st.max) {
		return dst, limitErr("section %s: record of %d bytes exceeds the %d-byte record limit", st.name, x, st.max)
	}
	n := int(x)
	if st.codec == codecNone {
		st.left -= int64(i)
		if int64(n) > st.left {
			return dst, formatErr("section %s: record of %d bytes overruns the section", st.name, n)
		}
		st.left -= int64(n)
	}
	for got := 0; got < n; {
		want := min(n-got, growStep)
		dst = grow(dst, want)
		k, err := io.ReadFull(st.dec, dst[len(dst):len(dst)+want])
		dst = dst[:len(dst)+k]
		got += k
		if err != nil {
			return dst, st.readErr(err)
		}
	}
	return dst, nil
}

func grow(b []byte, n int) []byte {
	if cap(b)-len(b) >= n {
		return b
	}
	nb := make([]byte, len(b), len(b)+max(n, len(b)))
	copy(nb, b)
	return nb
}

// end checks the codec stream is complete and the window holds nothing more.
func (st *stream) end() error {
	if st.codec == codecNone {
		return io.EOF
	}
	if _, err := st.raw.ReadByte(); err != io.EOF {
		if err != nil {
			return st.readErr(err)
		}
		return formatErr("section %s: bytes follow the compressed stream", st.name)
	}
	return io.EOF
}

// records calls fn with each record of window s, after skipping a leading
// header record when header is set. The bytes passed to fn are valid only
// during the call.
func (im *Image) records(ctx context.Context, s Section, header bool, fn func(rec []byte, i uint64) error) error {
	st, err := im.open(s)
	if err != nil {
		return err
	}
	defer st.close()
	var buf []byte
	if header {
		if buf, err = st.next(buf); err != nil {
			if err == io.EOF {
				return formatErr("section %s: missing header", s.Name)
			}
			return err
		}
	}
	for i := uint64(0); ; i++ {
		if i%checkEvery == 0 {
			if err := ctx.Err(); err != nil {
				return err
			}
		}
		buf, err = st.next(buf[:0])
		if err == io.EOF {
			return nil
		}
		if err != nil {
			return &recordErr{section: s.Name, index: i, err: err}
		}
		if err := fn(buf, i); err != nil {
			return err
		}
	}
}

// first opens section name and reads its first record. The caller closes
// the stream.
func (im *Image) first(name string) ([]byte, *stream, error) {
	s, ok := im.top[name]
	if !ok {
		return nil, nil, formatErr("no %s section", name)
	}
	st, err := im.open(s)
	if err != nil {
		return nil, nil, err
	}
	rec, err := st.next(nil)
	if err == io.EOF {
		err = formatErr("section %s is empty", name)
	}
	if err != nil {
		st.close()
		return nil, nil, err
	}
	return rec, st, nil
}

// only reads the single message section name holds.
func (im *Image) only(name string) ([]byte, error) {
	rec, st, err := im.first(name)
	if err != nil {
		return nil, err
	}
	defer st.close()
	if _, err := st.next(nil); err != io.EOF {
		if err == nil {
			err = formatErr("section %s: bytes follow its message", name)
		}
		return nil, err
	}
	return rec, nil
}
