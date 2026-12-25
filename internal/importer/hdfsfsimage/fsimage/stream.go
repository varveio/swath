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
	"math"
	"slices"
)

const (
	// readBuffer and inflateBuffer size the stored and inflated reads; a
	// small section gets a buffer no larger than itself.
	readBuffer    = 256 << 10
	inflateBuffer = 64 << 10
	// growStep bounds how far a record buffer grows ahead of the bytes
	// actually read, so a hostile length cannot force a large allocation.
	growStep = 1 << 20
)

// stream reads the delimited records of one section.
type stream struct {
	name string
	raw  *bufio.Reader // the section's stored bytes
	dec  *bufio.Reader // the decoded bytes (raw when uncompressed)
	inf  io.ReadCloser // the inflater; nil when uncompressed
	// left is what the section may still yield: its stored bytes not yet
	// consumed when uncompressed, else what remains of its decoded byte
	// limit, which bound names.
	left  int64
	bound string
	max   int // record limit
}

// open opens section s, bounding what it decodes to: limits.InflatedBytes
// and InflateRatio when compressed, and limits.StringTableBytes for a
// STRING_TABLE, which Strings holds in memory.
func (im *Image) open(s Section) (*stream, error) {
	st := &stream{
		name:  s.Name,
		raw:   bufio.NewReaderSize(io.NewSectionReader(im.r, s.Offset, s.Length), int(min(s.Length, readBuffer))),
		left:  im.limits.inflated(s.Length),
		bound: "inflated",
		max:   im.limits.RecordBytes,
	}
	if s.Name == SectionStringTable && im.limits.StringTableBytes < st.left {
		st.left, st.bound = im.limits.StringTableBytes, "string table"
	}
	if im.summary.Codec == "" {
		if s.Length > st.left {
			return nil, limitErr("section %s of %d bytes exceeds the %s byte limit", s.Name, s.Length, st.bound)
		}
		st.left = s.Length
		st.dec = st.raw
		return st, nil
	}
	var err error
	switch im.summary.Codec {
	case CodecDefault:
		st.inf, err = zlib.NewReader(st.raw)
	case CodecGzip:
		var g *gzip.Reader
		if g, err = gzip.NewReader(st.raw); err == nil {
			g.Multistream(false)
			st.inf = g
		}
	}
	if err != nil {
		return nil, st.readErr(err)
	}
	st.dec = bufio.NewReaderSize(st.inf, inflateBuffer)
	return st, nil
}

// inflated is the most a compressed section stored in stored bytes may
// inflate to.
func (l limits) inflated(stored int64) int64 {
	if stored > math.MaxInt64/l.InflateRatio {
		return math.MaxInt64
	}
	return max(l.InflatedBytes, stored*l.InflateRatio)
}

func (st *stream) close() {
	if st.inf != nil {
		st.inf.Close()
	}
}

// readErr classifies an error from reading the section. A short read or a
// codec failure is format damage; any other error is the ReaderAt's own and
// passes through.
func (st *stream) readErr(err error) error {
	var corrupt flate.CorruptInputError
	var internal flate.InternalError
	switch {
	case errors.Is(err, io.EOF), errors.Is(err, io.ErrUnexpectedEOF):
		return formatErr("section %s: truncated", st.name)
	case errors.Is(err, zlib.ErrChecksum), errors.Is(err, gzip.ErrChecksum):
		return formatErr("section %s: compressed stream checksum mismatch", st.name)
	case errors.Is(err, zlib.ErrHeader), errors.Is(err, gzip.ErrHeader), errors.Is(err, zlib.ErrDictionary):
		return formatErr("section %s: bad compressed stream header", st.name)
	case errors.As(err, &corrupt):
		return formatErr("section %s: corrupt compressed stream at decoded byte %d", st.name, int64(corrupt))
	case errors.As(err, &internal):
		return formatErr("section %s: corrupt compressed stream", st.name)
	}
	return err
}

// next appends the next record's message bytes to dst. At the end of the
// section it returns io.EOF if end finds the section complete.
func (st *stream) next(dst []byte) ([]byte, error) {
	// A record's length is a non-negative int32 varint: five bytes at most.
	var x uint32
	var i int
	for ; ; i++ {
		c, err := st.dec.ReadByte()
		if err != nil {
			if i == 0 && err == io.EOF {
				return dst, st.end()
			}
			return dst, st.readErr(err)
		}
		if i == 4 && c > 7 {
			return dst, formatErr("section %s: record length overflows", st.name)
		}
		x |= uint32(c&0x7f) << (7 * i)
		if c < 0x80 {
			i++
			break
		}
	}
	n := int(x)
	st.left -= int64(i)
	if st.inf == nil && int64(n) > st.left {
		return dst, formatErr("section %s: record of %d bytes overruns the section", st.name, n)
	}
	if n > st.max {
		return dst, limitErr("section %s: record of %d bytes exceeds the %d-byte record limit", st.name, n, st.max)
	}
	if int64(n) > st.left {
		return dst, limitErr("section %s decodes to more than the %s byte limit", st.name, st.bound)
	}
	st.left -= int64(n)
	for got := 0; got < n; {
		want := min(n-got, growStep)
		dst = slices.Grow(dst, want)
		k, err := io.ReadFull(st.dec, dst[len(dst):len(dst)+want])
		dst = dst[:len(dst)+k]
		got += k
		if err != nil {
			return dst, st.readErr(err)
		}
	}
	return dst, nil
}

// end checks the section is complete: an uncompressed one consumed to its
// last byte, a compressed one's codec stream ended with nothing after it.
func (st *stream) end() error {
	if st.inf == nil {
		if st.left != 0 {
			return formatErr("section %s: truncated", st.name)
		}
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

// records calls fn with each remaining record of the section. The bytes
// passed to fn are valid only during the call.
func (st *stream) records(ctx context.Context, fn func(rec []byte, i uint64) error) error {
	var buf []byte
	var err error
	for i := uint64(0); ; i++ {
		if err := ctx.Err(); err != nil {
			return err
		}
		buf, err = st.next(buf[:0])
		if err == io.EOF {
			return nil
		}
		if err != nil {
			return err // it names the section; no record was read
		}
		if err := fn(buf, i); err != nil {
			return err
		}
	}
}

// eachRecord calls fn with each record of section name. INODE's header is
// read first and its records are held to the header's count, one past it
// refused before fn sees it.
func (im *Image) eachRecord(ctx context.Context, name string, fn func(rec []byte, i uint64) error) error {
	st, err := im.open(im.top[name])
	if err != nil {
		return err
	}
	defer st.close()
	if name != SectionINode {
		return st.records(ctx, fn)
	}
	h, err := st.inodeHeader()
	if err != nil {
		return err
	}
	var got uint64
	err = st.records(ctx, func(rec []byte, i uint64) error {
		if i >= h.Count {
			return formatErr("INODE holds more than the %d inodes its header says", h.Count)
		}
		got = i + 1
		return fn(rec, i)
	})
	if err != nil {
		return err
	}
	if got != h.Count {
		return formatErr("INODE holds %d inodes; its header says %d", got, h.Count)
	}
	return nil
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
