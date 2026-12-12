// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package fsimage_test

import (
	"bytes"
	"encoding/binary"
	"errors"
	"io"
	"slices"
	"strings"
	"testing"

	"github.com/varveio/swath/internal/importer/hdfs/fsimage"
	"github.com/varveio/swath/internal/importer/hdfs/fsimage/fsimagetest"
	"google.golang.org/protobuf/encoding/protowire"
)

func open(b []byte) (*fsimage.Image, error) {
	return fsimage.Open(bytes.NewReader(b), int64(len(b)))
}

func mustOpen(t *testing.T, b []byte) *fsimage.Image {
	t.Helper()
	im, err := open(b)
	if err != nil {
		t.Fatal(err)
	}
	return im
}

// wantErr checks err wraps class and its message holds every fragment.
func wantErr(t *testing.T, err, class error, fragments ...string) {
	t.Helper()
	if err == nil {
		t.Fatalf("got no error, want %v", class)
	}
	if !errors.Is(err, class) {
		t.Fatalf("got %v, want an error wrapping %v", err, class)
	}
	for _, f := range fragments {
		if !strings.Contains(err.Error(), f) {
			t.Errorf("error %q lacks %q", err, f)
		}
	}
}

// withSummary returns img's bytes with the summary rewritten by edit.
func withSummary(t *testing.T, o fsimagetest.Options, edit func(*fsimagetest.Summary)) []byte {
	t.Helper()
	o.EditSummary = edit
	b, _, err := fsimagetest.Sample(o).Build()
	if err != nil {
		t.Fatal(err)
	}
	return b
}

// summaryAt returns the offset of the delimited summary in b.
func summaryAt(b []byte) int {
	return len(b) - 4 - int(binary.BigEndian.Uint32(b[len(b)-4:]))
}

// retail replaces everything after the sections with tail (a delimited
// summary) and its length.
func retail(b []byte, msg []byte) []byte {
	return attach(slices.Clone(b[:summaryAt(b)]), msg)
}

// attach appends a delimited summary msg and its length to the sections.
func attach(out, msg []byte) []byte {
	tail := fsimagetest.AppendDelimited(nil, msg)
	out = append(out, tail...)
	return binary.BigEndian.AppendUint32(out, uint32(len(tail)))
}

func set(name string, f func(*fsimagetest.Section)) func(*fsimagetest.Summary) {
	return func(s *fsimagetest.Summary) {
		for i := range s.Sections {
			if s.Sections[i].Name == name {
				f(&s.Sections[i])
				return
			}
		}
		panic("no section " + name)
	}
}

func TestOpenSummary(t *testing.T) {
	for _, c := range []struct {
		codec fsimagetest.Codec
		name  string
	}{{fsimagetest.None, ""}, {fsimagetest.Zlib, fsimage.CodecDefault}, {fsimagetest.Gzip, fsimage.CodecGzip}} {
		b, ws := fsimagetest.Sample(fsimagetest.Options{Codec: c.codec}).MustBuild()
		s := mustOpen(t, b).Summary()
		if s.OndiskVersion != 1 || s.LayoutVersion != -67 || s.Codec != c.name {
			t.Errorf("summary %+v", s)
		}
		var names []string
		for i, x := range s.Sections {
			names = append(names, x.Name)
			w := ws.Sections[i]
			if x.Name != w.Name || x.Offset != int64(w.Offset) || x.Length != int64(w.Length) {
				t.Errorf("section %d: %+v, written %+v", i, x, w)
			}
		}
		want := []string{"NS_INFO", "ERASURE_CODING", "INODE", "INODE_DIR", "FILES_UNDERCONSTRUCTION", "SNAPSHOT",
			"INODE_REFERENCE", "SECRET_MANAGER", "CACHE_MANAGER", "STRING_TABLE"}
		if !slices.Equal(names, want) {
			t.Errorf("sections %v", names)
		}
	}
}

func TestOpenLayoutVersions(t *testing.T) {
	for lv := int32(-62); lv >= -68; lv-- {
		b := withSummary(t, fsimagetest.Options{}, func(s *fsimagetest.Summary) { s.LayoutVersion = lv })
		_, err := open(b)
		if lv <= -63 && lv >= -67 {
			if err != nil {
				t.Errorf("layout %d: %v", lv, err)
			}
			continue
		}
		wantErr(t, err, fsimage.ErrUnsupported, "layout version", "-6")
	}
}

func TestOpenCodecs(t *testing.T) {
	for _, codec := range []string{
		"org.apache.hadoop.io.compress.SnappyCodec",
		"org.apache.hadoop.io.compress.Lz4Codec",
		"org.apache.hadoop.io.compress.ZStandardCodec",
		"org.apache.hadoop.io.compress.BZip2Codec",
		"com.example.Rot13Codec",
	} {
		b := withSummary(t, fsimagetest.Options{}, func(s *fsimagetest.Summary) { s.Codec = codec })
		_, err := open(b)
		wantErr(t, err, fsimage.ErrUnsupported, `codec "`+codec+`"`, "dfs.image.compress=false")
	}
}

func TestOpenRejects(t *testing.T) {
	good, _ := fsimagetest.Sample(fsimagetest.Options{}).MustBuild()
	sum := func(edit func(*fsimagetest.Summary)) []byte {
		return withSummary(t, fsimagetest.Options{}, edit)
	}
	trailer := func(n uint32) []byte {
		b := slices.Clone(good)
		binary.BigEndian.PutUint32(b[len(b)-4:], n)
		return b
	}
	field := func(num protowire.Number, typ protowire.Type, v []byte) []byte {
		return append(protowire.AppendTag(nil, num, typ), v...)
	}
	header := field(1, protowire.VarintType, []byte{1})
	header = append(header, field(2, protowire.VarintType, protowire.AppendVarint(nil, uint64(uint32(0xffffffbd))))...)
	sub := func(off, n uint64) func(*fsimagetest.Summary) {
		return func(s *fsimagetest.Summary) {
			s.Sections = append(s.Sections, fsimagetest.Section{Name: "INODE_SUB", Offset: off, Length: n})
		}
	}
	inode := func() fsimagetest.Section {
		_, s := fsimagetest.Sample(fsimagetest.Options{}).MustBuild()
		return s.Find("INODE")
	}()
	for _, c := range []struct {
		name  string
		b     []byte
		class error
		frag  []string
	}{
		{"empty", nil, fsimage.ErrFormat, []string{"too short"}},
		{"magic", append([]byte("HDFSIMG2"), good[8:]...), fsimage.ErrFormat, []string{"magic"}},
		{"zero summary length", trailer(0), fsimage.ErrFormat, []string{"summary length 0"}},
		{"negative summary length", trailer(0x80000000), fsimage.ErrFormat, []string{"summary length -2147483648"}},
		{"summary length past magic", trailer(uint32(len(good))), fsimage.ErrFormat, []string{"does not fit"}},
		{"summary length off by one", trailer(uint32(len(good)-summaryAt(good)-4) - 1), fsimage.ErrFormat, []string{"summary framing"}},
		{"summary trailing byte", func() []byte {
			b := slices.Clone(good[:len(good)-4])
			b = append(b, 0)
			return binary.BigEndian.AppendUint32(b, uint32(len(good)-summaryAt(good)-4+1))
		}(), fsimage.ErrFormat, []string{"summary framing"}},
		{"ondisk version", sum(func(s *fsimagetest.Summary) { s.OndiskVersion = 2 }), fsimage.ErrUnsupported, []string{"ondisk version 2"}},
		{"no layout version", retail(good, field(1, protowire.VarintType, []byte{1})), fsimage.ErrFormat, []string{"lacks"}},
		{"layout as bytes", retail(good, append(field(1, protowire.VarintType, []byte{1}), field(2, protowire.BytesType, []byte{1, 0})...)),
			fsimage.ErrFormat, []string{"FileSummary field 2: unexpected wire type 2"}},
		{"layout over 32 bits", retail(good, append(field(1, protowire.VarintType, []byte{1}),
			field(2, protowire.VarintType, protowire.AppendVarint(nil, 1<<40))...)), fsimage.ErrFormat, []string{"exceeds 32 bits"}},
		{"truncated summary field", retail(good, append(slices.Clone(header), field(4, protowire.BytesType, []byte{9, 1})...)),
			fsimage.ErrFormat, []string{"truncated"}},
		{"section without name", retail(good, append(slices.Clone(header), field(4, protowire.BytesType, []byte{2, 16, 1})...)),
			fsimage.ErrFormat, []string{"lacks a name"}},
		{"section before magic end", sum(set("NS_INFO", func(s *fsimagetest.Section) { s.Offset = 4 })), fsimage.ErrFormat, []string{"outside the section area"}},
		{"section into summary", sum(set("STRING_TABLE", func(s *fsimagetest.Section) { s.Length++ })), fsimage.ErrFormat, []string{`"STRING_TABLE"`, "outside"}},
		{"section past file", sum(set("INODE", func(s *fsimagetest.Section) { s.Offset = 1 << 62 })), fsimage.ErrFormat, []string{"outside"}},
		{"section length huge", sum(set("INODE", func(s *fsimagetest.Section) { s.Length = 1 << 62 })), fsimage.ErrFormat, []string{"outside"}},
		{"section offset out of range", sum(set("INODE", func(s *fsimagetest.Section) { s.Offset = 1<<63 + 8 })), fsimage.ErrFormat, []string{"out of range"}},
		{"overlap", sum(set("INODE_DIR", func(s *fsimagetest.Section) { s.Offset--; s.Length++ })), fsimage.ErrFormat, []string{"INODE and INODE_DIR overlap"}},
		{"duplicate", sum(func(s *fsimagetest.Summary) { s.Sections = append(s.Sections, s.Find("NS_INFO")) }), fsimage.ErrFormat, []string{"NS_INFO appears twice"}},
		{"unknown section", sum(func(s *fsimagetest.Summary) {
			s.Sections = append(s.Sections, fsimagetest.Section{Name: "FUTURE\x00SECTION", Offset: 8, Length: 0})
		}), fsimage.ErrUnsupported, []string{`section "FUTURE\x00SECTION"`}},
		{"missing INODE_DIR", sum(func(s *fsimagetest.Summary) {
			s.Sections = slices.DeleteFunc(s.Sections, func(x fsimagetest.Section) bool { return x.Name == "INODE_DIR" })
		}), fsimage.ErrFormat, []string{"required section INODE_DIR"}},
		{"sub-section gap", sum(func(s *fsimagetest.Summary) {
			sub(inode.Offset, 10)(s)
			sub(inode.Offset+11, inode.Length-11)(s)
		}), fsimage.ErrFormat, []string{"do not tile INODE"}},
		{"sub-section overlap", sum(func(s *fsimagetest.Summary) {
			sub(inode.Offset, 10)(s)
			sub(inode.Offset+9, inode.Length-9)(s)
		}), fsimage.ErrFormat, []string{"do not tile INODE"}},
		{"sub-section short", sum(sub(inode.Offset, inode.Length-1)), fsimage.ErrFormat, []string{"not at the end of INODE"}},
		{"sub-section past parent", sum(sub(inode.Offset, inode.Length+1)), fsimage.ErrFormat, []string{"not at the end of INODE"}},
		{"sub-section late start", sum(sub(inode.Offset+1, inode.Length-1)), fsimage.ErrFormat, []string{"do not tile INODE"}},
		{"sub-section without parent", sum(func(s *fsimagetest.Summary) {
			s.Sections = append(s.Sections, fsimagetest.Section{Name: "SNAPSHOT_DIFF_SUB", Offset: 8, Length: 1})
		}), fsimage.ErrFormat, []string{"without a SNAPSHOT_DIFF section"}},
	} {
		t.Run(c.name, func(t *testing.T) {
			_, err := open(c.b)
			wantErr(t, err, c.class, c.frag...)
		})
	}
}

// TestOpenEmptySections: Hadoop gives an empty section the offset of the
// next one (the HFSA fixture lists INODE_REFERENCE of length 0 at
// SECRET_MANAGER's offset); that is no overlap, in whatever order the
// summary lists them.
func TestOpenEmptySections(t *testing.T) {
	b := withSummary(t, fsimagetest.Options{}, func(s *fsimagetest.Summary) {
		i := slices.IndexFunc(s.Sections, func(x fsimagetest.Section) bool { return x.Name == "FILES_UNDERCONSTRUCTION" })
		empty := s.Sections[i]
		if empty.Length != 0 || s.Sections[i+1].Offset != empty.Offset {
			t.Fatalf("sample layout changed: %+v", s.Sections)
		}
		s.Sections = append(slices.Delete(s.Sections, i, i+1), empty)
	})
	must(t, drain(mustOpen(t, b)))
}

// eofAt is a ReaderAt that reports io.EOF with any read reaching its end,
// as io.ReaderAt allows.
type eofAt struct{ b []byte }

func (r eofAt) ReadAt(p []byte, off int64) (int, error) {
	if off >= int64(len(r.b)) {
		return 0, io.EOF
	}
	n := copy(p, r.b[off:])
	if off+int64(n) == int64(len(r.b)) {
		return n, io.EOF
	}
	return n, nil
}

func TestOpenReaderAtEOF(t *testing.T) {
	b, _ := fsimagetest.Sample(fsimagetest.Options{}).MustBuild()
	im, err := fsimage.Open(eofAt{b}, int64(len(b)))
	must(t, err)
	must(t, drain(im))
	// A file shorter than the size the caller states.
	_, err = fsimage.Open(eofAt{b[:len(b)-10]}, int64(len(b)))
	wantErr(t, err, fsimage.ErrFormat, "read summary length: file shorter than its stated size")
	if strings.Count(err.Error(), "fsimage:") != 1 {
		t.Errorf("error %q repeats its prefix", err)
	}
	// A ReaderAt may report a short read as io.ErrUnexpectedEOF.
	_, err = fsimage.Open(unexpectedEOFAt{b[:len(b)-10]}, int64(len(b)))
	wantErr(t, err, fsimage.ErrFormat, "shorter than its stated size")
}

// unexpectedEOFAt is a ReaderAt that reports a short read as
// io.ErrUnexpectedEOF.
type unexpectedEOFAt struct{ b []byte }

func (r unexpectedEOFAt) ReadAt(p []byte, off int64) (int, error) {
	n, err := eofAt(r).ReadAt(p, off)
	if n < len(p) {
		err = io.ErrUnexpectedEOF
	}
	return n, err
}

func TestOpenLimits(t *testing.T) {
	b, _ := fsimagetest.Sample(fsimagetest.Options{}).MustBuild()
	l := fsimage.DefaultLimits
	l.SummaryBytes = 16
	_, err := fsimage.OpenLimits(bytes.NewReader(b), int64(len(b)), l)
	wantErr(t, err, fsimage.ErrLimit, "summary of")
	l = fsimage.DefaultLimits
	l.Sections = 3
	_, err = fsimage.OpenLimits(bytes.NewReader(b), int64(len(b)), l)
	wantErr(t, err, fsimage.ErrLimit, "more than 3 sections")
	l = fsimage.DefaultLimits
	l.RecordBytes = 0
	if _, err = fsimage.OpenLimits(bytes.NewReader(b), int64(len(b)), l); err == nil {
		t.Error("a zero limit was accepted")
	}
}
