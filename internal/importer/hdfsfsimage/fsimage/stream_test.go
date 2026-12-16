// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package fsimage_test

import (
	"bytes"
	"compress/zlib"
	"context"
	"errors"
	"io"
	"math"
	"runtime"
	"slices"
	"strings"
	"testing"

	"github.com/varveio/swath/internal/importer/hdfsfsimage/fsimage"
	"github.com/varveio/swath/internal/importer/hdfsfsimage/fsimage/fsimagetest"
	"google.golang.org/protobuf/encoding/protowire"
)

func drain(im *fsimage.Image) error {
	ctx := context.Background()
	if err := im.INodes(ctx, func(*fsimage.INode) error { return nil }); err != nil {
		return err
	}
	if err := im.Directories(ctx, math.MaxInt, math.MaxInt, func(*fsimage.DirEntry) error { return nil }); err != nil {
		return err
	}
	if err := im.References(ctx, func(uint32, *fsimage.Reference) error { return nil }); err != nil {
		return err
	}
	if _, err := im.Strings(context.Background()); err != nil {
		return err
	}
	_, err := im.NameSystem()
	return err
}

// rewrite replaces section name's stored bytes with data, moving every later
// section and rewriting the summary.
func rewrite(t *testing.T, img *fsimagetest.Image, name string, edit func([]byte) []byte) []byte {
	t.Helper()
	b, sum := img.MustBuild()
	return rewriteBytes(b, sum, name, edit)
}

// rewriteBytes is rewrite on a built image.
func rewriteBytes(b []byte, sum fsimagetest.Summary, name string, edit func([]byte) []byte) []byte {
	sum.Sections = slices.Clone(sum.Sections)
	s := sum.Find(name)
	data := edit(slices.Clone(b[s.Offset : s.Offset+s.Length]))
	delta := int64(len(data)) - int64(s.Length)
	out := slices.Concat(b[:s.Offset], data, b[s.Offset+s.Length:summaryAt(b)])
	for i := range sum.Sections {
		x := &sum.Sections[i]
		switch {
		case x.Name == name:
			x.Length = uint64(len(data))
		case x.Offset >= s.Offset+s.Length && !(x.Offset == s.Offset && x.Length == 0):
			x.Offset = uint64(int64(x.Offset) + delta)
		}
	}
	return attach(out, fsimagetest.AppendSummary(nil, &sum))
}

func TestCompressedStreams(t *testing.T) {
	plain, _ := fsimagetest.Sample(fsimagetest.Options{}).MustBuild()
	want := inodes(t, mustOpen(t, plain))
	for _, codec := range []fsimagetest.Codec{fsimagetest.Zlib, fsimagetest.Gzip} {
		img := fsimagetest.Sample(fsimagetest.Options{Codec: codec})
		b, _ := img.MustBuild()
		got := inodes(t, mustOpen(t, b))
		if !slicesEqualINodes(got, want) {
			t.Errorf("codec %d decodes differently from the uncompressed image", codec)
		}
		for _, c := range []struct {
			name string
			edit func([]byte) []byte
			frag string
		}{
			{"truncated", func(d []byte) []byte { return d[:len(d)-5] }, "INODE"},
			{"trailing bytes", func(d []byte) []byte { return append(d, 0) }, "bytes follow the compressed stream"},
			{"second stream", func(d []byte) []byte { return append(d, d...) }, "bytes follow the compressed stream"},
			{"checksum", func(d []byte) []byte { d[len(d)-1] ^= 1; return d }, "INODE"},
			{"header", func(d []byte) []byte { d[0] ^= 0xff; return d }, "bad compressed stream header"},
			{"corrupt deflate", func(d []byte) []byte {
				for i := 10; i < len(d)-8; i++ {
					d[i] = 0xff
				}
				return d
			}, "INODE"},
		} {
			t.Run(img.Codec.String()+"/"+c.name, func(t *testing.T) {
				err := drain(mustOpen(t, rewrite(t, img, "INODE", c.edit)))
				wantErr(t, err, fsimage.ErrFormat, c.frag)
				// A stream error names its section once, and no record.
				if s := err.Error(); strings.Count(s, "INODE") != 1 || strings.Contains(s, "record") {
					t.Errorf("error %q", s)
				}
			})
		}
	}
}

func slicesEqualINodes(a, b []fsimage.INode) bool {
	return len(a) == len(b) && slices.EqualFunc(a, b, func(x, y fsimage.INode) bool {
		return string(x.Name) == string(y.Name) && x.ID == y.ID && x.Length == y.Length && x.ModTime == y.ModTime && x.Perm == y.Perm
	})
}

// zlibSection compresses records as one DefaultCodec section.
func zlibSection(records ...[]byte) []byte {
	var b bytes.Buffer
	z := zlib.NewWriter(&b)
	for _, r := range records {
		z.Write(r)
	}
	z.Close()
	return b.Bytes()
}

func TestLimits(t *testing.T) {
	img := fsimagetest.Sample(fsimagetest.Options{Codec: fsimagetest.Zlib})
	openWith := func(b []byte, edit func(*fsimage.Limits)) *fsimage.Image {
		l := fsimage.DefaultLimits
		edit(&l)
		im, err := fsimage.OpenLimits(bytes.NewReader(b), int64(len(b)), l)
		must(t, err)
		return im
	}
	b, _ := img.MustBuild()
	err := drain(openWith(b, func(l *fsimage.Limits) { l.RecordBytes = 16 }))
	wantErr(t, err, fsimage.ErrLimit, "record limit")

	// A zlib bomb: 64 MiB of zeros in one INODE record compresses to
	// about 64 KiB; the record limit stops it before it is read.
	bomb := zlibSection(fsimagetest.AppendDelimited(nil, fsimagetest.AppendINodeSectionHeader(nil, 1, 1)), protowire.AppendVarint(nil, 64<<20), make([]byte, 64<<20))
	bombed := rewrite(t, img, "INODE", func([]byte) []byte { return bomb })
	err = drain(openWith(bombed, func(l *fsimage.Limits) { l.RecordBytes = 1 << 20 }))
	wantErr(t, err, fsimage.ErrLimit, "record limit")

	// A record claiming 60 MiB in a stream that holds a few bytes fails
	// without allocating its claimed size.
	liar := zlibSection(protowire.AppendVarint(nil, 2), fsimagetest.AppendINodeSectionHeader(nil, 1, 1)[:2],
		protowire.AppendVarint(nil, 60<<20), []byte("short"))
	lied := rewrite(t, img, "INODE", func([]byte) []byte { return liar })
	im := mustOpen(t, lied)
	var before, after runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&before)
	err = im.INodes(context.Background(), func(*fsimage.INode) error { return nil })
	runtime.ReadMemStats(&after)
	wantErr(t, err, fsimage.ErrFormat, "truncated")
	if grew := after.TotalAlloc - before.TotalAlloc; grew > 8<<20 {
		t.Errorf("a truncated 60 MiB record allocated %d bytes", grew)
	}
}

func TestUncompressedFraming(t *testing.T) {
	img := fsimagetest.Sample(fsimagetest.Options{})
	for _, c := range []struct {
		name    string
		section string
		edit    func([]byte) []byte
		frag    string
	}{
		{"record overruns section", "INODE", func(d []byte) []byte { return append(d, 0x7f, 1, 2) }, "record of 127 bytes overruns the section"},
		{"partial length", "INODE", func(d []byte) []byte { return append(d, 0x80) }, "truncated"},
		{"length overflows", "INODE", func(d []byte) []byte {
			return append(d, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x7f)
		}, "record length overflows"},
		// Protobuf frames a message with a non-negative int32 length.
		{"length over 31 bits", "INODE", func(d []byte) []byte {
			return append(d, 0x80, 0x80, 0x80, 0x80, 0x08)
		}, "record length overflows"},
		// Past the section and the record limit both: the section decides.
		{"record overruns section and limit", "INODE_DIR", func(d []byte) []byte {
			return append(d, 0x80, 0x80, 0x80, 0x40)
		}, "record of 134217728 bytes overruns the section"},
		{"record past the header's count", "INODE", func(d []byte) []byte { return append(d, 2, 0xff, 0xff) }, "more than the 10 inodes"},
		{"garbage record", "INODE_DIR", func(d []byte) []byte { return append(d, 2, 0xff, 0xff) }, "INODE_DIR record"},
	} {
		t.Run(c.name, func(t *testing.T) {
			err := drain(mustOpen(t, rewrite(t, img, c.section, c.edit)))
			wantErr(t, err, fsimage.ErrFormat, c.frag)
		})
	}
	// NS_INFO holds one message and nothing after it.
	_, err := mustOpen(t, rewrite(t, img, "NS_INFO", func(d []byte) []byte { return append(d, 0) })).NameSystem()
	wantErr(t, err, fsimage.ErrFormat, "bytes follow its message")
	_, err = mustOpen(t, rewrite(t, img, "NS_INFO", func(d []byte) []byte { return nil })).NameSystem()
	wantErr(t, err, fsimage.ErrFormat, "NS_INFO is empty")
}

// TestErrorsHideContent breaks records holding a secret-looking name, the
// secret manager's payload and a string-table entry, and checks no error
// repeats them; SECRET_MANAGER itself is never read.
func TestErrorsHideContent(t *testing.T) {
	const secret = "TOPSECRET-c2VjcmV0"
	img := fsimagetest.Sample(fsimagetest.Options{
		Secret:  []byte("not even protobuf: " + secret),
		Strings: []fsimagetest.String{{ID: fsimagetest.Key(1, 1), Str: secret}},
	})
	img.StringMaskBits = 3
	img.INodes[1].Name = []byte(secret)
	img.INodes[3].Target = []byte(secret)
	b, _ := img.MustBuild()
	im := mustOpen(t, b)
	must(t, drain(im)) // a garbage SECRET_MANAGER does not matter
	var errs []error
	// A name and a symlink target whose lengths overrun their messages.
	target := slices.Concat([]byte{0x12, byte(len(secret) + 3)}, []byte(secret))
	for i, raw := range map[int][]byte{
		1: slices.Concat(vf(1, 2), vf(2, 16386), []byte{0x1a, byte(len(secret) + 5)}, []byte(secret)),
		3: slices.Concat(vf(1, 3), vf(2, 16388), bf(3, []byte("link")), bf(6, target)),
	} {
		cp := *img
		bad := &cp
		bad.INodes = slices.Clone(img.INodes)
		bad.INodes[i].Raw = raw
		bb, _ := bad.MustBuild()
		errs = append(errs, drain(mustOpen(t, bb)))
	}
	var n fsimage.INode
	errs = append(errs, fsimage.DecodeINode(append(bf(3, []byte(secret)), 0x1a, 0x30), &n))
	bad := rewrite(t, img, "STRING_TABLE", func(d []byte) []byte { return append(d, 0x20, 0x08, 0x01, 0x12, 0x1c) })
	_, err := mustOpen(t, bad).Strings(context.Background())
	errs = append(errs, err)
	for i, err := range errs {
		if err == nil {
			t.Fatalf("corruption %d went unnoticed", i)
		}
		t.Log(err)
		if strings.Contains(err.Error(), secret) || strings.Contains(err.Error(), "c2VjcmV0") {
			t.Errorf("error repeats content: %v", err)
		}
		if !errors.Is(err, fsimage.ErrFormat) {
			t.Errorf("unexpected class: %v", err)
		}
	}
}

// shortAt is a ReaderAt whose input ends early at cut, except that the
// summary from tail on still reads, as a file shrunk under its caller
// might.
type shortAt struct {
	b         []byte
	cut, tail int64
}

func (r shortAt) ReadAt(p []byte, off int64) (int, error) {
	if off >= r.tail {
		return copy(p, r.b[off:]), nil
	}
	if off >= r.cut {
		return 0, io.EOF
	}
	n := copy(p, r.b[off:min(r.cut, off+int64(len(p)))])
	if n < len(p) {
		return n, io.EOF
	}
	return n, nil
}

// TestShortReaderAtAtRecordBoundary: an uncompressed window whose reads
// end early, exactly at a record boundary, is truncated, not complete.
func TestShortReaderAtAtRecordBoundary(t *testing.T) {
	img := fsimagetest.Sample(fsimagetest.Options{})
	b, sum := img.MustBuild()
	dir := sum.Find("INODE_DIR")
	first := fsimagetest.AppendDelimited(nil, fsimagetest.AppendDirEntry(nil, &img.Dirs[0]))
	r := shortAt{b: b, cut: int64(dir.Offset) + int64(len(first)), tail: int64(summaryAt(b))}
	im, err := fsimage.Open(r, int64(len(b)))
	must(t, err)
	n := 0
	err = im.Directories(context.Background(), math.MaxInt, math.MaxInt, func(*fsimage.DirEntry) error { n++; return nil })
	wantErr(t, err, fsimage.ErrFormat, "INODE_DIR", "truncated")
	if n != 1 {
		t.Errorf("%d entries before the cut, want 1", n)
	}
}

// TestCancelBetweenLargeRecords: cancellation is noticed after a megabyte
// of records, not only after a count of them.
func TestCancelBetweenLargeRecords(t *testing.T) {
	img := fsimagetest.Sample(fsimagetest.Options{})
	img.Dirs = nil
	for p := range uint64(3) {
		img.Dirs = append(img.Dirs, fsimagetest.DirEntry{Parent: p + 1, Children: make([]uint64, 1<<20)})
	}
	b, _ := img.MustBuild()
	im := mustOpen(t, b)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	n := 0
	err := im.Directories(ctx, math.MaxInt, math.MaxInt, func(*fsimage.DirEntry) error { n++; cancel(); return nil })
	if !errors.Is(err, context.Canceled) || n != 1 {
		t.Errorf("got %v after %d entries, want context.Canceled after 1", err, n)
	}
	n = 0
	ctx, cancel = context.WithCancel(context.Background())
	err = im.Frames(ctx, fsimage.SectionINodeDir, 1, func(*fsimage.Frames) error { n++; cancel(); return nil })
	if !errors.Is(err, context.Canceled) || n != 1 {
		t.Errorf("Frames: got %v after %d batches, want context.Canceled after 1", err, n)
	}
}

// TestFramesHeaderChecked: framing INODE checks the INodeSection header it
// skips.
func TestFramesHeaderChecked(t *testing.T) {
	img := fsimagetest.Sample(fsimagetest.Options{})
	b := rewrite(t, img, "INODE", func(d []byte) []byte {
		for i := 1; i <= int(d[0]); i++ {
			d[i] = 0xff // keep the length, break the message
		}
		return d
	})
	im := mustOpen(t, b)
	ctx := context.Background()
	wantErr(t, im.INodes(ctx, func(*fsimage.INode) error { return nil }), fsimage.ErrFormat, "INodeSection")
	wantErr(t, im.Frames(ctx, fsimage.SectionINode, 1<<10, func(*fsimage.Frames) error { return nil }), fsimage.ErrFormat, "INodeSection")
}

// TestFramesCount: framing INODE holds the records to the header's count,
// refusing one past it before it is framed, as INodes does.
func TestFramesCount(t *testing.T) {
	img := fsimagetest.Sample(fsimagetest.Options{})
	ctx := context.Background()
	for _, c := range []struct {
		count uint64
		frag  string
	}{{9, "more than the 9 inodes"}, {11, "INODE holds 10 inodes; its header says 11"}} {
		b := rewrite(t, img, "INODE", func(d []byte) []byte {
			n, k := protowire.ConsumeVarint(d)
			return append(fsimagetest.AppendDelimited(nil, fsimagetest.AppendINodeSectionHeader(nil, 1<<20, c.count)), d[k+int(n):]...)
		})
		im := mustOpen(t, b)
		framed := uint64(0)
		err := im.Frames(ctx, fsimage.SectionINode, 1, func(f *fsimage.Frames) error { framed += uint64(f.Len()); return nil })
		wantErr(t, err, fsimage.ErrFormat, c.frag)
		if framed > c.count {
			t.Errorf("count %d: framed %d records", c.count, framed)
		}
		wantErr(t, im.INodes(ctx, func(*fsimage.INode) error { return nil }), fsimage.ErrFormat, c.frag)
	}
}
