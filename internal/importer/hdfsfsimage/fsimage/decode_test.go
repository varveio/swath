// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package fsimage_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math"
	"reflect"
	"runtime"
	"slices"
	"strings"
	"testing"

	"github.com/varveio/swath/internal/importer/hdfsfsimage/fsimage"
	"github.com/varveio/swath/internal/importer/hdfsfsimage/fsimage/fsimagetest"
	"github.com/varveio/swath/internal/source/hdfs"
	"google.golang.org/protobuf/encoding/protowire"
)

// cloned is an INode with its views copied.
func cloned(n *fsimage.INode) fsimage.INode {
	c := *n
	c.Name = slices.Clone(n.Name)
	c.Target = slices.Clone(n.Target)
	return c
}

func inodes(t *testing.T, im *fsimage.Image) []fsimage.INode {
	t.Helper()
	var out []fsimage.INode
	must(t, im.INodes(context.Background(), func(n *fsimage.INode) error {
		out = append(out, cloned(n))
		return nil
	}))
	return out
}

func TestDecodeSample(t *testing.T) {
	const t0 = 1700000000000
	perm := func(mode uint16) fsimage.Permission { return fsimage.Permission(fsimagetest.Perm(1, 1, mode)) }
	want := []fsimage.INode{
		{ID: 16385, Type: fsimage.TypeDirectory, Name: []byte{}, ModTime: t0, Perm: perm(0o755)},
		{ID: 16386, Type: fsimage.TypeDirectory, Name: []byte("a"), ModTime: t0 + 1, Perm: perm(0o755)},
		{ID: 16387, Type: fsimage.TypeFile, Name: []byte("f1"), ModTime: t0 + 2, AccessTime: t0 + 3, HasAccessTime: true, Perm: perm(0o644),
			Replication: 3, Blocks: 3, Length: 2*134217728 + 1290},
		{ID: 16388, Type: fsimage.TypeSymlink, Name: []byte("link"), Target: []byte("../a/f1"), ModTime: t0 + 4, AccessTime: t0 + 5, HasAccessTime: true, Perm: perm(0o777)},
		{ID: 16389, Type: fsimage.TypeDirectory, Name: []byte("b\xff%41\x01"), ModTime: t0 + 6, Perm: perm(0o1777)},
		{ID: 16390, Type: fsimage.TypeFile, Name: []byte("uc"), ModTime: t0 + 7, AccessTime: t0 + 7, HasAccessTime: true, Perm: perm(0o600),
			Replication: 1, UnderConstruction: true, Blocks: 1, Length: 7},
		{ID: 16391, Type: fsimage.TypeFile, Name: []byte("ec"), ModTime: t0 + 8, AccessTime: t0 + 8, HasAccessTime: true, Perm: perm(0o640),
			Striped: true, Blocks: 1, Length: 393216},
		{ID: 16392, Type: fsimage.TypeFile, Name: []byte("renamed"), ModTime: t0 + 9, AccessTime: t0 + 9, HasAccessTime: true, Perm: perm(0o644), Replication: 2},
		{ID: 16393, Type: fsimage.TypeFile, Name: []byte("deleted"), ModTime: t0 + 10, AccessTime: t0 + 10, HasAccessTime: true, Perm: perm(0o644), Replication: 2},
		{ID: 16394, Type: fsimage.TypeDirectory, Name: []byte("e"), ModTime: t0 + 11, Perm: perm(0o700)},
	}
	for _, codec := range []fsimagetest.Codec{fsimagetest.None, fsimagetest.Zlib, fsimagetest.Gzip} {
		b, _ := fsimagetest.Sample(fsimagetest.Options{Codec: codec}).MustBuild()
		got := inodes(t, mustOpen(t, b))
		if len(got) != len(want) {
			t.Fatalf("codec %d: %d inodes", codec, len(got))
		}
		for i := range want {
			g, w := got[i], want[i]
			if string(g.Name) != string(w.Name) || string(g.Target) != string(w.Target) {
				t.Errorf("codec %d inode %d: name %q target %q", codec, i, g.Name, g.Target)
			}
			g.Name, g.Target, w.Name, w.Target = nil, nil, nil, nil
			if !reflect.DeepEqual(g, w) {
				t.Errorf("codec %d inode %d:\n got %+v\nwant %+v", codec, i, g, w)
			}
		}
	}
}

func TestPermissionAndStrings(t *testing.T) {
	p := fsimage.Permission(fsimagetest.Perm(1<<24-1, 1<<24-2, 0o1755))
	if p.User() != 1<<24-1 || p.Group() != 1<<24-2 || p.Mode() != 0o1755 {
		t.Errorf("user %d group %d mode %o", p.User(), p.Group(), p.Mode())
	}
	if p := fsimage.Permission(0xABCDEF_123456_0F0F); p.User() != 0xABCDEF || p.Group() != 0x123456 || p.Mode() != 0x0F0F {
		t.Errorf("bit layout: user %x group %x mode %x", p.User(), p.Group(), p.Mode())
	}
	strs := func(mask uint32, entries ...fsimagetest.String) fsimage.StringTable {
		t.Helper()
		img := fsimagetest.Sample(fsimagetest.Options{StringMaskBits: mask, Strings: entries})
		b, _ := img.MustBuild()
		st, err := mustOpen(t, b).Strings(context.Background())
		must(t, err)
		return st
	}
	// Hadoop 3.x: the same serial id names different strings per table.
	st := strs(3, fsimagetest.String{ID: fsimagetest.Key(1, 7), Str: "alice"}, fsimagetest.String{ID: fsimagetest.Key(2, 7), Str: "staff"})
	if u, ok := st.User(7); u != "alice" || !ok {
		t.Errorf("user 7 = %q, %t", u, ok)
	}
	if g, ok := st.Group(7); g != "staff" || !ok {
		t.Errorf("group 7 = %q, %t", g, ok)
	}
	if _, ok := st.User(0); ok {
		t.Error("id 0 resolved")
	}
	if _, ok := st.User(1 << 29); ok {
		t.Error("an id over 29 bits resolved")
	}
	// Hadoop 2.7: one table, bare ids.
	st = strs(0, fsimagetest.String{ID: 1, Str: "hdfs"}, fsimagetest.String{ID: 2, Str: "supergroup"})
	if u, _ := st.User(1); u != "hdfs" {
		t.Errorf("user 1 = %q", u)
	}
	if g, _ := st.Group(2); g != "supergroup" {
		t.Errorf("group 2 = %q", g)
	}
	if st.Len() != 2 {
		t.Errorf("len %d", st.Len())
	}
}

func TestStringsRejects(t *testing.T) {
	try := func(o fsimagetest.Options) error {
		b := withSummary(t, o, nil)
		_, err := mustOpen(t, b).Strings(context.Background())
		return err
	}
	wantErr(t, try(fsimagetest.Options{StringMaskBits: 5, Strings: []fsimagetest.String{{ID: 1, Str: "x"}}}), fsimage.ErrUnsupported, "maskBits 5")
	wantErr(t, try(fsimagetest.Options{StringMaskBits: 3, Strings: []fsimagetest.String{{ID: 1, Str: "x"}, {ID: 1, Str: "y"}}}), fsimage.ErrFormat, "repeats id 1")
	wantErr(t, try(fsimagetest.Options{Strings: []fsimagetest.String{{ID: 1, Str: "bad\xff"}}}), fsimage.ErrFormat, "UTF-8")
	// A header counting one entry more or less than follow.
	for _, delta := range []int{1, -1} {
		img := fsimagetest.Sample(fsimagetest.Options{})
		img.Strings = append(img.Strings, fsimagetest.String{ID: 99, Str: "z"})
		raw, sum := img.MustBuild()
		st := sum.Find("STRING_TABLE")
		// The header is the section's first record: patch numEntry.
		hdr := raw[st.Offset+1 : st.Offset+1+uint64(raw[st.Offset])]
		if hdr[0] != 0x08 {
			t.Fatal("unexpected header layout")
		}
		hdr[1] = byte(int(hdr[1]) + delta)
		_, err := mustOpen(t, raw).Strings(context.Background())
		if delta > 0 {
			wantErr(t, err, fsimage.ErrFormat, "holds 3 of its 4 entries")
		} else {
			wantErr(t, err, fsimage.ErrFormat, "more than its 2 entries")
		}
	}
}

func TestNameSystem(t *testing.T) {
	ns := fsimagetest.NameSystem{NamespaceID: 42, GenstampV1: 1, GenstampV2: 2, GenstampV1Limit: 3, LastAllocatedBlockID: 4,
		TransactionID: 5, RollingUpgradeStartTime: 6, LastAllocatedStripedBlockID: 7}
	b, _ := fsimagetest.Sample(fsimagetest.Options{NameSystem: ns}).MustBuild()
	got, err := mustOpen(t, b).NameSystem()
	must(t, err)
	want := fsimage.NameSystem{NamespaceID: 42, TransactionID: 5}
	if got != want {
		t.Errorf("got %+v", got)
	}
	h, err := mustOpen(t, b).INodeHeader()
	if h != (fsimage.INodeHeader{LastID: 16394, Count: 10}) || err != nil {
		t.Errorf("header %+v %v", h, err)
	}
}

// rec builds a message from fields.
func rec(fields ...[]byte) []byte { return slices.Concat(fields...) }

func vf(num protowire.Number, v uint64) []byte {
	return protowire.AppendVarint(protowire.AppendTag(nil, num, protowire.VarintType), v)
}

func bf(num protowire.Number, v []byte) []byte {
	return protowire.AppendBytes(protowire.AppendTag(nil, num, protowire.BytesType), v)
}

func ff(num protowire.Number, v uint64) []byte {
	return protowire.AppendFixed64(protowire.AppendTag(nil, num, protowire.Fixed64Type), v)
}

func block(id, gen, size uint64) []byte { return rec(vf(1, id), vf(2, gen), vf(3, size)) }

func TestDecodeINodeRejects(t *testing.T) {
	file := func(fields ...[]byte) []byte {
		return rec(vf(1, 1), vf(2, 16400), bf(3, []byte("n")), bf(4, rec(fields...)))
	}
	for _, c := range []struct {
		name string
		rec  []byte
		frag string
	}{
		{"type as bytes", rec(bf(1, []byte{1}), vf(2, 1)), "INode field 1: unexpected wire type 2"},
		{"id as fixed64", rec(vf(1, 1), ff(2, 1)), "INode field 2: unexpected wire type 1"},
		{"name as varint", rec(vf(1, 1), vf(2, 1), vf(3, 7)), "INode field 3: unexpected wire type 0"},
		{"file as varint", rec(vf(1, 1), vf(2, 1), vf(4, 7)), "INode field 4: unexpected wire type 0"},
		{"permission as varint", file(vf(5, 0o644)), "INodeFile field 5: unexpected wire type 0"},
		{"blocks as varint", file(vf(6, 1)), "INodeFile field 6: unexpected wire type 0"},
		{"mtime as bytes", file(bf(2, nil)), "INodeFile field 2: unexpected wire type 2"},
		{"block size as fixed64", file(bf(6, rec(vf(1, 1), vf(2, 1), ff(3, 1)))), "BlockProto field 3: unexpected wire type 1"},
		{"symlink target as varint", rec(vf(1, 3), vf(2, 1), bf(6, vf(2, 1))), "INodeSymlink field 2: unexpected wire type 0"},
		{"unknown type", rec(vf(1, 4), vf(2, 1)), "unknown type 4"},
		{"type zero", rec(vf(1, 0), vf(2, 1)), "unknown type 0"},
		{"type over 32 bits", rec(vf(1, 1<<32+1), vf(2, 1)), "exceeds 32 bits"},
		{"no id", rec(vf(1, 1), bf(4, nil)), "lacks its type or id"},
		{"no type", rec(vf(2, 1), bf(4, nil)), "lacks its type or id"},
		{"no sub-message", rec(vf(1, 1), vf(2, 1)), "file=false"},
		{"wrong sub-message", rec(vf(1, 1), vf(2, 1), bf(4, nil), bf(5, nil)), "directory=true"},
		{"replication over 32 bits", file(vf(1, 1<<33)), "INodeFile field 1: value exceeds 32 bits"},
		{"block without genstamp", file(bf(6, rec(vf(1, 1), vf(3, 5)))), "lacks blockId or genStamp"},
		{"block over int64", file(bf(6, block(1, 1, 1<<63))), "overflows int64"},
		{"length overflow", file(bf(6, block(1, 1, math.MaxInt64)), bf(6, block(2, 1, 1))), "overflows int64"},
		{"unknown block type", file(vf(11, 2)), "unknown block type 2"},
		{"striped without policy", file(vf(11, 1)), "erasure coding policy present=false"},
		{"policy without striped", file(vf(12, 3)), "erasure coding policy present=true"},
		{"file twice", rec(vf(1, 1), vf(2, 1), bf(4, nil), bf(4, nil)), "INode field 4 repeated"},
		{"directory twice", rec(vf(1, 2), vf(2, 1), bf(5, nil), bf(5, nil)), "INode field 5 repeated"},
		{"symlink twice", rec(vf(1, 3), vf(2, 1), bf(6, nil), bf(6, nil)), "INode field 6 repeated"},
		// The case a merge got wrong: the second file kept the first's
		// blocks but reset Striped.
		{"striped file then plain file", rec(vf(1, 1), vf(2, 1), bf(4, rec(bf(6, block(1, 1, 3)), vf(11, 1), vf(12, 2))), bf(4, vf(1, 3))), "INode field 4 repeated"},
		{"truncated varint", rec(vf(1, 1), []byte{0x10, 0x80}), "bad varint"},
		{"length past end", rec(vf(1, 1), vf(2, 1), []byte{0x1a, 0x05, 'a'}), "truncated length-delimited"},
		{"length overflows", rec(vf(1, 1), vf(2, 1), []byte{0x1a, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x01}), "truncated length-delimited"},
		{"field number zero", rec([]byte{0x00, 0x01}), "bad field tag"},
		{"lone end group", rec(vf(1, 1), vf(2, 1), bf(4, nil), protowire.AppendTag(nil, 9, protowire.EndGroupType)), "INode field 9: unexpected wire type 4"},
		// fsimage.proto has no groups: a group is damage, even a well-formed one.
		{"group", rec(vf(1, 1), vf(2, 1), bf(4, nil), protowire.AppendTag(nil, 9, protowire.StartGroupType), vf(1, 1),
			protowire.AppendTag(nil, 9, protowire.EndGroupType)), "INode field 9: unexpected wire type 3"},
		{"reserved wire type", rec(vf(1, 1), vf(2, 1), []byte{0x4e}), "bad"},
		{"truncated fixed64", rec(vf(1, 3), vf(2, 1), bf(6, []byte{0x09, 1, 2})), "truncated fixed64"},
	} {
		t.Run(c.name, func(t *testing.T) {
			var n fsimage.INode
			wantErr(t, fsimage.DecodeINode(c.rec, &n), fsimage.ErrFormat, c.frag)
		})
	}
}

// TestAccessTimePresence: a file or symlink has the access time its record
// gives, 0 too, and none where the record has no such field.
func TestAccessTimePresence(t *testing.T) {
	for _, c := range []struct {
		typ   uint64
		field protowire.Number // the type's sub-message
		atime protowire.Number
	}{{1, 4, 3}, {3, 6, 4}} {
		for _, sub := range [][]byte{nil, vf(c.atime, 0)} {
			var n fsimage.INode
			must(t, fsimage.DecodeINode(slices.Concat(vf(1, c.typ), vf(2, 1), bf(c.field, sub)), &n))
			if want := sub != nil; n.HasAccessTime != want || n.AccessTime != 0 {
				t.Errorf("type %d, sub-message %x: %d, %t, want 0, %t", c.typ, sub, n.AccessTime, n.HasAccessTime, want)
			}
		}
	}
}

func TestDecodeINodeSkipsUnknown(t *testing.T) {
	unknown := slices.Concat(vf(99, 5), bf(100, []byte("x")), ff(101, 1),
		protowire.AppendFixed32(protowire.AppendTag(nil, 102, protowire.Fixed32Type), 1))
	r := rec(unknown, vf(1, 1), vf(2, 16400), unknown, bf(3, []byte("n")),
		bf(4, rec(unknown, vf(2, 77), bf(6, rec(unknown, vf(1, 1), vf(2, 1), vf(3, 10))), unknown)), unknown)
	var n fsimage.INode
	must(t, fsimage.DecodeINode(r, &n))
	if n.ID != 16400 || n.ModTime != 77 || n.Length != 10 || n.Blocks != 1 || string(n.Name) != "n" {
		t.Errorf("got %+v", n)
	}
	// A directory without its quotas, which Hadoop always writes.
	must(t, fsimage.DecodeINode(rec(vf(1, 2), vf(2, 16400), bf(5, vf(1, 7))), &n))
	if n.ModTime != 7 {
		t.Errorf("directory without quotas: %+v", n)
	}
}

// TestStripedIgnoresReplication: a striped file has no replication, as
// Hadoop's loader reads it (FSImageFormatPBINode.loadINodeFile takes
// replication only when there is no erasure coding policy), even if the
// record carries one.
func TestStripedIgnoresReplication(t *testing.T) {
	var n fsimage.INode
	must(t, fsimage.DecodeINode(rec(vf(1, 1), vf(2, 16400), bf(4, rec(vf(1, 3), vf(11, 1), vf(12, 2)))), &n))
	if !n.Striped || n.Replication != 0 {
		t.Errorf("striped %t, replication %d; want striped, replication 0", n.Striped, n.Replication)
	}
}

func TestDirEntryPackedAndUnpacked(t *testing.T) {
	kids := []uint64{16386, 1<<64 - 1, 0, 1 << 40}
	refs := []uint32{0, 1<<32 - 1, 7}
	packed := fsimagetest.AppendDirEntry(nil, &fsimagetest.DirEntry{Parent: 16385, Children: kids, RefChildren: refs})
	unpacked := fsimagetest.AppendDirEntry(nil, &fsimagetest.DirEntry{Parent: 16385, Children: kids, RefChildren: refs, Unpacked: true})
	if slices.Equal(packed, unpacked) {
		t.Fatal("the encodings do not differ")
	}
	// Both encodings mixed in one message concatenate.
	mixed := rec(vf(1, 16385), vf(2, kids[0]), fsimagetest.AppendDirEntry(nil, &fsimagetest.DirEntry{Children: kids[1:3]})[2:],
		vf(2, kids[3]), vf(3, uint64(refs[0])), bf(3, rec(protowire.AppendVarint(nil, uint64(refs[1])), protowire.AppendVarint(nil, uint64(refs[2])))))
	var e fsimage.DirEntry
	for name, r := range map[string][]byte{"packed": packed, "unpacked": unpacked, "mixed": mixed} {
		must(t, fsimage.DecodeDirEntry(r, &e, len(kids), len(refs)))
		if e.Parent != 16385 || !slices.Equal(e.Children, kids) || !slices.Equal(e.RefChildren, refs) {
			t.Errorf("%s: got %d %v %v", name, e.Parent, e.Children, e.RefChildren)
		}
	}
	// The slices are reused: a smaller entry leaves no stale values.
	must(t, fsimage.DecodeDirEntry(rec(vf(1, 5)), &e, math.MaxInt, math.MaxInt))
	if len(e.Children) != 0 || len(e.RefChildren) != 0 {
		t.Errorf("stale children %v %v", e.Children, e.RefChildren)
	}
	for _, c := range []struct {
		name string
		rec  []byte
		frag string
	}{
		{"no parent", rec(vf(2, 1)), "lacks its parent"},
		{"parent as bytes", rec(bf(1, []byte{1})), "DirEntry field 1: unexpected wire type 2"},
		{"children as fixed64", rec(vf(1, 1), ff(2, 1)), "DirEntry field 2: unexpected wire type 1"},
		{"ref over 32 bits", rec(vf(1, 1), vf(3, 1<<32)), "out of range"},
		{"packed ref over 32 bits", rec(vf(1, 1), bf(3, protowire.AppendVarint(nil, 1<<32))), "out of range"},
		{"bad varint in run", rec(vf(1, 1), bf(2, []byte{0x80})), "bad varint in packed run"},
		{"run past end", rec(vf(1, 1), []byte{0x12, 0x04, 0x01}), "truncated packed run"},
	} {
		t.Run(c.name, func(t *testing.T) {
			wantErr(t, fsimage.DecodeDirEntry(c.rec, &e, math.MaxInt, math.MaxInt), fsimage.ErrFormat, c.frag)
		})
	}
}

// TestDirEntryBounds: a record of more children or reference children
// than its bounds, packed or unpacked, is refused at the first value past
// the bound, having allocated for no more than the bound. A record of many
// bytes but few values decodes.
func TestDirEntryBounds(t *testing.T) {
	const n, bound = 1 << 20, 10
	for _, field := range []protowire.Number{2, 3} {
		packed := bf(field, bytes.Repeat([]byte{1}, n))
		unpacked := bytes.Repeat(vf(field, 1), n)
		for name, r := range map[string][]byte{"packed": packed, "unpacked": unpacked} {
			t.Run(fmt.Sprintf("field %d %s", field, name), func(t *testing.T) {
				r := rec(vf(1, 16385), r)
				var e fsimage.DirEntry
				var before, after runtime.MemStats
				runtime.ReadMemStats(&before)
				err := fsimage.DecodeDirEntry(r, &e, bound, bound)
				runtime.ReadMemStats(&after)
				if got := after.TotalAlloc - before.TotalAlloc; got > 4<<10 {
					t.Errorf("allocated %d bytes for a bound of %d values", got, bound)
				}
				wantErr(t, err, fsimage.ErrLimit, fmt.Sprintf("more than %d", bound))
			})
		}
	}
	// Each value takes ten bytes: 30 bytes, three of each.
	kids, refs := []uint64{1 << 63, 1<<64 - 1, 1 << 62}, []uint32{1<<32 - 1, 1 << 31, 1 << 28}
	for _, unpacked := range []bool{false, true} {
		r := fsimagetest.AppendDirEntry(nil, &fsimagetest.DirEntry{Parent: 16385, Children: kids, RefChildren: refs, Unpacked: unpacked})
		var e fsimage.DirEntry
		must(t, fsimage.DecodeDirEntry(r, &e, len(kids), len(refs)))
		if !slices.Equal(e.Children, kids) || !slices.Equal(e.RefChildren, refs) {
			t.Errorf("unpacked=%t: got %v %v", unpacked, e.Children, e.RefChildren)
		}
		wantErr(t, fsimage.DecodeDirEntry(r, &e, len(kids)-1, len(refs)), fsimage.ErrLimit, "more than 2 children")
		wantErr(t, fsimage.DecodeDirEntry(r, &e, len(kids), len(refs)-1), fsimage.ErrLimit, "more than 2 reference children")
	}
}

func TestDirectoriesAndReferences(t *testing.T) {
	img := fsimagetest.Sample(fsimagetest.Options{})
	img.Dirs[1].Unpacked = true
	b, _ := img.MustBuild()
	im := mustOpen(t, b)
	var dirs []string
	must(t, im.Directories(context.Background(), math.MaxInt, math.MaxInt, func(e *fsimage.DirEntry) error {
		dirs = append(dirs, fmtDir(e))
		return nil
	}))
	want := []string{"16385 [16386 16389 16394] []", "16386 [16387 16388] [0]", "16389 [16391 16390] []"}
	if !slices.Equal(dirs, want) {
		t.Errorf("dirs %v", dirs)
	}
	var refs []fsimage.Reference
	must(t, im.References(context.Background(), func(i uint32, r *fsimage.Reference) error {
		refs = append(refs, *r)
		return nil
	}))
	if len(refs) != 2 ||
		refs[0] != (fsimage.Reference{ReferredID: 16392, HasDstSnapshot: true}) ||
		refs[1] != (fsimage.Reference{ReferredID: 16392}) {
		t.Errorf("refs %+v", refs)
	}
	var r fsimage.Reference
	wantErr(t, fsimage.DecodeReference(rec(bf(2, []byte("x"))), &r), fsimage.ErrFormat, "lacks its referredId")
	wantErr(t, fsimage.DecodeReference(rec(vf(1, 1), vf(3, 1<<32)), &r), fsimage.ErrFormat, "exceeds 32 bits")
}

func fmtDir(e *fsimage.DirEntry) string {
	return fmt.Sprintf("%d %v %v", e.Parent, e.Children, e.RefChildren)
}

func TestINodesCountMismatch(t *testing.T) {
	img := fsimagetest.Sample(fsimagetest.Options{})
	img.NumINodes = uint64(len(img.INodes)) + 1
	b, _ := img.MustBuild()
	err := mustOpen(t, b).INodes(context.Background(), func(*fsimage.INode) error { return nil })
	wantErr(t, err, fsimage.ErrFormat, "holds 10 inodes; its header says 11")
}

func TestCallbackErrorAndCancel(t *testing.T) {
	b, _ := fsimagetest.Sample(fsimagetest.Options{}).MustBuild()
	im := mustOpen(t, b)
	stop := errors.New("stop")
	calls := 0
	err := im.INodes(context.Background(), func(*fsimage.INode) error {
		calls++
		return stop
	})
	if err != stop || calls != 1 {
		t.Errorf("got %v after %d calls, want the callback's error after 1", err, calls)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	for name, run := range map[string]func() error{
		"inodes": func() error { return im.INodes(ctx, func(*fsimage.INode) error { return nil }) },
		"directories": func() error {
			return im.Directories(ctx, math.MaxInt, math.MaxInt, func(*fsimage.DirEntry) error { return nil })
		},
		"references": func() error { return im.References(ctx, func(uint32, *fsimage.Reference) error { return nil }) },
	} {
		if err := run(); !errors.Is(err, context.Canceled) {
			t.Errorf("%s: %v", name, err)
		}
	}
}

// TestViewsAreCapped: a name or target view ends its capacity at its own
// end, so appending to it cannot overwrite the rest of the record.
func TestViewsAreCapped(t *testing.T) {
	r := rec(vf(1, 3), vf(2, 16400), bf(3, []byte("link")), bf(6, rec(bf(2, []byte("target")), vf(3, 1))))
	var n fsimage.INode
	must(t, fsimage.DecodeINode(r, &n))
	for name, v := range map[string][]byte{"name": n.Name, "target": n.Target} {
		if cap(v) != len(v) {
			t.Errorf("%s %q has capacity %d", name, v, cap(v))
		}
	}
}

// TestStringTableLimit: Strings holds the table in memory, so a limit
// bounds what it decodes to.
func TestStringTableLimit(t *testing.T) {
	b, _ := fsimagetest.Sample(fsimagetest.Options{Codec: fsimagetest.Zlib}).MustBuild()
	strs := func(edit func(*fsimage.Limits)) error {
		l := fsimage.DefaultLimits
		edit(&l)
		im, err := fsimage.OpenLimits(bytes.NewReader(b), int64(len(b)), l)
		must(t, err)
		_, err = im.Strings(context.Background())
		return err
	}
	wantErr(t, strs(func(l *fsimage.Limits) { l.StringTableBytes = 16 }), fsimage.ErrLimit, "STRING_TABLE", "string table byte limit")
}

// TestStringLimit: a string of the table may be as long as a path, and no
// longer.
func TestStringLimit(t *testing.T) {
	try := func(n int) error {
		b, _ := fsimagetest.Sample(fsimagetest.Options{Strings: []fsimagetest.String{{ID: 1, Str: strings.Repeat("a", n)}}}).MustBuild()
		_, err := mustOpen(t, b).Strings(context.Background())
		return err
	}
	must(t, try(hdfs.MaxPathBytes))
	wantErr(t, try(hdfs.MaxPathBytes+1), fsimage.ErrLimit, "STRING_TABLE record 0", "a string of 24001 bytes")
}

// TestInflateLimit: a compressed section may inflate to InflatedBytes, or
// to InflateRatio times what it is stored in where that is more, and no
// further, however small its records.
func TestInflateLimit(t *testing.T) {
	ref := fsimagetest.AppendDelimited(nil, fsimagetest.AppendReference(nil, &fsimagetest.Reference{ReferredID: 16392, Name: make([]byte, 240)}))
	img := fsimagetest.Sample(fsimagetest.Options{Codec: fsimagetest.Zlib})
	read := func(inflated int, l fsimage.Limits) error {
		b := rewrite(t, img, "INODE_REFERENCE", func([]byte) []byte { return zlibSection(bytes.Repeat(ref, inflated/len(ref))) })
		im, err := fsimage.OpenLimits(bytes.NewReader(b), int64(len(b)), l)
		must(t, err)
		return im.References(context.Background(), func(uint32, *fsimage.Reference) error { return nil })
	}
	wantErr(t, read(65<<20, fsimage.DefaultLimits), fsimage.ErrLimit, "INODE_REFERENCE", "inflated byte limit")
	must(t, read(63<<20, fsimage.DefaultLimits))
	l := fsimage.DefaultLimits
	l.InflatedBytes, l.InflateRatio = 1<<10, 1<<11 // more than deflate reaches
	must(t, read(1<<20, l))
	l.InflateRatio = 10
	wantErr(t, read(1<<20, l), fsimage.ErrLimit, "inflated byte limit")
}
