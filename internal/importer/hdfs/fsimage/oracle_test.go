// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package fsimage_test

import (
	"bytes"
	"context"
	"encoding/xml"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"unicode/utf8"

	"github.com/varveio/swath/internal/importer/hdfs/fsimage"
	"github.com/varveio/swath/internal/importer/hdfs/fsimage/fsimagetest"
)

// FixturesEnv names a directory of extra images to check against Hadoop:
// each NAME.img with a NAME.xml beside it (hdfs oiv -p XML) is compared
// field by field, and the HFSA fixtures fsimage_d800_f210k*.img are also
// checked for their known shape.
const FixturesEnv = "SWATH_HDFS_FSIMAGE_FIXTURES"

// oiv is Hadoop's offline image viewer XML (PBImageXmlWriter), reduced to the
// fields the decoder exposes, each rendered as a line of text.
type oiv struct {
	nameSystem string
	header     string
	inodes     []string
	dirs       []string
	refs       []string
}

type oivINode struct {
	ID                 uint64 `xml:"id"`
	Type               string `xml:"type"`
	Name               string `xml:"name"`
	Replication        *int64 `xml:"replication"`
	MTime              int64  `xml:"mtime"`
	ATime              *int64 `xml:"atime"`
	PreferredBlockSize uint64 `xml:"preferredBlockSize"`
	Permission         string `xml:"permission"`
	Blocks             []struct {
		NumBytes uint64 `xml:"numBytes"`
	} `xml:"blocks>block"`
	NSQuota         *int64    `xml:"nsquota"`
	DSQuota         *int64    `xml:"dsquota"`
	Target          *string   `xml:"target"`
	StoragePolicyID *uint32   `xml:"storagePolicyId"`
	BlockType       string    `xml:"blockType"`
	ECPolicyID      *uint32   `xml:"erasureCodingPolicyId"`
	UC              *struct{} `xml:"file-under-construction"`
	ACL             *struct{} `xml:"acls"`
	XAttrs          *struct{} `xml:"xattrs"`
}

func (n *oivINode) line() string {
	var b strings.Builder
	fmt.Fprintf(&b, "%d %s %q mtime=%d perm=%s", n.ID, n.Type, n.Name, n.MTime, n.Permission)
	switch n.Type {
	case "FILE":
		var size uint64
		for _, k := range n.Blocks {
			size += k.NumBytes
		}
		repl := *n.Replication
		if n.ECPolicyID != nil {
			repl = 0 // OIV prints DEFAULT_REPL_FOR_STRIPED_BLOCKS
		}
		fmt.Fprintf(&b, " atime=%d repl=%d pbs=%d blocks=%d len=%d uc=%t sp=%d", *n.ATime, repl,
			n.PreferredBlockSize, len(n.Blocks), size, n.UC != nil, deref(n.StoragePolicyID))
		if n.ECPolicyID != nil {
			fmt.Fprintf(&b, " %s ec=%d", n.BlockType, *n.ECPolicyID)
		}
	case "DIRECTORY":
		fmt.Fprintf(&b, " ns=%d ds=%d", *n.NSQuota, *n.DSQuota)
	case "SYMLINK":
		fmt.Fprintf(&b, " atime=%d target=%q", *n.ATime, *n.Target)
	}
	fmt.Fprintf(&b, " acl=%t xattrs=%t", n.ACL != nil, n.XAttrs != nil)
	return b.String()
}

func deref[T any](p *T) T {
	var z T
	if p == nil {
		return z
	}
	return *p
}

func readOIV(t *testing.T, path string) *oiv {
	t.Helper()
	f, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	var o oiv
	d := xml.NewDecoder(f)
	var section string
	for {
		tok, err := d.Token()
		if err == io.EOF {
			break
		}
		if err != nil {
			t.Fatalf("%s: %v", path, err)
		}
		se, ok := tok.(xml.StartElement)
		if !ok {
			continue
		}
		switch se.Name.Local {
		case "NameSection":
			var v struct {
				NamespaceID          uint32 `xml:"namespaceId"`
				GenstampV1           uint64 `xml:"genstampV1"`
				GenstampV2           uint64 `xml:"genstampV2"`
				GenstampV1Limit      uint64 `xml:"genstampV1Limit"`
				LastAllocatedBlockID uint64 `xml:"lastAllocatedBlockId"`
				TxID                 uint64 `xml:"txid"`
			}
			must(t, d.DecodeElement(&v, &se))
			o.nameSystem = fmt.Sprintf("%+v", v)
		case "INodeSection", "INodeReferenceSection", "INodeDirectorySection", "SnapshotDiffSection",
			"SnapshotSection", "FileUnderConstructionSection", "SecretManagerSection", "CacheManagerSection",
			"ErasureCodingSection":
			section = se.Name.Local
		case "lastInodeId", "numInodes":
			if section == "INodeSection" {
				var v uint64
				must(t, d.DecodeElement(&v, &se))
				o.header += fmt.Sprintf("%s=%d ", se.Name.Local, v)
			}
		case "inode":
			if section != "INodeSection" {
				continue
			}
			var n oivINode
			must(t, d.DecodeElement(&n, &se))
			o.inodes = append(o.inodes, n.line())
		case "directory":
			var v struct {
				Parent   uint64   `xml:"parent"`
				Children []uint64 `xml:"child"`
				Refs     []uint32 `xml:"refChild"`
			}
			must(t, d.DecodeElement(&v, &se))
			o.dirs = append(o.dirs, fmt.Sprintf("%d %v %v", v.Parent, v.Children, v.Refs))
		case "ref":
			var v struct {
				ReferredID uint64 `xml:"referredId"`
				Name       string `xml:"name"`
				Dst        uint32 `xml:"dstSnapshotId"`
				Last       uint32 `xml:"lastSnapshotId"`
			}
			must(t, d.DecodeElement(&v, &se))
			o.refs = append(o.refs, fmt.Sprintf("%d %q dst=%d last=%d", v.ReferredID, v.Name, v.Dst, v.Last))
		}
	}
	return &o
}

func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

// oivString renders raw bytes as OIV's XML reads back: ByteString.toStringUtf8
// (an invalid byte becomes U+FFFD), XMLUtils.mangleXmlString (control
// characters but tab, LF and CR, U+FFFE, U+FFFF and the backslash become
// \XXXX;), and the XML parser's end-of-line handling (CR LF and a lone CR
// read as LF).
func oivString(b []byte) string {
	s := oivMangle(b)
	return strings.ReplaceAll(strings.ReplaceAll(s, "\r\n", "\n"), "\r", "\n")
}

func oivMangle(b []byte) string {
	var s strings.Builder
	for len(b) > 0 {
		r, n := utf8.DecodeRune(b)
		b = b[n:]
		if r < 0x20 && r != '\t' && r != '\n' && r != '\r' || r == 0xfffe || r == 0xffff || r == '\\' {
			fmt.Fprintf(&s, "\\%04x;", r)
			continue
		}
		s.WriteRune(r)
	}
	return s.String()
}

func oivName(t fsimage.StringTable, id uint32, user bool) string {
	var s string
	var ok bool
	if user {
		s, ok = t.User(id)
	} else {
		s, ok = t.Group(id)
	}
	if !ok {
		return "null"
	}
	return s
}

// decodeLikeOIV renders the image through package fsimage in oiv's form.
func decodeLikeOIV(t *testing.T, im *fsimage.Image) *oiv {
	t.Helper()
	ctx := context.Background()
	var o oiv
	ns, err := im.NameSystem()
	must(t, err)
	o.nameSystem = fmt.Sprintf("%+v", struct {
		NamespaceID          uint32
		GenstampV1           uint64
		GenstampV2           uint64
		GenstampV1Limit      uint64
		LastAllocatedBlockID uint64
		TxID                 uint64
	}{ns.NamespaceID, ns.GenstampV1, ns.GenstampV2, ns.GenstampV1Limit, ns.LastAllocatedBlockID, ns.TransactionID})
	last, num, err := im.INodeSectionHeader()
	must(t, err)
	o.header = fmt.Sprintf("lastInodeId=%d numInodes=%d ", last, num)
	st, err := im.Strings()
	must(t, err)
	must(t, im.INodes(ctx, func(n *fsimage.INode) error {
		var b strings.Builder
		perm := fmt.Sprintf("%s:%s:%04o", oivName(st, n.Perm.User(), true), oivName(st, n.Perm.Group(), false), n.Perm.Mode())
		fmt.Fprintf(&b, "%d %s %q mtime=%d perm=%s", n.ID, n.Type, oivString(n.Name), n.ModTime, perm)
		switch n.Type {
		case fsimage.TypeFile:
			fmt.Fprintf(&b, " atime=%d repl=%d pbs=%d blocks=%d len=%d uc=%t sp=%d", n.AccessTime, n.Replication,
				n.PreferredBlockSize, n.Blocks, n.Length, n.UnderConstruction, n.StoragePolicyID)
			if n.HasECPolicy {
				fmt.Fprintf(&b, " %s ec=%d", map[fsimage.BlockType]string{fsimage.Contiguous: "CONTIGUOUS", fsimage.Striped: "STRIPED"}[n.BlockType], n.ECPolicyID)
			}
		case fsimage.TypeDirectory:
			fmt.Fprintf(&b, " ns=%d ds=%d", n.NSQuota, n.DSQuota)
		case fsimage.TypeSymlink:
			fmt.Fprintf(&b, " atime=%d target=%q", n.AccessTime, oivString(n.Target))
		}
		fmt.Fprintf(&b, " acl=%t xattrs=%t", n.HasACL, n.HasXAttrs)
		o.inodes = append(o.inodes, b.String())
		return nil
	}))
	must(t, im.Directories(ctx, func(e *fsimage.DirEntry) error {
		o.dirs = append(o.dirs, fmt.Sprintf("%d %v %v", e.Parent, e.Children, e.RefChildren))
		return nil
	}))
	must(t, im.References(ctx, func(i uint32, r *fsimage.Reference) error {
		if int(i) != len(o.refs) {
			t.Fatalf("reference index %d, want %d", i, len(o.refs))
		}
		o.refs = append(o.refs, fmt.Sprintf("%d %q dst=%d last=%d", r.ReferredID, oivString(r.Name), r.DstSnapshotID, r.LastSnapshotID))
		return nil
	}))
	return &o
}

func compareOIV(t *testing.T, got, want *oiv) {
	t.Helper()
	if got.nameSystem != want.nameSystem {
		t.Errorf("NS_INFO:\n got %s\nwant %s", got.nameSystem, want.nameSystem)
	}
	if got.header != want.header {
		t.Errorf("INODE header: got %s, want %s", got.header, want.header)
	}
	for _, c := range []struct {
		what      string
		got, want []string
	}{{"inode", got.inodes, want.inodes}, {"directory", got.dirs, want.dirs}, {"reference", got.refs, want.refs}} {
		if len(c.got) != len(c.want) {
			t.Errorf("%d %ss, OIV has %d", len(c.got), c.what, len(c.want))
		}
		bad := 0
		for i := range min(len(c.got), len(c.want)) {
			if c.got[i] != c.want[i] {
				t.Errorf("%s %d:\n got %s\nwant %s", c.what, i, c.got[i], c.want[i])
				if bad++; bad == 5 {
					break
				}
			}
		}
	}
}

func openFile(t *testing.T, path string) *fsimage.Image {
	t.Helper()
	b, err := os.ReadFile(path)
	must(t, err)
	im, err := fsimage.Open(bytes.NewReader(b), int64(len(b)))
	if err != nil {
		t.Fatalf("%s: %v", path, err)
	}
	return im
}

// reachable walks the live tree from the root through children and
// reference children (each resolved to its referred inode) and returns the
// non-root inode IDs it reaches by type, failing on a revisit.
func reachable(t *testing.T, im *fsimage.Image) map[fsimage.Type]int {
	t.Helper()
	ctx := context.Background()
	types := map[uint64]fsimage.Type{}
	must(t, im.INodes(ctx, func(n *fsimage.INode) error {
		if _, dup := types[n.ID]; dup {
			t.Fatalf("inode %d appears twice", n.ID)
		}
		types[n.ID] = n.Type
		return nil
	}))
	var referred []uint64
	must(t, im.References(ctx, func(_ uint32, r *fsimage.Reference) error {
		referred = append(referred, r.ReferredID)
		return nil
	}))
	kids := map[uint64][]uint64{}
	must(t, im.Directories(ctx, func(e *fsimage.DirEntry) error {
		if _, dup := kids[e.Parent]; dup {
			t.Fatalf("directory %d has two entries", e.Parent)
		}
		list := slices.Clone(e.Children)
		for _, r := range e.RefChildren {
			list = append(list, referred[r])
		}
		kids[e.Parent] = list
		return nil
	}))
	seen := map[uint64]bool{fsimage.RootID: true}
	count := map[fsimage.Type]int{}
	queue := []uint64{fsimage.RootID}
	for len(queue) > 0 {
		id := queue[0]
		queue = queue[1:]
		for _, c := range kids[id] {
			if seen[c] {
				t.Fatalf("inode %d reached twice", c)
			}
			seen[c] = true
			count[types[c]]++
			queue = append(queue, c)
		}
	}
	return count
}

// TestOIVParity compares every exposed field of every inode, directory entry
// and reference, NS_INFO and the INODE header against Hadoop 3.4.1's offline
// image viewer, for three checkpoints a real NameNode saved (with parallel
// sub-sections, GzipCodec and DefaultCodec) and for the writer's Sample.
func TestOIVParity(t *testing.T) {
	sample, _ := fsimagetest.Sample(fsimagetest.Options{}).MustBuild()
	cases := map[string]func(*testing.T) *fsimage.Image{
		"sample": func(t *testing.T) *fsimage.Image {
			im, err := fsimage.Open(bytes.NewReader(sample), int64(len(sample)))
			must(t, err)
			return im
		},
	}
	for _, v := range []string{"parallel", "gzip", "zlib"} {
		cases["hadoop341-"+v] = func(t *testing.T) *fsimage.Image {
			return openFile(t, filepath.Join("testdata", "hadoop341-"+v+".img"))
		}
	}
	for name, open := range cases {
		t.Run(name, func(t *testing.T) {
			im := open(t)
			want := readOIV(t, filepath.Join("testdata", name+".xml"))
			compareOIV(t, decodeLikeOIV(t, im), want)
		})
	}
}

// TestHadoopCheckpoint pins what the real NameNode checkpoints hold beyond
// OIV's view: the live tree's shape, the reference kinds and the parallel
// sub-sections.
func TestHadoopCheckpoint(t *testing.T) {
	for _, v := range []string{"parallel", "gzip", "zlib"} {
		t.Run(v, func(t *testing.T) {
			im := openFile(t, filepath.Join("testdata", "hadoop341-"+v+".img"))
			// hdfs dfs -ls -R / at the save listed 37 files and 15
			// directories. Of the 54 inodes, only those and root are
			// live: the file deleted under the snapshot ("gone") is
			// in INODE but in no DirEntry.
			got := reachable(t, im)
			if got[fsimage.TypeFile] != 37 || got[fsimage.TypeDirectory] != 15 || got[fsimage.TypeSymlink] != 0 {
				t.Errorf("reachable %v, want 37 files and 15 directories", got)
			}
			var kinds []string
			must(t, im.References(context.Background(), func(i uint32, r *fsimage.Reference) error {
				kinds = append(kinds, fmt.Sprintf("%d:%d:%t:%d:%q", i, r.ReferredID, r.HasDstSnapshot, r.DstSnapshotID, r.Name))
				return nil
			}))
			// The rename out of the snapshottable directory left a
			// DstReference at the new place (dst CURRENT_STATE_ID) and
			// the rename inside it a DstReference for snapshot 0;
			// both old names survive as WithName references that
			// only the snapshot diff uses.
			want := []string{`0:16436:true:2147483646:""`, `1:16434:true:0:""`, `2:16434:false:0:"keep"`, `3:16436:false:0:"moved"`}
			if !slices.Equal(kinds, want) {
				t.Errorf("references %v, want %v", kinds, want)
			}
			subs := len(im.INodeSubsections())
			if v == "parallel" && (subs != 4 || len(im.DirSubsections()) != 2) || v != "parallel" && subs != 0 {
				t.Errorf("%d INODE_SUB and %d INODE_DIR_SUB windows", subs, len(im.DirSubsections()))
			}
		})
	}
}

// TestFixtures checks the images in FixturesEnv.
func TestFixtures(t *testing.T) {
	dir := os.Getenv(FixturesEnv)
	if dir == "" {
		t.Skipf("set %s to a directory of fsimages (and OIV XML) to check", FixturesEnv)
	}
	imgs, err := filepath.Glob(filepath.Join(dir, "*.img"))
	must(t, err)
	if len(imgs) == 0 {
		t.Fatalf("no .img files in %s", dir)
	}
	for _, path := range imgs {
		base := strings.TrimSuffix(filepath.Base(path), ".img")
		t.Run(base, func(t *testing.T) {
			im := openFile(t, path)
			if x := strings.TrimSuffix(path, ".img") + ".xml"; fileExists(x) {
				compareOIV(t, decodeLikeOIV(t, im), readOIV(t, x))
			} else {
				t.Logf("no %s: decoding only", filepath.Base(x))
			}
			got := reachable(t, im)
			t.Logf("reachable non-root inodes: %v", got)
			if strings.HasPrefix(base, "fsimage_d800_f210k") {
				if got[fsimage.TypeFile] != 209560 || got[fsimage.TypeDirectory] != 806 || got[fsimage.TypeSymlink] != 0 {
					t.Errorf("reachable %v, want 209560 files and 806 directories", got)
				}
			}
		})
	}
}

func fileExists(path string) bool {
	_, err := os.Stat(path)
	return err == nil
}
