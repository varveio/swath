// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

// Package hdfsfsimage imports an HDFS namespace from a NameNode image (an fsimage
// file) on local disk into a dataset of swath/hdfs-entries/v1; it contacts
// no cluster. It decodes the image (package fsimage) into an immutable
// index of the live namespace, the inodes the root reaches, and walks that
// index as a tree (package tree), each directory's children sorted by key,
// so its rows come out in key order.
package hdfsfsimage

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"runtime"
	"strings"
	"time"

	"github.com/varveio/swath/internal/importer"
	"github.com/varveio/swath/internal/importer/hdfsfsimage/fsimage"
	"github.com/varveio/swath/internal/source"
	"github.com/varveio/swath/internal/source/hdfs"
	"github.com/varveio/swath/internal/source/tree"
)

// Options configure an import: the shared ones (importer.Common) and the
// kind's own. Common's Prefix, if set, is the key of the directory to
// import ("a/b/"), the dataset's scope; keys stay relative to the
// namespace root. Its Workers decode the image, walk its index and encode
// its parts.
type Options struct {
	importer.Common
	// Image is the fsimage file's path.
	Image string
	// Nameservice names the namespace in the dataset's source,
	// hdfs://NAMESERVICE: a label, never resolved or contacted.
	Nameservice string
	// VersionFile, if set, is the path of the VERSION file of the image's
	// storage directory: its identifiers are recorded, and a namespaceID
	// other than the image's refuses the import.
	VersionFile string
	// BlockPoolID, if set, is the namespace's block pool ID as the
	// operator asserts it, recorded as asserted, never checked: for an
	// image without its VERSION file, which a live listing's refresh
	// needs to match the namespace. Not with VersionFile.
	BlockPoolID string
}

// blockPoolID is the form of a block pool ID as a NameNode makes it:
// BP-, a random number, the NameNode's IP address and the time in
// milliseconds, joined by "-" (NNStorage.newBlockPoolID). The address is
// IPv4, IPv6 with its colons and maybe a %scope (an interface name, which
// can hold '-' and '_'), or "unknownIP"; the NameNode's JMX BlockPoolId
// shows it so, and a VERSION file with ':' escaped.
var blockPoolID = regexp.MustCompile(`^BP-[0-9]+-[0-9A-Za-z.:%_-]+-[0-9]+$`)

// check refuses options no image can satisfy.
func (o *Options) check() error {
	switch {
	case o.Image == "":
		return errors.New("hdfs: no fsimage file")
	case strings.Contains(o.Image, "://"):
		return errors.New("hdfs: the image is a file on local disk, not a URL")
	case o.Nameservice == "":
		return errors.New("hdfs: --hdfs-nameservice NAME is required: an image does not record its namespace's name, and Swath contacts no cluster to learn it")
	case o.BlockPoolID != "" && o.VersionFile != "":
		return errors.New("hdfs: --hdfs-blockpool-id asserts what --hdfs-version-file records: give one")
	case o.BlockPoolID != "" && !blockPoolID.MatchString(o.BlockPoolID):
		return fmt.Errorf("hdfs: block pool ID %q: want BP-RANDOM-IP-TIME, as the NameNode's web UI and VERSION file show it", o.BlockPoolID)
	}
	if err := hdfs.ValidNameservice(o.Nameservice); err != nil {
		return err
	}
	if o.Prefix == "" {
		return nil
	}
	dir, ok := strings.CutSuffix(o.Prefix, "/")
	if !ok {
		return fmt.Errorf("hdfs: prefix %q names no directory: want a key ending in /", o.Prefix)
	}
	for c := range strings.SplitSeq(dir, "/") {
		if c == "" || c == "." || c == ".." {
			return fmt.Errorf("hdfs: prefix %q: a component is empty, . or ..", o.Prefix)
		}
	}
	return nil
}

// Origin is what the dataset was made from: the image, by its content and
// its namespace's own identifiers, and the VERSION file's identifiers
// (or the operator's block pool ID). An image records no time, and none is
// recorded.
type Origin struct {
	Kind          string `json:"kind"`
	Image         string `json:"image"` // the file's base name
	ImageBytes    int64  `json:"image_bytes"`
	ImageSHA256   string `json:"image_sha256"`
	LayoutVersion int32  `json:"layout_version"`
	Codec         string `json:"codec,omitempty"` // absent when uncompressed
	NamespaceID   uint32 `json:"namespace_id"`
	TransactionID uint64 `json:"transaction_id"`
	ClusterID     string `json:"cluster_id,omitempty"`
	BlockPoolID   string `json:"blockpool_id,omitempty"`
}

// Stats describe how the image was decoded, the namespace and the walk.
type Stats struct {
	// VersionFile is the VERSION file's content when one was given.
	VersionFile *VersionFile `json:"version_file,omitempty"`
	Index       IndexStats   `json:"index"`
	// Namespace counts what the root reaches; Unreachable the inodes it
	// does not, which only snapshots keep in an image Hadoop wrote.
	Namespace   Tally `json:"namespace"`
	Unreachable int64 `json:"unreachable_inodes"`
	// Selected counts the imported directory's subtree; Rows the rows
	// walked; Unresolved the owners and groups the string table does not
	// name.
	Selected   Tally `json:"selected"`
	Rows       int64 `json:"rows"`
	Segments   int64 `json:"segments"`
	Unresolved int64 `json:"unresolved_names"`
	Walk       *Walk `json:"walk,omitempty"` // into parts, once begun
	OpenMs     int64 `json:"open_ms"`        // decoding, hashing and indexing
	HashMs     int64 `json:"hash_ms"`        // hashing the image, beside decoding
}

// namespace is an image's index, walked from the selected directory.
type namespace struct {
	walk   *tree.Walker[uint32, span, hdfs.Entry]
	r      *lister
	origin Origin
	stats  Stats
}

// load decodes opt.Image into its index, rooted at the directory
// opt.Prefix names. It reads the image twice at once: decoding, and
// hashing it whole.
func load(ctx context.Context, opt Options, t tuning) (*namespace, error) {
	if err := opt.check(); err != nil {
		return nil, source.Unsupported(err)
	}
	if opt.Workers <= 0 {
		opt.Workers = runtime.GOMAXPROCS(0)
	}
	start := time.Now()
	// Only a regular file is opened: an open of a FIFO would block.
	fi, err := os.Stat(opt.Image)
	if err != nil {
		return nil, fmt.Errorf("IMAGE: %w", err)
	}
	if !fi.Mode().IsRegular() {
		return nil, source.Unsupported(fmt.Errorf("hdfs: %s is not a regular file", opt.Image))
	}
	f, err := os.Open(opt.Image)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	fi, err = f.Stat()
	if err != nil {
		return nil, err
	}
	ns := &namespace{origin: Origin{Kind: Name, Image: filepath.Base(opt.Image), ImageBytes: fi.Size()}}
	hctx, cancel := context.WithCancel(ctx)
	defer cancel()
	hashed := make(chan error, 1)
	go func() {
		start := time.Now()
		var err error
		ns.origin.ImageSHA256, err = hash(hctx, f, fi.Size())
		ns.stats.HashMs = time.Since(start).Milliseconds()
		hashed <- err
	}()
	ix, strs, err := ns.decode(ctx, f, fi.Size(), opt, t)
	if err != nil {
		cancel()
	}
	if herr := <-hashed; err == nil && herr != nil {
		err = fmt.Errorf("hdfs: hash %s: %w", opt.Image, herr)
	}
	if err != nil {
		return nil, err
	}
	dir, ok := ix.lookup(opt.Prefix)
	if !ok {
		return nil, source.Unsupported(fmt.Errorf("hdfs: prefix %q names no directory of the image", opt.Prefix))
	}
	st := &ns.stats
	st.Index, st.Namespace = ix.stats, ix.tally(ix.root)
	st.Unreachable = st.Index.INodes - 1 - st.Namespace.Entries()
	st.Selected = st.Namespace
	if dir != ix.root {
		st.Selected = ix.tally(dir)
	}
	st.OpenMs = time.Since(start).Milliseconds()
	ns.r = &lister{ix: ix, strings: strs, chunk: uint32(t.chunk)}
	ns.walk = tree.NewWalker(dirRange{Dir: dir, Prefix: opt.Prefix}, ns.r, tree.Options[hdfs.Entry]{Size: func(e *hdfs.Entry) int64 { return e.Size }})
	return ns, nil
}

// hash is the hex SHA-256 of the size bytes of r.
func hash(ctx context.Context, r io.ReaderAt, size int64) (string, error) {
	h := sha256.New()
	buf := make([]byte, 1<<20)
	for off := int64(0); off < size; {
		if err := ctx.Err(); err != nil {
			return "", err
		}
		n, err := r.ReadAt(buf[:min(int64(len(buf)), size-off)], off)
		h.Write(buf[:n])
		off += int64(n)
		if err != nil && (err != io.EOF || off < size) {
			return "", err
		}
	}
	return hex.EncodeToString(h.Sum(nil)), nil
}

// decode opens the image, records its provenance, checks the VERSION file
// against it and builds the index.
func (ns *namespace) decode(ctx context.Context, r io.ReaderAt, size int64, opt Options, t tuning) (*index, fsimage.StringTable, error) {
	fail := func(err error) (*index, fsimage.StringTable, error) {
		switch {
		case errors.Is(err, fsimage.ErrUnsupported):
			err = source.Unsupported(err)
		case errors.Is(err, fsimage.ErrFormat), errors.Is(err, fsimage.ErrLimit):
			err = source.Violation(err)
		}
		return nil, fsimage.StringTable{}, fmt.Errorf("hdfs: %s: %w", opt.Image, err)
	}
	im, err := fsimage.Open(r, size)
	if err != nil {
		return fail(err)
	}
	o := &ns.origin
	sum := im.Summary()
	o.LayoutVersion, o.Codec = sum.LayoutVersion, sum.Codec
	nsys, err := im.NameSystem()
	if err != nil {
		return fail(err)
	}
	o.NamespaceID, o.TransactionID = nsys.NamespaceID, nsys.TransactionID
	if opt.VersionFile != "" {
		b, err := readVersionFile(opt.VersionFile)
		if err != nil {
			return nil, fsimage.StringTable{}, err
		}
		v, err := parseVersionFile(b)
		if err != nil {
			return nil, fsimage.StringTable{}, source.Unsupported(fmt.Errorf("hdfs: %s: %w", opt.VersionFile, err))
		}
		if v.NamespaceID != nsys.NamespaceID {
			return nil, fsimage.StringTable{}, source.Unsupported(fmt.Errorf(
				"hdfs: %s has namespaceID %d, the image namespace %d: they are not of one storage directory", opt.VersionFile, v.NamespaceID, nsys.NamespaceID))
		}
		ns.stats.VersionFile = &v
		o.ClusterID, o.BlockPoolID = v.ClusterID, v.BlockPoolID
	}
	if opt.BlockPoolID != "" {
		o.BlockPoolID = opt.BlockPoolID
	}
	strs, err := im.Strings(ctx)
	if err != nil {
		return fail(err)
	}
	ix, err := build(ctx, im, opt.Workers, t.frameBytes)
	if err != nil {
		return fail(err)
	}
	return ix, strs, nil
}

// report is the stats as the walk left them.
func (ns *namespace) report() Stats {
	st := ns.stats
	st.Rows, st.Segments, st.Unresolved = ns.r.rows.Load(), ns.walk.Stats().Segments, ns.r.unresolved.Load()
	return st
}
