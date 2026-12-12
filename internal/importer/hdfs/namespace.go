// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

// Package hdfs imports an HDFS namespace from a NameNode image (an fsimage
// file) on local disk into a dataset of swath/hdfs-entries/v1; it contacts
// no cluster. It decodes the image (package fsimage) into an immutable
// index of the live namespace, the inodes the root reaches, and walks that
// index as a tree (package tree), each directory's children sorted by key,
// so its rows come out in key order.
package hdfs

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"time"

	"github.com/varveio/swath/internal/importer/hdfs/fsimage"
	"github.com/varveio/swath/internal/jsontime"
	"github.com/varveio/swath/internal/source"
	"github.com/varveio/swath/internal/source/hdfs"
	"github.com/varveio/swath/internal/source/tree"
)

// Options configure an import.
type Options struct {
	// Image is the fsimage file's path.
	Image string
	// Nameservice names the namespace in the dataset's source,
	// hdfs://NAMESERVICE: a label, never resolved or contacted.
	Nameservice string
	// Prefix, if set, is the key of the directory to import ("a/b/"), the
	// dataset's scope; keys stay relative to the namespace root.
	Prefix string
	// VersionFile, if set, is the path of the VERSION file of the image's
	// storage directory: its identifiers are recorded, and a namespaceID
	// other than the image's refuses the import.
	VersionFile string
	// CheckpointTime, if not zero, is when the operator asserts the image
	// was saved; it is recorded as asserted, never checked.
	CheckpointTime time.Time
	// Workers decode the image and walk its index; zero is one per CPU.
	Workers int
}

// check refuses options no image can satisfy.
func (o *Options) check() error {
	switch {
	case o.Image == "":
		return errors.New("hdfs: no fsimage file")
	case o.Nameservice == "" || strings.ContainsFunc(o.Nameservice, func(r rune) bool {
		return !(r >= '0' && r <= '9' || r >= 'A' && r <= 'Z' || r >= 'a' && r <= 'z' || strings.ContainsRune(".-_:", r))
	}):
		return errors.New("hdfs: the nameservice is letters, digits, '.', '-', '_' and ':'")
	case o.Prefix != "" && !strings.HasSuffix(o.Prefix, "/"):
		return fmt.Errorf("hdfs: prefix %q names no directory: want a key ending in /", o.Prefix)
	}
	for c := range strings.SplitSeq(strings.TrimSuffix(o.Prefix, "/"), "/") {
		if o.Prefix != "" && (c == "" || c == "." || c == "..") {
			return fmt.Errorf("hdfs: prefix %q: a component is empty, . or ..", o.Prefix)
		}
	}
	return nil
}

// OriginKind is the kind of the origin an import records.
const OriginKind = "hdfs_fsimage"

// EvidenceAsserted marks the checkpoint time as the operator's assertion
// (Options.CheckpointTime).
const EvidenceAsserted = "asserted"

// Origin is what the dataset was made from: the image, by its content and
// its namespace's own identifiers, and the VERSION file's identifiers when
// one was given. No time is derived; CheckpointTime is the operator's.
type Origin struct {
	Kind                   string         `json:"kind"`
	Image                  string         `json:"image"` // the file's base name
	ImageBytes             int64          `json:"image_bytes"`
	ImageSHA256            string         `json:"image_sha256"`
	LayoutVersion          int32          `json:"layout_version"`
	Codec                  string         `json:"codec,omitempty"` // absent when uncompressed
	NamespaceID            uint32         `json:"namespace_id"`
	TransactionID          uint64         `json:"transaction_id"`
	ClusterID              string         `json:"cluster_id,omitempty"`
	BlockpoolID            string         `json:"blockpool_id,omitempty"`
	CheckpointTime         *jsontime.Time `json:"checkpoint_time,omitempty"`
	CheckpointTimeEvidence string         `json:"checkpoint_time_evidence,omitempty"`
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
	OpenMs     int64 `json:"open_ms"` // decoding, hashing and indexing
	HashMs     int64 `json:"hash_ms"` // hashing the image, beside decoding
}

// namespace is an image's index, walked from the selected directory.
type namespace struct {
	walk     *tree.Walker[uint32, span, hdfs.Entry]
	r        *lister
	origin   Origin
	stats    Stats
	selected Tally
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
	f, err := os.Open(opt.Image)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	fi, err := f.Stat()
	if err != nil {
		return nil, err
	}
	ns := &namespace{origin: Origin{Kind: OriginKind, Image: filepath.Base(opt.Image), ImageBytes: fi.Size()}}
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
	dir, err := ix.lookup(opt.Prefix)
	if err != nil {
		return nil, source.Unsupported(fmt.Errorf("hdfs: prefix %q %w", opt.Prefix, err))
	}
	st := &ns.stats
	st.Index, st.Namespace = ix.stats, ix.tally(ix.root)
	st.Unreachable = st.Index.INodes - 1 - st.Namespace.Entries()
	ns.selected = st.Namespace
	if dir != ix.root {
		ns.selected = ix.tally(dir)
	}
	st.OpenMs = time.Since(start).Milliseconds()
	ns.r = &lister{ix: ix, strings: strs, chunk: uint32(t.chunk)}
	ns.walk = tree.NewWalker(rng{Dir: dir, Prefix: opt.Prefix}, ns.r, tree.Options[hdfs.Entry]{Size: func(e *hdfs.Entry) int64 { return e.Size }})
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
		b, err := os.ReadFile(opt.VersionFile)
		if err != nil {
			return nil, fsimage.StringTable{}, err
		}
		v, err := ParseVersionFile(b)
		if err != nil {
			return nil, fsimage.StringTable{}, source.Unsupported(fmt.Errorf("hdfs: %s: %w", opt.VersionFile, err))
		}
		if v.NamespaceID != nsys.NamespaceID {
			return nil, fsimage.StringTable{}, source.Unsupported(fmt.Errorf(
				"hdfs: %s has namespaceID %d, the image namespace %d: they are not of one storage directory", opt.VersionFile, v.NamespaceID, nsys.NamespaceID))
		}
		ns.stats.VersionFile = &v
		o.ClusterID, o.BlockpoolID = v.ClusterID, v.BlockpoolID
	}
	if !opt.CheckpointTime.IsZero() {
		o.CheckpointTime, o.CheckpointTimeEvidence = jsontime.OfPtr(&opt.CheckpointTime), EvidenceAsserted
	}
	strs, err := im.Strings()
	if err != nil {
		return fail(err)
	}
	ix, err := build(ctx, im, opt.Workers, t)
	if err != nil {
		return fail(err)
	}
	return ix, strs, nil
}

// report is the stats as the walk left them, and whether it walked the
// whole selected subtree.
func (ns *namespace) report() (Stats, bool) {
	st := ns.stats
	st.Selected, st.Rows, st.Segments, st.Unresolved = ns.selected, ns.r.rows.Load(), ns.walk.Stats().Segments, ns.r.unresolved.Load()
	return st, st.Rows == ns.selected.Entries()
}
