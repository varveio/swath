// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

// Package hdfs lists an HDFS namespace offline, from a NameNode checkpoint
// (an fsimage file) on local disk: it contacts no cluster. It decodes the
// image (package fsimage) into an immutable index of the live namespace,
// the inodes the root reaches, and walks that index as a tree (package
// tree), each directory's children sorted by key. The design is
// docs/internals/providers/hdfs.md.
package hdfs

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"runtime"
	"strconv"
	"strings"
	"time"

	"github.com/varveio/swath/internal/bind"
	"github.com/varveio/swath/internal/jsontime"
	"github.com/varveio/swath/internal/source"
	"github.com/varveio/swath/internal/source/hdfs/fsimage"
	"github.com/varveio/swath/internal/source/tree"
)

const rootScheme = "hdfs://"

// ParseURL splits hdfs://NAMESERVICE[/dir/...] into the nameservice, a
// label recorded and never resolved, and the key prefix of the directory
// the path names: "" for the namespace root, "a/b/" for /a/b or /a/b/.
// The path is literal (no percent-decoding) and its components are
// neither empty nor . or ..
func ParseURL(root string) (nameservice, prefix string, err error) {
	rest, ok := strings.CutPrefix(root, rootScheme)
	nameservice, path, _ := strings.Cut(rest, "/")
	if !ok || nameservice == "" || strings.ContainsFunc(nameservice, func(r rune) bool {
		return !(r >= '0' && r <= '9' || r >= 'A' && r <= 'Z' || r >= 'a' && r <= 'z' || strings.ContainsRune(".-_:", r))
	}) {
		return "", "", errors.New("want hdfs://NAMESERVICE[/dir], the nameservice of letters, digits, '.', '-', '_' and ':'")
	}
	path = strings.TrimSuffix(path, "/")
	if path == "" {
		return nameservice, "", nil
	}
	for c := range strings.SplitSeq(path, "/") {
		if c == "" || c == "." || c == ".." {
			return "", "", errors.New("an HDFS path's components are neither empty nor . or ..")
		}
	}
	return nameservice, path + "/", nil
}

// KeyPrefix is the key prefix root names.
func KeyPrefix(root string) (string, error) {
	_, prefix, err := ParseURL(root)
	return prefix, err
}

// WithPrefix names the directory prefix of root's namespace; a prefix that
// is no directory's (it does not end in "/") is declined.
func WithPrefix(root, prefix string) string {
	ns, _, err := ParseURL(root)
	if err != nil || !strings.HasSuffix(prefix, "/") {
		return root
	}
	if _, _, err := ParseURL(rootScheme + ns + "/" + prefix); err != nil {
		return root
	}
	return rootScheme + ns + "/" + prefix
}

// Options configure an offline listing.
type Options struct {
	// Image is the fsimage file's path.
	Image string
	// VersionFile, if set, is the path of the VERSION file of the image's
	// storage directory: its identifiers are recorded, and a namespaceID
	// other than the image's refuses the run.
	VersionFile string
	// CheckpointTime, if not zero, is when the operator asserts the image
	// was saved; it is recorded as asserted, never checked.
	CheckpointTime time.Time
	// Workers decode the image; zero is DefaultWorkers.
	Workers int
}

// DefaultWorkers is one per CPU: decoding and walking the index are
// compute.
func DefaultWorkers() int { return runtime.GOMAXPROCS(0) }

// Opened is a namespace index bound to Schema.
type Opened struct {
	bound    bind.Bound[Entry]
	walk     *tree.Walker[uint32, span, Entry]
	r        *lister
	root     string
	source   string // the canonical root
	prefix   string
	selected Tally
	stats    Stats
}

var (
	_ source.Identified = (*Opened)(nil)
	_ source.Capable    = (*Opened)(nil)
	_ source.Reporter   = (*Opened)(nil)
)

// Open decodes opt.Image into its index and binds the directory root
// names, which must be one of the image's, to Schema. It reads the image
// twice at once: decoding, and hashing it whole.
func Open(ctx context.Context, root string, opt Options) (*Opened, error) {
	return open(ctx, root, opt, defaults)
}

func open(ctx context.Context, root string, opt Options, t tuning) (*Opened, error) {
	ns, prefix, err := ParseURL(root)
	if err != nil {
		return nil, err
	}
	if opt.Image == "" {
		return nil, source.Unsupported(errors.New("hdfs: no fsimage file"))
	}
	if opt.Workers <= 0 {
		opt.Workers = DefaultWorkers()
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
	o := &Opened{root: root, source: rootScheme + ns + "/" + prefix, prefix: prefix}
	st := &o.stats
	st.Image.Bytes = fi.Size()
	hctx, cancel := context.WithCancel(ctx)
	defer cancel()
	hashed := make(chan error, 1)
	go func() {
		start := time.Now()
		var err error
		st.Image.SHA256, err = hash(hctx, f, fi.Size())
		st.HashMs = time.Since(start).Milliseconds()
		hashed <- err
	}()
	ix, strs, err := o.decode(ctx, f, fi.Size(), opt, t)
	if err != nil {
		cancel()
	}
	if herr := <-hashed; err == nil && herr != nil {
		err = fmt.Errorf("hdfs: hash %s: %w", opt.Image, herr)
	}
	if err != nil {
		return nil, err
	}
	dir, err := ix.lookup(prefix)
	if err != nil {
		return nil, source.Unsupported(fmt.Errorf("hdfs: %s %w", root, err))
	}
	st.Index, st.Namespace = ix.stats, ix.tally(ix.root)
	st.Unreachable = st.Index.INodes - 1 - st.Namespace.Entries()
	o.selected = st.Namespace
	if dir != ix.root {
		o.selected = ix.tally(dir)
	}
	st.OpenMs = time.Since(start).Milliseconds()
	o.r = &lister{ix: ix, strings: strs, chunk: uint32(t.chunk)}
	o.walk = tree.NewWalker(rng{Dir: dir, Prefix: prefix}, o.r, tree.Options[Entry]{Size: func(e *Entry) int64 { return e.Size }})
	if o.bound, err = bind.Provider[rng, Entry](o.walk, &Schema); err != nil {
		return nil, err
	}
	return o, nil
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
func (o *Opened) decode(ctx context.Context, r io.ReaderAt, size int64, opt Options, t tuning) (*index, fsimage.StringTable, error) {
	st := &o.stats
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
	sum := im.Summary()
	st.Image.LayoutVersion, st.Image.Codec = sum.LayoutVersion, sum.Codec
	nsys, err := im.NameSystem()
	if err != nil {
		return fail(err)
	}
	st.Image.NamespaceID, st.Image.TransactionID = nsys.NamespaceID, nsys.TransactionID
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
		st.VersionFile = &v
	}
	if !opt.CheckpointTime.IsZero() {
		st.CheckpointTime, st.CheckpointTimeEvidence = jsontime.OfPtr(&opt.CheckpointTime), EvidenceAsserted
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

// Bound is the provider bound to its row schema.
func (o *Opened) Bound() bind.Bound[Entry] { return o.bound }

// Listed is the number of rows handed to the listing so far.
func (o *Opened) Listed() int64 { return o.r.rows.Load() }

// Locator records the nameservice as the container: a label, never
// resolved.
func (o *Opened) Locator() source.Locator {
	ns, _, _ := ParseURL(o.root)
	return source.Locator{Kind: "hdfs", Root: o.root, Container: ns}
}

// Identity names what the listing is of: the scope, and the image by its
// content and its namespace's own identifiers. The image's path and the
// asserted checkpoint time are not part of it: the same bytes list the
// same rows wherever they are kept.
func (o *Opened) Identity() source.Identity {
	im := o.stats.Image
	fields := []source.IdentityField{
		{Name: "source", Value: o.source},
		{Name: "image_sha256", Value: im.SHA256},
		{Name: "namespace_id", Value: strconv.FormatUint(uint64(im.NamespaceID), 10)},
		{Name: "transaction_id", Value: strconv.FormatUint(im.TransactionID, 10)},
	}
	if v := o.stats.VersionFile; v != nil {
		fields = append(fields, source.IdentityField{Name: "cluster_id", Value: v.ClusterID}, source.IdentityField{Name: "blockpool_id", Value: v.BlockpoolID})
	}
	return source.Identity{Provider: "hdfs", Fields: fields}
}

// Capabilities: no resume (opening rebuilds the index, so a run starts
// over); no seek; the image records no key order (each directory's
// children are in HDFS's own name order, beside a separate list of renamed
// children), so each directory is sorted when the index is built.
func (o *Opened) Capabilities() source.Capabilities {
	return source.Capabilities{Seek: source.SeekNone, Order: source.OrderNone}
}

// EvidenceAsserted marks the checkpoint time as the operator's assertion
// (Options.CheckpointTime).
const EvidenceAsserted = "asserted"

// Stats describe the image, how it was decoded, the namespace and the walk.
type Stats struct {
	Image ImageStats `json:"image"`
	// VersionFile is the VERSION file's content when one was given; its
	// namespace ID is the image's.
	VersionFile *VersionFile `json:"version_file,omitempty"`
	// CheckpointTime is when the image was saved, as CheckpointTimeEvidence
	// says it is known; absent when not.
	CheckpointTime         *jsontime.Time `json:"checkpoint_time,omitempty"`
	CheckpointTimeEvidence string         `json:"checkpoint_time_evidence,omitempty"`
	Index                  IndexStats     `json:"index"`
	// Namespace counts what the root reaches; Unreachable the inodes it
	// does not, which only snapshots keep in an image Hadoop wrote.
	Namespace   Tally `json:"namespace"`
	Unreachable int64 `json:"unreachable_inodes"`
	// Selected counts the listed directory's subtree; Rows the rows handed
	// on; Unresolved the owners and groups the string table does not name.
	Selected   Tally `json:"selected"`
	Rows       int64 `json:"rows"`
	Segments   int64 `json:"segments"`
	Unresolved int64 `json:"unresolved_names"`
	OpenMs     int64 `json:"open_ms"` // decoding, hashing and indexing
	HashMs     int64 `json:"hash_ms"` // hashing the image, beside decoding
}

// ImageStats are the image's provenance: what the file and its NS_INFO say.
type ImageStats struct {
	Bytes         int64  `json:"bytes"`
	SHA256        string `json:"sha256"`
	LayoutVersion int32  `json:"layout_version"`
	Codec         string `json:"codec"` // empty when uncompressed
	NamespaceID   uint32 `json:"namespace_id"`
	TransactionID uint64 `json:"transaction_id"`
}

// Report records the image's provenance, the decode and the walk. Coverage
// is complete once every inode of the selected subtree was handed on.
func (o *Opened) Report() source.Report {
	st := o.stats
	st.Selected, st.Rows, st.Segments, st.Unresolved = o.selected, o.r.rows.Load(), o.walk.Stats().Segments, o.r.unresolved.Load()
	complete := st.Rows == o.selected.Entries()
	var stop string
	if complete {
		stop = source.StopEndOfScope
	}
	ix := st.Index
	return source.Report{Name: "hdfs", Stats: &st,
		Brief: fmt.Sprintf("listing=offline transaction_id=%d decode=%s/%s inodes=%d files=%d dirs=%d symlinks=%d unreachable=%d rows=%d index_bytes=%d",
			st.Image.TransactionID, ix.INodeDecode.Mode, ix.DirDecode.Mode, ix.INodes, st.Namespace.Files, st.Namespace.Dirs, st.Namespace.Symlinks,
			st.Unreachable, st.Rows, ix.Bytes),
		Coverage: source.Coverage{Target: o.root, Prefix: o.prefix, Complete: complete, StopReason: stop},
	}
}
