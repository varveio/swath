// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

// Package hdfsfsimage converts a NameNode image (an fsimage file) on local
// disk into a Swath dataset of the HDFS namespace (swath/hdfs-entries/v1).
// It contacts no cluster.
//
// An image is in no key order: its inodes are in the order the NameNode
// held them, and a directory's children in that of Java's signed bytes. So
// it is decoded (package fsimage) into an index of the whole namespace in
// memory, each directory's children sorted by key, and a walk of the index
// is the one sorted stream the parts are encoded from.
package hdfsfsimage

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"path/filepath"
	"strings"
	"time"

	"golang.org/x/sync/errgroup"

	"github.com/varveio/swath/internal/dataset"
	"github.com/varveio/swath/internal/importer"
	"github.com/varveio/swath/internal/importer/hdfsfsimage/fsimage"
	"github.com/varveio/swath/internal/importer/sorted"
	"github.com/varveio/swath/internal/registry"
	"github.com/varveio/swath/internal/source/hdfs"
)

// Options configure an import: the shared ones (importer.Common) and the
// kind's own.
type Options struct {
	importer.Common
	Image       string // the fsimage file, a local path
	Nameservice string // the namespace's name: a label, never contacted
	VersionFile string // the VERSION file beside the image; "": none
}

// Report is an import's account, the --report file. Places are redacted
// (registry.RedactPlace).
type Report struct {
	Source          string  `json:"source"`
	Nameservice     string  `json:"nameservice"`
	SchemaID        string  `json:"schema_id"`
	Image           *Origin `json:"image,omitempty"` // absent when it could not be read
	Counts          Counts  `json:"counts"`
	importer.Result         // its stage_ms: until the image was indexed
}

// Counts account for the image's inodes.
type Counts struct {
	INodes      int64 `json:"inodes"`      // the image's, the root included
	Unreachable int64 `json:"unreachable"` // not under the root: only snapshots keep them
	// Tally is the inodes under the root, or --prefix's directory.
	Tally
	RowsEmitted int64 `json:"rows_emitted"`
	Unnamed     int64 `json:"unnamed_owners"` // owners and groups of the rows with an ID the image does not name
}

// Origin is what the dataset was made from: the image, by its content and
// its namespace's identifiers, and those of the VERSION file. An image
// states no time.
type Origin struct {
	Kind          string `json:"kind"`
	Image         string `json:"image"` // the file's name, without its directory
	ImageBytes    int64  `json:"image_bytes"`
	ImageSHA256   string `json:"image_sha256"`
	LayoutVersion int32  `json:"layout_version"`
	NamespaceID   uint32 `json:"namespace_id"`
	TransactionID uint64 `json:"transaction_id"` // the last edit the image has
	ClusterID     string `json:"cluster_id,omitempty"`
	BlockPoolID   string `json:"blockpool_id,omitempty"`
}

// job is one import's state.
type job struct {
	opt    Options
	rep    *Report
	origin Origin
	rows   *walk
}

// Run imports opt.Image into opt.Out. The report accounts as far as the
// import got, also when it fails.
func Run(ctx context.Context, opt Options) (*Report, error) {
	rep := &Report{Source: registry.RedactPlace(opt.Image), Nameservice: opt.Nameservice, SchemaID: hdfs.Schema.ID}
	defer rep.Start(opt.Destination)()
	if err := opt.check(); err != nil {
		return rep, importer.UsageError{Err: err}
	}
	if err := opt.Preflight(ctx, rep.SchemaID); err != nil {
		return rep, err
	}
	im := &job{opt: opt, rep: rep}
	err := im.load(ctx, frameBytes)
	rep.Staged()
	if err != nil {
		return rep, err
	}
	return rep, rep.Publish(ctx, opt.Destination, rep.SchemaID, im.produce)
}

// check refuses options no image can satisfy, before anything is read.
func (opt *Options) check() error {
	switch {
	case strings.Contains(opt.Image, "://"):
		return fmt.Errorf("IMAGE %s: want a local path", registry.RedactPlace(opt.Image))
	case opt.Nameservice == "":
		return errors.New("--hdfs-nameservice NAME is required: an image does not record its namespace's name")
	case strings.ContainsAny(opt.Nameservice, ":@") && registry.Redact(hdfs.Root(opt.Nameservice, "")) != hdfs.Root(opt.Nameservice, ""):
		return errors.New("--hdfs-nameservice: want a name alone, or HOST:PORT: the manifest records it") // it may be NAME:SECRET
	case !hdfs.ValidNameservice(opt.Nameservice):
		return fmt.Errorf("--hdfs-nameservice %q: want letters, digits, '.', '-', '_' and ':'", registry.RedactPlace(opt.Nameservice))
	}
	if opt.Prefix == "" {
		return nil
	}
	dir, ok := strings.CutSuffix(opt.Prefix, "/")
	if !ok {
		return fmt.Errorf("--prefix %q: want a directory's key, which ends in /", opt.Prefix)
	}
	for name := range strings.SplitSeq(dir, "/") {
		if name == "" || name == "." || name == ".." {
			return fmt.Errorf("--prefix %q: a directory's name is empty, . or ..", opt.Prefix)
		}
	}
	return nil
}

// load decodes the image, in batches of about frameBytes, into the index to
// walk. It reads the image twice at once: decoding it, and hashing it
// whole.
func (im *job) load(ctx context.Context, frameBytes int) error {
	var version *versionFile
	if im.opt.VersionFile != "" {
		v, err := readVersionFile(im.opt.VersionFile)
		if err != nil {
			return err
		}
		version = &v
	}
	f, err := openRegular("IMAGE", im.opt.Image)
	if err != nil {
		return err
	}
	defer f.Close()
	fi, err := f.Stat()
	if err != nil {
		return err
	}
	im.origin = Origin{Kind: Name, Image: filepath.Base(im.opt.Image), ImageBytes: fi.Size()}
	g, ctx := errgroup.WithContext(ctx)
	g.Go(func() (err error) {
		im.origin.ImageSHA256, err = digest(ctx, io.NewSectionReader(f, 0, fi.Size()))
		return err
	})
	g.Go(func() error { return im.decode(ctx, f, fi.Size(), version, frameBytes) })
	if err := g.Wait(); err != nil {
		return fmt.Errorf("IMAGE %s: %w", registry.RedactPlace(im.opt.Image), err)
	}
	im.rep.Image = &im.origin
	return nil
}

// digest is the hex SHA-256 of r, read until ctx is done.
func digest(ctx context.Context, r io.Reader) (string, error) {
	h := sha256.New()
	for {
		if err := ctx.Err(); err != nil {
			return "", err
		}
		switch _, err := io.CopyN(h, r, 1<<20); {
		case err == io.EOF:
			return hex.EncodeToString(h.Sum(nil)), nil
		case err != nil:
			return "", err
		}
	}
}

// decode reads the image's identifiers, checks those of the VERSION file, if
// given, against them, and builds the index.
func (im *job) decode(ctx context.Context, r io.ReaderAt, size int64, version *versionFile, frameBytes int) error {
	img, err := fsimage.Open(r, size)
	if err != nil {
		return err
	}
	ns, err := img.NameSystem()
	if err != nil {
		return err
	}
	o := &im.origin
	o.LayoutVersion, o.NamespaceID, o.TransactionID = img.Summary().LayoutVersion, ns.NamespaceID, ns.TransactionID
	if version != nil {
		if version.namespaceID != ns.NamespaceID {
			return fmt.Errorf("the image is of namespace %d, --hdfs-version-file %s of %d", ns.NamespaceID, im.opt.VersionFile, version.namespaceID)
		}
		o.ClusterID, o.BlockPoolID = version.clusterID, version.blockPoolID
	}
	strs, err := img.Strings(ctx)
	if err != nil {
		return err
	}
	ix, err := build(ctx, img, im.opt.Workers, frameBytes)
	if err != nil {
		return err
	}
	dir, ok := ix.lookup(im.opt.Prefix)
	if !ok {
		return fmt.Errorf("--prefix %q names no directory of the image", im.opt.Prefix)
	}
	n := &im.rep.Counts
	n.INodes = int64(len(ix.nodes))
	if n.Tally, err = ix.tally(ctx, ix.root); err != nil {
		return err
	}
	n.Unreachable = n.INodes - 1 - n.total()
	if dir != ix.root {
		if n.Tally, err = ix.tally(ctx, dir); err != nil {
			return err
		}
	}
	im.rows = newWalk(ix, strs, dir, im.opt.Prefix)
	return nil
}

// produce is the import's importer.Produce.
func (im *job) produce(ctx context.Context, out importer.Output, _ string) ([]dataset.Part, dataset.Meta, error) {
	start, n := time.Now(), &im.rep.Counts
	enc := &sorted.Encoder[hdfs.Entry]{Out: out, Schema: &hdfs.Schema, PartSize: im.opt.PartSize, Order: sorted.Ascending[hdfs.Entry]}
	run, err := enc.Encode(ctx, im.rows, im.opt.Workers)
	im.rep.Timings.ConvertMs, n.Unnamed = time.Since(start).Milliseconds(), im.rows.unnamed
	if err != nil {
		return nil, dataset.Meta{}, err
	}
	if n.RowsEmitted = sorted.Rows(run.Parts); n.RowsEmitted != n.total() {
		return nil, dataset.Meta{}, &dataset.InvariantError{Reason: fmt.Sprintf("%d inodes to import, %d rows emitted", n.total(), n.RowsEmitted)}
	}
	src := dataset.Source{Kind: hdfs.SourceKind, URI: hdfs.Root(im.opt.Nameservice, ""), Container: im.opt.Nameservice}
	meta, err := importer.Meta(src, im.opt.Prefix, hdfs.Schema.Info, run.Parts, im.origin)
	return run.Parts, meta, err
}
