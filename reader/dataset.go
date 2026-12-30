// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package reader

import (
	"context"
	"errors"
	"os"

	seekparquet "github.com/varveio/seekparquet/go"
)

// Dataset is a swath dataset opened through the SeekParquet module: its
// metadata and its schema id's spec. It is safe for concurrent use.
type Dataset struct {
	sp   *seekparquet.Dataset
	meta Metadata
	spec SchemaSpec
	// root is the directory OpenDir or OpenDirSnapshot opened, which sp
	// reads through; nil otherwise.
	root *os.Root
}

// Open opens the dataset at src through the SeekParquet module, which
// reads and checks the manifest and opens no part (seekparquet.OpenDataset),
// parses its extensions.swath (ParseMetadata) and resolves the spec of its
// schema id. With opt.ManifestPath and opt.SnapshotDigest both empty, it
// follows CURRENT: opening the snapshot CURRENT names (checking its bytes
// against that digest), or manifest.json when CURRENT does not exist; a
// malformed CURRENT, missing snapshot or tampered snapshot is refused
// without falling back to manifest.json. A schema id swath does not write
// is a SemanticError of KindSchema; the module's refusals and errors are
// returned unchanged. A manifest limit opt leaves zero is Limits'. The
// Source must stay usable until Close.
func Open(ctx context.Context, src seekparquet.Source, opt seekparquet.OpenOptions) (*Dataset, error) {
	sp, err := seekparquet.OpenDataset(ctx, src, withLimits(opt))
	if err != nil {
		return nil, err
	}
	return open(sp)
}

// OpenDir opens the dataset in the local directory at path, following
// CURRENT as Open does. It opens path once, as an os.Root, and reads
// CURRENT (without following symbolic links), the manifest, and every
// part through it; a non-regular CURRENT (such as a directory or symbolic
// link) is refused as a SemanticError of KindMetadata without falling
// back to manifest.json. The directory stays open until Close.
// opt.Read.MetadataPrefetchBytes, how much of a part's end its first read
// takes, defaults to 64 KiB here; a value the caller sets is kept.
func OpenDir(ctx context.Context, path string, opt seekparquet.OpenOptions) (*Dataset, error) {
	root, err := os.OpenRoot(path)
	if err != nil {
		return nil, err
	}
	sp, err := seekparquet.OpenDataset(ctx, rootSource{root}, withLimits(localReads(opt)))
	if err != nil {
		if errors.Is(err, errCurrentNotRegular) {
			err = semantic(KindMetadata, "", nil, "%s is not a regular file", seekparquet.CurrentName)
		}
		return nil, errors.Join(err, root.Close())
	}
	d, err := open(sp)
	if err != nil {
		return nil, errors.Join(err, root.Close())
	}
	d.root = root
	return d, nil
}

// localReads is opt with the tail read of a part in a local directory, 64 KiB
// as seekparquet.OpenDir's, where opt leaves it zero: a round trip saved is
// worth SeekParquet's larger default only on a remote store.
func localReads(opt seekparquet.OpenOptions) seekparquet.OpenOptions {
	if opt.Read.MetadataPrefetchBytes == 0 {
		opt.Read.MetadataPrefetchBytes = 64 << 10
	}
	return opt
}

func open(sp *seekparquet.Dataset) (*Dataset, error) {
	d := &Dataset{sp: sp}
	meta, err := ParseMetadata(sp.Metadata())
	if err == nil {
		spec, ok := Schema(meta.SchemaID)
		if !ok {
			err = semantic(KindSchema, "", nil, "schema id %q is not one swath writes", meta.SchemaID)
		}
		d.meta, d.spec = meta, spec
	}
	if err != nil {
		return nil, errors.Join(err, d.Close())
	}
	return d, nil
}

// Metadata returns the dataset's metadata, parsed at Open: a copy the
// caller may keep and change.
func (d *Dataset) Metadata() Metadata {
	m, _ := ParseMetadata(d.sp.Metadata())
	return m
}

// SeekParquet returns the underlying dataset for reads, plans, listings,
// aggregations and validation. It is borrowed:
// the Dataset owns it and closes it.
func (d *Dataset) SeekParquet() *seekparquet.Dataset { return d.sp }

// Close closes the module's dataset, and the directory OpenDir or
// OpenDirSnapshot opened.
func (d *Dataset) Close() error {
	err := d.sp.Close()
	if d.root != nil {
		err = errors.Join(err, d.root.Close())
	}
	return err
}
