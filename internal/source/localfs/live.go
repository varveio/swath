// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

//go:build linux || darwin || windows

package localfs

import (
	"context"
	"time"

	"github.com/varveio/swath/objfile"
	"github.com/varveio/swath/reader/listing"
)

// walkEntries are a walk's rows as the contract's entries, which share the
// rows' values until the walk hands the batch back.
func walkEntries(rows []Row) []listing.Entry {
	out := make([]listing.Entry, len(rows))
	for i := range rows {
		out[i] = entryOf(rows[i].Key, &rows[i].Data)
	}
	return out
}

// entryOf is the contract's entry of a row's data at key: its kind (a
// FIFO, socket or device is KindOther), and each value the stat read.
func entryOf(key string, d *Entry) listing.Entry {
	e := listing.Entry{Key: []byte(key), Kind: listingKinds[d.Kind]}
	if d.Has(HasSize) {
		e.Size = &d.Size
	}
	if d.Has(HasBlocks) {
		e.AllocatedBytes = &d.Blocks
	}
	if d.Has(HasMtime) {
		t := time.UnixMicro(d.Mtime).Add(time.Duration(d.mtimeNanos)).UTC()
		e.LastModified = &t
	}
	if d.Has(HasDev) {
		dev := uint64(d.Dev)
		e.Device = &dev
	}
	if d.Has(HasInode) {
		ino := uint64(d.Inode)
		e.Inode = &ino
	}
	if d.Has(HasNlink) {
		e.Links = &d.Nlink
	}
	return e
}

// listingKinds maps a kind to the contract's.
var listingKinds = [...]listing.Kind{
	KindUnknown:     listing.KindUnknown,
	KindFile:        listing.KindFile,
	KindDir:         listing.KindDir,
	KindSymlink:     listing.KindSymlink,
	KindFIFO:        listing.KindOther,
	KindSocket:      listing.KindOther,
	KindCharDevice:  listing.KindOther,
	KindBlockDevice: listing.KindOther,
}

// observe reports one request of kind on name, a key, to ctx's
// objfile.Observer, if it has one, and returns what ends it with the
// request's failure.
func observe(ctx context.Context, kind objfile.RequestKind, name string) func(error) {
	if obs := objfile.ObserverFromContext(ctx); obs != nil {
		if end := obs.Begin(objfile.Request{Kind: kind, Name: name}); end != nil {
			return func(err error) { end(objfile.RequestResult{Err: err}) }
		}
	}
	return func(error) {}
}
