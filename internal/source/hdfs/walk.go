// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package hdfs

import (
	"cmp"
	"context"
	"fmt"
	"time"

	"github.com/varveio/swath/internal/counters"
	"github.com/varveio/swath/internal/live"
	"github.com/varveio/swath/internal/order"
	"github.com/varveio/swath/internal/schema"
	"github.com/varveio/swath/reader/listing"
)

// Walk lists the directory keyed w.Prefix, its own entry first, for one
// walk (live.Store): Open's directory walk over the store's client,
// w.Workers directories at once (DefaultWorkers when 0), each read whole
// and sorted, the runs checked apart (live.Count). A prefix of another
// form is listing.ErrInvalidRequest; one that is not there
// listing.ErrNotFound, a file listing.ErrNotDirectory. A page whose client
// retries are exhausted fails the walk, unless w.RequeueExhausted asks it
// again until ctx ends.
func (l *Live) Walk(ctx context.Context, w live.Walk, sink live.Sink) error {
	prefix := string(w.Prefix)
	if err := checkDir(prefix); err != nil {
		return err
	}
	if prefix != "" {
		own, err := l.lookup(ctx, prefix[:len(prefix)-1])
		switch {
		case err != nil:
			return err
		case own.State == listing.LookupAbsent:
			return fmt.Errorf("%w: hdfs: %s does not exist", listing.ErrNotFound, path(prefix))
		case own.State == listing.LookupUnknown:
			return own.Reason
		case own.Row.Data.Kind != KindDir:
			return fmt.Errorf("%w: hdfs: %s is not a directory", listing.ErrNotDirectory, path(prefix))
		}
		if err := sink.Entries(ctx, []listing.Entry{liveEntry(own.Row)}); err != nil {
			return err
		}
	}
	workers := cmp.Or(w.Workers, DefaultWorkers())
	o, err := build(l.client, counters.New(reportCounters), l.nameservice, prefix,
		Options{FailExhausted: !w.RequeueExhausted, FolderBytes: l.folderBytes, StagingBytes: l.stagingBytes}, nil, nil)
	if err != nil {
		return err
	}
	if err := live.Count(ctx, o.Bound(), order.Options{Workers: workers}, entries, sink); err != nil {
		return failure(ctx, err)
	}
	return nil
}

// kinds maps a kind to the contract's.
var kinds = [...]listing.Kind{KindFile: listing.KindFile, KindDir: listing.KindDir, KindSymlink: listing.KindSymlink}

// liveEntry is row as the contract's entry: a file's size, every entry's
// modification time and inode (the HDFS file id). A live entry carries no
// link target (listing.Entry).
func liveEntry(row schema.Row[Entry]) listing.Entry {
	d := &row.Data
	e := listing.Entry{Key: []byte(row.Key), Kind: kinds[d.Kind], LastModified: new(time.UnixMicro(d.Mtime).UTC()), Inode: new(uint64(d.Inode))}
	if d.Kind == KindFile {
		e.Size = new(d.Size)
	}
	return e
}

// entries are rows as the contract's entries (liveEntry).
func entries(rows []schema.Row[Entry]) []listing.Entry {
	out := make([]listing.Entry, len(rows))
	for i, r := range rows {
		out[i] = liveEntry(r)
	}
	return out
}
