// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package azblob

import (
	"context"
	"fmt"
	"strings"

	"github.com/varveio/swath/internal/bind"
	"github.com/varveio/swath/internal/live"
	"github.com/varveio/swath/internal/order"
	"github.com/varveio/swath/internal/source/keyrange"
	"github.com/varveio/swath/internal/source/objhttp"
	"github.com/varveio/swath/reader/listing"
)

// walkWorkers is a walk's workers when the caller sets none: the
// command's default for an object store (--workers).
const walkWorkers = 64

// Walk lists w.Prefix for one walk (live.Store): a listing of its own
// over the source's client, admitted as Open admits one (admitted), so
// each walk asks the account's namespace first and lists it as the
// command does. Where the source was opened with Options.RefuseHNS, a
// hierarchical namespace, or one that cannot be read, is
// listing.ErrUnsupported in v0.5.0-rc.1's words before any listing
// request. A flat namespace is listed by key ranges, through the
// provider's adapter, which serves each range in byte order; one worker
// lists one continuation chain (Sequential). A hierarchical one is listed
// directory by directory (walkTree). Either way each range's keys are
// checked strictly ascending and apart from every other range's
// (live.Count). Its errors are classed as the source's other calls' are.
// A page or an admission call whose client retries are exhausted fails
// the walk (FailExhausted): ErrUnavailable, not asked again for as long
// as ctx lives, unless w.RequeueExhausted asks it again until ctx ends.
func (l *Live) Walk(ctx context.Context, w live.Walk, sink live.Sink) error {
	workers := w.Workers
	if workers == 0 {
		workers = walkWorkers
	}

	p, own, hns, err := admitted(ctx, Options{Account: l.account, Container: l.container, Prefix: string(w.Prefix), Workers: workers, Client: l.client,
		RefuseHNS: l.refuseHNS, Flat: l.assumeFlat, Policy: keyrange.Policy{FailExhausted: !w.RequeueExhausted}})
	if err != nil {
		return objhttp.CallError(ctx, err)
	}
	if w.Namespace != nil {
		w.Namespace(p.established)
	}
	if hns {
		return walkTree(ctx, p, own, sink)
	}
	p.opt.Sequential = workers == 1
	if err := p.flat(own); err != nil {
		return objhttp.CallError(ctx, err)
	}
	b, err := bind.Provider[Range, Object](p, &Schema)
	if err != nil {
		return err
	}

	if err := live.Count(ctx, b, order.Options{Workers: workers}, entries, sink); err != nil {
		return objhttp.CallError(ctx, err)
	}
	return nil
}

// walkTree walks p's hierarchical namespace below p's prefix, "" or a
// directory's key: any other prefix is listing.ErrInvalidRequest, never
// matched within a name. A directory's walk hands on its own row first,
// read as a refresh reads it (OpenedTree.Lookup), and walks nothing when
// no directory has that name; the container's has no row. Its subtree is
// then listed as Open's tree listing lists it, each directory's entries
// in byte order and its subdirectories handed to other workers, with
// p's workers: one lists one directory, or one segment of a directory,
// at a time, but no single continuation chain, as a directory's subtree
// is listed apart from it.
func walkTree(ctx context.Context, p *Provider, own bool, sink live.Sink) error {
	prefix := p.opt.Prefix
	if prefix != "" && (!strings.HasSuffix(prefix, "/") || strings.Contains("/"+prefix, "//")) {
		return fmt.Errorf("%w: Azure Blob account %s has a hierarchical namespace, walked one directory at a time: "+
			"the prefix %q must be \"\" or a directory's key, its names joined by '/' and ending in '/'", listing.ErrInvalidRequest, p.opt.Account, prefix)
	}
	o, err := openTree(p, own, "")
	if err != nil {
		return objhttp.CallError(ctx, err)
	}

	if prefix != "" {
		self, err := o.Lookup(ctx, strings.TrimSuffix(prefix, "/"))
		switch {
		case err != nil:
			return objhttp.CallError(ctx, err)
		case self.State == listing.LookupUnknown:
			return objhttp.CallError(ctx, self.Reason)
		case self.State == listing.LookupAbsent:
			return nil
		}
		if err := sink.Entries(ctx, entries([]Row{self.Row})); err != nil {
			return err
		}
	}
	if err := live.Count(ctx, o.Bound(), order.Options{Workers: p.opt.Workers}, entries, sink); err != nil {
		return objhttp.CallError(ctx, err)
	}
	return nil
}

// entries are a range's rows as the contract's entries: an object each,
// its key copied; a hierarchical namespace's directory is the object of
// its row, keyed with its trailing '/', as an inventory of it reads.
func entries(rows []Row) []listing.Entry {
	return live.Objects(rows, func(o *Object) (size, micros int64, class string) { return o.Size, o.Mtime, o.AccessTier })
}
