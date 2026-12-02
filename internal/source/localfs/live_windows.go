// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package localfs

import (
	"context"
	"crypto/rand"
	"fmt"
	"os"
	"slices"
	"strings"
	"time"

	"golang.org/x/sys/windows"

	"github.com/varveio/swath/internal/bind"
	"github.com/varveio/swath/internal/live"
	"github.com/varveio/swath/internal/order"
	"github.com/varveio/swath/internal/source"
	"github.com/varveio/swath/objfile"
	"github.com/varveio/swath/reader/listing"
)

type Live struct {
	o        *Opened
	location string
}

var _ live.Store = (*Live)(nil)

var liveRootInfo = heldRootInfo

// OpenLive uses the caller's open directory for pages, lookups and walks.
// The caller retains ownership and keeps the handle open until Close.
func OpenLive(root *os.File) (live.Store, error) {
	o, err := OpenDir(root, "", Options{Fields: Links})
	if err != nil {
		return nil, err
	}
	info, err := liveRootInfo(root)
	if err != nil {
		return nil, err
	}
	id := uint64(info.FileIndexHigh)<<32 | uint64(info.FileIndexLow)
	location := fmt.Sprintf("local\x00%d\x00%d", info.VolumeSerialNumber, id)
	if id == 0 {
		// A filesystem without a file index cannot identify this root across opens.
		location = "local\x00open\x00" + rand.Text()
	}
	return &Live{o: o, location: location}, nil
}

func (l *Live) Location() string { return l.location }

func (l *Live) Close() error { return nil }

func (l *Live) Lookup(ctx context.Context, key []byte) (out listing.LookupResult, err error) {
	end := observe(ctx, objfile.MetadataRequest, string(key))
	defer func() {
		if err != nil {
			end(err)
		} else {
			end(out.Reason)
		}
	}()
	r, err := l.o.p.lookupHeld(ctx, string(key), true)
	if err != nil {
		if ctx.Err() != nil {
			return out, ctx.Err()
		}
		return out, fmt.Errorf("%w: %w", listing.ErrInvalidRequest, err)
	}
	out.State, out.Reason = r.State, r.Err
	if r.State == listing.LookupPresent {
		e := entryOf(r.Row.Key, &r.Row.Data)
		out.Entry = &e
	}
	return out, nil
}

// List reads a directory from a private enumeration cursor and keeps only
// candidates for this page. The token is the last byte-ordered key read.
func (l *Live) List(ctx context.Context, prefix []byte, token string, limit int) (_ *live.Level, err error) {
	end := observe(ctx, objfile.ListRequest, string(prefix))
	defer func() { end(err) }()
	key := string(prefix)
	if token != "" && !strings.HasPrefix(token, key) {
		return nil, listing.ErrInvalidToken
	}
	f, info, err := l.o.p.openHeldLevel(ctx, key)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	lvl := &live.Level{}
	if token == "" && key != "" {
		var self Entry
		if err := heldEntryInfo(windows.Handle(f.Fd()), info, &self, true); err != nil {
			return nil, heldLevelError(err)
		}
		lvl.Objects = append(lvl.Objects, entryOf(key, &self))
	}
	type candidate struct {
		key    string
		kind   Kind
		listed winEntry
	}
	kids := make([]candidate, 0)
	trim := func() {
		slices.SortFunc(kids, func(a, b candidate) int { return strings.Compare(a.key, b.key) })
		kids = slices.CompactFunc(kids, func(a, b candidate) bool { return a.key == b.key })
		if len(kids) > limit {
			kids = kids[:limit+1]
		}
	}
	bound := ""
	err = readWindowsDir(f, func(e *winEntry) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		// A directory by the rule its entry's handle reads it by
		// (heldChildEntry): a reparse point of a tag that is no name
		// surrogate is one, a junction or a symbolic link is not.
		var listed Entry
		fromFileInfo(&listed, e)
		heldReparseKind(&e.info, &listed)
		dir := listed.Kind == KindDir
		child := key + e.Name()
		if dir {
			child += "/"
		}
		if child <= token || bound != "" && child >= bound {
			return nil
		}
		kids = append(kids, candidate{key: child, kind: listed.Kind, listed: *e})
		if len(kids)-limit > limit {
			trim()
			if len(kids) > limit {
				bound = kids[limit].key
			}
		}
		return nil
	})
	if err != nil {
		return nil, heldLevelError(err)
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	trim()
	if len(kids) > limit {
		kids = kids[:limit]
		lvl.Truncated, lvl.Next = true, kids[len(kids)-1].key
	}
	parent := windows.Handle(f.Fd())
	for _, child := range kids {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		entry, err := l.o.p.heldLiveChild(parent, &child.listed, child.kind)
		switch {
		case heldMissing(err), err == errHandleChanged:
			continue
		case err != nil && child.kind == KindDir:
			entry = Entry{Kind: KindDir}
		case err != nil:
			entry = Entry{Kind: KindUnknown}
		}
		lvl.Objects = append(lvl.Objects, entryOf(child.key, &entry))
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return lvl, nil
}

func (l *Live) Walk(ctx context.Context, w live.Walk, sink live.Sink) error {
	prefix := string(w.Prefix)
	f, info, err := l.o.p.openHeldLevel(ctx, prefix)
	if err != nil {
		return err
	}
	defer f.Close()
	if prefix != "" {
		var self Entry
		if err := heldEntryInfo(windows.Handle(f.Fd()), info, &self, true); err != nil {
			return heldLevelError(err)
		}
		if err := sink.Entries(ctx, []listing.Entry{entryOf(prefix, &self)}); err != nil {
			return err
		}
	}
	p, err := newHeldProvider(f, "", l.o.p.opt)
	if err != nil {
		return fmt.Errorf("%w: %w", listing.ErrUnavailable, err)
	}
	// Keep the walk anchored to the same directory as its scope row.
	p.base, p.unsorted = prefix, true
	b, err := bind.Provider[Range, Entry](heldLiveWalk{p}, &Schema)
	if err != nil {
		return err
	}
	workers := w.Workers
	if workers == 0 {
		workers = DefaultWorkers()
	}
	return live.Count(ctx, b, order.Options{Workers: workers, Unordered: true}, walkEntries, sink)
}

// heldLiveWalk requires verified handle facts for each row. The dataset
// links tier can retain enumeration metadata if the entry cannot be opened.
type heldLiveWalk struct{ *Provider }

func (w heldLiveWalk) Expand(ctx context.Context, r Range, e source.Emitter[Range, Entry]) error {
	defer w.release(r)
	var st Stats
	st.unreadTo, _ = e.(source.Unreader)
	if err := ctx.Err(); err != nil {
		return err
	}
	if t, ok := e.(source.Subtreer); ok {
		t.Subtree(r.prefix)
	}
	err := w.expandHeld(ctx, r, e, &st, true)
	w.mu.Lock()
	w.stats.add(&st)
	w.mu.Unlock()
	return err
}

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

func readRootFacts(fd uintptr) RootFacts {
	h := windows.Handle(fd)
	var facts RootFacts
	var info windows.ByHandleFileInformation
	if err := windows.GetFileInformationByHandle(h, &info); err == nil {
		device := uint64(info.VolumeSerialNumber)
		facts.Device = &device
	}
	if bytes, ok := heldAllocation(h); ok {
		facts.AllocatedBytes = &bytes
	}
	return facts
}
