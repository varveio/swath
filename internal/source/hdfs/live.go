// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package hdfs

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/varveio/swath/internal/bind"
	"github.com/varveio/swath/internal/counters"
	"github.com/varveio/swath/internal/live"
	"github.com/varveio/swath/internal/schema"
	"github.com/varveio/swath/internal/source"
	"github.com/varveio/swath/internal/source/hdfs/webhdfs"
	"github.com/varveio/swath/internal/source/objhttp"
	"github.com/varveio/swath/internal/source/tree"
	"github.com/varveio/swath/reader"
	"github.com/varveio/swath/reader/listing"
)

// Live is a namespace opened for one-level listings, lookups and walks
// (OpenLive): the built client, with its NameNodes' roles probed. It is a
// live.Store and a live.Lister, safe for concurrent use. Every read goes
// through the listing's own directory reader (folderLister.page) and row
// mapping (entryOf).
//
// A level is the directory read whole, as the walk reads it, and sorted:
// the NameNode's order (signed bytes) is not the key order. Each later
// page of it reads it whole again and goes on after the last key served.
type Live struct {
	client      *webhdfs.Client
	nameservice string
	location    string
	// folderBytes and stagingBytes bound each level and walk (Options).
	folderBytes, stagingBytes int64
}

var (
	_ live.Store  = (*Live)(nil)
	_ live.Lister = (*Live)(nil)
)

// OpenLive builds the client of nameservice's NameNodes as Open does and
// asks them their roles and namespace; it lists nothing. It reads opt as
// Open does, but for Warn and FailExhausted. Its errors match a
// class of package listing.
func OpenLive(ctx context.Context, nameservice string, opt Options) (*Live, error) {
	if err := ValidNameservice(nameservice); err != nil {
		return nil, fmt.Errorf("%w: %w", listing.ErrInvalidRequest, err)
	}
	c, err := connect(opt)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", listing.ErrInvalidRequest, err)
	}
	_, ns, err := probe(ctx, c)
	if err != nil {
		return nil, failure(ctx, err)
	}
	// Page tokens are bound to the namespace, which the block pool names
	// whatever NameNodes reach it.
	var bp string
	if ns != nil {
		bp = ns.BlockPoolID
	}
	return &Live{client: c, nameservice: nameservice, location: SourceKind + "\x00" + nameservice + "\x00" + bp,
		folderBytes: cmp.Or(opt.FolderBytes, DefaultFolderBytes), stagingBytes: opt.StagingBytes}, nil
}

// Location identifies the namespace (live.Store).
func (l *Live) Location() string { return l.location }

// Close releases the client's idle connections (live.Store).
func (l *Live) Close() error {
	l.client.CloseIdleConnections()
	return nil
}

// List serves at most max entries of the directory keyed prefix ("" for
// the root) after the last key token served (live.Store; Live says how).
// Directories are KindDir entries keyed with a "/". A prefix of another
// form is listing.ErrInvalidRequest; one that is not there
// listing.ErrNotFound, a file listing.ErrNotDirectory.
func (l *Live) List(ctx context.Context, prefix []byte, token string, max int) (*live.Level, error) {
	p := string(prefix)
	if err := checkDir(p); err != nil {
		return nil, err
	}
	if token != "" && (!strings.HasPrefix(token, p) || len(token) == len(p)) {
		return nil, fmt.Errorf("%w: its last key is not in the directory", listing.ErrInvalidToken)
	}
	var rows []schema.Row[Entry]
	var staged int64
	for t, more := "", true; more; {
		pg, err := folderLister{client: l.client}.page(ctx, p, t)
		if err != nil {
			return nil, failure(ctx, err)
		}
		for _, part := range [...][]schema.Row[Entry]{pg.Objects, pg.Dirs} {
			for _, r := range part {
				if staged += tree.EntryBytes[Entry]() + int64(len(r.Key)) + entryHeap(&r.Data); staged > l.folderBytes {
					return nil, failure(ctx, &tree.FolderLimitError{Folder: p, Limit: l.folderBytes})
				}
				if r.Key > token {
					rows = append(rows, r)
				}
			}
		}
		t, more = pg.Token, pg.Truncated
	}
	slices.SortFunc(rows, func(a, b schema.Row[Entry]) int { return strings.Compare(a.Key, b.Key) })
	lvl := &live.Level{Objects: entries(rows[:min(len(rows), max)])}
	if len(rows) > max {
		lvl.Truncated, lvl.Next = true, rows[max-1].Key
	}
	return lvl, nil
}

// Lookup says what is at exactly key (live.Store): "a/b" names an entry of
// any kind, "a/b/" a directory only. It reads the path's GETFILESTATUS;
// the NameNode resolves no symbolic link, so for a path at a link it reads
// the link's own GETFILELINKSTATUS, and a path through one is absent, as a
// listing names nothing below a link.
func (l *Live) Lookup(ctx context.Context, key []byte) (listing.LookupResult, error) {
	found, err := l.lookup(ctx, string(key))
	if err != nil {
		return listing.LookupResult{}, err
	}
	r := listing.LookupResult{State: found.State, Reason: found.Reason}
	if found.State == listing.LookupPresent {
		r.Entry = new(liveEntry(found.Row))
	}
	return r, nil
}

// lookup is Lookup's answer as the listing's row.
func (l *Live) lookup(ctx context.Context, key string) (bind.Looked[Entry], error) {
	name, dirOnly := strings.CutSuffix(key, "/")
	if validPath(name) != nil {
		return bind.Looked[Entry]{}, fmt.Errorf("%w: %q is no key below the root", listing.ErrInvalidRequest, key)
	}
	st, err := l.client.Stat(ctx, "/"+name)
	switch {
	case ctx.Err() != nil:
		return bind.Looked[Entry]{}, ctx.Err()
	case errors.Is(err, webhdfs.ErrNotFound), errors.Is(err, webhdfs.ErrUnresolvedLink):
		return bind.Looked[Entry]{State: listing.LookupAbsent}, nil
	case err != nil:
		return bind.Looked[Entry]{State: listing.LookupUnknown, Reason: failure(ctx, err)}, nil
	}
	parent := name[:strings.LastIndexByte(name, '/')+1]
	st.PathSuffix = name[len(parent):]
	row, err := entryOf(parent, &st)
	switch {
	case err != nil:
		return bind.Looked[Entry]{State: listing.LookupUnknown, Reason: failure(ctx, err)}, nil
	case dirOnly && row.Data.Kind != KindDir:
		return bind.Looked[Entry]{State: listing.LookupAbsent}, nil
	}
	return bind.Looked[Entry]{State: listing.LookupPresent, Row: row}, nil
}

// OpenListing opens the lister's listing of the directory keyed prefix
// (live.Lister): Open's directory walk over the store's client, which a
// page whose client retries are exhausted fails. A directory that is not
// there lists nothing; its lookup says so. The saved listing must be one
// of this namespace (sameNamespace), else live.ErrNotAsListed.
func (l *Live) OpenListing(ctx context.Context, prefix string, workers int, as reader.Metadata) (bind.Listing, error) {
	if err := checkDir(prefix); err != nil {
		return nil, err
	}
	probed, ns, err := probe(ctx, l.client)
	if err != nil {
		return nil, failure(ctx, err)
	}
	if err := l.sameNamespace(as, ns); err != nil {
		return nil, err
	}
	workers = cmp.Or(workers, DefaultWorkers())
	o, err := build(l.client, counters.New(reportCounters), l.nameservice, prefix,
		Options{FailExhausted: true, FolderBytes: l.folderBytes, StagingBytes: l.stagingBytes}, probed, ns)
	if err != nil {
		return nil, err
	}
	return bind.Erase(o.Bound(), bind.Typed[Entry]{Entries: entries, Report: o.Report, Workers: workers, Lookup: l.lookup}), nil
}

// sameNamespace refuses, with live.ErrNotAsListed, a saved listing (as)
// that a listing of namespace now (probe; nil when no NameNode said) does
// not restate: one of another schema, nameservice or root, and one that
// records no block pool or another than now's. The block pool names the
// namespace, and so its cluster. A live listing records it in
// hdfs_namespace, an import in its origin.
func (l *Live) sameNamespace(as reader.Metadata, now *source.HDFSNamespace) error {
	refuse := func(format string, args ...any) error {
		return fmt.Errorf("%w: %s", live.ErrNotAsListed, fmt.Sprintf(format, args...))
	}
	scope := ""
	if s := as.Scope; s != nil && s.Kind != nil && *s.Kind == "prefix" && s.Prefix != nil {
		scope = *s.Prefix
	}
	src := as.Source
	if as.SchemaID != reader.HDFSEntriesV1 || src == nil || src.Kind == nil || *src.Kind != SourceKind ||
		src.Container == nil || *src.Container != l.nameservice || src.URI == nil || *src.URI != Root(l.nameservice, scope) {
		return refuse("it is not a listing of %s", Root(l.nameservice, scope))
	}

	var base struct {
		BlockPoolID *string `json:"blockpool_id"`
	}
	if n := as.HDFSNamespace; n != nil {
		base.BlockPoolID = n.BlockPoolID
	} else if as.OriginKind() == reader.OriginHDFSImage && json.Unmarshal(as.Origin, &base) != nil {
		return refuse("its origin is malformed")
	}
	switch {
	case base.BlockPoolID == nil || *base.BlockPoolID == "":
		return refuse("it records no block pool, which names the namespace it read")
	case now == nil:
		return refuse("no NameNode said its block pool")
	case *base.BlockPoolID != now.BlockPoolID:
		return refuse("it read block pool %s; the NameNodes serve %s", *base.BlockPoolID, now.BlockPoolID)
	}
	return nil
}

// checkDir refuses, with listing.ErrInvalidRequest, a prefix that keys
// neither the root ("") nor a directory a URL can name (validPath).
func checkDir(prefix string) error {
	if p, ok := strings.CutSuffix(prefix, "/"); prefix != "" && (!ok || validPath(p) != nil) {
		return fmt.Errorf("%w: %q is not the key of a directory of the namespace, empty or ending in /", listing.ErrInvalidRequest, prefix)
	}
	return nil
}

// failure is a call's error: ctx's own once ctx has ended, else err in
// its class of package listing. A directory past the bounds is one the
// store cannot read whole: listing.ErrUnsupported, not a NameNode that
// failed to answer.
func failure(ctx context.Context, err error) error {
	switch {
	case ctx.Err() != nil:
		return ctx.Err()
	case errors.Is(err, webhdfs.ErrNotFound):
		return fmt.Errorf("%w: %w", listing.ErrNotFound, err)
	case errors.Is(err, listing.ErrNotDirectory):
		return err
	}
	if _, ok := errors.AsType[*tree.FolderLimitError](err); ok {
		return fmt.Errorf("%w: %w", listing.ErrUnsupported, err)
	}
	return objhttp.Classed(err)
}
