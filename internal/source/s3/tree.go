// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package s3

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync/atomic"

	"github.com/varveio/swath/internal/bind"
	"github.com/varveio/swath/internal/counters"
	"github.com/varveio/swath/internal/source"
	"github.com/varveio/swath/internal/source/objhttp"
	"github.com/varveio/swath/internal/source/s3/client"
	"github.com/varveio/swath/internal/source/tree"
)

// Tree lists a bucket folder by folder (--s3-listing tree): the tree core's
// delimited reader (tree.Delimited) over ListObjectsV2 with delimiter '/',
// each folder from its first page by continuation tokens only, never a
// start-after (except past a long key on Backblaze B2, b2ListFolder), read whole, checked and sorted by raw bytes, each common
// prefix a child folder listed by its prefix exactly as returned. It
// relies on no page or seek order, so it serves a store whose listing is
// not in byte order (Cloudflare R2). Rows are the range engine's: schema
// swath/s3-objects/v1, the same mapping (provider.rows) and spill codec.
// A dataset run resumes after its last published key (OpenedTree.Restart).
type Tree struct {
	*tree.Walker[struct{}, struct{}, Object]
	objhttp.Activity
	p      *Provider // connected: the client, options, credentials and region
	d      *tree.Delimited[Object]
	set    *counters.Set
	own    bool
	reason string
}

// The tree listing's counters: the client's (clientCounters, from ID 0),
// then the delimited reader's (tree.DelimitedCounters), then the walk's
// own (cTreePageFloor).
var treeCounters = slices.Concat(clientCounters, tree.DelimitedCounters, []counters.Def{
	{Key: "tree.page_size_floor", Kind: counters.Max, Unit: "entries", Help: "the max-keys each folder's page asked for in place of a smaller --page-size (at max-keys 1 Tigris and MinIO end a delimited listing early, marked final); 0: not engaged"},
})

// cTreePageFloor is tree.page_size_floor's ID.
var cTreePageFloor = counters.ID(len(clientCounters) + len(tree.DelimitedCounters))

var _ source.Provider[tree.FolderRange, Object] = (*Tree)(nil)

// newTree lists p's bucket folder by folder. The scope is p.opt.Prefix,
// whatever it ends in: the walk starts at its deepest folder and keeps
// there only the entries whose raw bytes start with it (tree.Delimited).
func newTree(p *Provider, own bool, reason string) (*Tree, error) {
	if err := treeRefusal(&p.opt, reason); err != nil {
		return nil, err
	}
	t := &Tree{p: p, Activity: p.Activity, own: own, reason: reason, set: counters.New(treeCounters)}
	if size := p.opt.Policy.PageSize; size != 0 && size < treeMinPage {
		t.set.Set(cTreePageFloor, treeMinPage)
	}
	// With Policy.FailExhausted a page whose client retries are exhausted
	// fails the walk, as it fails the range engine, instead of being asked
	// again for as long as the run lives.
	requeue := objhttp.Requeue
	if p.opt.Policy.FailExhausted {
		requeue = nil
	}
	t.d = tree.NewDelimited[Object](folderLister{p, t.set}, tree.DelimitedOptions[Object]{
		Select:        p.opt.Prefix,
		FolderBytes:   p.opt.TreeFolderBytes,
		StagingBytes:  p.opt.TreeStagingBytes,
		Bytes:         objectBytes,
		Requeue:       requeue,
		ExactPrefixes: byteExact(p),
		Counters:      t.set,
		Base:          counters.ID(len(clientCounters)),
	})
	t.Walker = tree.NewWalker[struct{}, struct{}, Object](t.d.Root(), t.d, tree.Options[Object]{Size: func(o *Object) int64 { return o.Size }})
	return t, nil
}

// byteExact reports whether the bucket is on Amazon S3, which matches and
// groups prefixes by their bytes (tree.DelimitedOptions.ExactPrefixes):
// no endpoint (a client swath builds lists AWS), or an AWS one, and the
// store taken as S3. Anything else stays conservative: an S3-compatible
// endpoint, which may normalize names as R2 does; a supplied client that
// names no route; and an R2 endpoint given --s3-compat s3, which keeps the
// protection the endpoint calls for.
func byteExact(p *Provider) bool {
	if s, err := p.opt.store(); err != nil || s != CompatS3 {
		return false
	}
	e := p.opt.Endpoint
	if p.opt.Client != nil {
		if p.route == "" {
			return false
		}
		e = p.route
	}
	if source.CloudflareR2(e) || source.Backblaze(e) {
		return false
	}
	return e == "" || source.AWS(e)
}

// objectBytes is what a row's payload holds beyond the row: its strings.
func objectBytes(o *Object) int64 {
	return int64(len(o.ETag) + len(o.StorageClass) + len(o.OwnerID) + len(o.OwnerDisplayName) + len(o.ChecksumAlgorithm) + len(o.ChecksumType))
}

// folderLister is S3's delimited list call: ListObjectsV2 with delimiter
// '/' and the folder's prefix, continuing from the service's token, never
// from a start-after except past a long key on Backblaze B2
// (b2ListFolder); objects mapped to rows as the range engine maps them.
type folderLister struct {
	p   *Provider
	set *counters.Set // the walk's
}

// treeMinPage is the fewest entries a folder's page asks for
// (tree.page_size_floor). At max-keys 1 Tigris answers a folder with its
// marker alone, and MinIO a top level with one folder and then an empty
// page, each marked final, while entries follow (measured 2026-11-29).
// Both answer max-keys 2 whole. So does Backblaze B2, whose page after a
// folder's marker is empty and final (2026-12-23).
const treeMinPage = 2

func (l folderLister) ListFolder(ctx context.Context, prefix, token string) (*tree.FolderPage[Object], error) {
	opt := &l.p.opt
	size := opt.Policy.PageSize
	if size != 0 {
		size = max(size, treeMinPage)
	}
	in := client.ListInput{Bucket: opt.Bucket, Prefix: prefix, Delimiter: "/",
		ContinuationToken: token, MaxKeys: size, FetchOwner: opt.FetchOwner}
	var out *client.Page
	var err error
	if b2Restarts(l.p.b2, opt.endpoint()) {
		var restarted bool
		if out, restarted, err = b2ListFolder(ctx, l.p.client, in, false); restarted {
			l.set.Inc(counters.ID(cB2LongKeyRestarts))
		}
	} else if out, err = l.p.client.ListObjectsV2(ctx, &in); err == nil && textToken(out) {
		l.p.tokens.repaired.Add(1)
	}
	if err != nil {
		return nil, err
	}
	if opt.NeedSize && slices.ContainsFunc(out.Contents, func(o client.Object) bool { return o.NoSize }) {
		return nil, source.Violation(errors.New("s3: a listed object has no size"))
	}
	return &tree.FolderPage[Object]{Objects: l.p.rows(out), Folders: out.CommonPrefixes, Truncated: out.IsTruncated,
		Token: out.NextContinuationToken, Retained: int64(out.Retained)}, nil
}

// Stats snapshots the counters: the client's and the folder walk's.
func (t *Tree) Stats() Stats {
	t.Activity.Store(t.set, 0)
	if c, ok := t.p.client.(refreshed); ok {
		n, forced := c.CredentialRefreshes()
		t.set.Set(counters.ID(cCredentialRefreshes), n)
		t.set.Set(counters.ID(cCredentialExpired), forced)
	}
	t.set.Set(counters.ID(cTokenCheckRepaired), t.p.tokens.repaired.Load())
	p := t.p
	return Stats{Anonymous: p.anonymous, Credentials: p.creds, Region: p.region, NoVerifySSL: p.opt.Client == nil && p.opt.Trust.NoVerify,
		Listing: "tree", ListingReason: t.reason, R2Endpoint: r2Endpoint(p.opt.endpoint()),
		Counters: t.set.Snapshot(p.opt.Admission.Off(t.own)...)}
}

// OpenedTree is a bucket opened for the folder walk, bound to the S3
// current-objects schema.
type OpenedTree struct {
	objhttp.Activity
	bound bind.Bound[Object]
	t     *Tree
	root  string
	ended atomic.Bool // Ended: the walk reached its end in an earlier attempt
}

var (
	_ Inventory        = (*OpenedTree)(nil)
	_ source.Live      = (*OpenedTree)(nil)
	_ source.Faulted   = (*OpenedTree)(nil)
	_ source.Advancing = (*OpenedTree)(nil)
	_ source.Requested = (*OpenedTree)(nil)
	_ source.Priced    = (*OpenedTree)(nil)
	_ source.Resumable = (*OpenedTree)(nil)
)

// Bound is the provider bound to its row schema.
func (o *OpenedTree) Bound() bind.Bound[Object] { return o.bound }

// Options is what the listing opened with.
func (o *OpenedTree) Options() Options { return o.t.p.opt }

// Listed is the rows emitted so far.
func (o *OpenedTree) Listed() int64 { return o.t.Walker.Stats().Files }

// Frontier is the walk's progress for the watchdog (source.Advancing):
// pages that held an entry or ended a folder; an empty continuing page
// only within a bounded run of them.
func (o *OpenedTree) Frontier() (advanced, emptyChained int64) { return o.t.d.Frontier() }

// Locator records the root as given.
func (o *OpenedTree) Locator() source.Locator {
	return source.Locator{Kind: "s3", Root: o.root, Container: o.t.p.opt.Bucket}
}

// Tariff is the range listing's (Opened.Tariff).
func (o *OpenedTree) Tariff() (float64, string) { return o.opened().Tariff() }

func (o *OpenedTree) opened() *Opened[Object] { return &Opened[Object]{p: o.t.p, root: o.root} }

// Identity is the range listing's fields and listing tree: a journal of one
// listing never resumes as the other.
func (o *OpenedTree) Identity() source.Identity {
	id := o.opened().Identity()
	id.Fields = append(id.Fields, source.IdentityField{Name: identityListing, Value: string(ListingTree)})
	return id
}

// identityListing names the identity field only the folder walk records.
const identityListing = "listing"

// RecordedTree reports whether fields, a journal's record of an S3 run's
// identity, are the folder walk's: a resume whose recorded command names
// no listing then walks folders, as the run did.
func RecordedTree(fields []source.IdentityField) bool {
	return slices.ContainsFunc(fields, func(f source.IdentityField) bool {
		return f.Name == identityListing && f.Value == string(ListingTree)
	})
}

// Capabilities: a folder is read whole by continuation tokens and sorted
// here. A dataset run resumes (Restart), except through a supplied client
// that does not name its route (Routed), as the range listing declines
// (Opened.Capabilities); --max-keys, its other exception, the folder walk
// refuses (treeRefusal).
func (o *OpenedTree) Capabilities() source.Capabilities {
	p := o.t.p
	return source.Capabilities{Resume: p.opt.Client == nil || p.route != "", Seek: source.SeekTokenOnly, Order: source.OrderNone}
}

// Restart continues after the last published key (source.Resumable): the
// walk starts at its root again and reads whole the folders on the path
// to after, dropping what sorts at or before it. Of the folders wholly
// before it, it lists only those whose name may have another Unicode
// spelling, with their subtrees, to check them and emit nothing
// (tree.Delimited.Restart). No start-after is sent: the store's order is
// relied on no more than on a first run.
func (o *OpenedTree) Restart(after string) error { return o.t.d.Restart(after) }

// Ended tells the walk that an earlier attempt of the run reached the end
// of the scope and saved its last part (registry.Env.Empty): this attempt
// lists nothing, and its coverage is that attempt's, complete.
func (o *OpenedTree) Ended() { o.ended.Store(true) }

// Report is the walk's statistics: its objects, bytes, folders and
// pages, the client's requests and retries. Its coverage is complete only
// when every folder the walk handed out was read whole: the start folder
// and each child spliced in (tree.Stats.Folders). A run that stopped
// (an error, a cancellation) leaves some unread, and says so. A resume
// with nothing left to list (Ended) reads no folder and is complete.
func (o *OpenedTree) Report() source.Report {
	st := o.t.Stats()
	w := o.t.Walker.Stats()
	v := st.Counters.Value
	complete := o.ended.Load() || v("tree.folders_completed") == 1+w.Folders
	stop := source.StopEndOfScope
	if !complete {
		stop = ""
	}
	r := source.Report{Name: "s3", Stats: &st,
		Brief: fmt.Sprintf("listing=tree objects=%d bytes=%d folders=%d pages=%d requests=%d retries=%d max_folder_entries=%d peak_staged_bytes=%d",
			w.Files, w.Bytes, v("tree.folders_completed"), v("tree.pages"), v("attempts"), v("retries"), v("tree.max_folder_entries"), v("tree.peak_staged_bytes")),
		Coverage: source.Coverage{Target: o.opened().target(), Prefix: o.t.p.opt.Prefix, Complete: complete, StopReason: stop},
	}
	r.Collected = source.Collected(o.t.p.opt.columns()...)
	return r
}

// openTree opens p's bucket for the folder walk.
func openTree(p *Provider, own bool, reason, root string) (*OpenedTree, error) {
	t, err := newTree(p, own, reason)
	if err != nil {
		return nil, err
	}
	b, err := bind.Provider[tree.FolderRange, Object](t, &Schema)
	if err != nil {
		return nil, err
	}
	return &OpenedTree{Activity: t.Activity, t: t, bound: b, root: root}, nil
}
