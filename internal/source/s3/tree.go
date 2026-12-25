// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package s3

import (
	"context"
	"errors"
	"fmt"
	"slices"

	"github.com/varveio/swath/internal/counters"
	"github.com/varveio/swath/internal/source"
	"github.com/varveio/swath/internal/source/objhttp"
	"github.com/varveio/swath/internal/source/s3/client"
	"github.com/varveio/swath/internal/source/tree"
)

// OpenedTree is a bucket opened for the folder walk (--s3-listing tree),
// bound to the S3 current-objects schema: the tree core's delimited reader
// (tree.Delimited) over ListObjectsV2 with delimiter '/', each folder from
// its first page by continuation tokens only, never a start-after (except
// past a long key on Backblaze B2, b2List), read whole, checked and sorted
// by raw bytes, each common prefix a child folder listed by its prefix
// exactly as returned. It relies on no page or seek order, so it serves a
// store whose listing is not in byte order (Cloudflare R2). Rows are the
// range engine's: schema swath/s3-objects/v1, the same mapping
// (provider.rows) and spill codec. A dataset run resumes after its last
// published key (Restart).
type OpenedTree struct {
	objhttp.Activity
	*tree.DelimitedView[Object]
	p      *Provider // connected: the client, options, credentials and region
	set    *counters.Set
	own    bool
	reason string
	root   string
}

// The tree listing's counters: the client's (clientCounters, from ID 0),
// then the delimited reader's (tree.DelimitedCounters), then the walk's
// own (cTreePageFloor).
var treeCounters = slices.Concat(clientCounters, tree.DelimitedCounters, []counters.Def{
	{Key: "tree.page_size_floor", Kind: counters.Max, Unit: "entries", Help: "the max-keys each folder's page asked for in place of a smaller --page-size (at max-keys 1 Tigris and MinIO end a delimited listing early, marked final); 0: not engaged"},
})

// cTreePageFloor is tree.page_size_floor's ID.
var cTreePageFloor = counters.ID(len(clientCounters) + len(tree.DelimitedCounters))

var (
	_ Inventory        = (*OpenedTree)(nil)
	_ source.Live      = (*OpenedTree)(nil)
	_ source.Faulted   = (*OpenedTree)(nil)
	_ source.Advancing = (*OpenedTree)(nil)
	_ source.Requested = (*OpenedTree)(nil)
	_ source.Priced    = (*OpenedTree)(nil)
	_ source.Resumable = (*OpenedTree)(nil)
)

// openTree opens p's bucket for the folder walk. The scope is p.opt.Prefix,
// whatever it ends in: the walk starts at its deepest folder and keeps
// there only the entries whose raw bytes start with it (tree.Delimited).
func openTree(p *Provider, own bool, reason, root string) (*OpenedTree, error) {
	if err := treeRefusal(&p.opt, reason); err != nil {
		return nil, err
	}
	set := counters.New(treeCounters)
	if size := p.opt.Policy.PageSize; size != 0 && size < treeMinPage {
		set.Set(cTreePageFloor, treeMinPage)
	}
	// With Policy.FailExhausted a page whose client retries are exhausted
	// fails the walk, as it fails the range engine, instead of being asked
	// again for as long as the run lives.
	requeue := objhttp.RequeuePage
	if p.opt.Policy.FailExhausted {
		requeue = nil
	}
	view, err := tree.NewDelimitedView(folderLister{p, set}, tree.DelimitedOptions[Object]{
		Select:        p.opt.Prefix,
		FolderBytes:   p.opt.TreeFolderBytes,
		StagingBytes:  p.opt.TreeStagingBytes,
		Bytes:         objectBytes,
		Requeue:       requeue,
		ExactPrefixes: byteExact(p),
		Counters:      set,
		Base:          counters.ID(len(clientCounters)),
	}, func(o *Object) int64 { return o.Size }, &Schema)
	if err != nil {
		return nil, err
	}
	return &OpenedTree{Activity: p.Activity, DelimitedView: view, p: p, set: set, own: own, reason: reason, root: root}, nil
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
// (b2List); objects mapped to rows as the range engine maps them.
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
		if out, restarted, err = b2List(ctx, l.p.client, in); restarted {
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

// stats snapshots the counters: the client's and the folder walk's.
func (o *OpenedTree) stats() Stats {
	o.Activity.Store(o.set, 0)
	if c, ok := o.p.client.(refreshed); ok {
		n, forced := c.CredentialRefreshes()
		o.set.Set(counters.ID(cCredentialRefreshes), n)
		o.set.Set(counters.ID(cCredentialExpired), forced)
	}
	o.set.Set(counters.ID(cTokenCheckRepaired), o.p.tokens.repaired.Load())
	p := o.p
	return Stats{Anonymous: p.anonymous, Credentials: p.creds, Region: p.region, NoVerifySSL: p.opt.Client == nil && p.opt.Trust.NoVerify,
		Listing: "tree", ListingReason: o.reason, R2Endpoint: r2Endpoint(p.opt.endpoint()),
		Counters: o.set.Snapshot(p.opt.Admission.Off(o.own)...)}
}

// Options is what the listing opened with.
func (o *OpenedTree) Options() Options { return o.p.opt }

// Locator records the root as given.
func (o *OpenedTree) Locator() source.Locator {
	return source.Locator{Kind: "s3", Root: o.root, Container: o.p.opt.Bucket}
}

// Tariff is the range listing's (Opened.Tariff).
func (o *OpenedTree) Tariff() (float64, string) { return o.opened().Tariff() }

func (o *OpenedTree) opened() *Opened[Object] { return &Opened[Object]{p: o.p, root: o.root} }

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
	p := o.p
	return source.Capabilities{Resume: p.opt.Client == nil || p.route != "", Seek: source.SeekTokenOnly, Order: source.OrderNone}
}

// Report is the walk's statistics: its objects, bytes, folders and
// pages, the client's requests and retries.
func (o *OpenedTree) Report() source.Report {
	st := o.stats()
	w := o.Walker.Stats()
	v := st.Counters.Value
	r := source.Report{Name: "s3", Stats: &st,
		Brief: fmt.Sprintf("listing=tree objects=%d bytes=%d folders=%d pages=%d requests=%d retries=%d max_folder_entries=%d peak_staged_bytes=%d",
			w.Files, w.Bytes, v("tree.folders_completed"), v("tree.pages"), v("attempts"), v("retries"), v("tree.max_folder_entries"), v("tree.peak_staged_bytes")),
		Coverage: o.Coverage(o.opened().target(), w, v("tree.folders_completed"), 0, 0),
	}
	r.Collected = source.Collected(o.p.opt.columns()...)
	return r
}
