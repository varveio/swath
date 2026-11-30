// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

// Package s3 is the S3 listing provider. ListObjectsV2 returns keys in UTF-8
// binary (unsigned byte) order, so every page can be emitted as it arrives.
//
// By default ranges are key intervals (lo, hi] listed in parallel: the root
// is (⊥, ⊤] or, with Seed, delimiter listings of folders that tile the scope.
// A range whose owner sees idle workers splits itself at a page boundary into
// (cursor, pivot] and (pivot, hi] (see keyrange.Engine). With Sequential the
// whole scope is one continuation-token chain: the reference oracle.
//
// A store that does not list in byte order (Cloudflare R2) is listed folder
// by folder instead (Tree, Options.Listing): each folder read whole by
// continuation tokens and sorted, on the tree core's delimited reader.
package s3

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/varveio/swath/internal/counters"
	"github.com/varveio/swath/internal/source"
	"github.com/varveio/swath/internal/source/keyrange"
	"github.com/varveio/swath/internal/source/objhttp"
	"github.com/varveio/swath/internal/source/s3/client"
)

// API is the one S3 call the provider makes. *client.Client implements
// it; tests substitute fakes and the AWS SDK's stock client (the oracle).
type API interface {
	ListObjectsV2(ctx context.Context, in *client.ListInput) (*client.Page, error)
}

// Routed is implemented by a supplied client (Options.Client) that names
// where a bucket's requests go: its resume identity, in place of the
// endpoint inputs the built client is identified by. A supplied client that
// does not is listed, but the run declines resume: nothing would tell where
// it lists from another's.
type Routed interface{ Route(bucket string) string }

// Options configure a Provider.
type Options struct {
	Bucket    string
	Prefix    string
	Endpoint  string // custom endpoint URL (S3-compatible stores, tests)
	Compat    Compat // which store's differences to allow for (b2.go); "" is CompatAuto
	Region    string // else AWS_REGION, AWS_DEFAULT_REGION, the profile's, us-east-1
	PathStyle bool
	FIPS      bool   // FIPS endpoint
	DualStack bool   // dual-stack (IPv6) endpoint
	Profile   string // shared-file profile
	Anonymous bool   // never sign, whatever the environment holds
	// CredentialsFile replaces the shared credentials file
	// (client.Config.CredentialsFile).
	CredentialsFile string
	// BearerCommand, if set, is a shell command printing a bearer token,
	// sent instead of a SigV4 signature (client.BearerToken), fetched again
	// every BearerRefresh (0: 45 minutes). Never recorded.
	BearerCommand string
	BearerRefresh time.Duration
	// RequestPayer accepts the request charges of a requester-pays bucket.
	RequestPayer bool
	Timeout      time.Duration          // per request; default 30 s
	Trust        source.Trust           // how the service's certificate is verified (client.Config.Trust)
	Warn         func(code, msg string) // one-time warnings for the user (registry.Request.Warn); may be nil
	FetchOwner   bool
	// AllVersions lists every version and delete marker
	// (ListObjectVersions, NewVersions) instead of the current objects.
	AllVersions bool
	// NeedSize refuses an object listed without a size as a protocol
	// violation (a library walk's); otherwise its size is taken as 0.
	NeedSize bool
	Workers  int // parallel: the order stage's worker count (split demand)
	// Listing is how the bucket is listed (--s3-listing): the range engine,
	// or a folder walk (Tree), which the default chooses for a
	// Cloudflare R2 endpoint (r2Endpoint).
	Listing Listing // "" is ListingAuto
	// RangeOnR2 lets a Cloudflare R2 bucket be listed by key ranges, with
	// a warning, for an experiment (swath diag): when Listing asks for
	// ListingRange, or is ListingAuto with Compat naming another store
	// (CompatS3, CompatB2) on an R2 host. Without it both are refused,
	// since key ranges can miss keys there without an error.
	RangeOnR2 bool
	// TreeFolderBytes and TreeStagingBytes bound what the folder walk
	// holds while it reads folders whole: one folder, and every folder
	// being read at once (0: tree.DefaultFolderBytes,
	// tree.DefaultStagingBytes).
	TreeFolderBytes, TreeStagingBytes int64
	Client                            API // optional; built from the options above when nil
	// Policy is the range engine's (the shared engine flags).
	keyrange.Policy
	// Admission is the built-in client's (the shared engine flags); a
	// supplied Client has its own.
	Admission objhttp.Admission
}

// ParseURL splits s3://bucket/prefix.
func ParseURL(u string) (bucket, prefix string, err error) {
	rest, ok := strings.CutPrefix(u, "s3://")
	if !ok || rest == "" {
		return "", "", fmt.Errorf("not an s3://bucket[/prefix] URL: %q", source.RedactRoot(u))
	}
	bucket, prefix, _ = strings.Cut(rest, "/")
	if bucket == "" {
		return "", "", fmt.Errorf("no bucket in %q", source.RedactRoot(u))
	}
	return bucket, prefix, nil
}

// Stats is what a listing did: the counter snapshot (Counters, the one
// representation of every count, with the run's feature states) and the
// few values that are not counts.
type Stats struct {
	Anonymous   bool   `json:"anonymous"`
	Credentials string `json:"credentials,omitempty"` // where they came from
	Region      string `json:"region,omitempty"`
	NoVerifySSL bool   `json:"no_verify_ssl,omitempty"` // --no-verify-ssl: certificates were not verified
	// Listing is how the bucket was listed: "range" (the range engine)
	// or "tree" (the folder walk), and ListingReason why (reason*).
	Listing       string `json:"listing"`
	ListingReason string `json:"listing_reason"`
	// R2Endpoint: the endpoint is Cloudflare R2's (r2Endpoint).
	R2Endpoint bool `json:"r2_endpoint,omitempty"`
	// MeanActive is the time-weighted mean of ranges in Expand.
	MeanActive float64           `json:"mean_active"`
	Counters   counters.Snapshot `json:"counters"`
}

// Provider lists one bucket (or prefix) on the range engine. It implements
// source.Provider[Range, Object].
type Provider = provider[Object]

// VersionsProvider is the versions listing (Options.AllVersions):
// ListObjectVersions, rows of schema swath/s3-versions/v1.
type VersionsProvider = provider[Version]

// provider is an S3 listing with payload P: the client and the range
// engine over one of its list calls.
type provider[P any] struct {
	*keyrange.Engine[P]
	objhttp.Activity // the client's, observed once it is chosen
	opt              Options
	client           API
	anonymous        bool
	creds            string
	region           string // the resolved signing region ("" with a supplied Client)
	route            string // a supplied Routed client's Route ("" otherwise)
	reason           string // why the listing is the range engine (reason*)
	b2               bool   // the endpoint is Backblaze B2's (b2.go)
	tokens           tokenCheck
}

// Range is the engine's unit of listing work.
type Range = keyrange.Range

var (
	_ source.Provider[Range, Object]  = (*Provider)(nil)
	_ source.Provider[Range, Version] = (*VersionsProvider)(nil)
)

// VersionsAPI is the client of a versions listing.
type VersionsAPI interface {
	ListObjectVersions(ctx context.Context, in *client.VersionsInput) (*client.VersionPage, error)
}

// New builds the client (see package client for credentials and retries)
// unless Options.Client supplies one, and lists the current objects.
func New(ctx context.Context, opt Options) (*Provider, error) {
	if opt.AllVersions {
		return nil, errors.New("s3: Options.AllVersions lists versions: use NewVersions")
	}
	tree, reason, err := opt.listing()
	if err != nil {
		return nil, err
	}
	if tree {
		return nil, errTreeOpen
	}
	p, own, err := connect[Object](ctx, opt)
	if err != nil {
		return nil, err
	}
	e, err := keyrange.New(p.engineOptions(own), keyrange.Description[Object]{
		Target:      "s3://" + opt.Bucket + "/" + opt.Prefix,
		Listing:     keyrange.Listing,
		AcceptBound: acceptBound(p.b2),
		Requeue:     objhttp.Requeue,
		InvalidPage: objhttp.ErrInvalidPage,
		Size:        func(o *Object) int64 { return o.Size },
		Counters:    rangeCounters,
		Unbounded:   true,
		Modified:    func(o *Object) int64 { return o.Mtime },
	}, p.fetch)
	if err != nil {
		return nil, err
	}
	p.Engine, p.reason = e, reason
	return p, nil
}

// NewVersions is New for a versions listing (ListObjectVersions): every
// version and delete marker, a key's entries consecutive, newest first.
// The client must implement VersionsAPI.
func NewVersions(ctx context.Context, opt Options) (*VersionsProvider, error) {
	opt.AllVersions = true
	tree, reason, err := opt.listing()
	if err != nil {
		return nil, err
	}
	if tree {
		return nil, treeRefusal(&opt, reason)
	}
	p, own, err := connect[Version](ctx, opt)
	if err != nil {
		return nil, err
	}
	api, ok := p.client.(VersionsAPI)
	if !ok {
		return nil, fmt.Errorf("s3: the client (%T) cannot list versions", p.client)
	}
	e, err := keyrange.New(p.engineOptions(own), keyrange.Description[Version]{
		Target:      "s3://" + opt.Bucket + "/" + opt.Prefix,
		Listing:     keyrange.Listing,
		AcceptBound: acceptBound(p.b2),
		Requeue:     objhttp.Requeue,
		InvalidPage: objhttp.ErrInvalidPage,
		Groups:      VersionsSchema.Groups,
		Detach:      VersionsSchema.Detach,
		// A chain that starts after a key sends it as key-marker alone. S3
		// then lists only the keys after it; Ceph RGW (19.2.0, measured
		// 2026-11-29) also lists the key's own versions. Declared inclusive,
		// the engine drops them, the key's whole group across pages
		// (bound_drops). That is always safe: by the engine's contract the
		// rows of After are never its range's, whether After is a key a page
		// returned or a bound it chose (a split's or a resume's); they were
		// listed already or belong to the range below. On S3 nothing is
		// dropped.
		StartInclusive: true,
		// S3 lists a key's entries newest first, so only the first can be
		// the latest. Not LastModified order: a multipart upload's
		// LastModified is its initiation, so a newer version may carry an
		// older time.
		GroupHead: func(v *Version) bool { return v.IsLatest },
		// A version id is unique within its key ("null" for the one written
		// before versioning, delete markers included): the end check finds
		// the chain's last version of a key by it.
		GroupID:   func(v *Version) string { return v.VersionID },
		Size:      func(v *Version) int64 { return v.Size },
		Counters:  versionsCounters,
		Unbounded: true,
		Modified:  func(v *Version) int64 { return v.Mtime },
	}, func(ctx context.Context, q *keyrange.Query) (*keyrange.Page[Version], error) {
		return p.fetchVersions(ctx, api, q)
	})
	if err != nil {
		return nil, err
	}
	p.Engine, p.reason = e, reason
	return p, nil
}

// connect builds the client unless Options.Client supplies one (own).
func connect[P any](ctx context.Context, opt Options) (*provider[P], bool, error) {
	if opt.Bucket == "" {
		return nil, false, errors.New("no bucket")
	}
	if strings.HasSuffix(opt.Bucket, "--x-s3") {
		// Refused before any request, as Java: a directory bucket lists in
		// no lexicographic order, which the range engine relies on.
		return nil, false, source.Unsupported(fmt.Errorf("S3 directory bucket %q (Express One Zone) is not supported: swath requires the "+
			"lexicographic listing order of a general-purpose S3 bucket; use a general-purpose bucket", opt.Bucket))
	}
	b2, err := opt.b2()
	if err != nil {
		return nil, false, err
	}
	p := &provider[P]{opt: opt, client: opt.Client, b2: b2}
	own := p.client == nil
	if own {
		lim, rate := opt.Admission.New(opt.Workers)
		cc := client.Config{Retry: objhttp.Retry{Limiter: lim, Rate: rate},
			Region: opt.Region, Endpoint: opt.Endpoint, PathStyle: opt.PathStyle, FIPS: opt.FIPS, DualStack: opt.DualStack,
			Profile: opt.Profile, CredentialsFile: opt.CredentialsFile, Anonymous: opt.Anonymous, RequestTimeout: opt.Timeout, RequestPayer: opt.RequestPayer,
			Trust: opt.Trust,
		}
		if opt.BearerCommand != "" {
			cc.Bearer = client.NewBearerToken(opt.BearerCommand, opt.BearerRefresh)
		}
		c, err := client.New(ctx, cc)
		if err != nil {
			return nil, false, fmt.Errorf("S3 client: %w", err)
		}
		if n := c.Note(); n != "" && opt.Warn != nil {
			opt.Warn(source.WarnAnonymous, n)
		}
		if opt.Trust.NoVerify && opt.Warn != nil {
			opt.Warn(source.WarnTLSUnverified, source.NoVerifyWarning)
		}
		p.client, p.region = c, c.Region()
		p.creds, p.anonymous = c.Credentials()
	} else if r, ok := p.client.(Routed); ok {
		p.route = r.Route(opt.Bucket)
	}
	p.Activity = objhttp.Observe(p.client)
	return p, own, nil
}

// engineOptions is the range engine's options for p.
func (p *provider[P]) engineOptions(own bool) keyrange.Options {
	opt := p.opt
	eo := opt.Policy.Options()
	eo.Prefix, eo.Workers = opt.Prefix, opt.Workers
	eo.ClientOff = opt.Admission.Off(own)
	return eo
}

// AcceptBound is S3's bound policy: the pivot alphabet, and '%' where a
// real key holds it (keyrange.SafeKey). S3 refuses control characters in
// start-after, so a key holding one is never sent as a start bound. '%' is
// out of the pivot alphabet for an SDK that decodes a verbatim-echo
// endpoint's StartAfter (I12); this client percent-encodes the query and
// parses no echo, and synthesis never adds '%', so a bound holds '%' only
// copied from a key the service returned (a cursor, a folder, a pivot's
// shared prefix).
func AcceptBound(s string) bool { return keyrange.SafeKey(s) }

// Stats returns the counters so far.
func (p *provider[P]) Stats() Stats {
	p.Activity.Store(p.Set(), p.ID(0))
	if c, ok := p.client.(refreshed); ok {
		n, forced := c.CredentialRefreshes()
		p.Set().Set(p.ID(cCredentialRefreshes), n)
		p.Set().Set(p.ID(cCredentialExpired), forced)
	}
	p.Set().Set(p.ID(cTokenCheckPages), p.tokens.pages.Load())
	p.Set().Set(p.ID(cTokenCheckRequests), p.tokens.requests.Load())
	p.Set().Set(p.ID(cTokenCheckUnverified), p.tokens.unverified.Load())
	p.Set().Set(p.ID(cTokenCheckRepaired), p.tokens.repaired.Load())
	e := p.Engine.Stats()
	return Stats{Anonymous: p.anonymous, Credentials: p.creds, Region: p.region, NoVerifySSL: p.opt.Client == nil && p.opt.Trust.NoVerify,
		Listing: "range", ListingReason: p.reason, R2Endpoint: r2Endpoint(p.opt.endpoint()), MeanActive: e.MeanActive, Counters: e.Counters}
}

// fetch is the engine's page fetch: one ListObjectsV2. Start-after is
// exclusive and there is no end bound, so the engine trims at hi. A
// continuation token carries the chain's start, so start-after is sent on
// the first request only.
func (p *provider[P]) fetch(ctx context.Context, q *keyrange.Query) (*keyrange.Page[Object], error) {
	in := &client.ListInput{Bucket: p.opt.Bucket, Prefix: q.Prefix, Delimiter: q.Delimiter,
		ContinuationToken: q.Token, MaxKeys: q.Max, FetchOwner: p.opt.FetchOwner && !q.Probe}
	if q.Token == "" {
		in.StartAfter = q.After
	}
	var restart string // a B2 restart's point (b2.go)
	if p.b2 && strings.HasPrefix(q.Token, b2Restart) {
		restart = q.Token[len(b2Restart):]
		in.ContinuationToken, in.StartAfter = "", b2Start(restart)
	}
	out, err := p.client.ListObjectsV2(ctx, in)
	if err != nil {
		return nil, err
	}
	if err := inPrefix(in.Prefix, out.Contents, func(o *client.Object) string { return o.Key }, out.CommonPrefixes); err != nil {
		p.Set().Inc(p.ID(cRawPrefix))
		return nil, err
	}
	if !p.b2 { // B2's token is the key in base64, not XML text; its bounds stop at 1,023 bytes
		if textToken(out) {
			p.tokens.repaired.Add(1)
		}
		if err := p.tokens.check(ctx, p.client, in, out); err != nil {
			return nil, err
		}
	}
	token := out.NextContinuationToken
	if p.b2 {
		var restarted bool
		if token, restarted, err = b2Continue(restart, out); err != nil {
			return nil, err
		}
		if restarted {
			p.Set().Inc(p.ID(cB2LongKeyRestarts))
		}
	}
	if p.opt.NeedSize && slices.ContainsFunc(out.Contents, func(o client.Object) bool { return o.NoSize }) {
		return nil, source.Violation(errors.New("s3: a listed object has no size"))
	}
	return &keyrange.Page[Object]{Rows: p.rows(out), Prefixes: out.CommonPrefixes, Truncated: out.IsTruncated,
		Token: token}, nil
}

// inPrefix refuses a page holding an entry or a folder that does not start
// with the request's prefix: listed, it would land outside the scope. The
// caller counts it (violations.raw_prefix).
// SeaweedFS 4.55 matches a prefix holding "//" as if folded to "/", so a
// listing of d/a// answered d/a/b (measured 2026-11-29); Cloudflare R2
// matches by the NFC form. The live paging checks its levels itself
// (live.Source.level).
func inPrefix[E any](prefix string, entries []E, key func(*E) string, folders []string) error {
	for i := range entries {
		if k := key(&entries[i]); !strings.HasPrefix(k, prefix) {
			return source.Violation(fmt.Errorf("s3: the listing of prefix %q returned %q, which does not start with it", prefix, k))
		}
	}
	for _, cp := range folders {
		if !strings.HasPrefix(cp, prefix) {
			return source.Violation(fmt.Errorf("s3: the listing of prefix %q returned the folder %q, which does not start with it", prefix, cp))
		}
	}
	return nil
}

// rows converts a page's objects to rows (Swath's mapping). Rows share
// the page's strings.
func (p *provider[P]) rows(out *client.Page) []Row {
	rows := make([]Row, len(out.Contents))
	for i := range out.Contents {
		o, r := &out.Contents[i], &rows[i]
		r.Key, r.Data = o.Key, object(o, p.opt.FetchOwner)
	}
	return rows
}

// object maps the metadata shared by current objects and non-delete versions.
func object(o *client.Object, owner bool) Object {
	m := Object{Size: o.Size, Mtime: o.Mtime, ETag: stripQuotes(o.ETag), StorageClass: o.StorageClass,
		ChecksumAlgorithm: o.ChecksumAlgorithm, ChecksumType: o.ChecksumType}
	if owner {
		m.OwnerID, m.OwnerDisplayName = o.OwnerID, o.OwnerDisplayName
	}
	return m
}

// stripQuotes removes one pair of surrounding quotes, as Swath does; the
// multipart form "hex-N" is kept as is.
func stripQuotes(etag string) string {
	if len(etag) >= 2 && etag[0] == '"' && etag[len(etag)-1] == '"' {
		return etag[1 : len(etag)-1]
	}
	return etag
}
