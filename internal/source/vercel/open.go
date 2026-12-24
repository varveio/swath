// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

// Package vercel lists current Vercel Blob objects over its folded list API.
package vercel

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"net/http"
	"os"
	"regexp"
	"strings"
	"sync/atomic"
	"time"
	"unicode/utf8"

	"github.com/varveio/swath/internal/bind"
	"github.com/varveio/swath/internal/counters"
	"github.com/varveio/swath/internal/schema"
	"github.com/varveio/swath/internal/source"
	"github.com/varveio/swath/internal/source/objhttp"
	"github.com/varveio/swath/internal/source/tree"
	"github.com/varveio/swath/internal/source/vercel/client"
)

// TokenEnv names the environment variable for the store read-write token,
// unless Options.TokenEnv names another.
const TokenEnv = "BLOB_READ_WRITE_TOKEN"

// TokenEnvPattern is the form of the names Options.TokenEnv takes: Vercel's
// own for a store connected to a project, PREFIX_READ_WRITE_TOKEN. No other
// variable is read, so that whoever gives the name cannot have another
// secret sent.
const TokenEnvPattern = `^[A-Z][A-Z0-9_]{0,100}_READ_WRITE_TOKEN$`

var tokenEnv = regexp.MustCompile(TokenEnvPattern)

// CheckTokenEnv refuses a name that is not of TokenEnvPattern's form.
func CheckTokenEnv(name string) error {
	if !tokenEnv.MatchString(name) {
		return errors.New("want a name of the form PREFIX_READ_WRITE_TOKEN, in uppercase, such as MEDIA_READ_WRITE_TOKEN")
	}
	return nil
}

const rootScheme = "vercel://"

// ParseURL splits vercel://store_ID[/prefix]. The store ID is case-sensitive
// and the part after its slash is a literal key prefix.
func ParseURL(root string) (store, prefix string, err error) {
	rest, ok := strings.CutPrefix(root, rootScheme)
	store, prefix, _ = strings.Cut(rest, "/")
	id, qualified := strings.CutPrefix(store, "store_")
	if !ok || !qualified || !validStoreID(id) {
		return "", "", errors.New("want vercel://store_ID[/prefix] with a valid store ID")
	}
	if !utf8.ValidString(prefix) {
		return "", "", errors.New("Vercel Blob key prefix must be valid UTF-8")
	}
	return store, prefix, nil
}

func validStoreID(id string) bool {
	return id != "" && !strings.ContainsFunc(id, func(r rune) bool {
		return !(r >= '0' && r <= '9' || r >= 'A' && r <= 'Z' || r >= 'a' && r <= 'z')
	})
}

// KeyPrefix is the raw key prefix named in root.
func KeyPrefix(root string) (string, error) {
	_, prefix, err := ParseURL(root)
	return prefix, err
}

// WithPrefix names a different literal prefix of the same store.
func WithPrefix(root, prefix string) string {
	store, _, err := ParseURL(root)
	if err != nil || !utf8.ValidString(prefix) {
		return root
	}
	return rootScheme + store + "/" + prefix
}

// Options configures the folded listing and its HTTP client. A zero page
// size uses the service's maximum. HTTPClient supplies the transport for tests.
type Options struct {
	// Token is the store's read-write token; "" is the value of the
	// environment variable TokenEnv names, "" for BLOB_READ_WRITE_TOKEN.
	Token    string
	TokenEnv string
	// Workers configures the client pool and optional limiter. The caller
	// configures the ordered listing stage separately; zero uses DefaultWorkers.
	Workers    int
	PageSize   int
	Timeout    time.Duration
	Trust      source.Trust
	Admission  objhttp.Admission
	HTTPClient *http.Client
	// FolderBytes and StagingBytes override the shared folder limits.
	FolderBytes  int64
	StagingBytes int64
	// FailExhausted fails the listing at a page whose client retries are
	// exhausted, instead of asking it again after a backoff.
	FailExhausted bool
	// Client is a built client, with its token, trust and admission
	// (OpenLive's); Token, Timeout, Trust, Admission and HTTPClient are
	// then unused. Nil builds one from them.
	Client *client.Client
}

// CommandHTTPClient, when not nil, is the HTTP client of every source the
// command opens from its flags (internal/cli), whose options carry no
// HTTPClient: the seam a test that runs the command in process, such as
// a recorded run that swath resume replays, reaches a fake store through,
// since the command refuses --endpoint-url for Vercel Blob. Only tests
// set it; a program outside this module cannot reach it.
var CommandHTTPClient *http.Client

// Opened is a folded listing bound to its object schema.
type Opened struct {
	objhttp.Activity
	bound       bind.Bound[Object]
	walk        *tree.Walker[struct{}, struct{}, Object]
	folders     *tree.Delimited[Object]
	counts      *counters.Set
	off         []string
	root        string
	store       string
	prefix      string
	noVerifySSL bool
	ended       atomic.Bool // Ended: the walk reached its end in an earlier attempt
}

var (
	_ source.Identified = (*Opened)(nil)
	_ source.Capable    = (*Opened)(nil)
	_ source.Reporter   = (*Opened)(nil)
	_ source.Live       = (*Opened)(nil)
	_ source.Faulted    = (*Opened)(nil)
	_ source.Advancing  = (*Opened)(nil)
	_ source.Requested  = (*Opened)(nil)
	_ source.Resumable  = (*Opened)(nil)
)

var reportCounters = append(objhttp.CounterDefs("429 or rate_limited"), tree.DelimitedCounters...)

// DefaultWorkers starts the folder walk with modest request concurrency.
func DefaultWorkers() int { return 4 }

// Open validates the root and binds its store's current objects to Schema.
// The token selects the store on the wire, so its store ID must match root.
func Open(_ context.Context, root string, opt Options) (*Opened, error) {
	store, prefix, err := ParseURL(root)
	if err != nil {
		return nil, err
	}
	c, own, err := connect(store, opt)
	if err != nil {
		return nil, err
	}
	if opt.PageSize < 0 || opt.PageSize > client.MaxPageSize {
		return nil, source.Unsupported(fmt.Errorf("Vercel Blob page size must be between 0 and %d", client.MaxPageSize))
	}
	if opt.PageSize == 0 {
		opt.PageSize = client.MaxPageSize
	}
	set := counters.New(reportCounters)
	folders := tree.NewDelimited(folderLister{c, opt.PageSize}, tree.DelimitedOptions[Object]{
		Select: prefix, ExactPrefixes: true, Bytes: objectHeap,
		FolderBytes: opt.FolderBytes, StagingBytes: opt.StagingBytes,
		// HTTP retries cover cut or malformed JSON; do not replay a persistently
		// bad body again at the folder level after those retries are exhausted.
		Requeue: func(err error) bool {
			return !opt.FailExhausted && !errors.Is(err, objhttp.ErrSyntax) && objhttp.Requeue(err)
		},
		Counters: set, Base: counters.ID(objhttp.NumCounters),
	})
	walk := tree.NewWalker(folders.Root(), folders, tree.Options[Object]{Size: func(o *Object) int64 { return o.Size }})
	bound, err := bind.Provider[tree.FolderRange, Object](walk, &Schema)
	if err != nil {
		return nil, err
	}
	return &Opened{Activity: objhttp.Observe(c), bound: bound, walk: walk, folders: folders, counts: set,
		off: opt.Admission.Off(own), root: root, store: store, prefix: prefix, noVerifySSL: own && opt.HTTPClient == nil && opt.Trust.NoVerify}, nil
}

// connect builds store's client, its token checked first, unless
// opt.Client supplies one (own).
func connect(store string, opt Options) (*client.Client, bool, error) {
	if opt.Client != nil {
		return opt.Client, false, nil
	}
	from := cmp.Or(opt.TokenEnv, TokenEnv)
	if err := CheckTokenEnv(from); err != nil {
		return nil, false, source.Unsupported(err)
	}
	token := opt.Token
	if token == "" {
		token = os.Getenv(from)
	} else {
		from = "the token given"
	}
	token = strings.TrimSpace(token)
	if err := matchToken(token, store, from); err != nil {
		return nil, false, err
	}
	workers := opt.Workers
	if workers <= 0 {
		workers = DefaultWorkers()
	}
	lim, rate := opt.Admission.New(workers)
	c, err := client.New(client.Config{Token: token, Workers: workers, Trust: opt.Trust,
		HTTPClient: opt.HTTPClient, RequestTimeout: opt.Timeout, Retry: objhttp.Retry{Limiter: lim, Rate: rate}})
	if err != nil {
		return nil, false, err
	}
	return c, true, nil
}

// matchToken checks that token, which came from from, is store's.
func matchToken(token, store, from string) error {
	var err error
	switch {
	case token == "":
		err = fmt.Errorf("set %s for this Vercel Blob store", from)
	default:
		rest, ok := strings.CutPrefix(token, "vercel_blob_rw_")
		id, secret, split := strings.Cut(rest, "_")
		if !ok || !split || !validStoreID(id) || secret == "" || strings.ContainsFunc(secret, func(r rune) bool { return r <= ' ' || r >= '\x7f' }) {
			err = errors.New("expected a Vercel Blob read-write token")
		} else if "store_"+id != store {
			err = errors.New("the token belongs to a different Vercel Blob store")
		}
	}
	if err != nil {
		return &objhttp.CredentialError{Source: from, Err: err}
	}
	return nil
}

type folderLister struct {
	client *client.Client
	limit  int
}

func (l folderLister) ListFolder(ctx context.Context, prefix, token string) (*tree.FolderPage[Object], error) {
	out, err := l.client.List(ctx, client.ListInput{Prefix: prefix, Cursor: token, Limit: l.limit})
	if err != nil {
		return nil, err
	}
	rows := make([]schema.Row[Object], len(out.Blobs))
	for i := range out.Blobs {
		rows[i] = row(&out.Blobs[i])
	}
	return &tree.FolderPage[Object]{Objects: rows, Folders: out.Folders,
		Truncated: out.NextCursor != "", Token: out.NextCursor}, nil
}

// row is a listed blob's row.
func row(b *client.Blob) schema.Row[Object] {
	return schema.Row[Object]{Key: b.Pathname, Data: Object{Size: b.Size, UploadedAt: b.UploadedAt.UnixMicro(), ETag: b.ETag}}
}

// Bound is the provider bound to its row schema.
func (o *Opened) Bound() bind.Bound[Object] { return o.bound }

// Listed is the number of real blobs handed to the listing so far.
func (o *Opened) Listed() int64 { return o.walk.Stats().Files }

// Frontier reports progress from validated folder pages.
func (o *Opened) Frontier() (advanced, emptyChained int64) { return o.folders.Frontier() }

// Locator records the requested store and root.
func (o *Opened) Locator() source.Locator {
	return source.Locator{Kind: "vercel", Root: o.root, Container: o.store}
}

// Identity names the scope and route independently of credentials.
func (o *Opened) Identity() source.Identity {
	return source.Identity{Provider: "vercel", Fields: []source.IdentityField{
		{Name: "source", Value: rootScheme + o.store + "/" + o.prefix},
		{Name: "endpoint", Value: client.Endpoint},
		{Name: "listing", Value: "tree"},
	}}
}

// Capabilities describes the opaque cursor listing. Each folder is sorted
// before it is emitted; the walk does not depend on service order. A
// dataset run resumes (Restart).
func (o *Opened) Capabilities() source.Capabilities {
	return source.Capabilities{Resume: true, Seek: source.SeekTokenOnly, Order: source.OrderNone}
}

// Restart continues after the last published key (source.Resumable): the
// walk starts at its root again and reads whole the folders on the path
// to after, dropping what sorts at or before it, and skips unread every
// folder wholly before it: Vercel matches prefixes by their raw bytes
// (tree.DelimitedOptions.ExactPrefixes). No cursor is kept between runs.
func (o *Opened) Restart(after string) error { return o.folders.Restart(after) }

// Ended tells the walk that an earlier attempt of the run reached the end
// of the scope and saved its last part (registry.Env.Empty): this attempt
// lists nothing, and its coverage is that attempt's, complete.
func (o *Opened) Ended() { o.ended.Store(true) }

// Stats describes the chosen listing and its client and folder counters.
type Stats struct {
	Credentials   string            `json:"credentials"`
	NoVerifySSL   bool              `json:"no_verify_ssl,omitempty"`
	Listing       string            `json:"listing"`
	ListingReason string            `json:"listing_reason"`
	Counters      counters.Snapshot `json:"counters"`
}

// Report records the scope, work performed and whether every scheduled
// folder, including the root, completed. A resume with nothing left to
// list (Ended) reads no folder and is complete.
func (o *Opened) Report() source.Report {
	o.Activity.Store(o.counts, 0)
	st := Stats{Credentials: "read-write-token", NoVerifySSL: o.noVerifySSL,
		Listing: "tree", ListingReason: "folded_cursor", Counters: o.counts.Snapshot(o.off...)}
	w := o.walk.Stats()
	v := st.Counters.Value
	complete := o.ended.Load() || v("tree.folders_completed") == 1+w.Folders
	var stop string
	if complete {
		stop = source.StopEndOfScope
	}
	return source.Report{Name: "vercel", Stats: &st,
		Brief: fmt.Sprintf("listing=tree objects=%d bytes=%d folders=%d pages=%d requests=%d retries=%d max_folder_entries=%d peak_staged_bytes=%d",
			w.Files, w.Bytes, v("tree.folders_completed"), v("tree.pages"), v("attempts"), v("retries"), v("tree.max_folder_entries"), v("tree.peak_staged_bytes")),
		Coverage: source.Coverage{Target: o.root, Prefix: o.prefix, Complete: complete, StopReason: stop},
	}
}
