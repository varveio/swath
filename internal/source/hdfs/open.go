// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package hdfs

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"os"
	"os/user"
	"slices"
	"strings"
	"sync/atomic"
	"time"
	"unicode/utf8"

	"github.com/varveio/swath/internal/bind"
	"github.com/varveio/swath/internal/counters"
	"github.com/varveio/swath/internal/source"
	"github.com/varveio/swath/internal/source/hdfs/webhdfs"
	"github.com/varveio/swath/internal/source/objhttp"
	"github.com/varveio/swath/internal/source/tree"
	"github.com/varveio/swath/objfile"
	"github.com/varveio/swath/reader/listing"
)

// UserEnv names the environment variable of the user a listing is made
// as when Options.User is empty, as the Hadoop command line reads it.
const UserEnv = "HADOOP_USER_NAME"

// The staging bounds of a live listing (Options): a directory is read
// whole before it is sorted. HDFS allows 1,048,576 entries in one
// (dfs.namenode.fs-limits.max-directory-items), about 350 MB staged: a
// directory near that limit needs a larger FolderBytes.
const (
	DefaultFolderBytes  int64 = 256 << 20
	DefaultStagingBytes int64 = 512 << 20
)

// Options configure a live listing of an HDFS namespace through WebHDFS.
type Options struct {
	// NameNodes are the HTTP addresses of every NameNode of the
	// nameservice, in any role: http(s)://host:port.
	NameNodes []string
	// User is the user requests are made as (simple authentication);
	// empty is UserEnv's, else the user running Swath.
	User string
	// Workers configures the client pool and optional limiter. The caller
	// configures the ordered listing stage separately; zero uses
	// DefaultWorkers.
	Workers    int
	Timeout    time.Duration
	Trust      source.Trust
	Admission  objhttp.Admission
	HTTPClient *http.Client
	// FolderBytes and StagingBytes bound what one directory, and every
	// directory being read, stage (zero: DefaultFolderBytes and
	// DefaultStagingBytes).
	FolderBytes  int64
	StagingBytes int64
	// Warn, if set, is told of a namespace whose NameNodes did not say
	// their roles (source.WarnNameNodesUnread).
	Warn func(code, msg string)
	// FailExhausted fails the listing at a page whose client retries are
	// exhausted, instead of asking it again after a backoff.
	FailExhausted bool
}

// CommandHTTPClient, when not nil, is the HTTP client of every source the
// command opens from its flags (internal/cli), whose options carry no
// HTTPClient: the seam a test that runs the command in process reaches a
// fake NameNode through (webhdfstest). Only tests set it; a program
// outside this module cannot reach it.
var CommandHTTPClient *http.Client

// Opened is a live listing of a namespace's directory bound to Schema.
type Opened struct {
	objhttp.Activity
	client      *webhdfs.Client
	bound       bind.Bound[Entry]
	walk        *tree.Walker[struct{}, struct{}, Entry]
	folders     *tree.Delimited[Entry]
	counts      *counters.Set
	off         []string
	nameservice string
	prefix      string
	namespace   *source.HDFSNamespace // nil when no NameNode said
	stats       Stats                 // its fixed part: everything but Counters
	ended       atomic.Bool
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

// counterDefs are the listing's own counters, after the client's
// (webhdfs.Counters).
var counterDefs = []counters.Def{
	{Key: "hdfs.vanished_dirs", Kind: counters.Count, Unit: "dirs", Help: "directories gone (404) when their first or a later page was asked: their rows already read stand, the rest is not listed (a listing as of each read)"},
	{Key: "hdfs.replaced_dirs", Kind: counters.Count, Unit: "dirs", Help: "directories replaced by a file when their first or a later page was asked: treated as gone"},
	{Key: "hdfs.replacement_char_checks", Kind: counters.Count, Unit: "requests", Help: "names holding U+FFFD, which WebHDFS also writes for bytes that are not UTF-8, checked by a GETFILESTATUS of the name: one that is not the listed inode stops the run, unsupported"},
	{Key: "hdfs.violations.order", Kind: counters.Count, Unit: "pages", Help: "a page whose names do not follow each other, and its startAfter, in the NameNode's order (their bytes, signed): the run stops, protocol"},
}

const (
	cVanished = iota
	cReplaced
	cReplacementChecks
	cViolationOrder
)

// The counter table: the client's request counters, the folder walk's,
// the WebHDFS client's and the listing's own.
var (
	reportCounters = slices.Concat(objhttp.CounterDefs("429 or 503"), tree.DelimitedCounters, webhdfs.Counters, counterDefs)
	baseTree       = counters.ID(objhttp.NumCounters)
	baseClient     = baseTree + counters.ID(len(tree.DelimitedCounters))
	baseOwn        = baseClient + counters.ID(len(webhdfs.Counters))
)

// DefaultWorkers starts the directory walk with modest request
// concurrency: every page is a request the NameNode serves.
func DefaultWorkers() int { return 4 }

// Open validates root, asks the NameNodes their roles and namespace, and
// checks that root is a directory: a missing one is refused (not_found),
// as is a file. Its listing is bound to Schema.
func Open(ctx context.Context, root string, opt Options) (*Opened, error) {
	ns, prefix, err := ParseURL(root)
	if err != nil {
		return nil, err
	}
	c, err := connect(opt)
	if err != nil {
		return nil, err
	}
	probed, namespace, err := probe(ctx, c)
	if err != nil {
		return nil, err
	}
	if namespace == nil && opt.Warn != nil {
		opt.Warn(source.WarnNameNodesUnread, fmt.Sprintf("HDFS: no NameNode of %s said its role and namespace (%s); listing through %s without them",
			ns, probed[0].Error, probed[0].Address))
	}
	if err := isDir(ctx, c, root, prefix); err != nil {
		return nil, err
	}
	return build(c, ns, prefix, opt, probed, namespace)
}

// connect builds the client of opt's NameNodes.
func connect(opt Options) (*webhdfs.Client, error) {
	nns, err := ParseNameNodes(opt.NameNodes)
	if err != nil {
		return nil, source.Unsupported(err)
	}
	if opt.User == "" {
		opt.User = defaultUser()
	}
	workers := cmp.Or(max(opt.Workers, 0), DefaultWorkers())
	lim, rate := opt.Admission.New(workers)
	return webhdfs.New(webhdfs.Config{Retry: objhttp.Retry{Limiter: lim, Rate: rate}, NameNodes: nns,
		User: opt.User, RequestTimeout: opt.Timeout, Trust: opt.Trust, Workers: workers, HTTPClient: opt.HTTPClient})
}

// build is the listing of the directory keyed prefix through c, whose
// NameNodes answered probed and serve namespace. A listing over a Live's
// client (OpenListing, Walk) passes only opt's bounds and FailExhausted,
// so it reports no admission feature and no unverified TLS.
func build(c *webhdfs.Client, ns, prefix string, opt Options, probed []webhdfs.NameNode, namespace *source.HDFSNamespace) (*Opened, error) {
	set := counters.New(reportCounters)
	folders := tree.NewDelimited(folderLister{c, set}, tree.DelimitedOptions[Entry]{
		Select: prefix, ExactPrefixes: true, Bytes: entryHeap,
		FolderBytes: cmp.Or(opt.FolderBytes, DefaultFolderBytes), StagingBytes: cmp.Or(opt.StagingBytes, DefaultStagingBytes),
		// HTTP retries cover cut or malformed JSON; a body still bad after
		// them is not asked again at the folder level.
		Requeue: func(err error) bool {
			return !opt.FailExhausted && !errors.Is(err, objhttp.ErrSyntax) && objhttp.Requeue(err)
		},
		Counters: set, Base: baseTree,
	})
	walk := tree.NewWalker(folders.Root(), folders, tree.Options[Entry]{Size: func(e *Entry) int64 { return e.Size }})
	bound, err := bind.Provider[tree.FolderRange, Entry](walk, &Schema)
	if err != nil {
		return nil, err
	}
	st := Stats{User: c.User(), NameNodes: probed, NoVerifySSL: opt.HTTPClient == nil && opt.Trust.NoVerify, Listing: "webhdfs"}
	return &Opened{Activity: objhttp.Observe(c), client: c, bound: bound, walk: walk, folders: folders, counts: set, off: opt.Admission.Off(true),
		nameservice: ns, prefix: prefix, namespace: namespace, stats: st}, nil
}

// ParseNameNodes parses the NameNode addresses, each http(s)://host:port
// with nothing else, once.
func ParseNameNodes(addrs []string) ([]*url.URL, error) {
	if len(addrs) == 0 {
		return nil, errors.New("hdfs: no NameNode address: give the HTTP address of each NameNode of the nameservice")
	}
	var out []*url.URL
	seen := map[string]bool{}
	for _, a := range addrs {
		u, err := url.Parse(a)
		if err != nil || u.Scheme != "http" && u.Scheme != "https" || u.Hostname() == "" || u.Port() == "" ||
			u.User != nil || strings.TrimSuffix(u.Path, "/") != "" || u.RawQuery != "" || u.ForceQuery || u.Fragment != "" {
			return nil, fmt.Errorf("hdfs: NameNode address %q: want http(s)://HOST:PORT, the NameNode's HTTP address", objfile.RedactText(a))
		}
		u = &url.URL{Scheme: u.Scheme, Host: u.Host}
		if seen[u.String()] {
			return nil, fmt.Errorf("hdfs: NameNode address %s is given twice", u)
		}
		seen[u.String()] = true
		out = append(out, u)
	}
	return out, nil
}

// defaultUser is the user the Hadoop command line acts as: UserEnv's,
// else the user running Swath.
func defaultUser() string {
	if u := os.Getenv(UserEnv); u != "" {
		return u
	}
	if u, err := user.Current(); err == nil {
		return u.Username
	}
	return ""
}

// isDir refuses a root that names no directory: missing (not_found), or a
// file, a symbolic link or a path through one (unsupported: the NameNode
// resolves no link for WebHDFS).
func isDir(ctx context.Context, c *webhdfs.Client, root, prefix string) error {
	st, err := c.Status(ctx, path(prefix))
	switch {
	case errors.Is(err, webhdfs.ErrNotFound):
		return &objhttp.Failure{Status: http.StatusNotFound, Class: objhttp.ClassNotFound, Cause: fmt.Errorf("hdfs: %s does not exist", root)}
	case errors.Is(err, webhdfs.ErrUnresolvedLink):
		return source.Unsupported(fmt.Errorf("hdfs: %s is or goes through a symbolic link", root))
	case err != nil:
		return err
	case st.Type != webhdfs.TypeDirectory:
		return source.Unsupported(fmt.Errorf("hdfs: %s is not a directory", root))
	}
	return nil
}

// path is the absolute path of the directory keyed prefix.
func path(prefix string) string { return "/" + strings.TrimSuffix(prefix, "/") }

// folderLister reads directory pages through client, counting what it
// meets in counts: a listing's table, or none for a one-level listing
// (Live.List), which reports no counters.
type folderLister struct {
	client *webhdfs.Client
	counts *counters.Set
}

// inc counts a rare event (a vanished directory, a name checked, a page
// out of order), never a row.
func (l folderLister) inc(id int) {
	if l.counts != nil {
		l.counts.Inc(baseOwn + counters.ID(id))
	}
}

// ListFolder reads one page of the directory keyed prefix after the name
// token (page). A directory gone, or replaced by a file or a link, ends
// without more entries: what was read stands.
func (l folderLister) ListFolder(ctx context.Context, prefix, token string) (*tree.FolderPage[Entry], error) {
	pg, err := l.page(ctx, prefix, token)
	switch {
	case errors.Is(err, webhdfs.ErrNotFound):
		l.inc(cVanished)
		return &tree.FolderPage[Entry]{}, nil
	case errors.Is(err, listing.ErrNotDirectory):
		l.inc(cReplaced)
		return &tree.FolderPage[Entry]{}, nil
	}
	return pg, err
}

// page reads one page of the directory keyed prefix after the name token:
// webhdfs.ErrNotFound when it is gone or goes through a symbolic link (as
// Lookup says), listing.ErrNotDirectory when it is a file or a link.
// Names come in the NameNode's order, which the page must keep; the walk
// sorts each directory by unsigned bytes. A page no NameNode
// sends is a protocol violation: one without entries that says some
// remain (it would be asked again forever), and a name that is not one
// path component (empty, . or .., holding '/' or NUL), which would key a
// row outside its directory or twice.
func (l folderLister) page(ctx context.Context, prefix, token string) (*tree.FolderPage[Entry], error) {
	dir := path(prefix)
	b, err := l.client.ListBatch(ctx, dir, token)
	switch {
	case errors.Is(err, webhdfs.ErrUnresolvedLink):
		if _, err := l.client.Stat(ctx, dir); errors.Is(err, webhdfs.ErrUnresolvedLink) {
			return nil, fmt.Errorf("%w: hdfs: %+q goes through a symbolic link", webhdfs.ErrNotFound, dir)
		}
		return nil, fmt.Errorf("%w: hdfs: %+q is a symbolic link", listing.ErrNotDirectory, dir)
	case err != nil:
		return nil, err
	case len(b.Statuses) == 1 && b.Statuses[0].PathSuffix == "" && b.Statuses[0].Type != webhdfs.TypeDirectory:
		// LISTSTATUS_BATCH of a file answers the file's own status. It is
		// never an entry: as the folder's marker it would be key prefix.
		return nil, fmt.Errorf("%w: hdfs: %+q is a file", listing.ErrNotDirectory, dir)
	case len(b.Statuses) == 0 && b.Remaining > 0:
		return nil, source.Violation(fmt.Errorf("hdfs: directory %+q answered a page without entries, %d remaining", dir, b.Remaining))
	}
	pg := &tree.FolderPage[Entry]{Truncated: b.Remaining > 0}
	prev := token
	for i := range b.Statuses {
		st := &b.Statuses[i]
		if n := st.PathSuffix; n == "" || n == "." || n == ".." || strings.ContainsAny(n, "/\x00") {
			return nil, source.Violation(fmt.Errorf("hdfs: directory %+q listed the name %+q: empty, . or .., or holding '/' or NUL", dir, n))
		}
		// A name WebHDFS wrote with U+FFFD is out of the NameNode's order
		// when it is not UTF-8: checked first, so it is refused as such.
		if strings.ContainsRune(st.PathSuffix, utf8.RuneError) {
			if err := l.checkName(ctx, dir, st); err != nil {
				return nil, err
			}
		}
		if signedCompare(prev, st.PathSuffix) >= 0 {
			l.inc(cViolationOrder)
			return nil, source.Violation(fmt.Errorf("hdfs: directory %+q listed %+q after %+q: not in the NameNode's order", dir, st.PathSuffix, prev))
		}
		prev = st.PathSuffix
		row, err := entryOf(prefix, st)
		if err != nil {
			return nil, err
		}
		if row.Data.Kind == KindDir {
			pg.Dirs = append(pg.Dirs, row)
		} else {
			pg.Objects = append(pg.Objects, row)
		}
	}
	if pg.Truncated {
		pg.Token = prev
	}
	return pg, nil
}

// checkName refuses a name WebHDFS decoded with replacement: the NameNode
// writes U+FFFD for bytes that are not UTF-8, so a name holding it may not
// be the inode's. The name is that inode's when its status is the listed
// inode's.
func (l folderLister) checkName(ctx context.Context, dir string, st *webhdfs.FileStatus) error {
	l.inc(cReplacementChecks)
	p := strings.TrimSuffix(dir, "/") + "/" + st.PathSuffix
	status := l.client.Status
	if st.Type == webhdfs.TypeSymlink {
		status = l.client.LinkStatus // GETFILESTATUS resolves no link
	}
	got, err := status(ctx, p)
	if err != nil && !errors.Is(err, webhdfs.ErrNotFound) {
		return err
	}
	if err != nil || got.FileID != st.FileID {
		return source.Unsupported(fmt.Errorf("hdfs: a name in %+q is not UTF-8 (listed as %+q): WebHDFS cannot carry it", dir, st.PathSuffix))
	}
	return nil
}

// signedCompare orders names as the NameNode does: by their bytes, each
// signed (Java's byte).
func signedCompare(a, b string) int {
	for i := range min(len(a), len(b)) {
		if a[i] != b[i] {
			return cmp.Compare(int8(a[i]), int8(b[i]))
		}
	}
	return cmp.Compare(len(a), len(b))
}

// Bound is the provider bound to its row schema.
func (o *Opened) Bound() bind.Bound[Entry] { return o.bound }

// Listed is the number of rows handed to the listing so far.
func (o *Opened) Listed() int64 {
	w := o.walk.Stats()
	return w.Files + w.Dirs
}

// Frontier reports progress from validated directory pages.
func (o *Opened) Frontier() (advanced, emptyChained int64) { return o.folders.Frontier() }

// Locator records the listed directory as an import of the same namespace
// does (Root).
func (o *Opened) Locator() source.Locator {
	return source.Locator{Kind: SourceKind, Root: Root(o.nameservice, o.prefix), Container: o.nameservice}
}

// Identity names the scope and the namespace by its block pool ("" when
// no NameNode said), which the NameNodes' addresses and the user do not
// change.
func (o *Opened) Identity() source.Identity {
	var bp string
	if o.namespace != nil {
		bp = o.namespace.BlockPoolID
	}
	return source.Identity{Provider: "hdfs", Fields: []source.IdentityField{
		{Name: "source", Value: Root(o.nameservice, o.prefix)},
		{Name: "blockpool", Value: bp},
		{Name: "listing", Value: "webhdfs"},
	}}
}

// Capabilities describes the directory walk: each directory is read whole
// and sorted before it is emitted, so the walk does not depend on the
// NameNode's order. A dataset run resumes (Restart).
func (o *Opened) Capabilities() source.Capabilities {
	return source.Capabilities{Resume: true, Seek: source.SeekTokenOnly, Order: source.OrderNone}
}

// Restart continues after the last published key (source.Resumable): the
// walk starts at its root again and reads whole the directories on the
// path to after, dropping what sorts at or before it, and skips unread
// every directory wholly before it. Names are matched by their bytes
// (tree.DelimitedOptions.ExactPrefixes).
func (o *Opened) Restart(after string) error { return o.folders.Restart(after) }

// Ended tells the walk that an earlier attempt of the run reached the end
// of the scope and saved its last part (registry.Env.Empty): this attempt
// lists nothing, and its coverage is that attempt's, complete.
func (o *Opened) Ended() { o.ended.Store(true) }

// Stats describes the listing: as whom, through which NameNodes in which
// roles, and its counters.
type Stats struct {
	User        string             `json:"user"`
	NameNodes   []webhdfs.NameNode `json:"namenodes"` // as they answered when the listing opened
	NoVerifySSL bool               `json:"no_verify_ssl,omitempty"`
	Listing     string             `json:"listing"`
	Counters    counters.Snapshot  `json:"counters"`
}

// Report records the scope, the work performed and whether every
// directory scheduled, the root included, completed. A resume with
// nothing left to list (Ended) reads no directory and is complete.
func (o *Opened) Report() source.Report {
	o.Activity.Store(o.counts, 0)
	o.client.StoreCounters(o.counts, baseClient)
	st := o.stats
	st.Counters = o.counts.Snapshot(o.off...)
	w := o.walk.Stats()
	v := st.Counters.Value
	complete := o.ended.Load() || v("tree.folders_completed") == 1+w.Folders+w.Dirs-w.Excluded
	var stop string
	if complete {
		stop = source.StopEndOfScope
	}
	vanished := v("hdfs.vanished_dirs") + v("hdfs.replaced_dirs")
	return source.Report{Name: "hdfs", Stats: &st,
		Brief: fmt.Sprintf("listing=webhdfs files=%d dirs=%d bytes=%d pages=%d requests=%d retries=%d failovers=%d vanished_dirs=%d max_folder_entries=%d peak_staged_bytes=%d",
			w.Files, w.Dirs, w.Bytes, v("tree.pages"), v("attempts"), v("retries"), v("hdfs.failovers"), vanished, v("tree.max_folder_entries"), v("tree.peak_staged_bytes")),
		Coverage:      source.Coverage{Target: Root(o.nameservice, o.prefix), Prefix: o.prefix, Complete: complete, StopReason: stop, VanishedDirs: &vanished},
		HDFSNamespace: o.namespace,
	}
}
