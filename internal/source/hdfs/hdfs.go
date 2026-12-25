// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package hdfs

import (
	"cmp"
	"context"
	"errors"
	"fmt"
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
	"github.com/varveio/swath/internal/filter"
	"github.com/varveio/swath/internal/source"
	"github.com/varveio/swath/internal/source/objhttp"
	"github.com/varveio/swath/internal/source/tree"
)

// The environment variables a listing authenticates with.
const (
	// TokenEnv holds a WebHDFS delegation token (its URL string).
	TokenEnv = "HDFS_DELEGATION_TOKEN"
	// UserEnv names the user of simple authentication, as it does for
	// Hadoop's own commands; without it, it is the user running Swath.
	UserEnv = "HADOOP_USER_NAME"
)

// ParseURL splits hdfs://NAMESERVICE[/path] into the nameservice and the
// key of the directory path names: "" for the root, else "a/b/". The path is
// literal, not percent-decoded.
func ParseURL(root string) (ns, prefix string, err error) {
	rest, ok := strings.CutPrefix(root, rootScheme)
	ns, path, _ := strings.Cut(rest, "/")
	if !ok || !ValidNameservice(ns) {
		return "", "", errors.New("want hdfs://NAMESERVICE[/path], the nameservice of letters, digits, '.', '-', '_' and ':'")
	}
	path = strings.TrimSuffix(path, "/")
	if path == "" {
		return ns, "", nil
	}
	for name := range strings.SplitSeq(path, "/") {
		if !validName(name) {
			return "", "", fmt.Errorf("hdfs: path %+q: a directory's name is empty, . or .., or is not UTF-8", path)
		}
	}
	return ns, path + "/", nil
}

// validName reports whether name can be one component of a path.
func validName(name string) bool {
	return name != "" && name != "." && name != ".." && !strings.ContainsAny(name, "/\x00") && utf8.ValidString(name)
}

// KeyPrefix is the key of the directory root names.
func KeyPrefix(root string) (string, error) {
	_, prefix, err := ParseURL(root)
	return prefix, err
}

// What a directory's listing may stage: it is read whole and sorted. HDFS
// allows 1,048,576 entries in one (dfs.namenode.fs-limits.max-directory-items),
// some 350 MB.
const (
	folderBytes  int64 = 512 << 20
	stagingBytes int64 = 1 << 30
)

// Options configure a listing.
type Options struct {
	// NameNodes are the web addresses of the nameservice's NameNodes, in
	// any role, or of an HttpFS gateway: http(s)://HOST:PORT.
	NameNodes []string
	Workers   int // the client's pool and limiter; 0: DefaultWorkers
	Timeout   time.Duration
	Trust     source.Trust
	Admission objhttp.Admission
	// retry is the client's retry policy, which tests shorten.
	retry objhttp.Retry
}

// DefaultWorkers is modest: every page is a request the NameNode serves.
func DefaultWorkers() int { return 4 }

var ownCounters = []counters.Def{
	{Key: "hdfs.standby_answers", Kind: counters.Count, Unit: "requests", Help: "attempts a NameNode that is not the active one refused (StandbyException): asked again of the next"},
	{Key: "hdfs.failovers", Kind: counters.Count, Unit: "switches", Help: "times the listing moved to the next NameNode, after such an answer or a failed connection"},
	{Key: "hdfs.unreadable_dirs", Kind: counters.Count, Unit: "dirs", Help: "directories the user may not list (AccessControlException): their own rows are listed, nothing below them, and the listing is incomplete"},
	{Key: "hdfs.vanished_dirs", Kind: counters.Count, Unit: "dirs", Help: "directories deleted or replaced after their own rows were listed: nothing below them is"},
	{Key: "hdfs.name_checks", Kind: counters.Count, Unit: "requests", Help: "names holding U+FFFD, which WebHDFS also writes for bytes that are not UTF-8, looked up to tell the two apart"},
}

const (
	cStandby = iota
	cFailovers
	cUnreadable
	cVanished
	cNameChecks
)

var (
	reportCounters = slices.Concat(objhttp.CounterDefs("429 or 503"), tree.DelimitedCounters, ownCounters)
	treeBase       = counters.ID(objhttp.NumCounters)
	ownBase        = treeBase + counters.ID(len(tree.DelimitedCounters))
)

// Opened is the listing of a directory bound to Schema.
type Opened struct {
	objhttp.Activity
	bound      bind.Bound[Entry]
	walk       *tree.Walker[struct{}, struct{}, Entry]
	folders    *tree.Delimited[Entry]
	counts     *counters.Set
	off        []string // admission features the run has off
	ns, prefix string
	stats      Stats       // all but its counters
	ended      atomic.Bool // an earlier attempt ended the walk (Ended)
	unreadable func(prefix string)
}

var (
	_ source.Identified = (*Opened)(nil)
	_ source.Capable    = (*Opened)(nil)
	_ source.Resumable  = (*Opened)(nil)
	_ source.Reporter   = (*Opened)(nil)
	_ source.Live       = (*Opened)(nil)
	_ source.Faulted    = (*Opened)(nil)
	_ source.Advancing  = (*Opened)(nil)
	_ source.Requested  = (*Opened)(nil)
)

// Open binds the directory root names to Schema. It asks nothing: a root
// that is missing, is no directory or may not be listed fails the run.
//
// A directory the user may not list, below the root, is left out and
// reported (source.Unreader); one that is gone, or no longer a directory,
// when it is read is no longer part of the tree.
func Open(_ context.Context, root string, opt Options) (*Opened, error) {
	ns, prefix, err := ParseURL(root)
	if err != nil {
		return nil, err
	}
	nameNodes, err := parseNameNodes(opt.NameNodes)
	if err != nil {
		return nil, err
	}
	auth, err := authenticate(nameNodes)
	if err != nil {
		return nil, err
	}
	workers := cmp.Or(max(opt.Workers, 0), DefaultWorkers())
	retry := opt.retry
	retry.Limiter, retry.Rate = opt.Admission.New(workers)
	set := counters.New(reportCounters)
	c, err := newClient(clientConfig{Retry: retry, nameNodes: nameNodes, auth: auth, timeout: opt.Timeout, trust: opt.Trust, workers: workers, counts: set})
	if err != nil {
		return nil, err
	}

	o := &Opened{Activity: objhttp.Observe(c), counts: set, off: opt.Admission.Off(true), ns: ns, prefix: prefix}
	o.folders = tree.NewDelimited(lister{c}, tree.DelimitedOptions[Entry]{
		Select: prefix, ExactPrefixes: true, Bytes: entryHeap,
		FolderBytes: folderBytes, StagingBytes: stagingBytes,
		// A NameNode that has answered comes back, or its standby takes
		// over: its pages are asked again until the stall timeout. One
		// that never has is a wrong address, and the client's retries are
		// enough. So they are for a body that is no page.
		Requeue: func(err error) bool {
			return c.Answered() > 0 && !errors.Is(err, objhttp.ErrSyntax) && objhttp.Requeue(err)
		},
		Skip: func(folder string, err error) (unread error, ok bool) {
			switch {
			case folder == prefix:
				return nil, false
			case exception(err) == accessControl:
				c.inc(cUnreadable)
				if o.unreadable != nil {
					o.unreadable(folder)
				}
				return objhttp.Classed(err), true
			case exception(err) == fileNotFound, exception(err) == unresolvedPath, errors.Is(err, errNotDirectory):
				c.inc(cVanished)
				return nil, true
			}
			return nil, false
		},
		Counters: set, Base: treeBase,
	})
	o.walk = tree.NewWalker(o.folders.Root(), o.folders, tree.Options[Entry]{Size: func(e *Entry) int64 { return e.Size }})
	if o.bound, err = bind.Provider[tree.FolderRange, Entry](o.walk, &Schema); err != nil {
		return nil, err
	}
	o.stats = Stats{Authentication: auth.kind(), NoVerifySSL: opt.Trust.NoVerify}
	for _, u := range nameNodes {
		o.stats.NameNodes = append(o.stats.NameNodes, u.String())
	}
	return o, nil
}

// credentials are what a request carries: a delegation token, or else the
// name of a user.
type credentials struct{ token, user string }

func (a credentials) kind() string {
	if a.token != "" {
		return "delegation_token"
	}
	return "simple"
}

// authenticate reads the credentials for nameNodes from the environment. A
// token is refused with an address that would send it unencrypted.
func authenticate(nameNodes []*url.URL) (credentials, error) {
	if token := strings.TrimSpace(os.Getenv(TokenEnv)); token != "" {
		for _, u := range nameNodes {
			if u.Scheme != "https" {
				return credentials{}, &objhttp.CredentialError{Source: TokenEnv, Err: fmt.Errorf("a delegation token is sent over https only, and %s is not", u)}
			}
		}
		return credentials{token: token}, nil
	}
	if name := os.Getenv(UserEnv); name != "" {
		return credentials{user: name}, nil
	}
	u, err := user.Current()
	if err != nil {
		return credentials{}, &objhttp.CredentialError{Source: UserEnv, Err: fmt.Errorf("no user to list as: %w", err)}
	}
	return credentials{user: u.Username[strings.LastIndexByte(u.Username, '\\')+1:]}, nil // without a Windows domain
}

// parseNameNodes checks the NameNodes' addresses, each an origin.
func parseNameNodes(addrs []string) ([]*url.URL, error) {
	if len(addrs) == 0 {
		return nil, source.Unsupported(errors.New("hdfs: no NameNode address"))
	}
	var out []*url.URL
	for _, a := range addrs {
		const form = "a NameNode's web address, http(s)://HOST:PORT,"
		u, err := objhttp.ParseEndpoint(a, form)
		if err != nil {
			return nil, err
		}
		if strings.Trim(u.Path, "/") != "" {
			return nil, source.Unsupported(fmt.Errorf("endpoint: want %s without a path", form))
		}
		out = append(out, &url.URL{Scheme: u.Scheme, Host: u.Host})
	}
	return out, nil
}

// Bound is the listing bound to its row schema.
func (o *Opened) Bound() bind.Bound[Entry] { return o.bound }

// PruneDirectories leaves the directories whose every descendant spec
// excludes unread. It is called before the listing starts.
func (o *Opened) PruneDirectories(spec *filter.Spec) error {
	prune, _, err := spec.PruneDirectories()
	if err != nil {
		return err
	}
	o.walk.SetPruneDirectories(prune)
	return nil
}

// Listed is the number of rows handed to the listing so far.
func (o *Opened) Listed() int64 {
	w := o.walk.Stats()
	return w.Files + w.Dirs
}

// Frontier reports progress from validated directory pages.
func (o *Opened) Frontier() (advanced, emptyChained int64) { return o.folders.Frontier() }

// ObserveUnreadable has see told the key prefix of each directory the user
// may not list, from the walk's workers at once. It is called before the
// listing starts.
func (o *Opened) ObserveUnreadable(see func(prefix string)) { o.unreadable = see }

// Locator records the listed directory.
func (o *Opened) Locator() source.Locator {
	return source.Locator{Kind: SourceKind, Root: Root(o.ns, o.prefix), Container: o.ns}
}

// Identity names the scope and the route, not the user. A gateway lists
// another link target than a NameNode does, so a resume keeps the addresses.
func (o *Opened) Identity() source.Identity {
	return source.Identity{Provider: SourceKind, Fields: []source.IdentityField{
		{Name: "source", Value: Root(o.ns, o.prefix)},
		{Name: "namenodes", Value: strings.Join(o.stats.NameNodes, " ")},
	}}
}

// Capabilities describes the directory walk. A dataset run resumes
// (Restart).
func (o *Opened) Capabilities() source.Capabilities {
	return source.Capabilities{Resume: true, Seek: source.SeekTokenOnly, Order: source.OrderNone}
}

// Restart continues after the last published key (source.Resumable): the
// walk reads whole again the directories on the path to after, and leaves
// those wholly before it unread. The run's journal has the ones among them
// that an earlier attempt could not read.
func (o *Opened) Restart(after string) error { return o.folders.Restart(after) }

// Ended tells the walk that an earlier attempt of the run reached the end
// of the scope and saved its last part (registry.Env.Empty): this attempt
// lists nothing.
func (o *Opened) Ended() { o.ended.Store(true) }

// Stats describes the listing. The user is not in it.
type Stats struct {
	Authentication string            `json:"authentication"` // simple or delegation_token
	NameNodes      []string          `json:"namenodes"`
	NoVerifySSL    bool              `json:"no_verify_ssl,omitempty"`
	Counters       counters.Snapshot `json:"counters"`
}

// Report records the scope, the work performed, and whether this attempt
// read every directory it had to.
func (o *Opened) Report() source.Report {
	o.Activity.Store(o.counts, 0)
	st := o.stats
	st.Counters = o.counts.Snapshot(o.off...)
	w := o.walk.Stats()
	v := st.Counters.Value
	unreadable, vanished := v("hdfs.unreadable_dirs"), v("hdfs.vanished_dirs")
	cov := source.Coverage{Target: Root(o.ns, o.prefix), Prefix: o.prefix, Unreadable: unreadable}
	if o.ended.Load() || v("tree.folders_completed")+unreadable+vanished == 1+w.Dirs-w.Excluded+w.Folders {
		cov.Complete, cov.StopReason = unreadable == 0, source.StopEndOfScope
	}
	return source.Report{Name: "hdfs", Stats: &st, Coverage: cov,
		Brief: fmt.Sprintf("files=%d dirs=%d bytes=%d unreadable_dirs=%d vanished_dirs=%d pages=%d requests=%d retries=%d failovers=%d max_folder_entries=%d peak_staged_bytes=%d",
			w.Files, w.Dirs, w.Bytes, unreadable, vanished, v("tree.pages"), v("attempts"), v("retries"), v("hdfs.failovers"), v("tree.max_folder_entries"), v("tree.peak_staged_bytes"))}
}
