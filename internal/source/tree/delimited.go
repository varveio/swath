// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package tree

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync/atomic"
	"time"
	"unsafe"

	"golang.org/x/text/unicode/norm"

	"github.com/varveio/swath/internal/counters"
	"github.com/varveio/swath/internal/schema"
	"github.com/varveio/swath/internal/source"
	"github.com/varveio/swath/internal/source/keyrange"
	"github.com/varveio/swath/internal/source/objhttp"
)

// FolderRange is a delimited listing's unit of work: one folder, named by
// its key prefix ("" at the bucket's root, else ending in '/'), read whole.
type FolderRange = Range[struct{}, struct{}]

// FolderPage is one answer of a delimited listing of a folder (delimiter
// '/'), as the service sent it: the objects directly in the folder, keyed
// with their payloads, and its child folders (common prefixes), each
// spelled as returned. Dirs are child folders that have rows of their own (a
// filesystem's directories), keyed as Folders are: each row is emitted, then
// its subtree. Truncated says the folder continues from Token. Retained is
// what the page's strings hold in memory (a decoded page's arena, which
// keeps its encoded size), for the staging account; 0 counts their lengths
// (and DelimitedOptions.Bytes).
type FolderPage[P any] struct {
	Objects   []schema.Row[P]
	Folders   []string
	Dirs      []schema.Row[P]
	Truncated bool
	Token     string
	Retained  int64
}

// FolderLister is a provider's delimited list call: the entries directly
// below prefix, from the folder's first page (token "") or from the
// service's own continuation token, never from a start key. The provider
// maps each object to its row, as its key-range listing does; the reader
// owns order, validation and splicing.
type FolderLister[P any] interface {
	ListFolder(ctx context.Context, prefix, token string) (*FolderPage[P], error)
}

// Default staging bounds of a delimited listing (DelimitedOptions).
const (
	DefaultFolderBytes  int64 = 64 << 20
	DefaultStagingBytes int64 = 256 << 20
)

// DelimitedOptions configure a Delimited reader.
type DelimitedOptions[P any] struct {
	// Select is the scope: the keys that start with it, raw bytes. The
	// walk starts at its deepest folder (Select up to its last '/') and
	// keeps from that folder only the objects and child folders whose
	// keys start with Select; below them every key does.
	Select string
	// ExactPrefixes declares that the service matches and folds prefixes by
	// raw bytes without normalizing names. Partial scopes can then skip
	// out-of-scope folders even when their normalized names overlap.
	ExactPrefixes bool
	// FolderBytes bounds what one folder stages while it is read whole
	// (0: DefaultFolderBytes); StagingBytes bounds what every folder
	// being read stages at once (0: DefaultStagingBytes). A folder that
	// would pass either stops the listing (FolderLimitError).
	FolderBytes, StagingBytes int64
	// Bytes is a row's payload bytes held beyond its key and the row
	// itself (its strings), for the staging account of a page that does
	// not say what it retains (FolderPage.Retained); nil counts none.
	Bytes func(*P) int64
	// Requeue reports a failed page the reader asks again after a
	// backoff, as the range engine requeues one (nil: none).
	Requeue func(error) bool
	// Skip decides on a folder whose listing failed: ok leaves out all of
	// it, entries of earlier pages included, and the walk goes on. unread
	// is why a folder that is there could not be read (source.Unreader),
	// nil for one that is gone. Nil Skip: every failure stops the walk.
	Skip func(folder string, err error) (unread error, ok bool)
	// Counters is the table that holds DelimitedCounters from Base.
	Counters *counters.Set
	Base     counters.ID
}

// DelimitedCounters are a delimited listing's counters, which a provider
// places in its table at DelimitedOptions.Base.
var DelimitedCounters = []counters.Def{
	{Key: "tree.folders_started", Kind: counters.Count, Unit: "folders", Help: "folders whose listing began (the walk's root and every child folder)"},
	{Key: "tree.folders_completed", Kind: counters.Count, Unit: "folders", Help: "folders read whole, checked, sorted and handed on"},
	{Key: "tree.pages", Kind: counters.Count, Unit: "pages", Help: "delimited listing pages answered (a page the client retried is one)"},
	{Key: "tree.empty_pages", Kind: counters.Count, Unit: "pages", Help: "continuing pages that held no entry"},
	{Key: "tree.requeues", Kind: counters.Count, Unit: "pages", Help: "pages asked again, after a backoff, once the HTTP client's retries were exhausted on a transient failure"},
	{Key: "tree.objects", Kind: counters.Count, Unit: "objects", Help: "objects listed, the scope's and those of the start folder outside it"},
	{Key: "tree.prefixes", Kind: counters.Count, Unit: "folders", Help: "child folders (common prefixes, or a filesystem's directories) listed"},
	{Key: "tree.markers", Kind: counters.Count, Unit: "objects", Help: "objects whose key is their folder's own prefix (folder markers), emitted as rows in that folder"},
	{Key: "tree.empty_segments", Kind: counters.Count, Unit: "folders", Help: "child folders whose last segment is empty (a//), walked as any other"},
	{Key: "tree.non_nfc_names", Kind: counters.Count, Unit: "entries", Help: "entries whose name below the folder is not in Unicode NFC: where a store that matches names in NFC can merge two spellings of one folder"},
	{Key: "tree.out_of_scope", Kind: counters.Count, Unit: "entries", Help: "entries of the start folder whose keys do not start with the source prefix: left out, not walked"},
	{Key: "tree.max_folder_entries", Kind: counters.Max, Unit: "entries", Help: "the most entries (objects and child folders) of one folder"},
	{Key: "tree.max_folder_bytes", Kind: counters.Max, Unit: "bytes", Help: "the most one folder staged (what its pages' strings retain, or their lengths; entries; tokens: an estimate)"},
	{Key: "tree.peak_staged_bytes", Kind: counters.Max, Unit: "bytes", Help: "the most every folder being read staged at once"},
	{Key: "tree.limit.folder_bytes", Kind: counters.Max, Unit: "bytes", Help: "the bound on one folder's staging: a folder past it stops the run (folder_limit)"},
	{Key: "tree.limit.staging_bytes", Kind: counters.Max, Unit: "bytes", Help: "the bound on every folder's staging at once: a folder that would pass it stops the run (folder_limit)"},
	{Key: "tree.budget_refusals", Kind: counters.Count, Unit: "folders", Help: "folders stopped at a staging bound"},
	{Key: "tree.sort_ns", Kind: counters.Count, Unit: "ns", Help: "time spent sorting folders' entries by raw bytes, summed"},
	{Key: "tree.violations.raw_prefix", Kind: counters.Count, Unit: "entries", Help: "an object or child folder whose raw bytes do not start with its folder's (a store that matched the prefix another way): the run stops, protocol"},
	{Key: "tree.violations.delimiter", Kind: counters.Count, Unit: "entries", Help: "an object with a '/' below its folder, or a child folder that is not one segment and a '/': the run stops, protocol"},
	{Key: "tree.violations.self_reference", Kind: counters.Count, Unit: "entries", Help: "a child folder equal to its own folder: the run stops, protocol"},
	{Key: "tree.violations.empty_key", Kind: counters.Count, Unit: "entries", Help: "an object with an empty key: the run stops, protocol"},
	{Key: "tree.violations.duplicate", Kind: counters.Count, Unit: "entries", Help: "an entry listed twice in one folder: the run stops, protocol"},
	{Key: "tree.violations.scope_alias", Kind: counters.Count, Unit: "folders", Help: "a child folder of the start folder outside a source prefix not ending in '/' whose name, decomposed (NFD), begins with the prefix's remainder up to its last starter: it could hold keys of the prefix under another spelling, and the run stops before listing it, protocol"},
	{Key: "tree.violations.token", Kind: counters.Count, Unit: "pages", Help: "a truncated page without a continuation token, or with one the folder already returned: the run stops, protocol"},
	{Key: "tree.scope_exact_prefixes", Kind: counters.Count, Unit: "scopes", Help: "partial scopes filtered by raw bytes on a service that matches and folds prefixes without normalizing names"},
	{Key: "tree.scope_exact_aliases", Kind: counters.Count, Unit: "folders", Help: "out-of-scope folders skipped on a byte-exact service whose normalized names could overlap the partial prefix"},
	{Key: "tree.resume_folders_reread", Kind: counters.Count, Unit: "folders", Help: "folders on the path to a resumed run's last published key, read whole again to drop what sorts at or before it"},
	{Key: "tree.resume_skipped_folders", Kind: counters.Count, Unit: "folders", Help: "child folders wholly before a resumed run's last published key: left out without a request"},
	{Key: "tree.resume_checked_folders", Kind: counters.Count, Unit: "folders", Help: "folders wholly before a resumed run's last published key that are read again to be checked, nothing of them emitted: those whose name may have another Unicode spelling, and every folder below one"},
	{Key: "tree.resume_skipped_objects", Kind: counters.Count, Unit: "objects", Help: "objects listed again by a resumed run at or before its last published key: left out"},
}

const (
	cFoldersStarted = iota
	cFoldersCompleted
	cPages
	cEmptyPages
	cRequeues
	cObjects
	cPrefixes
	cMarkers
	cEmptySegments
	cNonNFC
	cOutOfScope
	cMaxFolderEntries
	cMaxFolderBytes
	cPeakStaged
	cLimitFolder
	cLimitStaging
	cBudgetRefusals
	cSortNs
	cViolationPrefix
	cViolationDelimiter
	cViolationSelf
	cViolationEmptyKey
	cViolationDuplicate
	cViolationScopeAlias
	cViolationToken
	cScopeExactPrefixes
	cScopeExactAliases
	cResumeReread
	cResumeSkippedFolders
	cResumeCheckedFolders
	cResumeSkippedObjects
	numDelimitedCounters
)

// FolderLimitError stops a delimited listing whose folder would stage
// more than a bound allows (DelimitedOptions): the folder alone
// (FolderBytes), or every folder being read at once (Staging).
type FolderLimitError struct {
	Folder  string
	Limit   int64
	Staging bool
}

func (e *FolderLimitError) Error() string {
	if e.Staging {
		return fmt.Sprintf("tree listing: the folders being read at once would hold more than %d MiB of entries while reading folder %+q (fewer --workers read fewer folders at once)",
			e.Limit>>20, e.Folder)
	}
	return fmt.Sprintf("tree listing: folder %+q holds more than %d MiB of entries, the most one folder is read with: a folder is listed whole and sorted in memory",
		e.Folder, e.Limit>>20)
}

// Class names the failure for the run's outcome (its cause).
func (e *FolderLimitError) Class() string { return "folder_limit" }

// Unresumable reports that a resume would stop the same way: one folder's
// bound is fixed and the folder is listed whole again. The bound on the
// folders read at once is not, since fewer workers read fewer.
func (e *FolderLimitError) Unresumable() bool { return !e.Staging }

// Delimited is the tree reader of a store listed one folder at a time by
// continuation tokens only, whose pages need not be in byte order (an
// object store's delimited listing): a range is a folder, read whole,
// checked, sorted by raw bytes and handed on, each child folder spliced in
// at its key (Out.Folder) and listed by its prefix exactly as the service
// returned it. It implements Reader for a Walker over FolderRange.
type Delimited[P any] struct {
	l   FolderLister[P]
	opt DelimitedOptions[P]

	// after is the key a restarted walk lists after (Restart), when
	// restarted: set before the walk starts, read-only during it.
	after     string
	restarted bool

	staged                atomic.Int64 // what the folders being read hold now
	advanced, emptyChains atomic.Int64 // Frontier
}

var _ Reader[struct{}, struct{}, int] = (*Delimited[int])(nil)

// NewDelimited reads folders through l.
func NewDelimited[P any](l FolderLister[P], opt DelimitedOptions[P]) *Delimited[P] {
	if opt.FolderBytes <= 0 {
		opt.FolderBytes = DefaultFolderBytes
	}
	if opt.StagingBytes <= 0 {
		opt.StagingBytes = DefaultStagingBytes
	}
	if opt.Counters == nil {
		opt.Counters = counters.New(DelimitedCounters)
		opt.Base = 0
	}
	d := &Delimited[P]{l: l, opt: opt}
	d.set(cLimitFolder, opt.FolderBytes)
	d.set(cLimitStaging, opt.StagingBytes)
	return d
}

// Root is the walk's first folder: the scope's deepest folder.
func (d *Delimited[P]) Root() FolderRange {
	return FolderRange{Prefix: d.opt.Select[:strings.LastIndexByte(d.opt.Select, '/')+1]}
}

// Restart makes the walk emit only the keys that sort after key after, a
// key of the scope a previous walk emitted (a journaled run's last
// published key; source.Resumable's contract). It must be called before
// the walk starts. The walk still starts at Root and reads whole every
// folder on the path down to after (resume): no listing is ever started
// at a key.
func (d *Delimited[P]) Restart(after string) error {
	if !strings.HasPrefix(after, d.opt.Select) {
		return fmt.Errorf("tree listing: cannot restart after %+q: it is not a key of the scope %+q", after, d.opt.Select)
	}
	d.after, d.restarted = after, true
	return nil
}

// Staged is what the folders being read hold now (0 once every Read has
// returned).
func (d *Delimited[P]) Staged() int64 { return d.staged.Load() }

// Frontier is the walk's progress for the watchdog (source.Advancing):
// pages that held an entry or ended a folder, plus empty continuing pages
// within the first keyrange.EmptyChainLive of their run; emptyChained
// counts the empty pages past it.
func (d *Delimited[P]) Frontier() (advanced, emptyChained int64) {
	return d.advanced.Load(), d.emptyChains.Load()
}

func (d *Delimited[P]) inc(c int)          { d.opt.Counters.Inc(d.opt.Base + counters.ID(c)) }
func (d *Delimited[P]) add(c int, n int64) { d.opt.Counters.Add(d.opt.Base+counters.ID(c), n) }
func (d *Delimited[P]) max(c int, n int64) { d.opt.Counters.Max(d.opt.Base+counters.ID(c), n) }
func (d *Delimited[P]) set(c int, n int64) { d.opt.Counters.Set(d.opt.Base+counters.ID(c), n) }
func (d *Delimited[P]) violation(c int, f string, a ...any) error {
	d.inc(c)
	return source.Violation(fmt.Errorf("%w: "+f, append([]any{errInvalidFolder}, a...)...))
}

// errInvalidFolder heads every validation failure's message.
var errInvalidFolder = errors.New("delimited listing breaks its folder's structure")

// entry is one staged entry of a folder: an object's row, or a child
// folder keyed by its prefix (folder set), which has a row of its own when
// dir is set too, and else no payload. emitted says that an earlier walk
// emitted that row (resume): the folder alone is walked.
type entry[P any] struct {
	row                  schema.Row[P]
	folder, dir, emitted bool
}

// Read lists the folder r.Prefix whole, checks it, sorts it and hands it
// on (list). In the start folder of a scope that does not end in '/', only
// the entries whose raw bytes start with the scope are kept (scope).
func (d *Delimited[P]) Read(ctx context.Context, r FolderRange, out *Out[struct{}, struct{}, P]) error {
	d.inc(cFoldersStarted)
	var held int64
	defer func() { d.staged.Add(-held) }()
	entries, err := d.list(ctx, r.Prefix, &held)
	if err != nil && d.opt.Skip != nil {
		if unread, ok := d.opt.Skip(r.Prefix, err); ok {
			if unread != nil {
				out.Unread(r.Prefix, unread)
			}
			return nil
		}
	}
	if err != nil {
		return err
	}
	if len(d.opt.Select) > len(r.Prefix) {
		if entries, err = d.scope(r.Prefix, entries); err != nil {
			return err
		}
	}
	if d.restarted {
		entries = d.resume(r.Prefix, entries)
	}
	if err := emit(out, r.Prefix, entries); err != nil {
		return err
	}
	d.inc(cFoldersCompleted)
	return nil
}

// list reads the folder prefix whole, its staging charged to *held, and
// returns its entries sorted by raw bytes. Validation stops the run
// (protocol) rather than drop a row:
//
//   - every object key and child folder starts with the folder's raw
//     prefix bytes (a store that matched the prefix in another form, such
//     as Unicode NFC, returns keys that do not);
//   - an object key is not empty and holds no '/' after the prefix: with
//     delimiter '/' every key that does is rolled into a child folder, and
//     the folder's own marker (key equal to the prefix) has an empty
//     remainder;
//   - a child folder is the prefix, one segment without '/' (possibly
//     empty) and one '/', and is not the folder itself;
//   - no entry is listed twice in the folder, across its pages;
//   - a truncated page has a continuation token the folder has not
//     returned before; a terminal page needs none.
//
// No start key is ever sent: each page continues from the service's own
// token. Keys in messages are quoted with %+q, so that two spellings of
// one name (NFC and NFD) read apart.
func (d *Delimited[P]) list(ctx context.Context, prefix string, held *int64) ([]entry[P], error) {
	var entries []entry[P]
	seen := map[string]struct{}{}
	token, empty := "", 0
	var wait time.Duration
	var malformed objhttp.MalformedRounds
	for {
		pg, err := d.l.ListFolder(ctx, prefix, token)
		if err != nil && ctx.Err() != nil && !errors.Is(err, source.ErrProtocol) {
			return nil, context.Cause(ctx)
		}
		err = malformed.Failed(err)
		if d.opt.Requeue != nil && err != nil && d.opt.Requeue(err) {
			d.inc(cRequeues)
			if err := keyrange.RequeueBackoff(ctx, &wait); err != nil {
				return nil, err
			}
			continue
		}
		if err == nil {
			err = d.page(prefix, pg, held, len(seen))
		}
		if err != nil {
			return nil, err
		}
		wait, malformed = 0, 0
		for i := range pg.Objects {
			entries = append(entries, entry[P]{row: pg.Objects[i]})
		}
		for _, f := range pg.Folders {
			entries = append(entries, entry[P]{row: schema.Row[P]{Key: f}, folder: true})
		}
		for i := range pg.Dirs {
			entries = append(entries, entry[P]{row: pg.Dirs[i], folder: true, dir: true})
		}

		if len(pg.Objects)+len(pg.Folders)+len(pg.Dirs) > 0 || !pg.Truncated {
			empty = 0
			d.advanced.Add(1)
		} else {
			d.inc(cEmptyPages)
			if empty++; empty <= keyrange.EmptyChainLive {
				d.advanced.Add(1)
			} else {
				d.emptyChains.Add(1)
			}
		}
		if !pg.Truncated {
			break
		}
		if pg.Token == "" {
			return nil, d.violation(cViolationToken, "a truncated page of folder %+q has no continuation token", prefix)
		}
		if _, dup := seen[pg.Token]; dup {
			return nil, d.violation(cViolationToken, "folder %+q returned a continuation token twice", prefix)
		}
		token = strings.Clone(pg.Token) // the history keeps no page's arena
		seen[token] = struct{}{}
	}

	start := time.Now()
	sortEntries(entries)
	d.add(cSortNs, int64(time.Since(start)))
	d.max(cMaxFolderEntries, int64(len(entries)))
	for i := range entries {
		if i > 0 && entries[i].row.Key == entries[i-1].row.Key {
			return nil, d.violation(cViolationDuplicate, "%+q is listed twice in folder %+q", entries[i].row.Key, prefix)
		}
		if seg := entries[i].row.Key[len(prefix):]; !norm.NFC.IsNormalString(seg) {
			d.inc(cNonNFC)
		}
	}
	return entries, nil
}

// page checks one page of folder prefix and charges what it stages to
// *held (and the reader's total): what its strings retain (or their
// lengths), its entries, and the token it adds to the history.
func (d *Delimited[P]) page(prefix string, pg *FolderPage[P], held *int64, tokens int) error {
	d.inc(cPages)
	n := pg.Retained
	for i := range pg.Objects {
		row := &pg.Objects[i]
		key := row.Key
		switch {
		case key == "":
			return d.violation(cViolationEmptyKey, "an object with an empty key in folder %+q", prefix)
		case !strings.HasPrefix(key, prefix):
			return d.violation(cViolationPrefix, "object %+q is not in folder %+q by its raw bytes", key, prefix)
		case strings.IndexByte(key[len(prefix):], '/') >= 0:
			return d.violation(cViolationDelimiter, "object %+q has a '/' below folder %+q", key, prefix)
		}
		if key == prefix {
			d.inc(cMarkers)
		}
		n += entryBytes[P]()
		if pg.Retained == 0 {
			n += int64(len(key))
			if d.opt.Bytes != nil {
				n += d.opt.Bytes(&row.Data)
			}
		}
	}
	for _, f := range pg.Folders {
		if err := d.child(prefix, f); err != nil {
			return err
		}
		n += entryBytes[P]()
		if pg.Retained == 0 {
			n += int64(len(f))
		}
	}
	for i := range pg.Dirs {
		row := &pg.Dirs[i]
		if err := d.child(prefix, row.Key); err != nil {
			return err
		}
		n += entryBytes[P]()
		if pg.Retained == 0 {
			n += int64(len(row.Key))
			if d.opt.Bytes != nil {
				n += d.opt.Bytes(&row.Data)
			}
		}
	}
	if pg.Truncated {
		n += int64(len(pg.Token)) + int64(unsafe.Sizeof("")) + mapSlotBytes
	}
	if err := d.grow(prefix, held, n); err != nil {
		return err
	}
	d.add(cObjects, int64(len(pg.Objects)))
	d.add(cPrefixes, int64(len(pg.Folders)+len(pg.Dirs)))
	return nil
}

// child checks the key of a child folder of prefix.
func (d *Delimited[P]) child(prefix, key string) error {
	switch rest, ok := strings.CutPrefix(key, prefix); {
	case !ok:
		return d.violation(cViolationPrefix, "child folder %+q is not in folder %+q by its raw bytes", key, prefix)
	case rest == "":
		return d.violation(cViolationSelf, "folder %+q lists itself as a child", prefix)
	case strings.IndexByte(rest, '/') != len(rest)-1:
		return d.violation(cViolationDelimiter, "child folder %+q is not one segment and a '/' below folder %+q", key, prefix)
	case rest == "/":
		d.inc(cEmptySegments)
	}
	return nil
}

// mapSlotBytes is a token history entry's share of its map, an estimate.
const mapSlotBytes = 16

// grow charges n more bytes to folder prefix (*held) and to the reader's
// total, or refuses them: staging never waits.
func (d *Delimited[P]) grow(prefix string, held *int64, n int64) error {
	if *held+n > d.opt.FolderBytes {
		d.inc(cBudgetRefusals)
		return &FolderLimitError{Folder: prefix, Limit: d.opt.FolderBytes}
	}
	if now := d.staged.Add(n); now > d.opt.StagingBytes {
		d.staged.Add(-n)
		d.inc(cBudgetRefusals)
		return &FolderLimitError{Folder: prefix, Limit: d.opt.StagingBytes, Staging: true}
	}
	*held += n
	d.max(cMaxFolderBytes, *held)
	d.max(cPeakStaged, d.staged.Load())
	return nil
}

// scope keeps the entries of the start folder prefix whose raw bytes
// start with the scope (Select). An object outside it is left out. When
// ExactPrefixes is set, out-of-scope folders are also left out. Otherwise
// a child folder F outside it is left out unlisted unless NFD of F's
// segment starts with stem(r), r being the scope's remainder (Select after
// prefix): then F could hold a key of the scope under another spelling,
// and the run stops (protocol) before any request to F, naming F and the
// scope; a scope that ends in '/' has no such folder.
//
// Why the rule is enough: a store that groups names by their NFC form
// (R2) places a key m under F when m's segment s and F's segment are
// canonically equivalent: NFC(s) == NFC(seg F), so NFD(s) == NFD(seg F).
// If m is in the scope, s starts with r (r holds no '/'). NFD(s) is the
// canonical reordering of NFD(r)+NFD(rest), and reordering only permutes
// runs of non-starters, so NFD(r) up to and including its last starter,
// stem(r), is a prefix of NFD(s), hence of NFD(seg F). A folder whose
// NFD segment does not start with stem(r) holds no key of the scope under
// any spelling. This needs folder prefixes ending in '/' (true of every
// folder here) and NFC and NFD segmentable at '/' (no canonical
// decomposition holds '/', and '/' composes and reorders with nothing).
func (d *Delimited[P]) scope(prefix string, entries []entry[P]) ([]entry[P], error) {
	sel := d.opt.Select
	r0 := stem(sel[len(prefix):])
	if d.opt.ExactPrefixes {
		d.inc(cScopeExactPrefixes)
	}
	kept := entries[:0]
	for _, e := range entries {
		if strings.HasPrefix(e.row.Key, sel) {
			kept = append(kept, e)
			continue
		}
		d.inc(cOutOfScope)
		if e.folder && strings.HasPrefix(norm.NFD.String(e.row.Key[len(prefix):]), r0) {
			if d.opt.ExactPrefixes {
				d.inc(cScopeExactAliases)
				continue
			}
			return nil, d.violation(cViolationScopeAlias, "folder %+q, outside the scope %+q, could hold keys of the scope under another spelling (a store that matches names in Unicode NFC merges them): list a prefix that ends in '/'",
				e.row.Key, sel)
		}
	}
	clear(entries[len(kept):]) // dropped rows release their strings
	return kept, nil
}

// resume keeps the entries of folder prefix, read whole, checked and
// sorted as on any walk, that a walk restarted after key K (Restart) still
// has to emit:
//
//   - an object is kept when its key sorts after K;
//   - the child folder whose prefix K starts with holds K (K may be its
//     marker): it is kept, and its own read drops its entries up to K. A
//     row of its own (FolderPage.Dirs) sorts at or before K, so an earlier
//     walk emitted it, and it is not emitted again;
//   - any other child folder F at or before K is wholly before K: F is not
//     a prefix of K, so F and K differ at a byte within F, where F's is the
//     smaller, and every key below F shares that byte. It is dropped
//     without a request when its name is spelled once (SpelledOnce), or
//     the store matches names by their bytes (ExactPrefixes). Otherwise
//     the store may answer under F's name for a folder of another
//     spelling, whose bytes sort after K or begin K, once a key of F's
//     spelling is added between the run and its resume: the keys of that
//     folder after K, untouched, would be dropped with F. Such a folder is
//     kept, to be checked;
//   - a child folder after K is wholly after it, by the same argument, and
//     is kept: it is read as on a first walk, checks included.
//
// A folder kept to be checked is read whole, with every folder below it,
// whatever their names, and emits nothing: every key below a folder that
// passes starts with that folder's raw bytes at every level (list), so
// lies before K, and a key of another spelling stops the run (protocol) as
// it stops a first walk. Its objects are dropped and its child folders
// kept for the same check.
//
// So the folders read again are K's ancestors and K's own folder, one per
// '/' of K below the walk's root, plus one, and the subtrees kept to be
// checked: none in a bucket whose folder names before K are spelled once.
//
// The keys emitted are those of an unrestarted walk that sort after K, in
// the same order, provided the store answers each folder as it did; where
// it does not, a key present throughout that sorts after K is emitted or
// the run stops. A dropped folder's name is spelled once, so the store
// groups under it only keys that start with its bytes.
func (d *Delimited[P]) resume(prefix string, entries []entry[P]) []entry[P] {
	k := d.after
	if !strings.HasPrefix(k, prefix) {
		if prefix > k {
			return entries
		}
		// A folder wholly before K, read to be checked: so is every
		// folder below it, and nothing of it is emitted.
		kept := entries[:0]
		for _, e := range entries {
			if e.folder {
				d.inc(cResumeCheckedFolders)
				e.emitted = e.dir
				kept = append(kept, e)
			}
		}
		clear(entries[len(kept):])
		return kept
	}
	d.inc(cResumeReread)
	kept := entries[:0]
	for _, e := range entries {
		switch {
		case e.folder && strings.HasPrefix(k, e.row.Key):
			e.emitted = e.dir
			kept = append(kept, e)
		case e.row.Key > k:
			kept = append(kept, e)
		case e.folder && !d.opt.ExactPrefixes && !SpelledOnce(e.row.Key[len(prefix):]):
			d.inc(cResumeCheckedFolders)
			e.emitted = e.dir
			kept = append(kept, e)
		case e.folder:
			d.inc(cResumeSkippedFolders)
		default:
			d.inc(cResumeSkippedObjects)
		}
	}
	clear(entries[len(kept):]) // dropped rows release their strings
	return kept
}

// stem is NFD(r) up to and including its last starter (canonical
// combining class 0): the part canonical reordering cannot move when more
// text follows r. "" when r has no starter.
func stem(r string) string {
	n := norm.NFD.String(r)
	end := 0
	for i := 0; i < len(n); {
		p := norm.NFD.PropertiesString(n[i:])
		size := max(p.Size(), 1)
		if p.CCC() == 0 {
			end = i + size
		}
		i += size
	}
	return n[:end]
}

// emit hands the sorted folder prefix on: runs of rows, an object's a Leaf
// and a directory's a Descend, and each child folder without a row to emit
// spliced in at its key. Of the rows only a directory's key has a '/' past
// prefix (page).
func emit[P any](out *Out[struct{}, struct{}, P], prefix string, entries []entry[P]) error {
	walk := func(r *schema.Row[P]) (struct{}, Walk) {
		if len(r.Key) > len(prefix) && r.Key[len(r.Key)-1] == '/' {
			return struct{}{}, Descend
		}
		return struct{}{}, Leaf
	}
	rows := make([]schema.Row[P], 0, len(entries))
	start := 0
	for i := range entries {
		if e := &entries[i]; !e.folder || e.dir && !e.emitted {
			rows = append(rows, entries[i].row)
			continue
		}
		if len(rows) > start {
			if err := out.Rows(rows[start:len(rows):len(rows)], walk); err != nil {
				return err
			}
			start = len(rows)
		}
		descend := out.Folder
		if entries[i].emitted {
			descend = out.Reenter
		}
		if err := descend(struct{}{}, entries[i].row.Key); err != nil {
			return err
		}
	}
	if len(rows) > start {
		return out.Rows(rows[start:], walk)
	}
	return nil
}

// sortEntries sorts a folder's entries by key, unsigned byte order: a
// child folder by its prefix, which ends in '/', so it sorts where its
// subtree's keys belong.
func sortEntries[P any](entries []entry[P]) {
	slices.SortFunc(entries, func(a, b entry[P]) int { return strings.Compare(a.row.Key, b.row.Key) })
}

// entryBytes is what one staged entry costs beside its strings: its
// staging slot and the row it becomes.
func entryBytes[P any]() int64 {
	return 2 * int64(unsafe.Sizeof(entry[P]{}))
}
