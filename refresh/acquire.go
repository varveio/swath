// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package refresh

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"runtime"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/varveio/swath/internal/bind"
	"github.com/varveio/swath/internal/dataset"
	"github.com/varveio/swath/internal/order"
	"github.com/varveio/swath/internal/parquetout"
	"github.com/varveio/swath/internal/places"
	"github.com/varveio/swath/internal/schema"
	"github.com/varveio/swath/internal/source"
	"github.com/varveio/swath/objfile"
	"github.com/varveio/swath/reader"
	"github.com/varveio/swath/reader/listing"
)

// partSize is the encoded bytes a part is cut at: a listing's default.
// Tests lower it.
var partSize int64 = parquetout.DefaultPartSize

// ordered, when a test sets it, is told the order stage's account of each
// listing that ran.
var ordered func(order.Stats)

// maxEncoders is the most parts encoded at once, once listing has ended;
// one is encoded at a time until then.
const maxEncoders = 4

// read is what one preparation read of its prefix.
type read struct {
	// summary is the read's, as a walk's: the entries and Unread handed
	// to Emit, and the window of the whole read.
	summary listing.WalkSummary
	// absent: nothing is at the prefix.
	absent bool
	// completeButOwn: the read read every entry under its prefix but
	// the listing's own output it left out (Result.CompleteButLeftOut).
	completeButOwn bool
	// gaps are the places the read could not read and went on past, as
	// the walked range records them (Request.AllowUnread).
	gaps gaps
	// windows are when the read that restated each replaced range ran,
	// in the ranges' order (keyRule.replaced).
	windows []window
	// parts are the staged parts of the rows read, in key order, each
	// with its temporary file.
	parts []stagedPart
}

// stagedPart is a part a router wrote into a staging: the part and its
// temporary file's name.
type stagedPart struct {
	dataset.Part
	tmp string
}

// reading is one preparation's read of its prefix: the listing to run,
// where its parts go and what Emit is handed.
type reading struct {
	l      bind.Listing
	rule   keyRule
	prefix string
	scope  string // the tree's directory the listing is of (admitScope)
	// own are the listing's own output directories the walked range holds
	// (admitCoverage), which the read leaves out (leaveOut, checked).
	own     []string
	budget  int64
	st      *staging
	emitter emitter
	// allowUnread: a listing that could not read some places it located
	// proves the rest of the prefix (Request.AllowUnread).
	allowUnread bool
	// allowOtherDevice: without allowUnread, a listing whose only places
	// are directories on another device proves the rest of the prefix
	// (Request.AllowOtherDevice).
	allowOtherDevice bool
	// links are the listing's link rows and their collected target
	// (linkCheck); nil when the listing collected none.
	links *linkCheck
}

// run reads the prefix once and stages its rows as parts, in key order.
//
// A listing of a tree from one of its directories (bind.Keyed) lists no
// row for that directory, so its row is read first, through the
// listing's lookup of its key: a prefix nothing is at is absent, and is
// not listed; one that names something other than a directory, or is not
// reached, is ErrIncompleteWalk. With entry keys the directories above
// the prefix are read the same way before it, each dated by its own read:
// one that is absent, not a directory or not reached is ErrIncompleteWalk.
// The rows looked up are one small part, before the listing's.
//
// The listing then runs through the order stage into a part router of its
// own schema (list), and must prove its scope (proven). A listing that
// lists the key at its prefix with the rest (a flat object store's) is
// absent when it lists nothing. The summary is returned with an error
// too.
func (r *reading) run(ctx context.Context) (read, error) {
	started := time.Now()
	_, keyed := r.l.(bind.Keyed)
	out, rows, err := r.lookups(ctx)
	if err == nil && !out.absent {
		var listed int64
		out.parts, listed, err = r.list(ctx)
		out.absent = err == nil && !keyed && listed == 0
	}
	if err == nil && len(rows) > 0 {
		var top []stagedPart
		top, err = r.stage(ctx, nil, func(ctx context.Context, router *parquetout.Router[schema.Ref]) error {
			return router.Write(ctx, [][]schema.Row[schema.Ref]{rows})
		})
		out.parts = append(top, out.parts...)
	}
	finished := time.Now()

	out.summary = listing.WalkSummary{Entries: r.emitter.entries, Unread: r.emitter.unread, Evidence: listing.Evidence{Started: &started, Finished: &finished}}
	switch {
	case r.emitter.err != nil:
		return out, r.emitter.err
	case ctx.Err() != nil:
		return out, ctx.Err()
	case err != nil:
		return out, err
	}
	var unlocated int64
	out.summary.Complete, out.summary.Evidence.Unlocated = r.emitter.unread == 0, &unlocated
	if len(r.own) > 0 {
		// The read left out the listing's own output (reading.own): its
		// keys are not read, so the prefix is not.
		out.completeButOwn = out.summary.Complete
		out.summary.Complete, out.summary.Evidence.Unlocated = false, nil
	}
	out.gaps = r.emitter.gaps
	out.gaps.sort()
	whole := window{started, finished}
	out.windows = append(out.windows, slices.Repeat([]window{whole}, len(r.rule.replaced(r.scope, r.prefix))-len(out.windows))...)
	return out, nil
}

// lookups reads, for a listing that is a bind.Keyed, the row of the
// prefix's own directory, and with entry keys those of the directories
// above it first (run), handing Emit the prefix's entry, and returns them
// in key order with the windows of the ranges above. Any other listing
// has none.
func (r *reading) lookups(ctx context.Context) (read, []schema.Row[schema.Ref], error) {
	var out read
	keyed, ok := r.l.(bind.Keyed)
	switch {
	case !ok && r.rule == entryKeys:
		return out, nil, fmt.Errorf("%w: the source's listing reads no row of a directory's own", listing.ErrUnsupported)
	case !ok:
		return out, nil, nil
	}
	dirs := []string{r.prefix}
	if r.rule == entryKeys {
		dirs = append(above(r.scope, r.prefix), r.prefix)
	}

	var rows []schema.Row[schema.Ref]
	for _, dir := range dirs {
		own := dir == r.prefix
		at := time.Now()
		f, err := keyed.Lookup(ctx, dir[:len(dir)-1])
		if err != nil {
			return out, nil, fmt.Errorf("%w: %w", ErrIncompleteWalk, objfile.RedactError(err))
		}
		switch {
		case f.State == listing.LookupAbsent && own:
			out.absent = true
			return out, rows, nil
		case f.State == listing.LookupAbsent:
			return out, nil, fmt.Errorf("%w: a directory above the prefix is not there", ErrIncompleteWalk)
		case f.State != listing.LookupPresent:
			return out, nil, fmt.Errorf("%w: a directory on the way to the prefix was not reached: %w", ErrIncompleteWalk, objfile.RedactError(f.Reason))
		case f.Row.Key != dir:
			return out, nil, fmt.Errorf("%w: the prefix, or a name above it, is not a directory", ErrIncompleteWalk)
		}
		rows = append(rows, f.Row)
		if own {
			if err := r.emitter.entriesOf([]listing.Entry{f.Entry}); err != nil {
				return out, nil, err
			}
			continue
		}
		w := window{at, time.Now()}
		out.windows = append(out.windows, w, w)
	}
	return out, rows, nil
}

// list runs the listing through the order stage into a part router and
// returns the parts and how many rows they hold. The order stage holds
// rows within the budget, the router's queues included, and spills past
// it into the staging's spill directory, in the listing's own directory
// as a listing's spill is in its dataset's, which the staging removes.
// One part is encoded at a time until listing has ended. A listing that
// fails or does not prove its scope (proven) is ErrIncompleteWalk.
func (r *reading) list(ctx context.Context) ([]stagedPart, int64, error) {
	spill, verify, err := r.st.spill()
	if err != nil {
		return nil, 0, err
	}

	// A worker that Emit fails on ends the listing by ctx.
	ctx, stop := context.WithCancel(ctx)
	defer stop()
	r.emitter.stop = stop

	var stats order.Stats
	shared := &order.Shared{}
	sink := &checked{prefix: r.prefix, own: r.own, links: r.links}
	parts, err := r.stage(ctx, shared, func(ctx context.Context, router *parquetout.Router[schema.Ref]) error {
		sink.next = router
		env := bind.Env{Order: order.Options{Workers: r.l.Workers(), Budget: r.budget, Shared: shared, SpillDir: spill, SpillVerify: verify, SpillCompress: true,
			ListingDone: func() { router.Admit() }}}

		var err error
		stats, err = r.l.Run(ctx, env, bind.Output{Rows: sink, Entries: r.emitter.entriesOf, Unread: r.emitter.unreadAt})
		if ferr := r.emitter.flush(); err == nil {
			err = ferr
		}
		if ordered != nil {
			ordered(stats)
		}
		return err
	})
	switch {
	case r.emitter.err != nil || ctx.Err() != nil:
		return nil, 0, err
	case err != nil && errors.Is(err, errStaging):
		return nil, 0, err
	case err != nil:
		return nil, 0, fmt.Errorf("%w: %w", ErrIncompleteWalk, objfile.RedactError(err))
	}
	if err := r.proven(stats, sink.rows, parts); err != nil {
		return nil, 0, err
	}
	return parts, sink.rows, nil
}

// proven refuses, with ErrIncompleteWalk, a finished listing that does
// not prove its prefix's whole content: its report must say it reached
// the end of exactly the prefix's scope and read every entry, it handed
// on no Unread, and the rows the provider emitted, the order stage handed
// on, the router took and the parts hold must be one count.
//
// With allowUnread, a listing that could not read some entries proves the
// rest of its prefix's content when it handed on the key of each (an
// Unread under the prefix): its report counts no more unreadable entries
// than the distinct places it located. A directory on another device than
// the root's, which the listing lists and does not enter, is recorded as
// a place too (reader.UnreadOtherDevice), and is no unreadable entry.
// With allowOtherDevice alone, such directories are the only places a
// listing may hand on: any other refuses it, as without either.
func (r *reading) proven(stats order.Stats, routed int64, parts []stagedPart) error {
	cov := r.l.Report().Coverage
	var written int64
	for _, p := range parts {
		written += p.Rows
	}
	g := &r.emitter.gaps
	g.sort()
	located := g.count // past the bound no key of the range is proven
	if !g.truncated {
		located = 0 // a place handed on twice counts once
		for _, u := range g.list {
			if u.Reason != reader.UnreadOtherDevice {
				located++
			}
		}
	}
	switch {
	case !r.allowUnread && (!cov.Complete || cov.StopReason != source.StopEndOfScope || cov.Unreadable != 0):
		return fmt.Errorf("%w: the listing did not read its whole scope (%d entries unread)", ErrIncompleteWalk, cov.Unreadable)
	case r.allowUnread && (cov.StopReason != source.StopEndOfScope || !cov.Complete && cov.Unreadable == 0):
		return fmt.Errorf("%w: the listing did not reach the end of its scope", ErrIncompleteWalk)
	case cov.Prefix != r.prefix:
		return fmt.Errorf("%w: the listing's scope is not the prefix", ErrIncompleteWalk)
	case !r.allowUnread && !r.allowOtherDevice && r.emitter.unread != 0:
		return fmt.Errorf("%w: the listing went on past %d places it could not read", ErrIncompleteWalk, r.emitter.unread)
	case !r.allowUnread && r.allowOtherDevice && g.count != 0:
		return fmt.Errorf("%w: the listing went on past %d places it could not read", ErrIncompleteWalk, g.count)
	case g.outside != 0:
		return fmt.Errorf("%w: the listing handed on %d places it could not read outside the prefix", ErrIncompleteWalk, g.outside)
	case cov.Unreadable > located:
		return fmt.Errorf("%w: the listing could not read %d entries and located %d", ErrIncompleteWalk, cov.Unreadable, located)
	case stats.Received != stats.Rows || stats.Rows != routed || routed != written:
		return fmt.Errorf("%w: %d rows listed, %d ordered, %d routed, %d written", ErrIncompleteWalk, stats.Received, stats.Rows, routed, written)
	}
	if g.truncated {
		// The range records the listing's count of what it could not read:
		// past the bound a place handed on twice cannot be told apart.
		g.count = cov.Unreadable
	}
	return nil
}

// errStaging marks a failure to write a part, which is no failure of the
// read.
var errStaging = errors.New("refresh: writing a part")

// stage runs feed into a part router of the listing's schema whose parts
// are files of the staging, cut at partSize, and returns the parts in key
// order. The bytes queued to the router's encoders count in shared, when
// it is set. A failure of an encoder stops feed through its context, and
// is the error returned (errStaging).
func (r *reading) stage(ctx context.Context, shared *order.Shared, feed func(context.Context, *parquetout.Router[schema.Ref]) error) ([]stagedPart, error) {
	ctx, stop := context.WithCancelCause(ctx)
	defer stop(nil)

	var mu sync.Mutex
	tmp := map[string]string{} // the router's name of a part, its temporary file
	var failed error
	opt := parquetout.Options{PartSize: partSize, Encoders: 1, MaxEncoders: min(maxEncoders, runtime.GOMAXPROCS(0)),
		Create: func(ordinal int) (dataset.Artifact, error) {
			f, name, err := r.st.create(dataset.PartName(ordinal))
			if err != nil {
				return nil, err
			}
			mu.Lock()
			tmp[f.Name()] = name
			mu.Unlock()
			return f, nil
		},
		Fail: func(err error) {
			mu.Lock()
			failed = err
			mu.Unlock()
			stop(err)
		}}
	if shared != nil {
		opt.Account = shared.Add
	}
	router, err := parquetout.NewRouter(opt, r.l.Schema())
	if err != nil {
		return nil, fmt.Errorf("%w: %w", errStaging, err)
	}

	err = feed(ctx, router)
	mu.Lock()
	wrote := failed
	mu.Unlock()
	if err != nil || wrote != nil {
		router.Abort()
		if wrote != nil {
			return nil, fmt.Errorf("%w: %w", errStaging, wrote)
		}
		return nil, err
	}
	parts, err := router.Close()
	if err != nil {
		return nil, fmt.Errorf("%w: %w", errStaging, err)
	}

	out := make([]stagedPart, len(parts))
	for i, p := range parts {
		out[i] = stagedPart{Part: p, tmp: tmp[p.Path]}
	}
	return out, nil
}

// checked is the listing's sink: it counts the rows and refuses, with
// ErrIncompleteWalk, a row outside the prefix or a link row without the
// target the listing collected, then hands the rows to the router.
type checked struct {
	next   order.Sink[schema.Ref]
	prefix string
	// own are the listing's own output directories under the prefix,
	// whose keys the read leaves out (reading.own, ownRanges): a row
	// there, at its name with or without the "/" or under it, is refused,
	// never dropped or written.
	own   []string
	links *linkCheck
	rows  int64
}

func (c *checked) Write(ctx context.Context, segs [][]schema.Row[schema.Ref]) error {
	for _, seg := range segs {
		for i := range seg {
			row := &seg[i]
			if !strings.HasPrefix(row.Key, c.prefix) {
				return fmt.Errorf("%w: the listing handed on a row outside the prefix", ErrIncompleteWalk)
			}
			for _, x := range c.own {
				if strings.HasPrefix(row.Key, x) || row.Key == strings.TrimSuffix(x, "/") {
					return fmt.Errorf("%w: the listing handed on a row in the listing's own output, which it left out (%q)", ErrIncompleteWalk, x)
				}
			}
			if c.links != nil && c.links.missing(row) {
				return fmt.Errorf("%w: a symbolic link's target could not be read", ErrIncompleteWalk)
			}
		}
		c.rows += int64(len(seg))
	}
	return c.next.Write(ctx, segs)
}

// linkCheck finds the link rows of a listing that collected their
// targets: the schema's link marker and its link_target column.
type linkCheck struct {
	kind, target func(*schema.Ref) (string, bool)
	value        string
}

// linksOf is the link check of a listing of schema s that collected
// columns: nil unless s marks its links and the listing collected
// link_target.
func linksOf(s *schema.Schema[schema.Ref], columns []string) *linkCheck {
	const column = "link_target"
	if s.Links == (schema.Match{}) || !slices.Contains(columns, column) {
		return nil
	}
	c := &linkCheck{value: s.Links.Value}
	for _, col := range s.Columns {
		switch col.Name {
		case s.Links.Column:
			c.kind = col.Str
		case column:
			c.target = col.Str
		}
	}
	if c.kind == nil || c.target == nil {
		return nil
	}
	return c
}

// missing reports whether row is a link without its target.
func (c *linkCheck) missing(row *schema.Row[schema.Ref]) bool {
	if kind, ok := c.kind(&row.Data); !ok || kind != c.value {
		return false
	}
	_, ok := c.target(&row.Data)
	return !ok
}

// emitter hands a preparation's batches to Request.Emit, one at a time,
// and counts what Emit accepted. Entries come from the goroutine that
// prepares; places the listing could not read from it too, but for a
// full batch of them, which the worker that filled it hands on.
type emitter struct {
	emit func(listing.WalkBatch) error // nil: none
	// tree says the rows are a tree's (reader.SchemaSpec.Tree), whose
	// live reads may carry times finer than the parts' microseconds.
	tree bool
	// prefix is the read's.
	prefix string
	// record says to keep the places handed on in gaps.
	record bool
	// stop, if set, ends the listing when Emit fails on a worker, which
	// cannot return the error to it.
	stop func()

	// mu serializes Emit's calls, and guards the places kept for it, at
	// most maxPendingUnread, what Emit counted and kept, and its error,
	// which stops the preparation. A place is kept, handed on and counted
	// under one hold of mu, so none is held outside pending and none is
	// handed on after a batch of entries that came after it. The run
	// reads them once the listing's workers have ended.
	mu              sync.Mutex
	pending         []listing.Unread
	entries, unread int64
	err             error
	gaps            gaps
}

// errEmitPanicked is an emitter's error while Emit is in a call, and,
// with what it panicked with, after one that panicked (send). No later
// batch reaches Emit then.
var errEmitPanicked = errors.New("refresh: Emit panicked")

// maxPendingUnread is the most places an emitter keeps for Emit before
// the worker that meets one more hands them on. Tests lower it.
var maxPendingUnread = 1024

// maxUnreadListed is the most places a refreshed range lists in its
// manifest; a read that could not read more records its count alone
// (unread_truncated). Tests lower it.
var maxUnreadListed int64 = places.MaxListed

// gaps are the places a read could not read and went on past, as the
// preparing goroutine handed them on.
type gaps struct {
	// list are the places under the prefix, directories on another device
	// among them, up to maxUnreadListed; nil once there are more.
	list []reader.Unread
	// places counts the places handed on under the prefix; truncated says
	// there were more than maxUnreadListed.
	places    int64
	truncated bool
	// count counts the places the listing could not read, as handed on,
	// or once proven and truncated as the listing counted them; otherDevice the
	// directories on another device it did not enter; outside the places
	// it handed on that are not under the prefix, in neither.
	count, otherDevice, outside int64
	// countUnknown: past the bound, count is the whole read's, of which
	// this range, a piece of the walked one (leaveOut), holds part.
	countUnknown bool
}

// add keeps u, a place under prefix, by its key and its reason's class.
func (g *gaps) add(u listing.Unread, prefix string) {
	// A place that stands for a directory above the prefix, which the
	// listing could not open on its way down, is outside it too.
	if !strings.HasPrefix(string(u.Key), prefix) || errors.Is(u.Reason, source.ErrAboveScope) {
		g.outside++
		return
	}
	reason := places.ReasonOf(u.Reason)
	if reason == reader.UnreadOtherDevice {
		g.otherDevice++
	} else {
		g.count++
	}
	g.places++
	if g.truncated {
		return
	}
	if g.places > maxUnreadListed {
		g.list, g.truncated = nil, true
		return
	}
	g.list = append(g.list, reader.Unread{Key: bytes.Clone(u.Key), Reason: reason})
}

// sort puts the places in key order, each once, as a range records them:
// the listing's workers hand them on in no order.
func (g *gaps) sort() {
	g.list = places.Sorted(g.list)
}

// entriesOf hands on a batch of entries, after the Unread that came
// before it.
func (e *emitter) entriesOf(entries []listing.Entry) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	if err := e.deliver(); err != nil {
		return err
	}
	// A tree's live reads (a local one's) may retain sub-microsecond
	// timestamps. Emit uses the precision of the parts written by the
	// same refresh.
	if e.tree && e.emit != nil {
		for i := range entries {
			mtime := entries[i].LastModified
			if mtime != nil && mtime.Nanosecond()%1000 != 0 {
				stored := mtime.Truncate(time.Microsecond)
				entries[i].LastModified = &stored
			}
		}
	}
	if err := e.send(listing.WalkBatch{Entries: entries}); err != nil {
		return err
	}
	e.entries += int64(len(entries))
	return nil
}

// unreadAt keeps a place a worker could not read for the next batch of
// entries, or flush. It is called concurrently. Without Emit nothing is
// kept: the place is counted, and recorded within the bound, at once, so
// that a listing that cannot read a great many entries holds no more of
// them than the range records. With Emit, the worker whose place fills
// maxPendingUnread hands them on itself, waiting for no batch of entries
// (which may wait for it): a listing that meets a great many places and
// lists no rows holds a bounded number of them. Other workers that meet
// one wait meanwhile.
func (e *emitter) unreadAt(u listing.Unread) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.emit == nil {
		e.count(u)
		return
	}
	e.pending = append(e.pending, u)
	if len(e.pending) < maxPendingUnread {
		return
	}
	if err := e.deliver(); err != nil && e.stop != nil {
		e.stop()
	}
}

// flush hands on each Unread kept.
func (e *emitter) flush() error {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.deliver()
}

// deliver hands on each place kept in a batch of its own, and keeps none,
// under mu.
func (e *emitter) deliver() error {
	pending := e.pending
	e.pending = nil
	for _, u := range pending {
		if err := e.send(listing.WalkBatch{Unread: []listing.Unread{u}}); err != nil {
			return err
		}
		e.count(u)
	}
	return nil
}

// count counts u as handed on, and keeps it in gaps if record is set,
// under mu.
func (e *emitter) count(u listing.Unread) {
	e.unread++
	if e.record {
		e.gaps.add(u, e.prefix)
	}
}

// send hands b to Emit, under mu. A panic in Emit is its error
// (errEmitPanicked), which stops the preparation as an error it returns
// does: Emit is called from the order stage's drainer and from workers
// as well as the goroutine that called Prepare, and a panic unwinding the
// drainer would leave the stage's workers running.
func (e *emitter) send(b listing.WalkBatch) (err error) {
	if e.err != nil {
		return e.err
	}
	if e.emit != nil {
		defer func() {
			if v := recover(); v != nil {
				e.err = fmt.Errorf("%w: %v", errEmitPanicked, v)
				err = e.err
			}
		}()
		e.err = errEmitPanicked // until Emit returns
		e.err = e.emit(b)
	}
	return e.err
}
