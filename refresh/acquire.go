// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package refresh

import (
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
	"github.com/varveio/swath/internal/schema"
	"github.com/varveio/swath/internal/source"
	"github.com/varveio/swath/objfile"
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
	l       bind.Listing
	rule    keyRule
	prefix  string
	budget  int64
	st      *staging
	emitter emitter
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
	out.summary.Complete, out.summary.Evidence.Unlocated = true, &unlocated
	whole := window{started, finished}
	out.windows = append(out.windows, slices.Repeat([]window{whole}, len(r.rule.replaced(r.prefix))-len(out.windows))...)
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
		dirs = append(above(r.prefix), r.prefix)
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

	var stats order.Stats
	shared := &order.Shared{}
	sink := &checked{prefix: r.prefix, links: r.links}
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
func (r *reading) proven(stats order.Stats, routed int64, parts []stagedPart) error {
	cov := r.l.Report().Coverage
	var written int64
	for _, p := range parts {
		written += p.Rows
	}
	switch {
	case !cov.Complete || cov.StopReason != source.StopEndOfScope || cov.Unreadable != 0:
		return fmt.Errorf("%w: the listing did not read its whole scope (%d entries unread)", ErrIncompleteWalk, cov.Unreadable)
	case cov.Prefix != r.prefix:
		return fmt.Errorf("%w: the listing's scope is not the prefix", ErrIncompleteWalk)
	case r.emitter.unread != 0:
		return fmt.Errorf("%w: the listing went on past %d places it could not read", ErrIncompleteWalk, r.emitter.unread)
	case stats.Received != stats.Rows || stats.Rows != routed || routed != written:
		return fmt.Errorf("%w: %d rows listed, %d ordered, %d routed, %d written", ErrIncompleteWalk, stats.Received, stats.Rows, routed, written)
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
	links  *linkCheck
	rows   int64
}

func (c *checked) Write(ctx context.Context, segs [][]schema.Row[schema.Ref]) error {
	for _, seg := range segs {
		for i := range seg {
			row := &seg[i]
			if !strings.HasPrefix(row.Key, c.prefix) {
				return fmt.Errorf("%w: the listing handed on a row outside the prefix", ErrIncompleteWalk)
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

// emitter hands a preparation's batches to Request.Emit, one at a time
// from the goroutine that prepares, and counts what Emit accepted.
type emitter struct {
	emit            func(listing.WalkBatch) error // nil: none
	entries, unread int64
	local           bool
	// err is Emit's error, which stops the preparation.
	err error

	// mu guards the places the listing's workers could not read, until
	// the preparing goroutine hands them on.
	mu      sync.Mutex
	pending []listing.Unread
}

// entriesOf hands on a batch of entries, after the Unread that came
// before it.
func (e *emitter) entriesOf(entries []listing.Entry) error {
	if err := e.flush(); err != nil {
		return err
	}
	// Local live reads retain sub-microsecond timestamps. Emit uses
	// the precision of the parts written by the same refresh.
	if e.local && e.emit != nil {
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

// unreadAt keeps a place a worker could not read for flush. It is called
// concurrently.
func (e *emitter) unreadAt(u listing.Unread) {
	e.mu.Lock()
	e.pending = append(e.pending, u)
	e.mu.Unlock()
}

// flush hands on each Unread kept, in a batch of its own.
func (e *emitter) flush() error {
	e.mu.Lock()
	pending := e.pending
	e.pending = nil
	e.mu.Unlock()

	for _, u := range pending {
		if err := e.send(listing.WalkBatch{Unread: []listing.Unread{u}}); err != nil {
			return err
		}
		e.unread++
	}
	return nil
}

func (e *emitter) send(b listing.WalkBatch) error {
	if e.err != nil {
		return e.err
	}
	if e.emit != nil {
		e.err = e.emit(b)
	}
	return e.err
}
