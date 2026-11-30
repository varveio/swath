// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package refresh

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/varveio/swath/internal/live"
	"github.com/varveio/swath/internal/source/localfs"
	"github.com/varveio/swath/reader"
	"github.com/varveio/swath/reader/listing"
	"github.com/varveio/swath/source"
)

// capture retains the rows of one live walk of a local directory, and the
// rows of the directories above it, each with every column a local listing
// of the same tree writes for it. It is used once, by read.
type capture struct {
	prefix string
	store  *localfs.Live
	// linkTargets: the listing collected link_target, so a symbolic link
	// whose target the walk could not read makes the walk incomplete.
	linkTargets bool
	// names: the listing's tier is names, whose rows hold their kind alone;
	// the walk reads more, which the capture drops.
	names bool

	// mu guards what the walk's workers retain.
	mu        sync.Mutex
	remaining int64
	rows      []localfs.Row
	err       error
}

// window is when a read ran.
type window struct {
	started, finished time.Time
}

// ancestor is a directory above the walked one: its row and the window of
// the lookup that read it.
type ancestor struct {
	row localfs.Row
	window
}

// reading is what a capture read: the rows to write, in key order (the
// ancestors', then the directory's unless it is absent), each ancestor
// with its window, and the walk's summary.
type reading struct {
	rows      []localfs.Row
	ancestors []ancestor
	summary   listing.WalkSummary
	absent    bool
}

// newCapture prepares to capture the walk of prefix in src for a local
// listing that collected collected, within budget bytes of rows. A source
// local.Open did not open is listing.ErrUnsupported; a tier or column the
// walk does not read here is ErrIncompatibleDataset.
func newCapture(src *source.Source, prefix string, budget int64, collected *reader.Collected) (*capture, error) {
	opt, names, err := readAs(collected)
	if err != nil {
		return nil, err
	}
	store, err := localfs.OpenRows((*live.Source)(src).Store(), opt)
	if errors.Is(err, listing.ErrUnsupported) {
		return nil, err
	}
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrIncompatibleDataset, err)
	}
	return &capture{prefix: prefix, store: store, linkTargets: opt.LinkTarget, names: names, remaining: budget}, nil
}

// checkRoot refuses, with ErrIncompatibleDataset, a source that is not
// the listing's root by the one fact both record: the listing's
// source.uri, when it is an absolute path that names a directory now, must
// name the source's directory (the same device and inode). A URI that is
// a label, or a path that is not there or cannot be reached, checks
// nothing.
func (c *capture) checkRoot(m reader.Metadata) error {
	if m.Source == nil || m.Source.URI == nil || !filepath.IsAbs(*m.Source.URI) {
		return nil
	}
	same, err := c.store.SameDirectory(*m.Source.URI)
	if err != nil || same {
		return nil
	}
	return fmt.Errorf("%w: the listing's root path names another directory than the source's", ErrIncompatibleDataset)
}

// readAs is how a capture reads the entries of a listing that collected
// c: the walk's tier and whether it reads link targets, and whether rows
// keep their kind alone (the names tier, which a live walk does not read
// at: it stats each entry).
func readAs(c *reader.Collected) (localfs.Options, bool, error) {
	if c == nil || c.Metadata == nil {
		return localfs.Options{}, false, fmt.Errorf("%w: the manifest records no metadata tier", ErrIncompatibleDataset)
	}
	if c.Columns == nil {
		// Without the list, link targets the listing holds would be dropped.
		return localfs.Options{}, false, fmt.Errorf("%w: the manifest records no list of collected columns", ErrIncompatibleDataset)
	}
	fields, err := localfs.ParseFields(*c.Metadata)
	if err != nil {
		return localfs.Options{}, false, fmt.Errorf("%w: %w", ErrIncompatibleDataset, err)
	}
	opt := localfs.Options{Fields: fields}
	for _, col := range c.Columns {
		if col != "link_target" || fields == localfs.Names {
			return localfs.Options{}, false, fmt.Errorf("%w: a refresh does not read the column %q at the %s tier", ErrIncompatibleDataset, col, fields)
		}
		opt.LinkTarget = true
	}

	if fields == localfs.Names {
		return localfs.Options{Fields: localfs.Stat}, true, nil
	}
	return opt, false, nil
}

// read walks the capture's prefix once with workers, handing emit every
// batch, through a descent that proves the path to it and restates every
// directory above it (localfs.Live.WalkDescended), and returns the rows to
// write. The summary is the walk's whenever the walk ran, also with an
// error.
func (c *capture) read(ctx context.Context, workers int, emit func(listing.WalkBatch) error) (reading, error) {
	var emitErr error
	hand := func(b listing.WalkBatch) error {
		if emit == nil {
			return nil
		}
		emitErr = emit(b)
		return emitErr
	}
	above, summary, walkErr := c.store.WalkDescended(ctx, listing.WalkRequest{Prefix: []byte(c.prefix), Workers: workers}, hand, c.take)
	out := reading{summary: summary}
	if emitErr != nil {
		return out, emitErr
	}

	absent, err := c.check(summary, walkErr)
	if err != nil {
		return out, err
	}
	if out.ancestors, err = c.restated(above); err != nil {
		return out, err
	}
	out.absent = absent
	for _, a := range out.ancestors {
		out.rows = append(out.rows, a.row)
	}
	if !absent {
		out.rows = append(out.rows, c.rows...)
	}
	return out, nil
}

// restated is the rows of the directories above the prefix, as the walk's
// descent read them, each with the window of its read, within the
// capture's budget.
func (c *capture) restated(above []localfs.Restated) ([]ancestor, error) {
	var out []ancestor
	for i := range above {
		row, err := c.row(&above[i].Row)
		if err != nil {
			return nil, err
		}
		if err := c.charge(&row); err != nil {
			return nil, err
		}
		out = append(out, ancestor{row: row, window: window{above[i].Started, above[i].Finished}})
	}
	return out, nil
}

// ancestorsOf are the directories strictly above prefix and below the
// root, in key order: "a/" and "a/b/" for "a/b/c/".
func ancestorsOf(prefix string) []string {
	var out []string
	for i := range len(prefix) - 1 {
		if prefix[i] == '/' {
			out = append(out, prefix[:i+1])
		}
	}
	return out
}

// charge takes row's charge from the budget, or returns
// ErrRowBudgetExceeded.
func (c *capture) charge(row *localfs.Row) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.chargeLocked(row)
}

// chargeLocked is charge with mu held.
func (c *capture) chargeLocked(row *localfs.Row) error {
	charge := 128 + int64(len(row.Key)) + int64(len(row.Data.LinkTarget))
	if charge > c.remaining {
		return ErrRowBudgetExceeded
	}
	c.remaining -= charge
	return nil
}

// take retains copies of a batch of the walk's rows (localfs.Live's
// WalkRows), until one of them disqualifies the capture, which then drops
// its rows and keeps the error; the walk goes on. It is called
// concurrently from the walk's workers.
func (c *capture) take(rows []localfs.Row) {
	c.mu.Lock()
	defer c.mu.Unlock()

	for i := 0; c.err == nil && i < len(rows); i++ {
		c.err = c.add(&rows[i])
	}
	if c.err != nil {
		c.rows = nil
	}
}

// add retains a copy of r, a row of the walk; mu held.
func (c *capture) add(r *localfs.Row) error {
	key := r.Key
	if !strings.HasPrefix(key, c.prefix) {
		return fmt.Errorf("%w: a row is outside the directory", listing.ErrInvalidRequest)
	}
	if err := localfs.CheckBase(strings.TrimSuffix(key, "/") + "/"); err != nil {
		return fmt.Errorf("%w: %w", listing.ErrInvalidRequest, err)
	}
	if strings.HasSuffix(key, "/") != (r.Data.Kind == localfs.KindDir) {
		return fmt.Errorf("%w: a directory's key, and only one, ends in /", listing.ErrInvalidRequest)
	}
	row, err := c.row(r)
	if err != nil {
		return err
	}

	if err := c.chargeLocked(&row); err != nil {
		return err
	}
	c.rows = append(c.rows, row)
	return nil
}

// row is a copy of r as the listing holds it: its kind alone at the names
// tier, else every value the walk read, a FIFO, socket or device as its
// own kind, as the listing writes it. An entry of unknown kind is
// listing.ErrUnsupported, and a symbolic link without the target the
// listing collected is ErrIncompleteWalk.
func (c *capture) row(r *localfs.Row) (localfs.Row, error) {
	d := r.Data
	switch {
	case d.Kind == localfs.KindUnknown:
		return localfs.Row{}, fmt.Errorf("%w: an entry of unknown kind", listing.ErrUnsupported)
	case c.names:
		d = localfs.Entry{Kind: d.Kind}
	case d.Kind == localfs.KindSymlink && c.linkTargets && !d.Has(localfs.HasLink):
		return localfs.Row{}, fmt.Errorf("%w: a symbolic link's target could not be read", ErrIncompleteWalk)
	}
	d.LinkTarget = strings.Clone(d.LinkTarget)
	return localfs.Row{Key: strings.Clone(r.Key), Data: d}, nil
}

// check refuses a walk that is not evidence of the directory's rows, or of
// its absence, and reports whether it proved the directory absent: a walk
// whose error is listing.ErrNotFound and that found nothing. Any other
// walk error, listing.ErrNotDirectory and localfs.ErrPathNotProven
// included, is ErrIncompleteWalk; so
// is a walk that did not finish, handed on an Unread, has rows unlocated or
// lacks the directory's own row, which an empty directory has too. A
// capture the walk disqualified returns that error. It sorts the
// retained rows.
func (c *capture) check(summary listing.WalkSummary, walkErr error) (bool, error) {
	if c.err != nil {
		return false, c.err
	}
	e := summary.Evidence
	if e.Started == nil || e.Finished == nil || e.Finished.Before(*e.Started) || len(e.Scope) != 0 {
		return false, errors.Join(ErrIncompleteWalk, walkErr)
	}
	if errors.Is(walkErr, listing.ErrNotFound) && len(c.rows) == 0 && summary.Entries == 0 {
		return true, nil
	}
	if walkErr != nil {
		return false, fmt.Errorf("%w: %w", ErrIncompleteWalk, walkErr)
	}
	if !summary.Complete || summary.Unread != 0 || e.Unlocated == nil || *e.Unlocated != 0 || summary.Entries != int64(len(c.rows)) {
		return false, ErrIncompleteWalk
	}

	slices.SortFunc(c.rows, func(a, b localfs.Row) int { return strings.Compare(a.Key, b.Key) })
	if len(c.rows) == 0 || c.rows[0].Key != c.prefix || c.rows[0].Data.Kind != localfs.KindDir {
		return false, fmt.Errorf("%w: the directory's own row is missing", ErrIncompleteWalk)
	}
	for i := 1; i < len(c.rows); i++ {
		if c.rows[i-1].Key == c.rows[i].Key {
			return false, fmt.Errorf("%w: the walk repeated a key", ErrIncompleteWalk)
		}
	}
	return false, nil
}

// dated is ranges, replacedRanges' of the reading's prefix, each with the
// window of the read that restated it: two per ancestor, by its read on
// the descent, then the directory's two, by the walk. A window whose end
// precedes its start on the wall clock, which a clock stepped back during
// the read gives (the monotonic clock hides it from time.Time's
// comparisons, and a manifest keeps wall times only), dates nothing: it is
// ErrIncompleteWalk.
func (r *reading) dated(ranges []keyRange) ([]datedRange, error) {
	walk := window{*r.summary.Evidence.Started, *r.summary.Evidence.Finished}
	out := make([]datedRange, len(ranges))
	for i, kr := range ranges {
		w := walk
		if a := i / 2; a < len(r.ancestors) {
			w = r.ancestors[a].window
		}
		if w.finished.Round(0).Before(w.started.Round(0)) {
			return nil, fmt.Errorf("%w: the wall clock went back during the read (%v to %v)", ErrIncompleteWalk, w.started.Round(0), w.finished.Round(0))
		}
		out[i] = datedRange{keyRange: kr, window: w}
	}
	return out, nil
}
