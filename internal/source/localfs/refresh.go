// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

//go:build linux || darwin

package localfs

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"slices"
	"strings"
	"sync"

	"github.com/varveio/swath/internal/live"
	"github.com/varveio/swath/internal/schema"
	"github.com/varveio/swath/reader"
	"github.com/varveio/swath/reader/listing"
)

// RefreshKind is how package refresh refreshes a directory of a listing
// of the held root (live.Refreshable): the directory, every name under it
// and the directories above it, restated from one proven descent and one
// walk at the listing's tier. Linux and macOS only, where a local
// source lists.
func (l *Live) RefreshKind() live.RefreshKind { return localRefresh{store: l} }

// localRefresh is the refresh of a directory of a local listing.
type localRefresh struct {
	store *Live
}

// Replaced is the key ranges a refresh of the directory prefix replaces
// (replacedRanges) and their bytes (rangeBytes), which budget must hold.
// A prefix longer than a listing keeps a key is listing.ErrUnsupported; one
// that is not a directory's key below the root listing.ErrInvalidRequest.
func (localRefresh) Replaced(prefix string, budget int64) ([]live.KeyRange, int64, error) {
	if len(prefix) > maxKeyBytes {
		return nil, 0, fmt.Errorf("%w: the prefix passes the %d bytes a listing keeps of a key", listing.ErrUnsupported, maxKeyBytes)
	}
	if err := CheckBase(prefix); err != nil {
		return nil, 0, fmt.Errorf("%w: %w", listing.ErrInvalidRequest, err)
	}
	held := rangeBytes(prefix)
	if held > budget {
		return nil, 0, fmt.Errorf("%w: the replaced key ranges alone", live.ErrRefreshBudget)
	}
	return replacedRanges(prefix), held, nil
}

// rangeBytes is the bytes of the key ranges a refresh of prefix replaces
// (replacedRanges), counted before they are built: four times each
// directory's key length, for its own name's range and its key's.
func rangeBytes(prefix string) int64 {
	var n int64
	for i := range len(prefix) {
		if prefix[i] == '/' {
			n += 4 * int64(i+1)
		}
	}
	return n
}

// Filtered admits one_file_system alone, which a live walk keeps to as
// well: it does not enter another device, and a walk that meets one is
// incomplete.
func (localRefresh) Filtered(f reader.Filter) bool {
	return f.Filter == "one_file_system"
}

// Read refuses a listing that is not a local one, or whose scope is not
// the whole root, or whose root the source does not hold (checkRoot), and
// otherwise reads prefix at the listing's tier and columns (capture).
func (k localRefresh) Read(ctx context.Context, m reader.Metadata, prefix string, budget int64, workers int, emit func(listing.WalkBatch) error) (live.RefreshRead, error) {
	c, err := k.admit(m, prefix, budget)
	if err != nil {
		return live.RefreshRead{}, err
	}
	return c.read(ctx, workers, emit)
}

// admit is Read's refusal, and the capture of prefix that reads the
// listing's tier and columns.
func (k localRefresh) admit(m reader.Metadata, prefix string, budget int64) (*capture, error) {
	if m.SchemaID != reader.LocalV1 || m.Source == nil || m.Source.Kind == nil || *m.Source.Kind != "local" {
		return nil, fmt.Errorf("%w: not a local listing", live.ErrRefreshIncompatible)
	}
	// A listing of part of the held root (scope prefix) keys its rows by
	// more than the path below the source: a refresh walks keys as paths,
	// so it takes a listing of the whole root only.
	if s := m.Scope; s == nil || s.Kind == nil || *s.Kind != "whole" {
		return nil, fmt.Errorf("%w: the listing's scope is not the whole root", live.ErrRefreshIncompatible)
	}

	c, err := newCapture(k.store, prefix, budget, m.Collected)
	if err != nil {
		return nil, err
	}
	if err := c.checkRoot(m); err != nil {
		return nil, err
	}
	return c, nil
}

// capture retains the rows of one live walk of a local directory, and the
// rows of the directories above it, each with every column a local listing
// of the same tree writes for it. It is used once, by read.
type capture struct {
	prefix string
	store  *Live
	// linkTargets: the listing collected link_target, so a symbolic link
	// whose target the walk could not read makes the walk incomplete.
	linkTargets bool
	// names: the listing's tier is names, whose rows hold their kind alone;
	// the walk reads more, which the capture drops.
	names bool

	// mu guards what the walk's workers retain.
	mu        sync.Mutex
	remaining int64
	rows      []Row
	err       error
}

// ancestor is a directory above the walked one: its row and the window of
// the lookup that read it.
type ancestor struct {
	row Row
	live.Window
}

// newCapture prepares to capture the walk of prefix in src, the held
// root's store, for a local listing that collected collected, within
// budget bytes of rows. A tier or column the walk does not read here is
// live.ErrRefreshIncompatible.
func newCapture(src *Live, prefix string, budget int64, collected *reader.Collected) (*capture, error) {
	opt, names, err := readAs(collected)
	if err != nil {
		return nil, err
	}
	store, err := src.withRows(opt)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", live.ErrRefreshIncompatible, err)
	}
	return &capture{prefix: prefix, store: store, linkTargets: opt.LinkTarget, names: names, remaining: budget}, nil
}

// checkRoot refuses, with live.ErrRefreshIncompatible, a source that is not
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
	return fmt.Errorf("%w: the listing's root path names another directory than the source's", live.ErrRefreshIncompatible)
}

// readAs is how a capture reads the entries of a listing that collected
// c: the walk's tier and whether it reads link targets, and whether rows
// keep their kind alone (the names tier, which a live walk does not read
// at: it stats each entry).
func readAs(c *reader.Collected) (Options, bool, error) {
	if c == nil || c.Metadata == nil {
		return Options{}, false, fmt.Errorf("%w: the manifest records no metadata tier", live.ErrRefreshIncompatible)
	}
	if c.Columns == nil {
		// Without the list, link targets the listing holds would be dropped.
		return Options{}, false, fmt.Errorf("%w: the manifest records no list of collected columns", live.ErrRefreshIncompatible)
	}
	fields, err := ParseFields(*c.Metadata)
	if err != nil {
		return Options{}, false, fmt.Errorf("%w: %w", live.ErrRefreshIncompatible, err)
	}
	opt := Options{Fields: fields}
	for _, col := range c.Columns {
		if col != "link_target" || fields == Names {
			return Options{}, false, fmt.Errorf("%w: a refresh does not read the column %q at the %s tier", live.ErrRefreshIncompatible, col, fields)
		}
		opt.LinkTarget = true
	}

	if fields == Names {
		return Options{Fields: Stat}, true, nil
	}
	return opt, false, nil
}

// read walks the capture's prefix once with workers, handing emit every
// batch, through a descent that proves the path to it and restates every
// directory above it (Live.WalkDescended), and returns the rows to
// write, in key order (the ancestors', then the directory's unless it is
// absent), and the windows of replacedRanges' ranges: two per ancestor,
// by its read on the descent, then the directory's two, by the walk. The
// summary is the walk's whenever the walk ran, also with an error.
func (c *capture) read(ctx context.Context, workers int, emit func(listing.WalkBatch) error) (live.RefreshRead, error) {
	above, summary, walkErr := c.store.WalkDescended(ctx, listing.WalkRequest{Prefix: []byte(c.prefix), Workers: workers}, emit, c.take)
	out := live.RefreshRead{Summary: summary}

	absent, err := c.check(summary, walkErr)
	if err != nil {
		return out, err
	}
	ancestors, err := c.restated(above)
	if err != nil {
		return out, err
	}

	var rows []Row
	for _, a := range ancestors {
		rows = append(rows, a.row)
		out.Windows = append(out.Windows, a.Window, a.Window)
	}
	walk := live.Window{Started: *summary.Evidence.Started, Finished: *summary.Evidence.Finished}
	out.Windows = append(out.Windows, walk, walk)
	if !absent {
		rows = append(rows, c.rows...)
	}
	out.Absent = absent
	out.Schema, out.Rows = schema.Erase(&Schema, rows)
	return out, nil
}

// restated is the rows of the directories above the prefix, as the walk's
// descent read them, each with the window of its read, within the
// capture's budget.
func (c *capture) restated(above []Restated) ([]ancestor, error) {
	var out []ancestor
	for i := range above {
		row, err := c.row(&above[i].Row)
		if err != nil {
			return nil, err
		}
		if err := c.charge(&row); err != nil {
			return nil, err
		}
		out = append(out, ancestor{row: row, Window: live.Window{Started: above[i].Started, Finished: above[i].Finished}})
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
// live.ErrRefreshBudget.
func (c *capture) charge(row *Row) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.chargeLocked(row)
}

// chargeLocked is charge with mu held.
func (c *capture) chargeLocked(row *Row) error {
	charge := 128 + int64(len(row.Key)) + int64(len(row.Data.LinkTarget))
	if charge > c.remaining {
		return live.ErrRefreshBudget
	}
	c.remaining -= charge
	return nil
}

// take retains copies of a batch of the walk's rows (WalkDescended's
// rows), until one of them disqualifies the capture, which then drops
// its rows and keeps the error; the walk goes on. It is called
// concurrently from the walk's workers.
func (c *capture) take(rows []Row) {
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
func (c *capture) add(r *Row) error {
	key := r.Key
	if !strings.HasPrefix(key, c.prefix) {
		return fmt.Errorf("%w: a row is outside the directory", listing.ErrInvalidRequest)
	}
	if err := CheckBase(strings.TrimSuffix(key, "/") + "/"); err != nil {
		return fmt.Errorf("%w: %w", listing.ErrInvalidRequest, err)
	}
	if strings.HasSuffix(key, "/") != (r.Data.Kind == KindDir) {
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
// listing collected is live.ErrRefreshIncomplete.
func (c *capture) row(r *Row) (Row, error) {
	d := r.Data
	switch {
	case d.Kind == KindUnknown:
		return Row{}, fmt.Errorf("%w: an entry of unknown kind", listing.ErrUnsupported)
	case c.names:
		d = Entry{Kind: d.Kind}
	case d.Kind == KindSymlink && c.linkTargets && !d.Has(HasLink):
		return Row{}, fmt.Errorf("%w: a symbolic link's target could not be read", live.ErrRefreshIncomplete)
	}
	d.LinkTarget = strings.Clone(d.LinkTarget)
	return Row{Key: strings.Clone(r.Key), Data: d}, nil
}

// check refuses a walk that is not evidence of the directory's rows, or of
// its absence, and reports whether it proved the directory absent: a walk
// whose error is listing.ErrNotFound and that found nothing. Any other
// walk error, listing.ErrNotDirectory and ErrPathNotProven
// included, is live.ErrRefreshIncomplete; so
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
		return false, errors.Join(live.ErrRefreshIncomplete, walkErr)
	}
	if errors.Is(walkErr, listing.ErrNotFound) && len(c.rows) == 0 && summary.Entries == 0 {
		return true, nil
	}
	if walkErr != nil {
		return false, fmt.Errorf("%w: %w", live.ErrRefreshIncomplete, walkErr)
	}
	if !summary.Complete || summary.Unread != 0 || e.Unlocated == nil || *e.Unlocated != 0 || summary.Entries != int64(len(c.rows)) {
		return false, live.ErrRefreshIncomplete
	}

	slices.SortFunc(c.rows, func(a, b Row) int { return strings.Compare(a.Key, b.Key) })
	if len(c.rows) == 0 || c.rows[0].Key != c.prefix || c.rows[0].Data.Kind != KindDir {
		return false, fmt.Errorf("%w: the directory's own row is missing", live.ErrRefreshIncomplete)
	}
	for i := 1; i < len(c.rows); i++ {
		if c.rows[i-1].Key == c.rows[i].Key {
			return false, fmt.Errorf("%w: the walk repeated a key", live.ErrRefreshIncomplete)
		}
	}
	return false, nil
}

// replacedRanges are the key ranges a refresh of prefix replaces, in key
// order: for each directory "p/" above it (ancestorsOf), the keys "p" and
// "p/"; then the key "f" and the keys that begin with "f/", prefix being
// "f/".
func replacedRanges(prefix string) []live.KeyRange {
	var out []live.KeyRange
	for _, a := range ancestorsOf(prefix) {
		out = append(out, live.ExactRange(a[:len(a)-1]), live.ExactRange(a))
	}
	return append(out, live.ExactRange(prefix[:len(prefix)-1]), live.PrefixRange(prefix))
}
