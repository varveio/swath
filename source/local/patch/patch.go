// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

// Package patch writes one local directory's complete live walk as a single
// sorted Parquet part, in the schema and with the footer stamps of the
// parts of a local listing dataset and with every column that listing
// collected, so that a SeekParquet manifest entry can name it (Capture),
// and applies such a part to a saved local listing as a new manifest
// version (Apply).
//
// The API is experimental: it may change in any release.
package patch

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/varveio/swath/internal/dataset"
	"github.com/varveio/swath/internal/live"
	"github.com/varveio/swath/internal/parquetout"
	"github.com/varveio/swath/internal/source/localfs"
	"github.com/varveio/swath/reader"
	"github.com/varveio/swath/reader/listing"
	"github.com/varveio/swath/source"
)

var (
	// ErrIncomplete means the capture has no evidence of a complete walk of
	// its directory: the walk failed, did not finish, handed on an Unread or
	// left rows unlocated, or it could not read a symbolic link's target
	// the listing collected.
	ErrIncomplete = errors.New("patch: the directory walk is incomplete")
	// ErrBudget means the rows exceeded the capture's byte budget.
	ErrBudget = errors.New("patch: the rows exceeded the capture's byte budget")
)

// Capture retains the rows of one live walk of a local directory, and the
// rows of directories above it, each with every column a local listing
// of the same tree writes for it, until Write writes them. Call
// AddAncestor and Walk, then Write. A Capture is not safe for concurrent
// use.
type Capture struct {
	prefix    string
	store     *localfs.Live
	collected reader.Collected
	// names: the listing's tier is names, whose rows hold their kind alone;
	// the walk reads more, which the capture drops.
	names bool

	// mu guards what the walk's workers retain.
	mu        sync.Mutex
	remaining int64
	rows      []localfs.Row
	ancestors []localfs.Row
	err       error

	walked  bool
	summary listing.WalkSummary
	walkErr error
}

// Result is what Write wrote: the facts a manifest entry naming the part
// needs, where the directory's and each ancestor's rows sit in it, the
// walk's acquisition window, and the columns its rows hold.
type Result struct {
	// Rows and Bytes are the part's row count and file size, and MinKey,
	// MaxKey and SHA256 its first and last keys and its lowercase hex
	// digest. Rows is 0 when nothing was written: the directory was absent
	// and no ancestor was added.
	Rows, Bytes    int64
	MinKey, MaxKey []byte
	SHA256         string
	// Prefix is the walked directory's key, whether or not it was found.
	Prefix []byte
	// Directory is the walked directory's own row and every row below it;
	// nil when the walk found the directory absent.
	Directory *Range
	// Ancestors are the rows AddAncestor added, one row each, in key order.
	// They come before the directory's rows, whose keys they prefix.
	Ancestors []Range
	// Started and Finished are the walk's acquisition window.
	Started, Finished time.Time
	// Collected is the listing's extensions.swath.collected that New
	// took: what the rows hold beyond the columns every row carries.
	Collected reader.Collected
}

// Range is where the rows of one key, and of the keys below it, sit in the
// part: rows Start to End, End excluded, counted from 0 in key order.
type Range struct {
	Key        []byte
	Start, End int64
}

// New prepares to capture the walk of the directory at prefix, a directory
// key below src's root ("a/b/"), for a local listing of that root that
// collected collected (reader.Metadata.Collected): each row holds what
// that listing's row of the same entry holds, read at its metadata tier
// and with symbolic links' targets when it collected link_target. src is
// a source local.Open opened; another is listing.ErrUnsupported. A
// listing that records no tier, and one whose tier or columns the live
// walk cannot read here (the statx tier off Linux, the links tier), is
// ErrRefused.
//
// The budget charges each retained row 128 bytes plus the lengths of its
// key and link target. It bounds the rows a capture keeps, not the memory
// of the walk or of writing the part.
func New(src *source.Source, prefix []byte, budget int64, collected *reader.Collected) (*Capture, error) {
	switch {
	case src == nil:
		return nil, fmt.Errorf("%w: no source", listing.ErrInvalidRequest)
	case len(prefix) == 0:
		return nil, fmt.Errorf("%w: the prefix must be a directory key below the root", listing.ErrInvalidRequest)
	case budget <= 0:
		return nil, fmt.Errorf("%w: the byte budget must be positive", listing.ErrInvalidRequest)
	}
	if err := localfs.CheckBase(string(prefix)); err != nil {
		return nil, fmt.Errorf("%w: %w", listing.ErrInvalidRequest, err)
	}

	opt, names, err := readAs(collected)
	if err != nil {
		return nil, err
	}
	store, err := localfs.OpenRows((*live.Source)(src).Store(), opt)
	if errors.Is(err, listing.ErrUnsupported) {
		return nil, err
	}
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrRefused, err)
	}

	c := &Capture{prefix: string(prefix), store: store, names: names, remaining: budget}
	c.collected.Metadata = new(*collected.Metadata)
	c.collected.Columns = slices.Clone(collected.Columns)
	return c, nil
}

// readAs is how a capture reads the entries of a listing that collected
// c: the walk's tier and whether it reads link targets, and whether rows
// keep their kind alone (the names tier, which a live walk does not read
// at: it stats each entry).
func readAs(c *reader.Collected) (localfs.Options, bool, error) {
	if c == nil || c.Metadata == nil {
		return localfs.Options{}, false, fmt.Errorf("%w: the manifest records no metadata tier", ErrRefused)
	}
	fields, err := localfs.ParseFields(*c.Metadata)
	if err != nil {
		return localfs.Options{}, false, fmt.Errorf("%w: %w", ErrRefused, err)
	}
	opt := localfs.Options{Fields: fields}
	for _, col := range c.Columns {
		if col != "link_target" || fields == localfs.Names {
			return localfs.Options{}, false, fmt.Errorf("%w: a capture does not read the column %q at the %s tier", ErrRefused, col, fields)
		}
		opt.LinkTarget = true
	}

	if fields == localfs.Names {
		return localfs.Options{Fields: localfs.Stat}, true, nil
	}
	return opt, false, nil
}

// AddAncestor looks up key, the key of a directory above the walked one
// ("a/" above "a/b/c/"), and retains its row, to be written with the
// walk's rows. It shares the capture's byte budget. A key that is not
// above the walked directory is listing.ErrInvalidRequest; a directory
// that is not there is listing.ErrNotFound; one the lookup could not
// reach is the class of what stopped it. A refusal leaves the capture as
// it was.
func (c *Capture) AddAncestor(ctx context.Context, key []byte) error {
	k := string(key)
	if !strings.HasSuffix(k, "/") || len(k) >= len(c.prefix) || !strings.HasPrefix(c.prefix, k) {
		return fmt.Errorf("%w: expected a directory above %q", listing.ErrInvalidRequest, c.prefix)
	}
	if slices.ContainsFunc(c.ancestors, func(r localfs.Row) bool { return r.Key == k }) {
		return fmt.Errorf("%w: directory %q was already added", listing.ErrInvalidRequest, k)
	}

	r, err := c.store.LookupRow(ctx, k)
	switch {
	case err != nil:
		return err
	case r.State == listing.LookupAbsent:
		return fmt.Errorf("%w: directory %q is not there", listing.ErrNotFound, k)
	case r.State != listing.LookupPresent:
		return fmt.Errorf("patch: directory %q: %w", k, r.Err)
	}
	row, err := c.row(&r.Row)
	if err != nil {
		return err
	}

	c.mu.Lock()
	defer c.mu.Unlock()
	if c.err != nil {
		return c.err
	}
	if charge := rowCharge(&row); charge <= c.remaining {
		c.ancestors = append(c.ancestors, row)
		c.remaining -= charge
		return nil
	}
	return ErrBudget
}

// Walk walks the capture's directory once, req.Prefix, in the source New
// took, as source.Source.Walk does, and returns its summary and error:
// emit, which may be nil, receives every batch of that walk, and the
// capture retains each row in full beside it. A row the part cannot hold
// (an entry of kind other or unknown, listing.ErrUnsupported), a symbolic
// link whose target the listing collected and the walk could not read
// (ErrIncomplete), and an exhausted budget disqualify the capture, which
// drops its rows and keeps that error for Write; the walk goes on. A
// capture walks once: another prefix, or a second Walk, is
// listing.ErrInvalidRequest.
func (c *Capture) Walk(ctx context.Context, req listing.WalkRequest, emit func(listing.WalkBatch) error) (listing.WalkSummary, error) {
	if c.walked || string(req.Prefix) != c.prefix {
		return listing.WalkSummary{}, fmt.Errorf("%w: a capture walks its own prefix, once", listing.ErrInvalidRequest)
	}
	c.walked = true
	if emit == nil {
		emit = func(listing.WalkBatch) error { return nil }
	}

	c.summary, c.walkErr = c.store.WalkRows(ctx, req, emit, c.take)
	return c.summary, c.walkErr
}

// take retains copies of a batch of the walk's rows (localfs.Live's
// WalkRows), until one of them disqualifies the capture.
func (c *Capture) take(rows []localfs.Row) {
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
func (c *Capture) add(r *localfs.Row) error {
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

	charge := rowCharge(&row)
	if charge > c.remaining {
		return ErrBudget
	}
	c.rows = append(c.rows, row)
	c.remaining -= charge
	return nil
}

// row is a copy of r as the listing holds it: its kind alone at the names
// tier, else every value the walk read. A kind the part has no rows of is
// listing.ErrUnsupported, and a symbolic link without the target the
// listing collected is ErrIncomplete.
func (c *Capture) row(r *localfs.Row) (localfs.Row, error) {
	d := r.Data
	switch {
	case d.Kind != localfs.KindDir && d.Kind != localfs.KindFile && d.Kind != localfs.KindSymlink:
		return localfs.Row{}, fmt.Errorf("%w: a local listing's part has no row of kind %s", listing.ErrUnsupported, d.Kind)
	case c.names:
		d = localfs.Entry{Kind: d.Kind}
	case d.Kind == localfs.KindSymlink && slices.Contains(c.collected.Columns, "link_target") && !d.Has(localfs.HasLink):
		return localfs.Row{}, fmt.Errorf("%w: a symbolic link's target could not be read", ErrIncomplete)
	}
	d.LinkTarget = strings.Clone(d.LinkTarget)
	return localfs.Row{Key: strings.Clone(r.Key), Data: d}, nil
}

func rowCharge(r *localfs.Row) int64 {
	return 128 + int64(len(r.Key)) + int64(len(r.Data.LinkTarget))
}

// Write writes the walk's rows and the ancestors' as one part at path,
// sorted by key. path is in a directory that exists and names nothing
// yet: Write refuses one that does (fs.ErrExist), though not atomically
// against another writer of the same path. The part is written to a
// temporary file beside path, synced, renamed to path and its directory
// synced; nothing is left at path when Write fails.
//
// A capture that did not walk, or whose walk failed, did not finish,
// handed on an Unread or has rows unlocated, is ErrIncomplete, as is one
// whose walk lacks the directory's own row, which an empty directory has
// too. A walk whose error is listing.ErrNotFound found the directory
// absent: the Result's Directory is nil, and the part holds the ancestors
// alone, or is not written when there are none. Any other walk error,
// listing.ErrNotDirectory included, is ErrIncomplete. A capture the walk
// disqualified returns that error.
func (c *Capture) Write(ctx context.Context, path string) (Result, error) {
	if err := ctx.Err(); err != nil {
		return Result{}, err
	}
	if c.err != nil {
		return Result{}, c.err
	}

	summary, walkErr := c.summary, c.walkErr
	absent := errors.Is(walkErr, listing.ErrNotFound) && len(c.rows) == 0 && summary.Entries == 0
	res, err := c.check(summary, walkErr, absent)
	if err != nil {
		return Result{}, err
	}
	rows := c.sorted(absent)
	if len(rows) == 0 {
		return res, nil
	}
	if _, err := os.Lstat(path); !errors.Is(err, fs.ErrNotExist) {
		return Result{}, fmt.Errorf("patch: %s: %w", path, errors.Join(fs.ErrExist, err))
	}
	part, err := writePart(ctx, path, rows)
	if err != nil {
		return Result{}, err
	}

	res.Rows, res.Bytes, res.SHA256 = part.Rows, part.Bytes, part.SHA256
	res.MinKey, res.MaxKey = []byte(part.MinKey), []byte(part.MaxKey)
	for i, r := range rows[:len(c.ancestors)] {
		res.Ancestors = append(res.Ancestors, Range{Key: []byte(r.Key), Start: int64(i), End: int64(i) + 1})
	}
	if !absent {
		res.Directory = &Range{Key: []byte(c.prefix), Start: int64(len(c.ancestors)), End: part.Rows}
	}
	return res, nil
}

// check refuses a walk that is not evidence of the directory's rows, or of
// its absence, and returns the walk's acquisition window.
func (c *Capture) check(summary listing.WalkSummary, walkErr error, absent bool) (Result, error) {
	e := summary.Evidence
	if e.Started == nil || e.Finished == nil || e.Finished.Before(*e.Started) || len(e.Scope) != 0 {
		return Result{}, ErrIncomplete
	}
	res := Result{Prefix: []byte(c.prefix), Started: *e.Started, Finished: *e.Finished, Collected: c.collected}
	if absent {
		return res, nil
	}
	if walkErr != nil {
		return Result{}, fmt.Errorf("%w: %w", ErrIncomplete, walkErr)
	}
	if !summary.Complete || summary.Unread != 0 || e.Unlocated == nil || *e.Unlocated != 0 || summary.Entries != int64(len(c.rows)) {
		return Result{}, ErrIncomplete
	}

	slices.SortFunc(c.rows, func(a, b localfs.Row) int { return strings.Compare(a.Key, b.Key) })
	if len(c.rows) == 0 || c.rows[0].Key != c.prefix || c.rows[0].Data.Kind != localfs.KindDir {
		return Result{}, fmt.Errorf("%w: the directory's own row is missing", ErrIncomplete)
	}
	for i := 1; i < len(c.rows); i++ {
		if c.rows[i-1].Key == c.rows[i].Key {
			return Result{}, fmt.Errorf("%w: the walk repeated a key", ErrIncomplete)
		}
	}
	return res, nil
}

// sorted is the part's rows in key order: the ancestors, then the walk's
// rows unless the directory is absent. Every ancestor's key prefixes the
// directory's, so the ancestors sort before the walk's rows.
func (c *Capture) sorted(absent bool) []localfs.Row {
	rows := slices.SortedFunc(slices.Values(c.ancestors), func(a, b localfs.Row) int { return strings.Compare(a.Key, b.Key) })
	if !absent {
		rows = append(rows, c.rows...)
	}
	return rows
}

// writePart writes rows as one part at path through a temporary file
// beside it: synced, renamed to path, then the directory synced.
func writePart(ctx context.Context, path string, rows []localfs.Row) (dataset.Part, error) {
	dir, name := filepath.Split(path)
	if dir == "" {
		dir = "."
	}
	f, err := os.CreateTemp(dir, "."+name+".*.tmp")
	if err != nil {
		return dataset.Part{}, fmt.Errorf("patch: %w", err)
	}
	tmp := f.Name()
	if err := f.Chmod(0o644); err != nil {
		f.Close()
		os.Remove(tmp)
		return dataset.Part{}, fmt.Errorf("patch: %w", err)
	}

	part, err := parquetout.WriteFile(ctx, f, &localfs.Schema, rows) // syncs and closes f
	if err == nil {
		err = os.Rename(tmp, path)
	}
	if err != nil {
		os.Remove(tmp)
		return dataset.Part{}, fmt.Errorf("patch: %w", err)
	}

	if err := dataset.SyncDir(dir); err != nil {
		os.Remove(path)
		return dataset.Part{}, fmt.Errorf("patch: sync after %s: %w", name, err)
	}
	return part, nil
}
