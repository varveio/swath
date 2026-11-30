// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

// Package patch writes one local directory's complete live walk as a single
// sorted Parquet part, in the schema and with the footer stamps of the
// parts of a local listing dataset, so that a SeekParquet manifest entry
// can name it. It writes no manifest: what the part replaces, and in which
// dataset, is the caller's.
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
	"time"

	"github.com/varveio/swath/internal/dataset"
	"github.com/varveio/swath/internal/parquetout"
	"github.com/varveio/swath/internal/source/localfs"
	"github.com/varveio/swath/reader/listing"
)

var (
	// ErrIncomplete means the capture has no evidence of a complete walk of
	// its directory: the walk failed, did not finish, handed on an Unread or
	// left rows unlocated, or a row lacks a stat value the part needs.
	ErrIncomplete = errors.New("patch: the directory walk is incomplete")
	// ErrBudget means the rows exceeded the capture's byte budget.
	ErrBudget = errors.New("patch: the rows exceeded the capture's byte budget")
)

// Capture retains the rows of one live walk of a local directory, and the
// rows of directories above it that the caller observed, until Write
// writes them. Call Add from the walk's emit callback and Write after Walk
// returns. A Capture is not safe for concurrent use.
type Capture struct {
	prefix    string
	remaining int64
	rows      []localfs.Row
	ancestors []localfs.Row
	err       error
}

// Result is what Write wrote: the facts a manifest entry naming the part
// needs, where the directory's and each ancestor's rows sit in it, and the
// walk's acquisition window.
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
}

// Range is where the rows of one key, and of the keys below it, sit in the
// part: rows Start to End, End excluded, counted from 0 in key order.
type Range struct {
	Key        []byte
	Start, End int64
}

// New prepares to capture the walk of the directory at prefix, a directory
// key below the source's root ("a/b/"). The budget charges each retained
// row 128 bytes plus the lengths of its key and link target. It bounds the
// rows a capture keeps, not the memory of the walk or of writing the part.
func New(prefix []byte, budget int64) (*Capture, error) {
	if len(prefix) == 0 {
		return nil, fmt.Errorf("%w: the prefix must be a directory key below the root", listing.ErrInvalidRequest)
	}
	if err := localfs.CheckBase(string(prefix)); err != nil {
		return nil, fmt.Errorf("%w: %w", listing.ErrInvalidRequest, err)
	}
	if budget <= 0 {
		return nil, fmt.Errorf("%w: the byte budget must be positive", listing.ErrInvalidRequest)
	}
	return &Capture{prefix: string(prefix), remaining: budget}, nil
}

// Add retains copies of the batch's entries, so the walk may reuse the
// batch once Add returns. An Unread, an entry the part cannot hold and an
// exhausted budget disqualify the capture for good: Add drops its rows and
// returns that error, as do the calls after it. A caller that also feeds
// the walk to another consumer may ignore the error and let the walk go on.
func (c *Capture) Add(batch listing.WalkBatch) error {
	if c.err != nil {
		return c.err
	}
	if len(batch.Unread) != 0 {
		c.err = ErrIncomplete
	}
	for i := 0; c.err == nil && i < len(batch.Entries); i++ {
		c.err = c.add(&batch.Entries[i])
	}

	if c.err != nil {
		c.rows = nil
	}
	return c.err
}

func (c *Capture) add(e *listing.Entry) error {
	charge := rowCharge(e)
	if charge > c.remaining {
		return ErrBudget
	}

	key := string(e.Key)
	if !strings.HasPrefix(key, c.prefix) {
		return fmt.Errorf("%w: a row is outside the directory", listing.ErrInvalidRequest)
	}
	if err := localfs.CheckBase(strings.TrimSuffix(key, "/") + "/"); err != nil {
		return fmt.Errorf("%w: %w", listing.ErrInvalidRequest, err)
	}
	if strings.HasSuffix(key, "/") != (e.Kind == listing.KindDir) {
		return fmt.Errorf("%w: a directory's key, and only one, ends in /", listing.ErrInvalidRequest)
	}
	data, err := rowEntry(e)
	if err != nil {
		return err
	}

	c.rows = append(c.rows, localfs.Row{Key: key, Data: data})
	c.remaining -= charge
	return nil
}

// AddAncestor retains a copy of the row of a directory above the walked
// one, as the caller observed it, to be written with the walk's rows. It
// shares the capture's byte budget. A refusal leaves the capture as it
// was.
func (c *Capture) AddAncestor(entry listing.Entry) error {
	if c.err != nil {
		return c.err
	}

	key := string(entry.Key)
	if entry.Kind != listing.KindDir || !strings.HasSuffix(key, "/") || len(key) >= len(c.prefix) || !strings.HasPrefix(c.prefix, key) {
		return fmt.Errorf("%w: expected a directory above %q", listing.ErrInvalidRequest, c.prefix)
	}
	if slices.ContainsFunc(c.ancestors, func(r localfs.Row) bool { return r.Key == key }) {
		return fmt.Errorf("%w: directory %q was already added", listing.ErrInvalidRequest, key)
	}
	charge := rowCharge(&entry)
	if charge > c.remaining {
		return ErrBudget
	}
	data, err := rowEntry(&entry)
	if err != nil {
		return err
	}

	c.ancestors = append(c.ancestors, localfs.Row{Key: key, Data: data})
	c.remaining -= charge
	return nil
}

func rowCharge(e *listing.Entry) int64 {
	return 128 + int64(len(e.Key)) + int64(len(e.LinkTarget))
}

// rowEntry is e as a local listing's row holds it: the walk's size,
// allocated bytes, modification time, device, inode and link count, and a
// symbolic link's target. Other columns are null.
func rowEntry(e *listing.Entry) (localfs.Entry, error) {
	var kind localfs.Kind
	switch e.Kind {
	case listing.KindDir:
		kind = localfs.KindDir
	case listing.KindFile:
		kind = localfs.KindFile
	case listing.KindSymlink:
		kind = localfs.KindSymlink
	default:
		return localfs.Entry{}, fmt.Errorf("%w: a local listing's part has no row of kind %s", listing.ErrUnsupported, e.Kind)
	}
	if e.Size == nil || *e.Size < 0 || e.AllocatedBytes == nil || *e.AllocatedBytes < 0 || e.LastModified == nil ||
		e.Device == nil || e.Inode == nil || e.Links == nil {
		return localfs.Entry{}, fmt.Errorf("%w: a row lacks a stat value", ErrIncomplete)
	}

	row := localfs.Entry{
		Kind:    kind,
		Size:    *e.Size,
		Blocks:  *e.AllocatedBytes,
		Mtime:   e.LastModified.UnixMicro(),
		Dev:     int64(*e.Device),
		Inode:   int64(*e.Inode),
		Nlink:   *e.Links,
		Present: localfs.HasSize | localfs.HasBlocks | localfs.HasMtime | localfs.HasDev | localfs.HasInode | localfs.HasNlink,
	}
	if e.LinkTarget != nil {
		row.LinkTarget = string(e.LinkTarget)
		row.Present |= localfs.HasLink
	}
	return row, nil
}

// Write writes the walk's rows and the ancestors' as one part at path,
// sorted by key, given what the walk returned: its summary and its error.
// path is in a directory that exists and names nothing yet: Write refuses
// one that does (fs.ErrExist), though not atomically against another
// writer of the same path. The part is written to a temporary file beside
// path, synced, renamed to path and its directory synced; nothing is left
// at path when Write fails.
//
// A walk that failed, did not finish, handed on an Unread or has rows
// unlocated is ErrIncomplete, as is one that lacks the directory's own
// row, which an empty directory has too. A walk whose error is
// listing.ErrNotFound found the directory absent: the Result's Directory
// is nil, and the part holds the ancestors alone, or is not written when
// there are none. Any other walk error, listing.ErrNotDirectory included,
// is ErrIncomplete.
func (c *Capture) Write(ctx context.Context, path string, summary listing.WalkSummary, walkErr error) (Result, error) {
	if err := ctx.Err(); err != nil {
		return Result{}, err
	}
	if c.err != nil {
		return Result{}, c.err
	}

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
	res := Result{Prefix: []byte(c.prefix), Started: *e.Started, Finished: *e.Finished}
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
