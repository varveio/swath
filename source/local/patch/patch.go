// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

// Package patch writes a local folder's completed live walk as a sorted
// dataset. It is experimental.
package patch

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"unicode/utf8"

	"github.com/varveio/swath/internal/dataset"
	"github.com/varveio/swath/internal/jsontime"
	"github.com/varveio/swath/internal/parquetout"
	"github.com/varveio/swath/internal/source/localfs"
	"github.com/varveio/swath/reader"
	"github.com/varveio/swath/reader/listing"
)

var (
	// ErrIncomplete means the capture has no evidence of a complete folder walk.
	ErrIncomplete = errors.New("the folder walk is incomplete")
	// ErrBudget means the capture exceeded its row storage budget.
	ErrBudget = errors.New("the folder patch exceeded its row storage budget")
)

// Capture retains the rows of one live local walk. Call Add from the walk
// callback and Write after Walk returns successfully. A Capture is not safe
// for concurrent use.
type Capture struct {
	uri, prefix string
	remaining   int64
	rows        []localfs.Row
	ancestors   map[string]localfs.Entry
	err         error
}

// New prepares to capture the folder at prefix. Prefix is a non-empty
// slash-terminated directory key relative to the held root, and uri labels
// that root. The row budget charges 128 bytes per row plus the lengths of
// its key and link target. It bounds retained rows, with additional memory
// used by the walk, allocated slice capacity and the Parquet encoder.
func New(uri, prefix string, byteBudget int64) (*Capture, error) {
	if uri == "" || !utf8.ValidString(uri) {
		return nil, fmt.Errorf("%w: the source URI must be non-empty UTF-8", listing.ErrInvalidRequest)
	}
	if prefix == "" || !utf8.ValidString(prefix) {
		return nil, fmt.Errorf("%w: the folder prefix must be a non-empty UTF-8 directory key", listing.ErrInvalidRequest)
	}
	if err := localfs.CheckBase(prefix); err != nil {
		return nil, fmt.Errorf("%w: %w", listing.ErrInvalidRequest, err)
	}
	if byteBudget <= 0 {
		return nil, fmt.Errorf("%w: the row budget must be positive", listing.ErrInvalidRequest)
	}
	return &Capture{uri: uri, prefix: prefix, remaining: byteBudget}, nil
}

// Add retains the batch's entries before the walk reuses them. An unread
// entry, invalid row or exhausted budget permanently disqualifies the
// capture. A caller can let the walk continue for another consumer.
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
		return fmt.Errorf("%w: a row is outside the folder", listing.ErrInvalidRequest)
	}
	if err := localfs.CheckBase(strings.TrimSuffix(key, "/") + "/"); err != nil {
		return fmt.Errorf("%w: %w", listing.ErrInvalidRequest, err)
	}
	if strings.HasSuffix(key, "/") != (e.Kind == listing.KindDir) {
		return fmt.Errorf("%w: a directory's key ends in /", listing.ErrInvalidRequest)
	}

	data, err := rowEntry(e)
	if err != nil {
		return err
	}
	c.rows = append(c.rows, localfs.Row{Key: key, Data: data})
	c.remaining -= charge
	return nil
}

// AddAncestor retains one observed directory above the captured folder under
// the same row budget. A refusal leaves the folder capture usable.
func (c *Capture) AddAncestor(entry listing.Entry) error {
	if c.err != nil {
		return c.err
	}
	key := string(entry.Key)
	if key == "" || !strings.HasSuffix(key, "/") || key == c.prefix || !strings.HasPrefix(c.prefix, key) || entry.Kind != listing.KindDir {
		return fmt.Errorf("%w: expected an ancestor directory", listing.ErrInvalidRequest)
	}
	charge := rowCharge(&entry)
	if charge > c.remaining {
		return ErrBudget
	}
	data, err := rowEntry(&entry)
	if err != nil {
		return err
	}

	if c.ancestors == nil {
		c.ancestors = make(map[string]localfs.Entry)
	}
	if _, exists := c.ancestors[key]; exists {
		return fmt.Errorf("%w: the ancestor was already captured", ErrIncomplete)
	}
	c.ancestors[key] = data
	c.remaining -= charge
	return nil
}

func rowCharge(entry *listing.Entry) int64 {
	return 128 + int64(len(entry.Key)) + int64(len(entry.LinkTarget))
}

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
		return localfs.Entry{}, fmt.Errorf("%w: cannot write a local row of kind %s", listing.ErrUnsupported, e.Kind)
	}
	if e.Size == nil || *e.Size < 0 || e.AllocatedBytes == nil || *e.AllocatedBytes < 0 || e.LastModified == nil ||
		e.Device == nil || e.Inode == nil || e.Links == nil {
		return localfs.Entry{}, fmt.Errorf("%w: a row lacks local stat values", ErrIncomplete)
	}

	row := localfs.Entry{
		Kind: kind, Size: *e.Size, Blocks: *e.AllocatedBytes, Mtime: e.LastModified.UnixMicro(),
		Dev: int64(*e.Device), Inode: int64(*e.Inode), Nlink: *e.Links,
		Present: localfs.HasSize | localfs.HasBlocks | localfs.HasMtime | localfs.HasDev | localfs.HasInode | localfs.HasNlink,
	}
	if e.LinkTarget != nil {
		row.LinkTarget = string(e.LinkTarget)
		row.Present |= localfs.HasLink
	}
	return row, nil
}

// Write writes the captured rows to a new directory in caller-controlled
// storage. The directory must not exist, and the caller owns cleanup if
// Write fails. A complete capture includes its folder's own row even when
// the folder is empty. A missing folder cannot be written as a patch.
func (c *Capture) Write(ctx context.Context, dir string, summary listing.WalkSummary) error {
	return c.WriteWithAncestors(ctx, dir, summary, nil)
}

// WriteWithAncestors includes the selected captured ancestor directory keys
// alongside the complete folder walk. With ancestor rows, the dataset covers
// only those exact keys and the folder, so its whole-source manifest is partial.
func (c *Capture) WriteWithAncestors(ctx context.Context, dir string, summary listing.WalkSummary, keys []string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if c.err != nil {
		return c.err
	}
	e := summary.Evidence
	if !summary.Complete || summary.Unread != 0 || summary.Entries != int64(len(c.rows)) || len(c.rows) == 0 ||
		len(e.Scope) != 0 || e.Unlocated == nil || *e.Unlocated != 0 || e.Started == nil || e.Finished == nil || e.Finished.Before(*e.Started) {
		return ErrIncomplete
	}

	slices.SortFunc(c.rows, func(a, b localfs.Row) int { return strings.Compare(a.Key, b.Key) })
	if c.rows[0].Key != c.prefix || c.rows[0].Data.Kind != localfs.KindDir {
		return fmt.Errorf("%w: the folder's own row is missing", ErrIncomplete)
	}
	for i := 1; i < len(c.rows); i++ {
		if c.rows[i-1].Key == c.rows[i].Key {
			return fmt.Errorf("%w: the walk repeated a key", ErrIncomplete)
		}
	}
	if err := ctx.Err(); err != nil {
		return err
	}

	meta := dataset.Meta{
		SchemaID: localfs.Schema.ID,
		Source:   dataset.Source{Kind: "local", URI: c.uri},
		Scope:    dataset.Scope{Kind: "prefix", Prefix: c.prefix},
		Coverage: dataset.Coverage{
			Complete: true, StopReason: "end_of_scope",
			Filters: []reader.Filter{{Filter: "one_file_system"}}, Exclusions: []string{},
			ListingStartedAt: jsontime.Of(*e.Started), ListingFinishedAt: jsontime.Of(*e.Finished),
		},
		Collected: dataset.Collected{Metadata: localfs.Stat.String()},
	}
	if len(keys) == 0 {
		return writeRows(ctx, dir, meta, c.rows)
	}
	ancestors, err := c.ancestorRows(keys)
	if err != nil {
		return err
	}
	meta.Scope = dataset.Scope{Kind: "whole"}
	meta.Coverage.Complete = false
	meta.Coverage.StopReason = "selected_exact_rows"
	return writeRows(ctx, dir, meta, append(ancestors, c.rows...))
}

// WriteAncestors writes the selected captured directory keys to a partial
// listing. Each key includes its trailing slash and binds only that row.
func (c *Capture) WriteAncestors(ctx context.Context, dir string, keys []string, evidence listing.Evidence) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if c.err != nil {
		return c.err
	}
	if len(keys) == 0 || len(evidence.Scope) != 0 || evidence.Unlocated == nil || *evidence.Unlocated != 0 ||
		evidence.Started == nil || evidence.Finished == nil || evidence.Finished.Before(*evidence.Started) {
		return ErrIncomplete
	}

	rows, err := c.ancestorRows(keys)
	if err != nil {
		return err
	}
	meta := dataset.Meta{
		SchemaID: localfs.Schema.ID,
		Source:   dataset.Source{Kind: "local", URI: c.uri},
		Scope:    dataset.Scope{Kind: "whole"},
		Coverage: dataset.Coverage{
			StopReason: "selected_exact_rows", Exclusions: []string{},
			Filters:          []reader.Filter{{Filter: "one_file_system"}},
			ListingStartedAt: jsontime.Of(*evidence.Started), ListingFinishedAt: jsontime.Of(*evidence.Finished),
		},
		Collected: dataset.Collected{Metadata: localfs.Stat.String()},
	}
	return writeRows(ctx, dir, meta, rows)
}

func (c *Capture) ancestorRows(keys []string) ([]localfs.Row, error) {
	rows := make([]localfs.Row, 0, len(keys))
	for _, key := range keys {
		data, ok := c.ancestors[key]
		if !ok {
			return nil, fmt.Errorf("%w: directory %q was not captured", ErrIncomplete, key)
		}
		rows = append(rows, localfs.Row{Key: key, Data: data})
	}
	slices.SortFunc(rows, func(a, b localfs.Row) int { return strings.Compare(a.Key, b.Key) })
	for i := 1; i < len(rows); i++ {
		if rows[i-1].Key == rows[i].Key {
			return nil, fmt.Errorf("%w: the ancestor set repeated a key", ErrIncomplete)
		}
	}

	return rows, nil
}

func writeRows(ctx context.Context, dir string, meta dataset.Meta, rows []localfs.Row) error {
	out, err := filepath.Abs(dir)
	if err != nil {
		return err
	}
	if err := os.Mkdir(out, 0o700); err != nil {
		return err
	}
	if err := os.Mkdir(filepath.Join(out, dataset.DataDir), 0o700); err != nil {
		return err
	}
	defer dataset.Cleanup(out)
	writer, err := parquetout.NewRouter(parquetout.Options{Out: out, PartSize: 64 << 20, Encoders: 1}, &localfs.Schema)
	if err != nil {
		return err
	}
	defer writer.Abort()

	for start := 0; start < len(rows); start += 1024 {
		if err := ctx.Err(); err != nil {
			return err
		}
		end := min(start+1024, len(rows))
		if err := writer.Write(ctx, [][]localfs.Row{rows[start:end]}); err != nil {
			return err
		}
	}
	parts, err := writer.Close()
	if err != nil {
		return err
	}
	return dataset.Publish(out, meta, parts, func(install func() error) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		return install()
	})
}
