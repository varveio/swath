// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

//go:build linux || darwin || windows

package localfs

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"

	"github.com/varveio/swath/internal/bind"
	"github.com/varveio/swath/internal/live"
	"github.com/varveio/swath/reader"
)

// OpenListing opens the lister's listing of the directory at prefix, a
// directory key below the held directory (live.Lister): OpenDir's, from
// the held directory, at the metadata tier and with the columns the saved
// listing records (Recorded). It lists what lies below the directory, no
// row for the directory itself, and its Lookup reads the row at one key
// (bind.Keyed). It leaves out the saved listing's own output directories
// (ownOutput), as that listing did. A saved listing whose tier the held directory cannot be
// listed at, or whose root is another directory (sameRoot), is
// live.ErrNotAsListed.
func (l *Live) OpenListing(_ context.Context, prefix string, workers int, as reader.Metadata) (bind.Listing, error) {
	opt, err := Recorded(as)
	if err == nil {
		err = l.sameRoot(as)
	}
	if err != nil {
		return nil, fmt.Errorf("%w: %w", live.ErrNotAsListed, err)
	}
	opt.Skip = ownOutput(as.Coverage)
	o, err := OpenDir(l.o.p.heldFile, prefix, opt)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", live.ErrNotAsListed, err)
	}
	if workers == 0 {
		workers = DefaultWorkers()
	}

	lookup := func(ctx context.Context, key string) (bind.Looked[Entry], error) {
		r, err := o.Lookup(ctx, key)
		return bind.Looked[Entry]{State: r.State, Row: r.Row, Reason: r.Err}, err
	}
	return bind.Erase(o.bound, bind.Typed[Entry]{Entries: walkEntries, Report: o.Report, Workers: workers, Lookup: lookup}), nil
}

var _ live.Lister = (*Live)(nil)

// sameRoot refuses a saved listing of another root than the held
// directory by the one fact both record: the listing's source.uri, when
// it is an absolute path that names a directory now (a symbolic link
// followed), must name the held directory itself. A URI that is a label,
// or a path that is not there or cannot be reached, checks nothing.
func (l *Live) sameRoot(as reader.Metadata) error {
	if as.Source == nil || as.Source.URI == nil || !filepath.IsAbs(*as.Source.URI) {
		return nil
	}
	at, err := os.Stat(*as.Source.URI)
	if err != nil {
		return nil
	}
	held, err := l.o.p.heldFile.Stat()
	if err != nil || os.SameFile(at, held) {
		return nil
	}
	return errors.New("its root path names another directory than the source's")
}

// ownOutput are the directories a saved listing whose coverage is c left
// out as its own output (own_output_exclusions, each among its
// exclusions), by key, for a listing of it to leave out (Options.Skip):
// the directory whose key equals one, with its subtree, as the saved
// listing left it out. Nil when there are none.
func ownOutput(c *reader.Coverage) map[string]bool {
	if c == nil {
		return nil
	}
	var skip map[string]bool
	for _, x := range c.OwnOutputExclusions {
		if strings.HasSuffix(x, "/") && slices.Contains(c.Exclusions, x) {
			if skip == nil {
				skip = map[string]bool{}
			}
			skip[x] = true
		}
	}
	return skip
}
