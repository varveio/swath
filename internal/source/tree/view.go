// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package tree

import (
	"sync/atomic"

	"github.com/varveio/swath/internal/bind"
	"github.com/varveio/swath/internal/schema"
	"github.com/varveio/swath/internal/source"
)

// DelimitedView is what every source listed through a Delimited reader
// gives the pipeline, whatever its store: a provider's opened source embeds
// it, as a range-engine source embeds keyrange.Registered. The Walker and
// the reader are fields, not embedded, so that only the methods here are
// promoted and none of theirs (Root, Expand, Read, Stats). The provider
// adds its request activity (objhttp.Activity), Locator, Identity,
// Capabilities and Report.
type DelimitedView[P any] struct {
	Walker  *Walker[struct{}, struct{}, P]
	Folders *Delimited[P]

	bound bind.Bound[P]
	ended atomic.Bool
}

var (
	_ source.Advancing = (*DelimitedView[int])(nil)
	_ source.Resumable = (*DelimitedView[int])(nil)
)

// NewDelimitedView walks the folders l lists and binds their rows to s;
// size is an object's bytes (Options.Size).
func NewDelimitedView[P any](l FolderLister[P], opt DelimitedOptions[P], size func(*P) int64, s *schema.Schema[P]) (*DelimitedView[P], error) {
	d := NewDelimited(l, opt)
	w := NewWalker(d.Root(), d, Options[P]{Size: size})
	b, err := bind.Provider(w, s)
	if err != nil {
		return nil, err
	}
	return &DelimitedView[P]{Walker: w, Folders: d, bound: b}, nil
}

// Bound is the walk bound to its row schema.
func (v *DelimitedView[P]) Bound() bind.Bound[P] { return v.bound }

// Listed is the number of rows handed to the listing so far: objects, and
// directories that have rows.
func (v *DelimitedView[P]) Listed() int64 {
	w := v.Walker.Stats()
	return w.Files + w.Dirs
}

// Frontier is the walk's progress for the watchdog (Delimited.Frontier).
func (v *DelimitedView[P]) Frontier() (advanced, emptyChained int64) { return v.Folders.Frontier() }

// Restart continues after the last published key (Delimited.Restart).
func (v *DelimitedView[P]) Restart(after string) error { return v.Folders.Restart(after) }

// Ended tells the walk that an earlier attempt of the run reached the end
// of the scope and saved its last part (registry.Env.Empty): this attempt
// lists nothing, and its coverage is that attempt's.
func (v *DelimitedView[P]) Ended() { v.ended.Store(true) }

// Coverage is the report's coverage of target, from the walk's statistics
// and the folders whose reads ended: completed (tree.folders_completed),
// and those DelimitedOptions.Skip left out, as unreadable or as vanished.
// The walk reached the end of its scope when they are all the folders it
// handed out: the start folder and each child not pruned. A walk that
// stopped (an error, a cancellation) leaves some unread.
func (v *DelimitedView[P]) Coverage(target string, w Stats, completed, unreadable, vanished int64) source.Coverage {
	cov := source.Coverage{Target: target, Prefix: v.Folders.opt.Select, Unreadable: unreadable}
	if v.ended.Load() || completed+unreadable+vanished == 1+w.Folders+w.Dirs-w.Excluded {
		cov.Complete, cov.StopReason = unreadable == 0, source.StopEndOfScope
	}
	return cov
}
