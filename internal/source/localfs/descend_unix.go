// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

//go:build linux || darwin

package localfs

import (
	"context"
	"errors"
	"fmt"
	"time"

	"golang.org/x/sys/unix"

	"github.com/varveio/swath/internal/live"
	"github.com/varveio/swath/reader/listing"
)

// provenOpenat is the open of each directory on a proven descent
// (descendProven). Tests replace it to change the tree at a known point,
// or to resolve names as a case-insensitive filesystem does.
var provenOpenat = unix.Openat

// WalkDescended is a walk of req.Prefix as a source.Source over l answers
// it, whose rows, every column the store's tier and link targets read
// (withRows), are also handed to rows, each batch's before the walk hands
// on its entries (rows is called concurrently from the walk's workers, and
// a batch's rows are the walk's again once it returns), over a descent
// that proves the path to
// req.Prefix: from the held directory, each directory on the way, and
// then the prefix's own, is opened by name from the one opened before it,
// never following a symbolic link and on the held directory's device, and
// its name must be one its parent lists, byte for byte (a directory
// spelled otherwise, which a case-insensitive filesystem opens, is not
// it), naming the directory opened. Each directory above the prefix is
// returned with its row, a stat of the descriptor the descent opened at
// the store's tier, and when it was read; the walk then reads the prefix
// from the descriptor the descent opened for it.
//
// Only the prefix may be absent (listing.ErrNotFound); a prefix that is no
// directory is listing.ErrNotDirectory. A directory on the way that is not
// there, is not a directory, is spelled otherwise, was
// replaced while the descent read it, or could not be reached stops the
// descent with ErrPathNotProven, as a misspelled prefix does; that error
// wraps no class of the listing contract, so it never reads as the
// prefix's absence.
func (l *Live) WalkDescended(ctx context.Context, req listing.WalkRequest, emit func(listing.WalkBatch) error, rows func([]Row)) ([]Restated, listing.WalkSummary, error) {
	var above []Restated
	sum, err := live.NewSource(l, true).WalkBy(ctx, req, emit, func(ctx context.Context, w live.Walk, sink live.Sink) error {
		return l.walk(ctx, w, sink, rows, &above)
	})
	return above, sum, err
}

// descendProven opens the directories names below the held root, the
// last to read it, as WalkDescended states, and appends each directory
// above the last to above. It returns the last one's descriptor.
func (p *Provider) descendProven(ctx context.Context, prefix string, names []string, above *[]Restated) (int, error) {
	if len(names) == 0 {
		return -1, fmt.Errorf("%w: a proven descent needs a prefix below the root", listing.ErrInvalidRequest)
	}
	dir, end := p.held.fd, 0
	for i, name := range names {
		if err := ctx.Err(); err != nil {
			p.closeResolved(dir)
			return -1, err
		}
		last := i == len(names)-1
		started := time.Now()
		fd, err := p.openProven(ctx, dir, name, i+1, last)
		if err != nil {
			p.closeResolved(dir)
			return -1, err
		}
		end += len(name) + 1

		if !last {
			r := Restated{Row: Row{Key: prefix[:end]}, Started: started}
			if err := statFD(fd, p.opt.Fields, &r.Row.Data); err != nil {
				unix.Close(fd)
				p.closeResolved(dir)
				return -1, fmt.Errorf("%w: %w", ErrPathNotProven, levelError(i+1, err))
			}
			r.Finished = time.Now()
			*above = append(*above, r)
		}
		p.closeResolved(dir)
		dir = fd
	}
	return dir, nil
}

// openProven opens the directory name in dir, at level below the root, to
// read it: never following a symbolic link, on the root's device, its
// name one dir lists byte for byte, naming the directory opened. The last
// name's failure to open is in its class (notOpened: listing.ErrNotFound
// when nothing is there); a failure to open above it, and any check that
// fails, is ErrPathNotProven.
func (p *Provider) openProven(ctx context.Context, dir int, name string, level int, last bool) (int, error) {
	fd, err := provenOpenat(dir, name, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if err != nil {
		err = notOpened(dir, name, level, err)
		if last {
			return -1, err
		}
		// Not %w: a directory absent on the way is not the prefix's absence.
		return -1, fmt.Errorf("%w: %v", ErrPathNotProven, err)
	}

	var s unix.Stat_t
	err = unix.Fstat(fd, &s)
	if err == nil {
		err = p.checkFilesystem(fd, int64(s.Dev)) //nolint:unconvert // Dev's type differs by platform
	}
	if err == nil {
		err = listedAs(ctx, dir, name, &s)
	}
	if err != nil {
		unix.Close(fd)
		return -1, fmt.Errorf("%w: %w", ErrPathNotProven, levelError(level, err))
	}
	return fd, nil
}

// listedAs checks that dir lists name, byte for byte, as an entry whose
// inode, read with the name from the directory, is that of s, the opened
// directory's stat: one observation ties the spelling to the descriptor.
// A name listed with another inode (a directory spelled so beside the one
// a case-insensitive lookup opened, or one put there since) is refused.
func listedAs(ctx context.Context, dir int, name string, s *unix.Stat_t) error {
	rd, err := unix.Openat(dir, ".", unix.O_RDONLY|unix.O_DIRECTORY|unix.O_CLOEXEC, 0)
	if err != nil {
		return err
	}
	defer unix.Close(rd)

	var ino uint64
	listed := false
	err = readInodes(ctx, rd, func(n string, i uint64) {
		if n == name {
			listed, ino = true, i
		}
	})
	switch {
	case err != nil:
		return err
	case !listed:
		return errors.New("its parent lists no name spelled so")
	case ino != uint64(s.Ino): //nolint:unconvert // Ino's type differs by platform
		return errReplaced
	}
	return nil
}
