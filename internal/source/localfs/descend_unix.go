// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

//go:build linux || darwin

package localfs

import (
	"context"
	"errors"
	"fmt"
	"os"
	"time"

	"golang.org/x/sys/unix"

	"github.com/varveio/swath/internal/live"
	"github.com/varveio/swath/reader/listing"
)

// The open of each directory on a proven descent (descendProven), and the
// stat of its name that checks it is still the one opened. Tests replace
// them to change the tree at a known point, or to resolve names as a
// case-insensitive filesystem does.
var (
	provenOpenat  = unix.Openat
	provenFstatat = unix.Fstatat
)

// WalkDescended is WalkRows over a descent that proves the path to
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
	sum, err := live.NewSource(rowWalk{Live: l, rows: rows, above: &above}, true).Walk(ctx, req, emit)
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

// listedAs checks that dir lists name, byte for byte, and that name in
// dir is still the directory whose stat is s.
func listedAs(ctx context.Context, dir int, name string, s *unix.Stat_t) error {
	rd, err := unix.Openat(dir, ".", unix.O_RDONLY|unix.O_DIRECTORY|unix.O_CLOEXEC, 0)
	if err != nil {
		return err
	}
	f := os.NewFile(uintptr(rd), ".") // it owns rd
	defer f.Close()
	listed := false
	if err := readLevel(ctx, f, rd, func(n string, _ bool) { listed = listed || n == name }); err != nil {
		return err
	}
	if !listed {
		return errors.New("its parent lists no name spelled so")
	}

	var at unix.Stat_t
	if err := provenFstatat(dir, name, &at, unix.AT_SYMLINK_NOFOLLOW); err != nil {
		return err
	}
	if at.Dev != s.Dev || at.Ino != s.Ino {
		return errReplaced
	}
	return nil
}
