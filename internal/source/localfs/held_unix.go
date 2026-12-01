// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

//go:build linux || darwin

package localfs

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strings"

	"golang.org/x/sys/unix"

	"github.com/varveio/swath/internal/bind"
	"github.com/varveio/swath/internal/longpath"
	"github.com/varveio/swath/reader/listing"
)

// OpenDir opens the directory root, which the caller opened (O_DIRECTORY,
// not following a symbolic link) and keeps open, the *os.File reachable,
// until the listing has returned and every range was expanded or
// disposed, to list the subtree of the directory at prefix: "" for root
// itself, or a directory's key below it ("a/b/"). Keys are relative to
// root. Nothing is resolved by a path: the listing opens every directory,
// prefix's included, relative to root's descriptor, one name at a time
// with O_NOFOLLOW, each checked against root's device (OneFilesystem is
// set, so opt needs a stat tier), and Lookup resolves a key the same way.
func OpenDir(root *os.File, prefix string, opt Options) (*Opened, error) {
	if _, err := keyNames(prefix, true); err != nil {
		return nil, err
	}
	var s unix.Stat_t
	if err := unix.Fstat(int(root.Fd()), &s); err != nil {
		return nil, fmt.Errorf("localfs: the root: %w", err)
	}
	switch {
	case s.Mode&unix.S_IFMT != unix.S_IFDIR:
		return nil, errors.New("localfs: the root is not a directory")
	case opt.Fields == Names:
		return nil, errors.New("localfs: a held root needs each directory's device: not with the names metadata tier")
	case opt.Fields == Statx && (opt.Portable || !nativeEngine):
		return nil, errors.New("the statx tier needs the Linux engine")
	case opt.Fields == Links:
		return nil, errLinksTier
	}

	opt.OneFilesystem = true
	p := &Provider{
		root:     ".",
		opt:      opt,
		native:   nativeEngine && !opt.Portable,
		dev:      int64(s.Dev), //nolint:unconvert // Dev's type differs by platform
		held:     &dirFD{fd: int(root.Fd())},
		heldFile: root,
		prefix:   prefix,
	}
	p.keep.limit = keepLimit()
	var err error
	if p.fsid, err = readFilesystemID(int(root.Fd())); err != nil {
		return nil, fmt.Errorf("localfs: the root's filesystem identity: %w", err)
	}
	b, err := bind.Provider[Range, Entry](p, &Schema)
	if err != nil {
		return nil, err
	}
	return &Opened{bound: b, p: p}, nil
}

// OpenHeld opens root, a directory the caller opened (O_DIRECTORY, not
// following a symbolic link) and keeps open until the listing has
// returned, to list the whole tree below it into a dataset: its
// directories are opened as OpenDir opens them, relative to root's
// descriptor, one name at a time with O_NOFOLLOW, each checked against
// root's device. Each key is base, "" or a storage-relative directory key
// ("a/b/"), followed by the entry's path below root; base scopes the
// listing (the report's coverage prefix) and is never opened. uri is the
// locator's root, a label for root that is never opened, statted or
// resolved. warn (nil: no one) is told of a directory left out.
func OpenHeld(root *os.File, uri, base string, opt Options, warn func(code, msg string)) (*Opened, error) {
	if err := CheckBase(base); err != nil {
		return nil, err
	}
	o, err := OpenDir(root, "", opt)
	if err != nil {
		return nil, err
	}
	o.p.base, o.p.uri, o.p.warn = base, uri, warn
	return o, nil
}

// Lookup's and a live level's system calls (resolve, openLevel): the
// opens on the way, the device check of each, and the stat of the key.
// Tests replace them to fail as a disk does.
var (
	lookupOpenat = unix.Openat
	lookupFstat  = unix.Fstat
	lookupStatAt = statAt
)

// Lookup answers what is at exactly key below the root OpenDir holds: "a/b"
// names an entry of any kind, "a/b/" a directory only. Each directory on
// the way is opened relative to the one before, from the held root, with
// O_NOFOLLOW and checked against the root's device; the last name is
// statted relative to its directory at the listing's tier, never
// following a link. ENOENT or ENOTDIR at the key, or at a directory on the
// way whose name is no symbolic link, is absence. A symbolic link at the
// key is present, as itself. A symbolic link or another device on the way,
// EACCES, EPERM, ENAMETOOLONG and other errors leave the key unknown, not
// reached. A key that is not one, a root not held, and a stop of ctx are
// errors. A lookup holds at most two descriptors at once.
//
// A key is a listing's: each of its names must be the name its directory
// stores, byte for byte (spelled). Where the filesystem resolves a name
// spelled otherwise, in another case or Unicode normalization, the key is
// absent, as it is from every listing; where the stored name cannot be
// read, unknown.
func (o *Opened) Lookup(ctx context.Context, key string) (LookupResult, error) {
	p := o.p
	if p.held == nil {
		return LookupResult{}, errors.New("localfs: a lookup needs a held root (OpenDir)")
	}
	names, err := keyNames(key, false)
	if err != nil {
		return LookupResult{}, err
	}
	if len(names) == 0 {
		return LookupResult{}, errors.New("localfs: a lookup needs a key below the root")
	}

	dir, stop, err := p.resolve(ctx, names[:len(names)-1])
	switch {
	case err != nil:
		return LookupResult{}, err
	case stop != nil:
		return *stop, nil
	}
	defer p.closeResolved(dir)
	if err := ctx.Err(); err != nil {
		return LookupResult{}, err
	}

	last := names[len(names)-1]
	var row Row
	if err := lookupStatAt(dir, last, p.opt.Fields, &row.Data); err != nil {
		if errors.Is(err, unix.ENOENT) || errors.Is(err, unix.ENOTDIR) {
			return LookupResult{State: listing.LookupAbsent}, nil
		}
		return lookupUnknown(err), nil
	}
	switch other, err := spelled(ctx, dir, last, len(names)); {
	case err != nil:
		return LookupResult{}, err
	case other != nil:
		return *other, nil
	}
	if strings.HasSuffix(key, "/") && row.Data.Kind != KindDir {
		return LookupResult{State: listing.LookupAbsent}, nil
	}
	row.Key = strings.TrimSuffix(key, "/")
	if row.Data.Kind == KindDir {
		row.Key += "/"
	}
	if row.Data.Kind == KindSymlink && p.opt.LinkTarget {
		if t, err := readlinkAt(dir, last); err == nil {
			row.Data.LinkTarget, row.Data.Present = t, row.Data.Present|HasLink
		}
	}
	return LookupResult{State: listing.LookupPresent, Row: row}, nil
}

// resolve opens the directories names below the held root, each relative
// to the one before, only to resolve names in it (longpath.Search) and with
// O_NOFOLLOW, and checks each against the root's device and its name
// against the one its directory stores (spelled); a stop of ctx is
// checked for before each. It returns the last one's descriptor, the held
// root's own for no names, which the caller passes to closeResolved. When
// one is not reached it returns instead the lookup's answer, absent or
// unknown (lookupAncestor), having closed what it opened. It holds at most
// two descriptors at once.
func (p *Provider) resolve(ctx context.Context, names []string) (int, *LookupResult, error) {
	dir := p.held.fd
	for i, name := range names {
		if err := ctx.Err(); err != nil {
			p.closeResolved(dir)
			return -1, nil, err
		}
		fd, err := lookupOpenat(dir, name, longpath.Search|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
		if err != nil {
			r := lookupAncestor(dir, name, i+1, err)
			p.closeResolved(dir)
			return -1, &r, nil
		}
		other, err := spelled(ctx, dir, name, i+1)
		p.closeResolved(dir)
		if err != nil || other != nil {
			unix.Close(fd)
			return -1, other, err
		}
		dir = fd

		var s unix.Stat_t
		var r LookupResult
		switch err := lookupFstat(fd, &s); {
		case err != nil:
			r = lookupUnknown(err)
		default:
			if err := p.checkFilesystem(fd, int64(s.Dev)); err != nil { //nolint:unconvert // Dev's type differs by platform
				r = lookupUnknown(levelError(i+1, err))
			} else {
				continue
			}
		}
		unix.Close(fd)
		return -1, &r, nil
	}
	return dir, nil, nil
}

// spelled checks that name, which resolved in the directory dir at level
// below the root, is the name dir stores, byte for byte (storesName). It
// returns nil when it is; the lookup's answer otherwise: absent when the
// directory stores it under another spelling, unknown when its names
// cannot be read. A stop of ctx is an error.
func spelled(ctx context.Context, dir int, name string, level int) (*LookupResult, error) {
	stored, err := storesName(ctx, dir, name)
	switch {
	case ctx.Err() != nil:
		return nil, ctx.Err()
	case err != nil:
		r := lookupUnknown(fmt.Errorf("level %d below the root: the stored name: %w", level, err))
		return &r, nil
	case !stored:
		return &LookupResult{State: listing.LookupAbsent}, nil
	}
	return nil, nil
}

// closeResolved closes dir, a descriptor resolve returned, unless it is
// the held root's own.
func (p *Provider) closeResolved(dir int) {
	if dir != p.held.fd {
		unix.Close(dir)
	}
}

// lookupAncestor answers a lookup whose directory at level below the root,
// name in dir, failed to open with err: absent when nothing is there or it
// is no directory and no symbolic link, unknown otherwise.
func lookupAncestor(dir int, name string, level int, err error) LookupResult {
	at := func(err error) error { return fmt.Errorf("level %d below the root: %w", level, err) }
	switch {
	case errors.Is(err, unix.ENOENT):
		return LookupResult{State: listing.LookupAbsent}
	case !errors.Is(err, unix.ENOTDIR) && !errors.Is(err, unix.ELOOP):
		return lookupUnknown(at(err))
	}

	// A no-follow directory open refuses a symbolic link and any other
	// non-directory alike (classifyOpen): the name says which.
	var s unix.Stat_t
	serr := unix.Fstatat(dir, name, &s, unix.AT_SYMLINK_NOFOLLOW)
	switch {
	case errors.Is(serr, unix.ENOENT):
		return LookupResult{State: listing.LookupAbsent}
	case serr != nil:
		return lookupUnknown(at(serr))
	case s.Mode&unix.S_IFMT == unix.S_IFLNK:
		return lookupUnknown(at(errSymlink))
	case s.Mode&unix.S_IFMT == unix.S_IFDIR: // a directory again since the open
		return lookupUnknown(at(err))
	}
	return LookupResult{State: listing.LookupAbsent}
}

// lookupUnknown is a lookup that did not reach its key because of err.
func lookupUnknown(err error) LookupResult {
	return LookupResult{State: listing.LookupUnknown, Err: unreadReason(err)}
}
