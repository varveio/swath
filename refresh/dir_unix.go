// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

//go:build linux || darwin

package refresh

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"strings"

	"golang.org/x/sys/unix"

	seekparquet "github.com/varveio/seekparquet/go"
)

// datasetDir is a listing's directory, opened once: every file a call
// reads or writes in it is reached from this descriptor, one name at a
// time, never following a symbolic link.
type datasetDir struct {
	fd int
}

// openDatasetDir opens the directory at path.
func openDatasetDir(path string) (*datasetDir, error) {
	fd, err := unix.Open(path, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_CLOEXEC, 0)
	if err != nil {
		return nil, &fs.PathError{Op: "open", Path: path, Err: err}
	}
	return &datasetDir{fd: fd}, nil
}

// Close closes the directory.
func (d *datasetDir) Close() error { return unix.Close(d.fd) }

// childDir is a directory of a dataset directory (manifests, patches),
// opened without following a symbolic link: writes, links, reads and its
// sync go through this descriptor, whatever its name names meanwhile.
type childDir struct {
	parent   *datasetDir
	name     string
	fd       int
	dev, ino uint64
}

// child opens the directory name in d, made first when create. A name
// that is not a directory of its own (a symbolic link included) is
// refused; one not there, without create, matches fs.ErrNotExist.
func (d *datasetDir) child(name string, create bool) (*childDir, error) {
	if create {
		if err := unix.Mkdirat(d.fd, name, 0o755); err != nil && !errors.Is(err, unix.EEXIST) {
			return nil, fmt.Errorf("refresh: %s: %w", name, err)
		}
	}
	fd, err := unix.Openat(d.fd, name, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	switch {
	case errors.Is(err, unix.ENOENT):
		return nil, fmt.Errorf("refresh: %s: %w", name, fs.ErrNotExist)
	case errors.Is(err, unix.ELOOP), errors.Is(err, unix.ENOTDIR):
		return nil, fmt.Errorf("refresh: %s in the dataset directory is not a directory of its own: %w", name, err)
	case err != nil:
		return nil, fmt.Errorf("refresh: %s: %w", name, err)
	}
	var s unix.Stat_t
	if err := unix.Fstat(fd, &s); err != nil {
		unix.Close(fd)
		return nil, fmt.Errorf("refresh: %s: %w", name, err)
	}
	return &childDir{parent: d, name: name, fd: fd, dev: uint64(s.Dev), ino: uint64(s.Ino)}, nil //nolint:unconvert // the types differ by platform
}

// Close closes the directory; a nil one is none.
func (c *childDir) Close() error {
	if c == nil {
		return nil
	}
	return unix.Close(c.fd)
}

// create creates the new file name in c, readable by all, open to write.
func (c *childDir) create(name string) (*os.File, error) {
	fd, err := unix.Openat(c.fd, name, unix.O_RDWR|unix.O_CREAT|unix.O_EXCL|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0o644)
	if err != nil {
		return nil, &fs.PathError{Op: "create", Path: name, Err: err}
	}
	return os.NewFile(uintptr(fd), name), nil
}

// link gives the file tmp in c the name name too; an existing name is an
// error that matches fs.ErrExist.
func (c *childDir) link(tmp, name string) error {
	if err := unix.Linkat(c.fd, tmp, c.fd, name, 0); err != nil {
		return &fs.PathError{Op: "link", Path: name, Err: err}
	}
	return nil
}

// open opens name in c to read it: never following a symbolic link and
// without blocking (a FIFO does not hold the call), then refuses, on the
// descriptor, anything but a regular file, with an error that matches
// fs.ErrExist.
func (c *childDir) open(name string) (*os.File, error) {
	return openRegular(c.fd, name)
}

// remove removes the file name from c.
func (c *childDir) remove(name string) error {
	return unix.Unlinkat(c.fd, name, 0)
}

// names are the names c holds.
func (c *childDir) names() ([]string, error) {
	fd, err := unix.Openat(c.fd, ".", unix.O_RDONLY|unix.O_DIRECTORY|unix.O_CLOEXEC, 0)
	if err != nil {
		return nil, err
	}
	f := os.NewFile(uintptr(fd), c.name)
	defer f.Close()
	return f.Readdirnames(-1)
}

// sync makes c's entries durable through its own descriptor, checks that
// c is still the directory at its name in the dataset directory (one moved
// aside and replaced is refused: what was synced is not what the name
// reaches), and syncs the dataset directory.
func (c *childDir) sync() error {
	if err := unix.Fsync(c.fd); err != nil {
		return err
	}
	var s unix.Stat_t
	if err := unix.Fstatat(c.parent.fd, c.name, &s, unix.AT_SYMLINK_NOFOLLOW); err != nil {
		return fmt.Errorf("%s is no longer in the dataset directory: %w", c.name, err)
	}
	if uint64(s.Dev) != c.dev || uint64(s.Ino) != c.ino { //nolint:unconvert // the types differ by platform
		return fmt.Errorf("%s in the dataset directory was replaced during the call", c.name)
	}
	return unix.Fsync(c.parent.fd)
}

// removeIfEmpty removes c from the dataset directory when it holds
// nothing and is still the directory at its name, and reports whether it
// did: rmdir refuses a directory with an entry, which then stays.
func (c *childDir) removeIfEmpty() (bool, error) {
	var s unix.Stat_t
	if err := unix.Fstatat(c.parent.fd, c.name, &s, unix.AT_SYMLINK_NOFOLLOW); err != nil {
		return false, err
	}
	if uint64(s.Dev) != c.dev || uint64(s.Ino) != c.ino { //nolint:unconvert // the types differ by platform
		return false, nil
	}
	err := unix.Unlinkat(c.parent.fd, c.name, unix.AT_REMOVEDIR)
	if errors.Is(err, unix.ENOTEMPTY) || errors.Is(err, unix.EEXIST) {
		return false, nil
	}
	return err == nil, err
}

// sync makes the dataset directory's entries durable.
func (d *datasetDir) sync() error { return unix.Fsync(d.fd) }

// source is d as a seekparquet.Source: each file is opened from d one name
// at a time, never following a symbolic link and without blocking, and
// must be a regular file, or it is reported as not existing, as
// seekparquet.OpenDir reports it.
func (d *datasetDir) source() seekparquet.Source { return dirSource{d} }

// dirSource is a datasetDir as a seekparquet.Source.
type dirSource struct {
	d *datasetDir
}

// Open opens the file at the slash-separated path name under the
// directory.
func (s dirSource) Open(ctx context.Context, name string) (seekparquet.SourceFile, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	dirs := strings.Split(name, "/")
	base := dirs[len(dirs)-1]
	at := s.d.fd
	for _, dir := range dirs[:len(dirs)-1] {
		fd, err := unix.Openat(at, dir, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
		if at != s.d.fd {
			unix.Close(at)
		}
		if err != nil {
			return nil, fmt.Errorf("%s: %w: %w", name, fs.ErrNotExist, err)
		}
		at = fd
	}
	f, err := openRegular(at, base)
	if at != s.d.fd {
		unix.Close(at)
	}
	if errors.Is(err, fs.ErrExist) {
		err = fmt.Errorf("%s: %w: not a regular file", name, fs.ErrNotExist)
	}
	if err != nil {
		return nil, err
	}
	info, err := f.Stat()
	if err != nil {
		f.Close()
		return nil, err
	}
	return sourceFile{f, info.Size()}, nil
}

// openRegular opens name in the directory dir to read it, never following
// a symbolic link and without blocking, and refuses on the descriptor
// anything but a regular file, with an error that matches fs.ErrExist.
func openRegular(dir int, name string) (*os.File, error) {
	fd, err := unix.Openat(dir, name, unix.O_RDONLY|unix.O_NOFOLLOW|unix.O_NONBLOCK|unix.O_CLOEXEC, 0)
	if err != nil {
		return nil, &fs.PathError{Op: "open", Path: name, Err: err}
	}
	var s unix.Stat_t
	if err := unix.Fstat(fd, &s); err != nil {
		unix.Close(fd)
		return nil, &fs.PathError{Op: "stat", Path: name, Err: err}
	}
	if s.Mode&unix.S_IFMT != unix.S_IFREG {
		unix.Close(fd)
		return nil, fmt.Errorf("%s: %w and is not a regular file", name, fs.ErrExist)
	}
	return os.NewFile(uintptr(fd), name), nil
}
