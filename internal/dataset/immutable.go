// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package dataset

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"strings"

	seekparquet "github.com/varveio/seekparquet/go"

	"github.com/varveio/swath/internal/faults"
)

// Dir is a dataset directory opened once, as an os.Root, for files
// created in it under names they keep (Sub.Install): every file read or
// written in it is reached from that handle, one name at a time, never
// outside it, and each directory below it is opened as a directory of its
// own (Sub), never through a symbolic link or a junction. A directory
// renamed while a Dir holds it is still the one written (on Windows the
// handle does not share delete access, so it cannot be renamed then).
type Dir struct {
	root *os.Root
}

// OpenDir opens the directory at path.
func OpenDir(path string) (*Dir, error) {
	r, err := os.OpenRoot(path)
	if err != nil {
		return nil, err
	}
	return &Dir{root: r}, nil
}

// BorrowDir wraps root as a dataset directory. The caller keeps root open
// while using the Dir and owns closing root directly.
func BorrowDir(root *os.Root) *Dir { return &Dir{root: root} }

// Close closes the directory. Use it only on a Dir returned by OpenDir.
func (d *Dir) Close() error { return d.root.Close() }

// Sync makes the directory's entries durable (SyncDirIn).
func (d *Dir) Sync() error { return SyncDirIn(d.root, ".") }

// RemoveCurrent removes CURRENT from d, refusing anything but a regular
// file (ErrUnsafeLayout), and syncs d; a CURRENT already gone is no error.
// The caller holds d's lock and has read CURRENT under it.
func (d *Dir) RemoveCurrent() error {
	if _, err := NeedIn(d.root, CurrentName, false, true); err != nil {
		return err
	}
	if err := d.root.Remove(CurrentName); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return err
	}
	return d.Sync()
}

// Held checks that path, resolved now, names the directory d holds: one
// renamed away or replaced since d was opened is not it. Code that must
// reach d by a pathname (a spill directory's) asks before each use.
func (d *Dir) Held(path string) error {
	at, err := os.Stat(path)
	if err != nil {
		return err
	}
	held, err := rootStat(d.root)
	if err != nil {
		return err
	}
	if !os.SameFile(at, held) {
		return fmt.Errorf("%s no longer names the dataset directory", path)
	}
	return nil
}

// Sub is a directory of a Dir, opened as a directory of its own: what is
// created, linked, read and synced in it goes through its handle,
// whatever its name names meanwhile.
type Sub struct {
	parent *Dir
	name   string
	root   *os.Root
	// info is what the parent held at name when the Sub was opened: the
	// directory its handle reaches.
	info fs.FileInfo
}

// Sub opens the directory name in d, made first when create. A name that
// is not a directory of its own (a symbolic link or a junction included,
// or one replaced while it was opened) is an error that matches
// ErrUnsafeLayout; one not there, without create, matches fs.ErrNotExist.
func (d *Dir) Sub(name string, create bool) (*Sub, error) {
	if create {
		if err := d.root.Mkdir(name, 0o755); err != nil && !errors.Is(err, fs.ErrExist) {
			return nil, fmt.Errorf("%s: %w", name, err)
		}
	}
	r, info, err := openOwnDir(d.root, name)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", name, err)
	}
	return &Sub{parent: d, name: name, root: r, info: info}, nil
}

// openOwnDir opens the directory name in parent as a root of its own: name
// must be a directory when looked at without following it (NeedIn), and
// the directory opened must be that one (os.SameFile), not one a link put
// at the name since leads to. It returns what the look found.
func openOwnDir(parent *os.Root, name string) (*os.Root, fs.FileInfo, error) {
	before, err := NeedIn(parent, name, true, false)
	if err != nil {
		return nil, nil, err
	}
	r, err := parent.OpenRoot(name)
	if err != nil {
		return nil, nil, err
	}
	opened, err := rootStat(r)
	if err == nil && !os.SameFile(before, opened) {
		err = &LayoutError{Path: name, Want: "the directory found there", Got: "another directory once opened"}
	}
	if err != nil {
		r.Close()
		return nil, nil, err
	}
	return r, before, nil
}

// rootStat is what r's own handle says of the directory it reaches.
func rootStat(r *os.Root) (fs.FileInfo, error) {
	f, err := r.Open(".")
	if err != nil {
		return nil, err
	}
	defer f.Close()
	return f.Stat()
}

// Name is the Sub's name in its Dir.
func (s *Sub) Name() string { return s.name }

// Close closes the directory; a nil one is none.
func (s *Sub) Close() error {
	if s == nil {
		return nil
	}
	return s.root.Close()
}

// Create creates the new file name in s, readable by all, open to write;
// an existing name, a link included, is an error that matches
// fs.ErrExist.
func (s *Sub) Create(name string) (*os.File, error) {
	return s.root.OpenFile(name, os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o644)
}

// afterLink runs after Install links a file, before its directory is
// synced. Tests replace it to change the directory at that point.
var afterLink = func(dir, name string) {}

// Install creates name in s, an immutable file: tmp, a file in s already
// synced whose bytes have the SHA-256 sum, takes the name too by a hard
// link, which never replaces a file (the filesystem must have hard links:
// NTFS has). A file already at name must be a regular file whose bytes
// have the same SHA-256, read through one descriptor that is then synced,
// since the call that linked it may not have finished; else Install fails
// with an error that matches fs.ErrExist. Then s's entries are made
// durable (Sub.Sync). The caller removes tmp.
func (s *Sub) Install(tmp, name, sum string) error {
	err := s.root.Link(tmp, name)
	if errors.Is(err, fs.ErrExist) {
		err = s.holds(name, sum)
	}
	if err != nil {
		return err
	}
	afterLink(s.name, name)
	if err := s.Sync(); err != nil {
		return fmt.Errorf("sync after %s: %w", name, err)
	}
	return nil
}

// holds checks that name in s is a regular file whose bytes have the
// SHA-256 sum, reading it through one descriptor, which it then syncs.
func (s *Sub) holds(name, sum string) error {
	f, err := s.open(name, verifyFlag)
	if err != nil {
		return err
	}
	defer f.Close()

	h := sha256.New()
	if _, err := io.Copy(h, f); err != nil {
		return err
	}
	if got := hex.EncodeToString(h.Sum(nil)); got != sum {
		return fmt.Errorf("%s: %w with other bytes (sha256 %s)", name, fs.ErrExist, got)
	}
	return f.Sync()
}

// open opens name in s with flag, without blocking on a FIFO: a name
// that is not a regular file, or was replaced while it was opened
// (OpenRegularIn), is an error that matches fs.ErrExist.
func (s *Sub) open(name string, flag int) (*os.File, error) {
	return openRegular(s.root, name, flag)
}

// openRegular is OpenRegularIn with flag and openNonblock, its refusal an
// error that matches fs.ErrExist.
func openRegular(r *os.Root, name string, flag int) (*os.File, error) {
	f, err := OpenRegularIn(r, name, flag|openNonblock)
	if errors.Is(err, ErrUnsafeLayout) {
		return nil, fmt.Errorf("%s: %w and is not a regular file: %w", name, fs.ErrExist, err)
	}
	return f, err
}

// Remove removes the file name from s; a directory there is refused.
func (s *Sub) Remove(name string) error {
	if fi, err := s.root.Lstat(name); err == nil && fi.IsDir() {
		return &fs.PathError{Op: "remove", Path: name, Err: errors.New("is a directory")}
	}
	return s.root.Remove(name)
}

// Mkdir makes the directory name in s, through s's handle; one already
// there is no error.
func (s *Sub) Mkdir(name string) error {
	if err := s.root.Mkdir(name, 0o755); err != nil && !errors.Is(err, fs.ErrExist) {
		return err
	}
	return nil
}

// RemoveAll removes name from s with everything it holds, through s's
// handle; a name not there is no error.
func (s *Sub) RemoveAll(name string) error { return s.root.RemoveAll(name) }

// Held checks that s is still the directory at its name in its Dir
// (atName).
func (s *Sub) Held() error {
	same, err := s.atName()
	if err != nil {
		return err
	}
	if !same {
		return fmt.Errorf("%s in the dataset directory was replaced", s.name)
	}
	return nil
}

// Names are the names s holds.
func (s *Sub) Names() ([]string, error) {
	f, err := s.root.Open(".")
	if err != nil {
		return nil, err
	}
	defer f.Close()
	return f.Readdirnames(-1)
}

// Sync makes s's entries durable through its own handle (SyncDirIn),
// checks that s is still the directory at its name in its Dir (one moved
// aside and replaced is refused: what was synced is not what the name
// reaches), and makes the Dir's entries durable.
func (s *Sub) Sync() error {
	if err := SyncDirIn(s.root, "."); err != nil {
		return err
	}
	same, err := s.atName()
	if err != nil {
		return fmt.Errorf("%s is no longer in the dataset directory: %w", s.name, err)
	}
	if !same {
		return fmt.Errorf("%s in the dataset directory was replaced during the call", s.name)
	}
	return s.parent.Sync()
}

// atName reports whether s is still the directory at its name in its Dir,
// looked at without following a link.
func (s *Sub) atName() (bool, error) {
	now, err := s.parent.root.Lstat(s.name)
	if err != nil {
		return false, err
	}
	return os.SameFile(now, s.info), nil
}

// RemoveIfEmpty removes s from its Dir when it holds nothing and is still
// the directory at its name, and reports whether it did: a directory
// with an entry stays.
func (s *Sub) RemoveIfEmpty() (bool, error) {
	same, err := s.atName()
	if err != nil || !same {
		return false, err
	}
	err = s.parent.root.Remove(s.name)
	if errors.Is(err, fs.ErrExist) { // ENOTEMPTY, EEXIST, ERROR_DIR_NOT_EMPTY
		return false, nil
	}
	return err == nil, err
}

// Source is d as a seekparquet.Source: each file is opened from d one name
// at a time, each directory on its path a directory of its own
// (openOwnDir), without blocking on a FIFO. Layout and storage errors on
// intermediate directories are returned directly without masking as
// fs.ErrNotExist; a non-regular final entry is reported as not existing,
// as seekparquet.OpenDir reports it — except CURRENT, whose non-regular
// entry is returned without wrapping fs.ErrNotExist so OpenDataset never
// treats it as absent (SNAPSHOT-3).
func (d *Dir) Source() seekparquet.Source { return dirSource{d} }

// StatPathChain walks the slash-separated relative path rel through d one
// component at a time without following symbolic links or junctions: each
// intermediate directory is opened with openOwnDir (and its FileInfo
// recorded in dirs, outermost to innermost), and the final component is
// checked with NeedIn to be a regular file. Any non-directory parent or
// non-regular target (including a symbolic link or junction) fails with an
// error matching ErrUnsafeLayout; a missing component matches fs.ErrNotExist.
func (d *Dir) StatPathChain(rel string) (file fs.FileInfo, dirs []fs.FileInfo, err error) {
	parts, err := splitRelPath(rel)
	if err != nil {
		return nil, nil, err
	}
	at := d.root
	defer func() {
		if at != d.root {
			_ = at.Close()
		}
	}()
	if len(parts) > 1 {
		dirs = make([]fs.FileInfo, 0, len(parts)-1)
	}
	for _, dir := range parts[:len(parts)-1] {
		r, info, err := openOwnDir(at, dir)
		if err != nil {
			return nil, nil, fmt.Errorf("%s: %w", rel, err)
		}
		if at != d.root {
			_ = at.Close()
		}
		at = r
		dirs = append(dirs, info)
	}
	fi, err := NeedIn(at, parts[len(parts)-1], false, false)
	if err != nil {
		return nil, nil, fmt.Errorf("%s: %w", rel, err)
	}
	return fi, dirs, nil
}

// SyncFile syncs the regular file at the slash-separated relative path rel
// inside d and every containing directory back to d, without following
// symbolic links or junctions (SNAPSHOT-5). After syncing, it verifies that
// every containing directory and the file still resolve at their path in d.
func (d *Dir) SyncFile(rel string) error {
	parts, err := splitRelPath(rel)
	if err != nil {
		return err
	}
	type syncedDir struct {
		parent *os.Root
		name   string
		root   *os.Root
		info   fs.FileInfo
	}
	var opened []syncedDir
	defer func() {
		for _, sd := range opened {
			_ = sd.root.Close()
		}
	}()
	at := d.root
	for _, dir := range parts[:len(parts)-1] {
		r, info, err := openOwnDir(at, dir)
		if err != nil {
			return fmt.Errorf("sync %s: %w", rel, err)
		}
		opened = append(opened, syncedDir{parent: at, name: dir, root: r, info: info})
		at = r
	}
	fileName := parts[len(parts)-1]
	f, err := openRegular(at, fileName, verifyFlag)
	if err != nil {
		return fmt.Errorf("sync %s: %w", rel, err)
	}
	fileInfo, statErr := f.Stat()
	if statErr != nil {
		_ = f.Close()
		return fmt.Errorf("sync %s: %w", rel, statErr)
	}
	if err := errors.Join(faults.Sync(f), f.Close()); err != nil {
		return fmt.Errorf("sync %s: %w", rel, err)
	}
	for i := len(opened) - 1; i >= 0; i-- {
		if err := SyncDirIn(opened[i].root, "."); err != nil {
			return fmt.Errorf("sync dir for %s: %w", rel, err)
		}
	}
	if err := d.Sync(); err != nil {
		return fmt.Errorf("sync root for %s: %w", rel, err)
	}
	for _, sd := range opened {
		now, err := sd.parent.Lstat(sd.name)
		if err != nil {
			return fmt.Errorf("sync %s: %s is no longer in the dataset directory: %w", rel, sd.name, err)
		}
		if !now.Mode().IsDir() || !os.SameFile(now, sd.info) {
			return fmt.Errorf("sync %s: %s in the dataset directory was replaced during sync", rel, sd.name)
		}
	}
	now, err := at.Lstat(fileName)
	if err != nil {
		return fmt.Errorf("sync %s: %s is no longer at its path: %w", rel, rel, err)
	}
	if !now.Mode().IsRegular() || !os.SameFile(now, fileInfo) {
		return fmt.Errorf("sync %s: %s was replaced during sync", rel, rel)
	}
	return nil
}

// splitRelPath splits a slash-separated relative path into non-empty path
// components, rejecting empty paths, leading/trailing/repeated slashes,
// and "." or ".." components.
func splitRelPath(rel string) ([]string, error) {
	if rel == "" {
		return nil, fmt.Errorf("invalid relative path %q", rel)
	}
	parts := strings.Split(rel, "/")
	for _, p := range parts {
		if p == "" || p == "." || p == ".." {
			return nil, fmt.Errorf("invalid relative path %q", rel)
		}
	}
	return parts, nil
}

// dirSource is a Dir as a seekparquet.Source.
type dirSource struct {
	d *Dir
}

// Open opens the file at the slash-separated path name under the
// directory.
func (s dirSource) Open(ctx context.Context, name string) (seekparquet.SourceFile, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if name == CurrentName {
		f, err := openCurrentNoFollow(s.d.root)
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
	dirs := strings.Split(name, "/")
	base := dirs[len(dirs)-1]
	at := s.d.root
	for _, dir := range dirs[:len(dirs)-1] {
		r, _, err := openOwnDir(at, dir)
		if at != s.d.root {
			at.Close()
		}
		if err != nil {
			if errors.Is(err, fs.ErrNotExist) {
				return nil, fmt.Errorf("%s: %w: %w", name, fs.ErrNotExist, err)
			}
			return nil, fmt.Errorf("%s: %w", name, err)
		}
		at = r
	}
	f, err := openRegular(at, base, os.O_RDONLY)
	if at != s.d.root {
		at.Close()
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

// sourceFile is an open file of a Dir and its size, as a
// seekparquet.SourceFile.
type sourceFile struct {
	*os.File
	size int64
}

// Size is the file's size when it was opened.
func (f sourceFile) Size() int64 { return f.size }
