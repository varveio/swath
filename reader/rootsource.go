// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package reader

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"

	seekparquet "github.com/varveio/seekparquet/go"
)

// rootSource is a seekparquet.Source over one opened directory, as
// seekparquet.OpenDir reads one: every file is opened through the
// os.Root, so no path or symbolic link reads outside it, without blocking
// on a special file, and must be a regular file; anything else is
// reported as not existing, except CURRENT, which is opened with a single
// rooted no-follow call (refusing symlinks and non-regular files without
// an Lstat-to-Open window) whose error does not wrap fs.ErrNotExist so a
// directory, symlink, or other non-regular entry at CURRENT is never
// treated as its absence (SeekParquet SNAPSHOT-3).
type rootSource struct{ root *os.Root }

func (s rootSource) Open(ctx context.Context, path string) (seekparquet.SourceFile, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if path == seekparquet.CurrentName {
		f, err := openCurrentNoFollow(s.root)
		if err != nil {
			return nil, err
		}
		info, err := f.Stat()
		if err != nil {
			_ = f.Close()
			return nil, err
		}
		return rootFile{f, info.Size()}, nil
	}
	f, err := s.root.OpenFile(filepath.FromSlash(path), openFlags, 0)
	if err != nil {
		return nil, err
	}
	info, err := f.Stat()
	if err == nil && !info.Mode().IsRegular() {
		err = &fs.PathError{Op: "open", Path: path, Err: errNotRegular}
	}
	if err != nil {
		_ = f.Close()
		return nil, err
	}
	return rootFile{f, info.Size()}, nil
}

var (
	errNotRegular        = fmt.Errorf("not a regular file: %w", fs.ErrNotExist)
	errCurrentNotRegular = errors.New("not a regular file")
)

// rootFile is an opened regular file and its size.
type rootFile struct {
	*os.File
	size int64
}

func (f rootFile) Size() int64 { return f.size }
