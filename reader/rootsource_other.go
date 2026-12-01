// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

//go:build !unix && !windows

package reader

import (
	"io/fs"
	"os"

	seekparquet "github.com/varveio/seekparquet/go"
)

// openFlags open a file read-only; opening does not block on a special
// file here.
const openFlags = os.O_RDONLY

func openCurrentNoFollow(r *os.Root) (*os.File, error) {
	if info, err := r.Lstat(seekparquet.CurrentName); err == nil && !info.Mode().IsRegular() {
		return nil, &fs.PathError{Op: "open", Path: seekparquet.CurrentName, Err: errCurrentNotRegular}
	}
	f, err := r.OpenFile(seekparquet.CurrentName, openFlags, 0)
	if err != nil {
		return nil, err
	}
	info, err := f.Stat()
	if err != nil {
		_ = f.Close()
		return nil, err
	}
	if !info.Mode().IsRegular() {
		_ = f.Close()
		return nil, &fs.PathError{Op: "open", Path: seekparquet.CurrentName, Err: errCurrentNotRegular}
	}
	return f, nil
}
