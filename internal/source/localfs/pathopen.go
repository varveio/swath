// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package localfs

import (
	"errors"
	"io/fs"
	"os"
)

// openPath is the path-based walk's open; tests inject a disconnected drive.
var openPath = os.Open

// openChecked opens a directory by path. Below the root it then checks that
// the path is still a real directory (Lstat: not a symlink) and the same
// object as the opened file (fstat): best-effort protection against a
// directory swapped for a symlink between listing and open. A directory it
// does not open is accounted for.
func (p *Provider) openChecked(r Range, st *Stats) (*os.File, bool) {
	f, err := openPath(r.path)
	if err != nil {
		if !p.isRoot(r) && r.prefix != p.base+p.prefix && pathMissing(err) && p.pathRootUnchanged() {
			st.vanish(true)
			return nil, false
		}
		st.note(&st.OpenErrors, r.path, err)
		p.unread(st, r.prefix, unreadReason(err))
		p.unreadableDir(r)
		return nil, false
	}
	if r.prefix == "" {
		return f, true
	}
	ffi, err1 := f.Stat()
	lfi, err2 := os.Lstat(r.path)
	if err1 != nil || err2 != nil || !ffi.IsDir() || !lfi.IsDir() || lfi.Mode()&fs.ModeSymlink != 0 || !os.SameFile(ffi, lfi) {
		f.Close()
		st.note(&st.Unsafe, r.path, errors.New("directory changed before open"))
		p.unread(st, r.prefix, unreadReason(errSymlink))
		p.unreadableDir(r)
		return nil, false
	}
	return f, true
}

// pathRootUnchanged distinguishes a missing child from a disconnected drive
// or share. If identity cannot be proved, preserve the original open error.
func (p *Provider) pathRootUnchanged() bool {
	fi, err := os.Stat(p.root)
	return err == nil && fi.IsDir() && os.SameFile(fi, p.rootInfo)
}
