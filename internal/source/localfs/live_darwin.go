// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package localfs

import (
	"context"
	"io"
	"os"
	"unsafe"

	"golang.org/x/sys/unix"
)

// readLevel calls add with each name the directory f holds and whether it
// is a directory. os.File.ReadDir types an entry the filesystem leaves
// untyped by a stat relative to f, never by a path, and a failure of that
// stat fails the read: APFS and HFS+ type every entry.
func readLevel(ctx context.Context, f *os.File, _ int, add func(name string, dir bool)) error {
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		ents, err := f.ReadDir(levelBatch)
		for _, e := range ents {
			add(e.Name(), e.IsDir())
		}
		if err == io.EOF {
			return nil
		}
		if err != nil {
			return readError(err)
		}
	}
}

// direntsBuffer is how many bytes of entries readInodes reads at once:
// x/sys's Getdirentries reads the directory from its start on each call,
// so a larger buffer means fewer passes.
const direntsBuffer = 1 << 20

// readInodes calls add with each name the directory fd lists and the
// inode its entry carries (d_ino), skipping "." and "..". It moves fd's
// offset, which Getdirentries keeps as a count of entries read.
func readInodes(ctx context.Context, fd int, add func(name string, ino uint64)) error {
	buf := make([]byte, direntsBuffer)
	var base uintptr
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		n, err := unix.Getdirentries(fd, buf, &base)
		if err == unix.EINTR {
			continue
		}
		if err != nil {
			return readError(err)
		}
		if n <= 0 {
			return nil
		}
		for b := buf[:n]; len(b) > 0; {
			d := (*unix.Dirent)(unsafe.Pointer(&b[0]))
			if d.Reclen == 0 || int(d.Reclen) > len(b) || int(d.Namlen) > len(d.Name) {
				return readError(errMalformedDirent)
			}
			name := unsafe.String((*byte)(unsafe.Pointer(&d.Name[0])), int(d.Namlen))
			if d.Ino != 0 && name != "." && name != ".." {
				add(name, d.Ino)
			}
			b = b[d.Reclen:]
		}
	}
}
