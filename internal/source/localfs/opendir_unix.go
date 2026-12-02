// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

//go:build linux || darwin

package localfs

import (
	"errors"
	"fmt"
	"os"

	"golang.org/x/sys/unix"

	"github.com/varveio/swath/reader/listing"
)

func validDirectoryVolume(volume string) bool {
	return volume == ""
}

func openDirectoryRoot(root, path string, read bool) (*os.File, error) {
	return openDirectoryAt(unix.AT_FDCWD, root, path, read)
}

func openDirectoryChild(parent *os.File, name, displayName string, read bool) (*os.File, error) {
	return openDirectoryAt(int(parent.Fd()), name, displayName, read)
}

func openDirectoryAt(parent int, name, displayName string, read bool) (*os.File, error) {
	access := directorySearch
	if read {
		access = unix.O_RDONLY
	}
	fd, err := unix.Openat(parent, name, access|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if err == nil {
		return os.NewFile(uintptr(fd), displayName), nil
	}
	if errors.Is(err, unix.ENOTDIR) || errors.Is(err, unix.ELOOP) {
		err = fmt.Errorf("%w: %w", listing.ErrNotDirectory, err)
	}

	var info unix.Stat_t
	if unix.Fstatat(parent, name, &info, unix.AT_SYMLINK_NOFOLLOW) == nil && info.Mode&unix.S_IFMT == unix.S_IFLNK {
		if !errors.Is(err, listing.ErrNotDirectory) {
			err = fmt.Errorf("%w%.0w", err, listing.ErrNotDirectory)
		}
		err = withDirectoryLink(err)
	}
	return nil, err
}
