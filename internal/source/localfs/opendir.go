// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

//go:build linux || darwin || windows

package localfs

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/varveio/swath/reader/listing"
)

// OpenAbsoluteDirectory selects a directory before any held traversal begins.
func OpenAbsoluteDirectory(ctx context.Context, path string, read bool) (*os.File, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	root, names, err := directoryComponents(path)
	if err != nil {
		return nil, &os.PathError{Op: "open directory", Path: path, Err: err}
	}

	current, err := openDirectoryRoot(root, path, read && len(names) == 0)
	for i := 0; ; i++ {
		if stop := ctx.Err(); stop != nil {
			if current != nil {
				current.Close()
			}
			return nil, stop
		}
		if err != nil {
			if errors.Is(err, errSymlink) {
				err = withDirectoryLink(err)
			}
			return nil, &os.PathError{Op: "open directory", Path: path, Err: err}
		}
		if i == len(names) {
			return current, nil
		}

		name := names[i]
		last := i == len(names)-1
		displayName := name
		if last {
			// On Unix, ReadDir entry metadata uses the file's name.
			displayName = path
		}
		var next *os.File
		next, err = openDirectoryChild(current, name, displayName, read && last)
		current.Close()
		current = next
	}
}

func withDirectoryLink(err error) error {
	// A zero precision wraps the sentinel without changing the message.
	return fmt.Errorf("%w%.0w", err, listing.ErrLink)
}

func directoryComponents(path string) (string, []string, error) {
	path = filepath.ToSlash(path)
	volume := filepath.ToSlash(filepath.VolumeName(path))
	if !filepath.IsAbs(path) || !validDirectoryVolume(volume) || strings.ContainsRune(path, 0) {
		return "", nil, listing.ErrInvalidRequest
	}

	// Do not clean the path. Cleaning could erase a component we must check.
	var names []string
	for name := range strings.SplitSeq(path[len(volume):], "/") {
		if name == "" {
			continue
		}
		if name == "." || name == ".." || !filepath.IsLocal(name) {
			return "", nil, listing.ErrInvalidRequest
		}
		names = append(names, name)
	}
	return volume + "/", names, nil
}
