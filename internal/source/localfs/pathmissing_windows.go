// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package localfs

import (
	"errors"

	"golang.org/x/sys/windows"
)

// fs.ErrNotExist also matches ERROR_BAD_NETPATH, a lost share rather than
// a vanished child. Only these two errors can mean a missing child.
func pathMissing(err error) bool {
	return errors.Is(err, windows.ERROR_FILE_NOT_FOUND) || errors.Is(err, windows.ERROR_PATH_NOT_FOUND)
}
