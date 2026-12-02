// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package dataset

import (
	"errors"
	"os"
)

func openLockFileForCreate(ws *Sub, flags int, perm os.FileMode) (*os.File, error) {
	f, err := ws.root.OpenFile(LockName, flags, perm)
	// Darwin can return ENOENT when another caller creates the lock concurrently.
	for range 3 {
		if !errors.Is(err, os.ErrNotExist) || ws.Held() != nil {
			break
		}
		f, err = ws.root.OpenFile(LockName, flags, perm)
	}
	return f, err
}
