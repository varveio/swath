// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

//go:build !darwin

package dataset

import "os"

func openLockFileForCreate(ws *Sub, flags int, perm os.FileMode) (*os.File, error) {
	return ws.root.OpenFile(LockName, flags, perm)
}
