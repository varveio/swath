// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

//go:build !windows

package localfs

import (
	"errors"
	"io/fs"
)

func pathMissing(err error) bool { return errors.Is(err, fs.ErrNotExist) }
