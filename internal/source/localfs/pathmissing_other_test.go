// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

//go:build !windows

package localfs

import "os"

func missingPathError() error { return os.ErrNotExist }
