// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

//go:build !unix && !windows

package command

import "os"

func multipleLinks(_ *os.File, _ os.FileInfo) (bool, error) { return false, nil }
