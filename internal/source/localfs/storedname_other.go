// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

//go:build !windows

package localfs

import (
	"fmt"

	"github.com/varveio/swath/reader/listing"
)

func handleStoredName(uintptr) (string, error) {
	return "", fmt.Errorf("%w: no stored name from a handle on this system", listing.ErrUnsupported)
}
