// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package localfs

import (
	"fmt"

	"golang.org/x/sys/windows"

	"github.com/varveio/swath/reader/listing"
)

func handleStoredName(fd uintptr) (string, error) {
	name, err := heldStoredName(windows.Handle(fd))
	if err == nil && name == "" {
		err = fmt.Errorf("%w: a volume root has no stored name", listing.ErrUnsupported)
	}
	return name, err
}
