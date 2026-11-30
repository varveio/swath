// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package localfs

import (
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/varveio/swath/reader/listing"
)

// LookupResult is what Opened.Lookup found at one key.
type LookupResult struct {
	// State is present, absent or unknown.
	State listing.LookupState
	// Row is the entry when State is present, keyed as a listing keys it:
	// a directory's key ends in "/".
	Row Row
	// Err says why the key was not reached when State is unknown: the
	// cause, beside its class in the listing contract (unreadReason).
	Err error
}

// keyNames splits key, below a held root (OpenDir), into its names: none
// for "", the root itself. A name is never empty, "." or "..", and holds
// no NUL. A prefix (OpenDir's) is "" or a directory key, ending in "/".
func keyNames(key string, prefix bool) ([]string, error) {
	if key == "" {
		return nil, nil
	}
	if prefix && !strings.HasSuffix(key, "/") {
		return nil, fmt.Errorf("localfs: prefix %q is not a directory key, ending in /", key)
	}
	names := strings.Split(strings.TrimSuffix(key, "/"), "/")
	for _, n := range names {
		if n == "" || n == "." || n == ".." || strings.IndexByte(n, 0) >= 0 {
			return nil, fmt.Errorf("localfs: key %q has a name that is empty, . or .., or holds NUL", key)
		}
	}
	return names, nil
}

// CheckBase refuses base, a held root's key base (OpenHeld), unless it is
// "" or a directory key ("a/b/") whose names are not empty, "." or ".."
// and hold no NUL.
func CheckBase(base string) error {
	_, err := keyNames(base, true)
	return err
}

// Restated is a directory above a walk's prefix as WalkDescended's
// descent read it: its row, and when the descent opened and statted it.
type Restated struct {
	Row               Row
	Started, Finished time.Time
}

// ErrPathNotProven means a directory on the way to a walk's prefix, or
// the prefix's own spelling, is not proven (WalkDescended).
var ErrPathNotProven = errors.New("localfs: a directory on the way to the prefix is not proven")
