// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

//go:build !linux && !darwin

package localfs

import (
	"context"
	"os"
)

// dirFD is a directory the portable engine reads, opened by its path
// (openChecked): no subdirectory is opened relative to it here.
type dirFD struct{ f *os.File }

// release closes d; a nil d holds nothing.
func (d *dirFD) release() {
	if d != nil && d.f != nil {
		d.f.Close()
	}
}

// child: a subdirectory is opened by its path here.
func (d *dirFD) child() (*dirFD, int) { return nil, 0 }

// keepLimit: no directory descriptor is kept for a subdirectory here.
func keepLimit() int64 { return 0 }

// openPortable opens r's directory for the portable engine (openChecked).
func (p *Provider) openPortable(_ context.Context, r Range, st *Stats) (*dirFD, bool, error) {
	f, ok := p.openChecked(r, st)
	if !ok {
		return nil, false, nil
	}
	return &dirFD{f: f}, true, nil
}
