// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package fsimage

import "io"

// Limits, DefaultLimits and OpenLimits let tests shrink the decoder's
// bounds.
type Limits = limits

var DefaultLimits = defaultLimits

func OpenLimits(r io.ReaderAt, size int64, l Limits) (*Image, error) { return open(r, size, l) }

var DecodeReference = decodeReference
