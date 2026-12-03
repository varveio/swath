// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package reader

import (
	"encoding/base64"

	seekparquet "github.com/varveio/seekparquet/go"
)

// MaxParts is the most parts a listing writes: part ordinals 0 to 99,999,
// the five digits of its part names (data/part-NNNNN.parquet). A refreshed
// snapshot may have more entries.
const MaxParts = 100_000

// ManifestKeyBytes is the longest boundary key Limits provides for at
// MaxParts parts: the object stores' 1,024-byte cap, and a local path at
// Linux's PATH_MAX.
const ManifestKeyBytes = 4096

// Limits returns the SeekParquet limits within which Swath writes a
// dataset's manifest, so that they open every dataset Swath writes: a
// manifest of MaxParts entries priced at ManifestKeyBytes for both bounds
// (base64) plus 1 KiB for the rest of the entry, and 1 MiB for the rest of
// the manifest, about 1.1 GiB. The module's default, 64 MiB, refuses 30,000
// parts of 1,024-byte keys. A listing's publication and a refresh refuse a
// manifest past it; a local tree's keys may be longer than
// ManifestKeyBytes, and its dataset then holds fewer parts. The other
// members are zero, the module's defaults: its million entries hold a
// refreshed snapshot's, which may be more than MaxParts.
//
// Open, OpenDir, OpenSnapshot and OpenDirSnapshot use it for
// OpenOptions.Limits.ManifestBytes when that is zero. A program that opens
// a Swath dataset through the SeekParquet module directly passes Limits in
// OpenOptions.Limits.
func Limits() seekparquet.Limits {
	return seekparquet.Limits{ManifestBytes: MaxParts*(2*int64(base64.StdEncoding.EncodedLen(ManifestKeyBytes))+1<<10) + 1<<20}
}

// withLimits is opt with Limits' ManifestBytes where opt leaves it zero.
func withLimits(opt seekparquet.OpenOptions) seekparquet.OpenOptions {
	if opt.Limits.ManifestBytes == 0 {
		opt.Limits.ManifestBytes = Limits().ManifestBytes
	}
	return opt
}
