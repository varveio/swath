package reader

import (
	"encoding/base64"

	seekparquet "github.com/varveio/seekparquet/go"
)

// MaxParts is the most parts a Swath dataset holds: part ordinals 0 to
// 99,999, the five digits of its part names (data/part-NNNNN.parquet).
const MaxParts = 100_000

// ManifestKeyBytes is the longest boundary key Limits provides for at
// MaxParts parts: the object stores' 1,024-byte cap, and a local path at
// Linux's PATH_MAX.
const ManifestKeyBytes = 4096

// Limits returns the SeekParquet limits within which Swath writes a
// dataset's manifest, so that they open every dataset Swath writes: at
// most MaxParts parts, and a manifest of at most MaxParts entries priced
// at ManifestKeyBytes for both bounds (base64) plus 1 KiB for the rest of
// the entry, and 1 MiB for the rest of the manifest, about 1.1 GiB. The
// module's default, 64 MiB, refuses 30,000 parts of 1,024-byte keys.
// Publication refuses a manifest past them. A local tree's keys may be
// longer than ManifestKeyBytes, and its dataset then holds fewer parts.
//
// Open, OpenDir, OpenSnapshot and OpenDirSnapshot use them for
// OpenOptions.Limits.ManifestBytes and Parts when those are zero. A
// program that opens a Swath dataset through the SeekParquet module
// directly passes them in OpenOptions.Limits. The other members are zero:
// the module's defaults.
func Limits() seekparquet.Limits {
	return seekparquet.Limits{Parts: MaxParts,
		ManifestBytes: MaxParts*(2*int64(base64.StdEncoding.EncodedLen(ManifestKeyBytes))+1<<10) + 1<<20}
}

// withLimits is opt with Limits' ManifestBytes and Parts where opt leaves
// them zero.
func withLimits(opt seekparquet.OpenOptions) seekparquet.OpenOptions {
	l := Limits()
	if opt.Limits.ManifestBytes == 0 {
		opt.Limits.ManifestBytes = l.ManifestBytes
	}
	if opt.Limits.Parts == 0 {
		opt.Limits.Parts = l.Parts
	}
	return opt
}
