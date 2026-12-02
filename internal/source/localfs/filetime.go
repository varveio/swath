// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package localfs

import "time"

// liveFiletime converts 100 ns ticks since 1601-01-01 to a UTC time.
func liveFiletime(ticks uint64) time.Time {
	const ticksPerSecond = 10_000_000
	const unixEpochOffsetSeconds = 11_644_473_600

	seconds := int64(ticks/ticksPerSecond) - unixEpochOffsetSeconds
	nanos := int64(ticks%ticksPerSecond) * 100
	return time.Unix(seconds, nanos).UTC()
}
