// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package local

import (
	"context"
	"os"

	"github.com/varveio/swath/internal/source/localfs"
)

// VolumeIDKind identifies the platform and scope of a volume observation.
type VolumeIDKind = localfs.VolumeIDKind

const (
	// VolumeIDFSUUID identifies a Linux ext4 or XFS filesystem UUID.
	VolumeIDFSUUID = localfs.VolumeIDFSUUID
	// VolumeIDAPFSVolumeUUID identifies a macOS APFS volume UUID.
	VolumeIDAPFSVolumeUUID = localfs.VolumeIDAPFSVolumeUUID
	// VolumeIDWindowsVolumeGUID identifies a volume GUID on this Windows installation.
	VolumeIDWindowsVolumeGUID = localfs.VolumeIDWindowsVolumeGUID
)

// VolumeID contains a kind and a lowercase, hyphenated UUID value.
type VolumeID = localfs.VolumeID

// VolumeProbe reads volume IDs for one scan. Its zero value is ready to use.
// Use a fresh probe for a new scan and do not copy a probe after first use.
type VolumeProbe struct {
	probe localfs.VolumeProbe
}

// ReadVolumeID reads the volume holding an opened directory. It returns nil
// if the ID is unavailable, ambiguous, unsupported or denied. Cancellation
// returns the context error. The caller keeps root open and owns its lifetime.
func (p *VolumeProbe) ReadVolumeID(ctx context.Context, root *os.File) (*VolumeID, error) {
	return p.probe.ReadVolumeID(ctx, root)
}
