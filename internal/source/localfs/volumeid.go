// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package localfs

import (
	"context"
	"encoding/hex"
	"os"
	"strings"
)

type VolumeIDKind string

const (
	VolumeIDFSUUID            VolumeIDKind = "fs_uuid"
	VolumeIDAPFSVolumeUUID    VolumeIDKind = "apfs_volume_uuid"
	VolumeIDWindowsVolumeGUID VolumeIDKind = "windows_volume_guid"
)

type VolumeID struct {
	Kind  VolumeIDKind
	Value string
}

type VolumeProbe struct {
	scan volumeScan
}

func (p *VolumeProbe) ReadVolumeID(ctx context.Context, root *os.File) (*VolumeID, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	var id *VolumeID
	if root != nil {
		if info, err := root.Stat(); err == nil && info.IsDir() {
			if conn, err := root.SyscallConn(); err == nil {
				if err := conn.Control(func(fd uintptr) { id = p.scan.read(ctx, fd) }); err != nil {
					id = nil
				}
			}
		}
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return id, nil
}

func canonicalVolumeUUID(s string) string {
	if len(s) != 36 || s[8] != '-' || s[13] != '-' || s[18] != '-' || s[23] != '-' {
		return ""
	}
	raw := strings.ReplaceAll(s, "-", "")
	var id [16]byte
	if n, err := hex.Decode(id[:], []byte(raw)); err != nil || n != len(id) || id == [16]byte{} {
		return ""
	}
	return strings.ToLower(s)
}
