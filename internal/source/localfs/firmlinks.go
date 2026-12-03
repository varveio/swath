// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package localfs

import (
	"io/fs"
	"os"
)

// Tests substitute a temporary system root without walking the host.
var statFirmlinkRoot = os.Stat

// firmlinksCountedTwice identifies the second path into macOS's Data
// volume by root identity, including a symbolic link to /. The caller checks
// the platform and calls only after opening it, so a pruned or refused
// directory never warns.
func firmlinksCountedTwice(root, systemRoot fs.FileInfo, key string) bool {
	return key == "System/Volumes/Data/" && root != nil && systemRoot != nil && os.SameFile(root, systemRoot)
}

func (p *Provider) firmlinksCountedTwice(key string) bool {
	if key != "System/Volumes/Data/" {
		return false
	}
	root := p.rootInfo
	if p.heldFile != nil {
		root, _ = p.heldFile.Stat()
	}
	systemRoot, _ := statFirmlinkRoot("/")
	return firmlinksCountedTwice(root, systemRoot, key)
}
