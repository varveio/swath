// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package localfs

// firmlinksCountedTwice identifies the second path into macOS's Data
// volume. The caller checks the platform and calls only after opening it,
// so a pruned or refused directory never warns.
func firmlinksCountedTwice(root, key string) bool {
	return root == "/" && key == "System/Volumes/Data/"
}
