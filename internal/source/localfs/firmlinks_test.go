// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package localfs

import (
	"io/fs"
	"os"
	"testing"
)

func TestFirmlinksCountedTwice(t *testing.T) {
	root, err := os.Stat(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	other, err := os.Stat(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name             string
		root, systemRoot fs.FileInfo
		key              string
		want             bool
	}{
		{"Data", root, root, "System/Volumes/Data/", true},
		{"parent", root, root, "System/Volumes/", false},
		{"similar-name", root, root, "System/Volumes/Database/", false},
		{"child", root, root, "System/Volumes/Data/Users/", false},
		{"Users", root, root, "Users/", false},
		{"root", root, root, "", false},
		{"Data-root", other, root, "", false},
		{"other-root", other, root, "System/Volumes/Data/", false},
		{"unknown-root", nil, root, "System/Volumes/Data/", false},
		{"unknown-system-root", root, nil, "System/Volumes/Data/", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := firmlinksCountedTwice(tc.root, tc.systemRoot, tc.key); got != tc.want {
				t.Errorf("%v, want %v", got, tc.want)
			}
		})
	}
}
