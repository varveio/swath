// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package localfs

import "testing"

func TestFirmlinksCountedTwice(t *testing.T) {
	for _, tc := range []struct {
		root, key string
		want      bool
	}{
		{"/", "System/Volumes/Data/", true},
		{"/", "System/Volumes/", false},
		{"/", "System/Volumes/Database/", false},
		{"/", "System/Volumes/Data/Users/", false},
		{"/", "Users/", false},
		{"/", "", false},
		{"/System/Volumes/Data", "", false},
		{"/tmp", "System/Volumes/Data/", false},
		{".", "System/Volumes/Data/", false},
	} {
		if got := firmlinksCountedTwice(tc.root, tc.key); got != tc.want {
			t.Errorf("root=%q key=%q: %v, want %v", tc.root, tc.key, got, tc.want)
		}
	}
}
