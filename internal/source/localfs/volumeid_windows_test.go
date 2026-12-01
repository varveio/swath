// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package localfs

import "testing"

func TestVolumeIDWindowsGUID(t *testing.T) {
	const guid = "c957c053-c987-4b47-a32b-fb74b268f3eb"
	for _, tt := range []struct {
		name, path string
		want       *VolumeID
	}{
		{"guid", `\\?\Volume{C957C053-C987-4B47-A32B-FB74B268F3EB}\root`, &VolumeID{VolumeIDWindowsVolumeGUID, guid}},
		{"remote", `\\?\UNC\server\share\root`, nil},
		{"drive-letter", `\\?\C:\root`, nil},
		{"bad-guid", `\\?\Volume{c957c053-c987-4b47-a32b-fb74b268f3eg}\root`, nil},
		{"zero-guid", `\\?\Volume{00000000-0000-0000-0000-000000000000}\root`, nil},
	} {
		t.Run(tt.name, func(t *testing.T) {
			got := volumeGUID(tt.path)
			if (got == nil) != (tt.want == nil) || (got != nil && *got != *tt.want) {
				t.Fatalf("volume GUID = %v, want %v", got, tt.want)
			}
		})
	}
}
