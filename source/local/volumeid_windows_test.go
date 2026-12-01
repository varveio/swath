// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package local_test

import (
	"os"
	"testing"

	"github.com/varveio/swath/source/local"
)

func TestVolumeIDWindowsHost(t *testing.T) {
	c, d := os.Getenv("SWATH_TEST_VOLUME_C"), os.Getenv("SWATH_TEST_VOLUME_D")
	if c == "" || d == "" {
		t.Skip("set SWATH_TEST_VOLUME_C and SWATH_TEST_VOLUME_D to check both drives")
	}
	var probe local.VolumeProbe
	for _, candidate := range []struct {
		drive, path, expected string
	}{
		{"C", c, os.Getenv("SWATH_TEST_GUID_C")},
		{"D", d, os.Getenv("SWATH_TEST_GUID_D")},
	} {
		t.Run(candidate.drive, func(t *testing.T) {
			root, err := os.Open(candidate.path)
			if err != nil {
				t.Fatal(err)
			}
			defer root.Close()
			got, err := probe.ReadVolumeID(t.Context(), root)
			want := local.VolumeID{Kind: local.VolumeIDWindowsVolumeGUID, Value: candidate.expected}
			if candidate.expected == "" || err != nil || got == nil || *got != want {
				t.Fatalf("ReadVolumeID = %v, %v, want %v", got, err, want)
			}
			t.Logf("%s: %s (mountvol: %s)", candidate.drive, got.Value, candidate.expected)
		})
	}
}
