// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package localfs

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"golang.org/x/sys/unix"
)

func TestVolumeIDMount(t *testing.T) {
	const good = "81 23 259:1 / / rw - ext4 /dev/root rw"
	const value = "c957c053-c987-4b47-a32b-fb74b268f3eb"
	missing := ""
	replacement := strings.Replace(good, "/dev/root", "/dev/other", 1)
	for _, tt := range []struct {
		name, before string
		after        *string
		want         bool
	}{
		{"whole", good, nil, true},
		{"xfs", strings.Replace(good, "ext4", "xfs", 1), nil, true},
		{"wrong-mount-id", strings.Replace(good, "81 ", "82 ", 1), nil, false},
		{"wrong-device", strings.Replace(good, "259:1", "259:2", 1), nil, false},
		{"subtree-bind", "81 23 259:1 /subtree /mnt/bind rw - ext4 /dev/root rw", nil, false},
		{"excluded-type", strings.Replace(good, "ext4", "tmpfs", 1), nil, false},
		{"disappeared", good, &missing, false},
		{"replaced", good, &replacement, false},
	} {
		t.Run(tt.name, func(t *testing.T) {
			table := tt.before
			got := volumeForMount(func() string {
				return wholeVolumeMount(strings.NewReader("80 23 259:1 /bad /bad rw - ext4 /dev/alias rw\n"+table), "81", "259:1")
			}, func() string {
				if tt.after != nil {
					table = *tt.after
				}
				return value
			})
			if tt.want {
				want := VolumeID{Kind: VolumeIDFSUUID, Value: value}
				if got == nil || *got != want {
					t.Fatalf("volume ID = %v, want %v", got, want)
				}
			} else if got != nil {
				t.Fatalf("volume ID = %v, want nil", got)
			}
		})
	}
}

func TestVolumeIDUUIDLinks(t *testing.T) {
	const first = "C957C053-C987-4B47-A32B-FB74B268F3EB"
	const second = "306ede03-c6a1-4ded-9f9e-1b95a07beeb7"
	for _, tt := range []struct {
		name  string
		links map[string]uint64
		want  string
	}{
		{"device-alias", map[string]uint64{first: 1, second: 2, "bad-name": 1}, strings.ToLower(first)},
		{"missing", map[string]uint64{first: 0, second: 2}, ""},
		{"ambiguous", map[string]uint64{first: 1, second: 1}, ""},
		{"denied", map[string]uint64{first: 1, second: 0}, ""},
	} {
		t.Run(tt.name, func(t *testing.T) {
			dir := t.TempDir()
			for name := range tt.links {
				if err := os.Symlink("device-alias", filepath.Join(dir, name)); err != nil {
					t.Fatal(err)
				}
			}
			links, err := os.ReadDir(dir)
			if err != nil {
				t.Fatal(err)
			}
			index := indexUUIDLinks(t.Context(), links, func(name string) (uint64, bool, error) {
				dev := tt.links[name]
				if dev == 0 {
					if tt.name == "denied" {
						return 0, false, os.ErrPermission
					}
					return 0, false, os.ErrNotExist
				}
				return dev, true, nil
			})
			if got := index[1]; got != tt.want {
				t.Fatalf("UUID = %q, want %q", got, tt.want)
			}
		})
	}
}

func TestVolumeIDLinuxHost(t *testing.T) {
	ext4UUID, tmpfs := os.Getenv("SWATH_TEST_EXT4_ROOT_UUID"), os.Getenv("SWATH_TEST_TMPFS_ROOT")
	if ext4UUID == "" || tmpfs == "" {
		t.Skip("set SWATH_TEST_EXT4_ROOT_UUID and SWATH_TEST_TMPFS_ROOT to check real mounts")
	}
	var probe VolumeProbe
	for _, tt := range []struct {
		name, path, uuid string
		magic            int64
	}{
		{"ext4", "/", ext4UUID, unix.EXT4_SUPER_MAGIC},
		{"tmpfs", tmpfs, "", unix.TMPFS_MAGIC},
	} {
		t.Run(tt.name, func(t *testing.T) {
			root, err := os.Open(tt.path)
			if err != nil {
				t.Fatal(err)
			}
			defer root.Close()
			var fs unix.Statfs_t
			if err := unix.Fstatfs(int(root.Fd()), &fs); err != nil || int64(fs.Type) != tt.magic { //nolint:unconvert // field type differs by architecture
				t.Fatalf("filesystem magic = %#x, %v, want %#x", fs.Type, err, tt.magic)
			}
			got, err := probe.ReadVolumeID(t.Context(), root)
			if err != nil || (tt.uuid == "" && got != nil) ||
				(tt.uuid != "" && (got == nil || *got != (VolumeID{VolumeIDFSUUID, tt.uuid}))) {
				t.Fatalf("ReadVolumeID = %v, %v, want UUID %q", got, err, tt.uuid)
			}
			t.Logf("%s: %v", tt.path, got)
		})
	}
}

func TestVolumeIDUUIDLinksRefresh(t *testing.T) {
	const first = "c957c053-c987-4b47-a32b-fb74b268f3eb"
	const second = "306ede03-c6a1-4ded-9f9e-1b95a07beeb7"
	const dev = 1
	dir := t.TempDir()
	var probe VolumeProbe
	device := func(string) (uint64, bool, error) { return dev, true, nil }
	for _, want := range []string{first, second} {
		link := filepath.Join(dir, want)
		if err := os.Symlink("device-alias", link); err != nil {
			t.Fatal(err)
		}
		if got := probe.scan.uuidLinks(t.Context(), dir, device)[dev]; got != want {
			t.Fatalf("UUID = %q, want %q", got, want)
		}
		if err := os.Remove(link); err != nil {
			t.Fatal(err)
		}
	}
}

func TestVolumeIDLinuxSubdirectory(t *testing.T) {
	root, err := os.Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()

	var fs unix.Statfs_t
	if err := unix.Fstatfs(int(root.Fd()), &fs); err != nil {
		t.Fatal(err)
	}
	if fs.Type != unix.EXT4_SUPER_MAGIC && fs.Type != unix.XFS_SUPER_MAGIC {
		t.Skip("temporary directory is outside an ext4 or XFS mount")
	}
	var probe VolumeProbe
	if id, err := probe.ReadVolumeID(t.Context(), root); id != nil || err != nil {
		t.Fatalf("subdirectory = %v, %v, want nil, nil", id, err)
	}
}
