// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

//go:build windows

package localfs

import (
	"context"
	"encoding/binary"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"golang.org/x/sys/windows"

	"github.com/varveio/swath/reader/listing"
)

func TestOpenDirectoryWindowsMountAndJunction(t *testing.T) {
	base, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	drive := filepath.VolumeName(base) + `\`
	root, err := windows.UTF16PtrFromString(drive)
	if err != nil {
		t.Fatal(err)
	}
	var guid [windows.MAX_PATH]uint16
	if err := windows.GetVolumeNameForVolumeMountPoint(root, &guid[0], uint32(len(guid))); err != nil {
		t.Fatal(err)
	}
	volume := windows.UTF16ToString(guid[:])
	target := `\??\` + strings.TrimPrefix(volume, `\\?\`)
	mount := filepath.Join(base, "mount")
	setDirectoryMountPoint(t, mount, target)
	t.Cleanup(func() { removeDirectoryMountPoint(t, mount) })
	junction := filepath.Join(base, "junction")
	folderTarget := target + strings.TrimPrefix(base, drive) + `\`
	setDirectoryMountPoint(t, junction, folderTarget)
	t.Cleanup(func() { removeDirectoryMountPoint(t, junction) })

	t.Run("volume_root", func(t *testing.T) {
		for _, path := range []string{mount, filepath.Join(mount, strings.TrimPrefix(base, drive))} {
			f, err := OpenAbsoluteDirectory(t.Context(), path, true)
			if err != nil {
				t.Fatal(err)
			}
			f.Close()
		}
	})
	t.Run("ordinary_junction", func(t *testing.T) {
		f, err := OpenAbsoluteDirectory(t.Context(), junction, true)
		if f != nil {
			f.Close()
		}
		if !errors.Is(err, listing.ErrNotDirectory) {
			t.Fatalf("open junction = %v, want ErrNotDirectory", err)
		}
	})
	t.Run("unverified_origin", func(t *testing.T) {
		name, err := windows.UTF16PtrFromString(mount)
		if err != nil {
			t.Fatal(err)
		}
		h, err := windows.CreateFile(name, directoryAccess(false), heldShare, nil, windows.OPEN_EXISTING,
			windows.FILE_FLAG_BACKUP_SEMANTICS|windows.FILE_FLAG_OPEN_REPARSE_POINT, 0)
		if err != nil {
			t.Fatal(err)
		}
		defer windows.CloseHandle(h)

		// A network share or failed GUID query yields no volume identity.
		got := mountedDirectoryVolume(h, func(_ context.Context, fd uintptr) *VolumeID {
			if fd != uintptr(h) {
				t.Fatalf("volume queried for handle %v, want inspected handle %v", fd, h)
			}
			return nil
		})
		if got != "" {
			t.Fatalf("mount target = %q without verified local origin, want refusal", got)
		}
	})
	t.Run("substitution", func(t *testing.T) {
		parent, err := OpenAbsoluteDirectory(t.Context(), base, false)
		if err != nil {
			t.Fatal(err)
		}
		defer parent.Close()

		for _, tc := range []struct {
			name    string
			replace func(*testing.T, string)
		}{
			{"ordinary_junction", func(t *testing.T, path string) {
				setDirectoryMountPoint(t, path, folderTarget)
			}},
			{"same_root_symlink", func(t *testing.T, path string) {
				if err := os.Symlink(drive, path); err != nil {
					if errors.Is(err, os.ErrPermission) || errors.Is(err, windows.ERROR_PRIVILEGE_NOT_HELD) {
						t.Skipf("cannot create a symlink: %v", err)
					}
					t.Fatal(err)
				}
			}},
		} {
			t.Run(tc.name, func(t *testing.T) {
				path := filepath.Join(base, tc.name)
				setDirectoryMountPoint(t, path, target)
				t.Cleanup(func() {
					if err := os.Remove(path); err != nil && !errors.Is(err, os.ErrNotExist) {
						t.Error(err)
					}
				})

				h, err := openHeldRelativeWithFlags(windows.Handle(parent.Fd()), tc.name,
					windows.FILE_READ_ATTRIBUTES, 0, windows.FILE_OPEN_REPARSE_POINT)
				if err != nil {
					t.Fatal(err)
				}
				identified := mountedDirectoryVolume(h, new(volumeScan).read)
				windows.CloseHandle(h)
				if !strings.EqualFold(identified, volume) {
					t.Fatalf("inspected volume = %q, want %q", identified, volume)
				}

				removeDirectoryMountPoint(t, path)
				tc.replace(t, path)
				f, err := OpenAbsoluteDirectory(t.Context(), path, true)
				if f != nil {
					f.Close()
				}
				if !errors.Is(err, listing.ErrNotDirectory) {
					t.Fatalf("open substituted path = %v, want ErrNotDirectory", err)
				}

				f, err = openMountedDirectory(identified, directoryAccess(true))
				if err != nil {
					t.Fatalf("open inspected volume after substitution: %v", err)
				}
				defer f.Close()
				if f.Name() != identified {
					t.Fatalf("opened volume name = %q, want %q", f.Name(), identified)
				}
			})
		}
	})
}

func setDirectoryMountPoint(t *testing.T, path, target string) {
	t.Helper()
	if err := os.Mkdir(path, 0o700); err != nil {
		t.Fatal(err)
	}
	name, err := windows.UTF16PtrFromString(path)
	if err != nil {
		t.Fatal(err)
	}
	substitute, err := windows.UTF16FromString(target)
	if err != nil {
		t.Fatal(err)
	}

	// The substitute and empty print names are both NUL-terminated.
	size := 2 * len(substitute)
	data := make([]byte, 16+size+2)
	binary.LittleEndian.PutUint32(data, windows.IO_REPARSE_TAG_MOUNT_POINT)
	binary.LittleEndian.PutUint16(data[4:], uint16(len(data)-8))
	binary.LittleEndian.PutUint16(data[10:], uint16(size-2))
	binary.LittleEndian.PutUint16(data[12:], uint16(size))
	for i, code := range substitute {
		binary.LittleEndian.PutUint16(data[16+i*2:], code)
	}

	h, err := windows.CreateFile(name, windows.GENERIC_WRITE, 0, nil, windows.OPEN_EXISTING,
		windows.FILE_FLAG_OPEN_REPARSE_POINT|windows.FILE_FLAG_BACKUP_SEMANTICS, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer windows.CloseHandle(h)
	var n uint32
	if err := windows.DeviceIoControl(h, windows.FSCTL_SET_REPARSE_POINT, &data[0], uint32(len(data)), nil, 0, &n, nil); err != nil {
		t.Fatal(err)
	}
}

func removeDirectoryMountPoint(t *testing.T, path string) {
	t.Helper()
	name, err := windows.UTF16PtrFromString(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := windows.RemoveDirectory(name); err != nil {
		t.Fatal(err)
	}
}

func TestOpenDirectoryWindowsRoots(t *testing.T) {
	for _, tc := range []struct{ path, root string }{
		{`C:\folder`, "C:/"},
		{`\\server\share\folder`, "//server/share/"},
		{`\\server\share`, "//server/share/"},
		{`C:relative`, ""},
		{`\current-drive`, ""},
		{`\\server`, ""},
		{`\\?\C:\folder`, ""},
		{`\\.\C:\folder`, ""},
		{`C:\folder:stream`, ""},
	} {
		t.Run(tc.path, func(t *testing.T) {
			root, _, err := directoryComponents(tc.path)
			if tc.root == "" {
				if !errors.Is(err, listing.ErrInvalidRequest) {
					t.Fatalf("parse root = (%q, %v), want ErrInvalidRequest", root, err)
				}
			} else if err != nil || root != tc.root {
				t.Fatalf("parse root = (%q, %v), want %q", root, err, tc.root)
			}
		})
	}
}
