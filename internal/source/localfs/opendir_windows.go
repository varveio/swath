// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package localfs

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"unicode/utf16"

	"golang.org/x/sys/windows"

	"github.com/varveio/swath/reader/listing"
)

func validDirectoryVolume(volume string) bool {
	if len(volume) == 2 && volume[1] == ':' {
		return strings.ContainsRune("ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz", rune(volume[0]))
	}
	unc, ok := strings.CutPrefix(volume, "//")
	if !ok {
		return false
	}
	host, share, ok := strings.Cut(unc, "/")
	return ok && filepath.IsLocal(host) && filepath.IsLocal(share) &&
		host != "." && share != "." && !strings.ContainsAny(host+share, `?*"<>|`)
}

func directoryAccess(read bool) uint32 {
	if read {
		return windows.FILE_GENERIC_READ
	}
	return windows.FILE_TRAVERSE | windows.FILE_READ_ATTRIBUTES
}

func openDirectoryRoot(root, _ string, read bool) (*os.File, error) {
	prefix := `\\?\`
	if unc, ok := strings.CutPrefix(root, "//"); ok {
		prefix += `UNC\`
		root = unc
	}
	name, err := windows.UTF16PtrFromString(prefix + strings.ReplaceAll(root, "/", `\`))
	if err != nil {
		return nil, err
	}
	h, err := windows.CreateFile(name, directoryAccess(read), heldShare, nil, windows.OPEN_EXISTING,
		windows.FILE_FLAG_BACKUP_SEMANTICS|windows.FILE_FLAG_OPEN_REPARSE_POINT, 0)
	return checkedDirectoryFile(h, root, err)
}

func openDirectoryChild(parent *os.File, name, _ string, read bool) (*os.File, error) {
	dir := windows.Handle(parent.Fd())
	access := directoryAccess(read)
	const insensitive = windows.OBJ_CASE_INSENSITIVE
	h, err := openHeldRelativeWithFlags(dir, name, access, insensitive, windows.FILE_OPEN_REPARSE_POINT)
	if err != nil {
		return checkedDirectoryFile(h, name, err)
	}

	err = checkDirectoryHandle(h)
	if !errors.Is(err, errSymlink) {
		return directoryFile(h, name, err)
	}

	volume := mountedDirectoryVolume(h, new(volumeScan).read)
	windows.CloseHandle(h)
	if volume == "" {
		return nil, err
	}
	return openMountedDirectory(volume, access)
}

func checkedDirectoryFile(h windows.Handle, name string, err error) (*os.File, error) {
	if errors.Is(err, errSymlink) || errors.Is(err, windows.ERROR_DIRECTORY) {
		return nil, fmt.Errorf("%w: %w", listing.ErrNotDirectory, err)
	}
	if err != nil {
		return nil, err
	}
	return directoryFile(h, name, checkDirectoryHandle(h))
}

func checkDirectoryHandle(h windows.Handle) error {
	var info windows.ByHandleFileInformation
	if err := windows.GetFileInformationByHandle(h, &info); err != nil {
		return err
	}
	return heldDirectory(info)
}

func directoryFile(h windows.Handle, name string, err error) (*os.File, error) {
	if err != nil {
		windows.CloseHandle(h)
		return nil, err
	}
	return os.NewFile(uintptr(h), name), nil
}

// mountedDirectoryVolume reads the substitute name from a volume mount
// point. A print name is informational and cannot authorize following it.
func mountedDirectoryVolume(h windows.Handle, readOrigin func(context.Context, uintptr) *VolumeID) string {
	var data [windows.MAXIMUM_REPARSE_DATA_BUFFER_SIZE]byte
	var n uint32
	err := windows.DeviceIoControl(h, windows.FSCTL_GET_REPARSE_POINT, nil, 0, &data[0], uint32(len(data)), &n, nil)
	if err != nil || n < 16 || n > uint32(len(data)) || binary.LittleEndian.Uint32(data[:4]) != windows.IO_REPARSE_TAG_MOUNT_POINT {
		return ""
	}

	offset := int(binary.LittleEndian.Uint16(data[8:10]))
	length := int(binary.LittleEndian.Uint16(data[10:12]))
	start := 16 + offset
	end := start + length
	if offset%2 != 0 || length%2 != 0 || end > int(n) || end > 8+int(binary.LittleEndian.Uint16(data[4:6])) {
		return ""
	}
	target := make([]uint16, length/2)
	for i := range target {
		target[i] = binary.LittleEndian.Uint16(data[start+2*i:])
	}

	guid, ok := strings.CutPrefix(string(utf16.Decode(target)), `\??\Volume{`)
	if !ok || !strings.HasSuffix(guid, `}\`) {
		return ""
	}
	if canonicalVolumeUUID(strings.TrimSuffix(guid, `}\`)) == "" {
		return ""
	}

	// Network shares have no volume GUID path. Require a local GUID from
	// the inspected handle before resolving the payload on this machine.
	if readOrigin(context.Background(), uintptr(h)) == nil {
		return ""
	}
	return `\\?\Volume{` + guid
}

func openMountedDirectory(volume string, access uint32) (*os.File, error) {
	name, err := windows.UTF16PtrFromString(volume)
	if err != nil {
		return nil, err
	}
	h, err := windows.CreateFile(name, access, heldShare, nil, windows.OPEN_EXISTING,
		windows.FILE_FLAG_BACKUP_SEMANTICS|windows.FILE_FLAG_OPEN_REPARSE_POINT, 0)
	if err != nil {
		return checkedDirectoryFile(h, volume, err)
	}

	// Verify the opened handle names the root identified by the mount point.
	const volumeNameGUID = 1
	var path [windows.MAX_PATH]uint16
	n, err := windows.GetFinalPathNameByHandle(h, &path[0], uint32(len(path)), volumeNameGUID)
	if err == nil && (n >= uint32(len(path)) || !strings.EqualFold(windows.UTF16ToString(path[:n]), volume)) {
		err = fmt.Errorf("%w: %w", listing.ErrNotDirectory, errSymlink)
	}
	if err == nil {
		err = checkDirectoryHandle(h)
	}
	return directoryFile(h, volume, err)
}
