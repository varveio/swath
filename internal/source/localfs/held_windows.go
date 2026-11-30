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
	"syscall"
	"unsafe"

	"golang.org/x/sys/windows"

	"github.com/varveio/swath/internal/bind"
	"github.com/varveio/swath/internal/source"
	"github.com/varveio/swath/internal/source/tree"
	"github.com/varveio/swath/reader/listing"
)

var ntCreateHeldFile = windows.NtCreateFile

const heldShare = windows.FILE_SHARE_READ | windows.FILE_SHARE_WRITE | windows.FILE_SHARE_DELETE

// OpenDir anchors a listing at the caller's open directory handle. The caller
// owns it and keeps it open until every range has been expanded or disposed.
func OpenDir(root *os.File, prefix string, opt Options) (*Opened, error) {
	if _, err := windowsKeyNames(prefix, true); err != nil {
		return nil, err
	}
	info, err := heldRootInfo(root)
	if err != nil {
		return nil, err
	}
	switch opt.Fields {
	case Names:
		return nil, errors.New("localfs: a held root needs a stat tier")
	case Statx:
		return nil, errors.New("the statx tier needs the Linux engine")
	}
	opt.OneFilesystem = true
	p := &Provider{
		root: ".", opt: opt, native: true, held: &dirFD{}, heldFile: root,
		prefix: prefix, dev: int64(info.VolumeSerialNumber), volumeDev: true,
	}
	b, err := bind.Provider[Range, Entry](p, &Schema)
	if err != nil {
		return nil, err
	}
	return &Opened{bound: b, p: p}, nil
}

// OpenHeld lists the whole held directory. URI and base label the resulting
// dataset and never take part in resolving names.
func OpenHeld(root *os.File, uri, base string, opt Options, warn func(code, msg string)) (*Opened, error) {
	if err := CheckBase(base); err != nil {
		return nil, err
	}
	o, err := OpenDir(root, "", opt)
	if err != nil {
		return nil, err
	}
	o.p.base, o.p.uri, o.p.warn = base, uri, warn
	return o, nil
}

func heldRootInfo(root *os.File) (windows.ByHandleFileInformation, error) {
	var info windows.ByHandleFileInformation
	if root == nil {
		return info, fmt.Errorf("%w: no held root", listing.ErrInvalidRequest)
	}
	if err := windows.GetFileInformationByHandle(windows.Handle(root.Fd()), &info); err != nil {
		return info, unreadReason(fmt.Errorf("the root: %w", err))
	}
	if err := heldDirectory(info); err != nil {
		return info, fmt.Errorf("the root: %w", err)
	}
	return info, nil
}

func windowsKeyNames(key string, prefix bool) ([]string, error) {
	names, err := keyNames(key, prefix)
	if err != nil {
		return nil, err
	}
	for _, name := range names {
		// Backslash is an NT path separator and colon can select a stream.
		if strings.ContainsAny(name, `\:`) {
			return nil, fmt.Errorf("localfs: key %q contains a Windows separator or stream specifier", key)
		}
	}
	return names, nil
}

func openHeldName(parent windows.Handle, name string) (windows.Handle, error) {
	if name == "" || name == "." || name == ".." || strings.ContainsAny(name, `\/:`) {
		return 0, windows.ERROR_INVALID_NAME
	}
	return openHeldRelative(parent, name, windows.FILE_READ_ATTRIBUTES)
}

// An empty name reopens the directory already represented by parent
// with a fresh file object and enumeration cursor.
func openHeldRelative(parent windows.Handle, name string, access uint32) (windows.Handle, error) {
	objectName, err := windows.NewNTUnicodeString(name)
	if err != nil {
		return 0, err
	}
	// Reject lossy conversions while allowing the WTF-8 encoding of UTF-16 surrogates.
	if objectName.String() != name {
		return 0, windows.ERROR_FILE_NOT_FOUND
	}
	attr := windows.OBJECT_ATTRIBUTES{RootDirectory: parent, ObjectName: objectName, Attributes: windows.OBJ_DONT_REPARSE}
	attr.Length = uint32(unsafe.Sizeof(attr))
	var h windows.Handle
	open := func() error {
		return ntCreateHeldFile(&h, access|windows.SYNCHRONIZE,
			&attr, &windows.IO_STATUS_BLOCK{}, nil, 0, heldShare, windows.FILE_OPEN,
			windows.FILE_OPEN_REPARSE_POINT|windows.FILE_SYNCHRONOUS_IO_NONALERT, 0, 0)
	}
	err = open()
	if err == windows.STATUS_INVALID_PARAMETER {
		// Older Windows rejects OBJ_DONT_REPARSE. The name is one validated
		// component or empty, so FILE_OPEN_REPARSE_POINT protects the open
		// and callers still check the returned handle.
		attr.Attributes &^= windows.OBJ_DONT_REPARSE
		err = open()
	}
	switch status := err.(type) {
	case nil:
		return h, nil
	case windows.NTStatus:
		if status == windows.STATUS_REPARSE_POINT_ENCOUNTERED {
			return 0, errSymlink
		}
		return 0, status.Errno()
	default:
		return 0, err
	}
}

func heldDirectory(info windows.ByHandleFileInformation) error {
	switch {
	case info.FileAttributes&windows.FILE_ATTRIBUTE_REPARSE_POINT != 0:
		return fmt.Errorf("%w: %w", listing.ErrNotDirectory, errSymlink)
	case info.FileAttributes&windows.FILE_ATTRIBUTE_DIRECTORY == 0:
		return listing.ErrNotDirectory
	}
	return nil
}

// resolveHeld returns a handle for the last name, or the borrowed root for
// an empty key. An ordinary file can be a leaf but never an ancestor.
func (p *Provider) resolveHeld(ctx context.Context, names []string, directory bool) (windows.Handle, windows.ByHandleFileInformation, error) {
	var info windows.ByHandleFileInformation
	if err := ctx.Err(); err != nil {
		return 0, info, err
	}
	root := windows.Handle(p.heldFile.Fd())
	if len(names) == 0 {
		info, err := heldRootInfo(p.heldFile)
		return root, info, err
	}
	h := root
	for i, name := range names {
		if err := ctx.Err(); err != nil {
			p.closeHeld(h)
			return 0, info, err
		}
		next, err := openHeldName(h, name)
		p.closeHeld(h)
		if err != nil {
			return 0, info, fmt.Errorf("level %d: %w", i+1, err)
		}
		h = next
		err = windows.GetFileInformationByHandle(h, &info)
		if err == nil && int64(info.VolumeSerialNumber) != p.dev {
			err = errOtherDevice
		}
		if err == nil && (directory || i < len(names)-1) {
			err = heldDirectory(info)
			if err == listing.ErrNotDirectory && i < len(names)-1 {
				err = fmt.Errorf("%w: ancestor is not a directory", listing.ErrNotFound)
			}
		}
		if err != nil {
			windows.CloseHandle(h)
			return 0, info, fmt.Errorf("level %d: %w", i+1, err)
		}
	}
	return h, info, nil
}

func (p *Provider) closeHeld(h windows.Handle) {
	if h != windows.Handle(p.heldFile.Fd()) {
		windows.CloseHandle(h)
	}
}

func heldAbsent(err error) bool {
	return !errors.Is(err, errSymlink) && (heldMissing(err) ||
		errors.Is(err, listing.ErrNotFound) || errors.Is(err, listing.ErrNotDirectory))
}

func heldMissing(err error) bool {
	return errors.Is(err, windows.ERROR_FILE_NOT_FOUND) || errors.Is(err, windows.ERROR_PATH_NOT_FOUND)
}

func heldLevelError(err error) error {
	switch {
	case errors.Is(err, windows.ERROR_FILENAME_EXCED_RANGE):
		return fmt.Errorf("%w: %w", listing.ErrUnsupported, err)
	case heldMissing(err):
		return fmt.Errorf("%w: %w", listing.ErrNotFound, err)
	case errors.Is(err, listing.ErrNotFound), errors.Is(err, listing.ErrNotDirectory), errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
		return err
	}
	return unreadReason(err)
}

// Lookup reports the entry itself. A missing or ordinary non-directory
// ancestor means absence, while an ancestor reparse point means unknown.
func (o *Opened) Lookup(ctx context.Context, key string) (LookupResult, error) {
	p := o.p
	if p.held == nil {
		return LookupResult{}, errors.New("localfs: a lookup needs a held root (OpenDir)")
	}
	names, err := windowsKeyNames(key, false)
	if err != nil {
		return LookupResult{}, err
	}
	if len(names) == 0 {
		return LookupResult{}, errors.New("localfs: a lookup needs a key below the root")
	}
	h, info, err := p.resolveHeld(ctx, names, false)
	switch {
	case ctx.Err() != nil:
		if err == nil {
			p.closeHeld(h)
		}
		return LookupResult{}, ctx.Err()
	case heldAbsent(err):
		return LookupResult{State: listing.LookupAbsent}, nil
	case err != nil:
		return LookupResult{State: listing.LookupUnknown, Err: heldLevelError(err)}, nil
	}
	defer p.closeHeld(h)
	var row Row
	heldEntryInfo(h, info, &row.Data)
	if p.opt.Fields == Links {
		fillHeldIdentity(info, &row.Data)
		var flags uint32
		if windows.GetVolumeInformationByHandle(h, nil, 0, nil, nil, &flags, nil, 0) != nil || !supportsFileIDs(flags) {
			row.Data.Inode, row.Data.Present = 0, row.Data.Present&^HasInode
		}
	}
	if row.Data.Kind != KindDir && strings.HasSuffix(key, "/") {
		return LookupResult{State: listing.LookupAbsent}, nil
	}
	row.Key = strings.TrimSuffix(key, "/")
	if row.Data.Kind == KindDir {
		row.Key += "/"
	}
	if row.Data.Kind == KindSymlink && p.opt.LinkTarget {
		_ = fillHeldLinkTarget(h, &row.Data)
	}
	return LookupResult{State: listing.LookupPresent, Row: row}, nil
}

// heldChildEntry reads the entry itself relative to an already verified
// directory. The volume check applies to leaves as well as to directories.
func (p *Provider) heldChildEntry(parent windows.Handle, name string) (Entry, error) {
	var entry Entry
	h, err := openHeldName(parent, name)
	if err != nil {
		return entry, err
	}
	defer windows.CloseHandle(h)
	var info windows.ByHandleFileInformation
	if err := windows.GetFileInformationByHandle(h, &info); err != nil {
		return entry, err
	}
	if int64(info.VolumeSerialNumber) != p.dev {
		return entry, errOtherDevice
	}
	heldEntryInfo(h, info, &entry)
	return entry, nil
}

func heldEntryInfo(h windows.Handle, info windows.ByHandleFileInformation, e *Entry) {
	entry := winEntry{info: winInfo{Win32FileAttributeData: syscall.Win32FileAttributeData{
		FileAttributes: info.FileAttributes,
		CreationTime:   syscall.Filetime(info.CreationTime), LastAccessTime: syscall.Filetime(info.LastAccessTime),
		LastWriteTime: syscall.Filetime(info.LastWriteTime), FileSizeHigh: info.FileSizeHigh, FileSizeLow: info.FileSizeLow,
	}, FileID: handleFileIndex(info)}}
	if info.FileAttributes&windows.FILE_ATTRIBUTE_REPARSE_POINT != 0 {
		var tag struct{ attributes, tag uint32 }
		if windows.GetFileInformationByHandleEx(h, windows.FileAttributeTagInfo, (*byte)(unsafe.Pointer(&tag)), uint32(unsafe.Sizeof(tag))) == nil {
			entry.info.ReparseTag = tag.tag
		}
	}
	entry.mode = winMode(info.FileAttributes, entry.info.ReparseTag)
	fromFileInfo(e, &entry)
	if blocks, ok := heldAllocation(h); ok {
		e.Blocks = blocks
	} else {
		e.Present &^= HasBlocks
	}
	heldReparseKind(&entry.info, e)
}

func heldAllocation(h windows.Handle) (int64, bool) {
	standard, err := readHandleStandard(h)
	return standard.alloc, err == nil
}

func heldReparseKind(info *winInfo, e *Entry) {
	switch {
	case info.ReparseTag == ioReparseTagMountPoint:
		e.Kind = KindSymlink
	case info.FileAttributes&windows.FILE_ATTRIBUTE_REPARSE_POINT != 0 && e.Kind == KindDir:
		e.Kind = KindUnknown
	}
}

// heldLinkTarget reads the print name (or substitute name when absent) from
// the reparse point itself. Neither name is opened.
func heldLinkTarget(h windows.Handle) (string, error) {
	var buf [windows.MAXIMUM_REPARSE_DATA_BUFFER_SIZE]byte
	var n uint32
	if err := windows.DeviceIoControl(h, windows.FSCTL_GET_REPARSE_POINT, nil, 0, &buf[0], uint32(len(buf)), &n, nil); err != nil {
		return "", err
	}
	if n < 16 || n > uint32(len(buf)) {
		return "", windows.ERROR_INVALID_DATA
	}
	start := 16
	switch binary.LittleEndian.Uint32(buf[:4]) {
	case windows.IO_REPARSE_TAG_SYMLINK:
		start += 4
	case ioReparseTagMountPoint:
	default:
		return "", windows.ERROR_INVALID_DATA
	}
	offset, length := binary.LittleEndian.Uint16(buf[12:14]), binary.LittleEndian.Uint16(buf[14:16])
	if length == 0 {
		offset, length = binary.LittleEndian.Uint16(buf[8:10]), binary.LittleEndian.Uint16(buf[10:12])
	}
	start += int(offset)
	end := start + int(length)
	if end > int(n) || offset%2 != 0 || length%2 != 0 {
		return "", windows.ERROR_INVALID_DATA
	}
	target := make([]uint16, length/2)
	for i := range target {
		target[i] = binary.LittleEndian.Uint16(buf[start+2*i:])
	}
	path := windows.UTF16ToString(target)
	if substitute, ok := strings.CutPrefix(path, `\??\`); ok {
		switch {
		case len(substitute) >= 2 && substitute[1] == ':':
			path = substitute
		case strings.HasPrefix(substitute, `UNC\`):
			path = `\\` + substitute[4:]
		default:
			path = `\\?\` + substitute
		}
	}
	return filepath.ToSlash(path), nil
}

// openHeldLevel reopens the verified object with list access and an
// independent enumeration cursor, even for the root itself.
func (p *Provider) openHeldLevel(ctx context.Context, key string) (*os.File, windows.ByHandleFileInformation, error) {
	return p.openHeldLevelWithMissingClass(ctx, key, listing.ErrNotFound)
}

func (p *Provider) openHeldLevelWithMissingClass(ctx context.Context, key string, missingClass error) (*os.File, windows.ByHandleFileInformation, error) {
	levelError := func(err error) error {
		if heldMissing(err) {
			return fmt.Errorf("%w: %w", missingClass, err)
		}
		return heldLevelError(err)
	}
	var info windows.ByHandleFileInformation
	names, err := windowsKeyNames(key, true)
	if err != nil {
		return nil, info, fmt.Errorf("%w: %w", listing.ErrInvalidRequest, err)
	}
	h, info, err := p.resolveHeld(ctx, names, true)
	if err != nil {
		return nil, info, levelError(err)
	}
	defer p.closeHeld(h)
	reopened, err := openHeldRelative(h, "", windows.FILE_LIST_DIRECTORY|windows.FILE_READ_ATTRIBUTES)
	if err != nil {
		return nil, info, levelError(fmt.Errorf("reopen for enumeration: %w", err))
	}
	f := os.NewFile(uintptr(reopened), key)
	var reopenedInfo windows.ByHandleFileInformation
	if err := windows.GetFileInformationByHandle(reopened, &reopenedInfo); err != nil {
		f.Close()
		return nil, info, levelError(err)
	}
	if err := heldDirectory(reopenedInfo); err != nil {
		f.Close()
		return nil, info, err
	}
	if int64(reopenedInfo.VolumeSerialNumber) != p.dev {
		f.Close()
		return nil, info, unreadReason(errOtherDevice)
	}
	if info.FileIndexLow != reopenedInfo.FileIndexLow || info.FileIndexHigh != reopenedInfo.FileIndexHigh {
		f.Close()
		return nil, info, listing.ErrUnavailable
	}
	return f, reopenedInfo, nil
}

// expandNative is selected only for held Windows directories.
func (p *Provider) expandNative(ctx context.Context, r Range, emit source.Emitter[Range, Entry], st *Stats) error {
	prefix := strings.TrimPrefix(r.prefix, p.base)
	if strings.Count(prefix, "/") > 1 {
		st.DirOpens.Redescents++
	}
	f, _, err := p.openHeldLevelWithMissingClass(ctx, prefix, listing.ErrUnavailable)
	if err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if p.isRoot(r) {
			return fmt.Errorf("the root directory cannot be opened or checked: %w", err)
		}
		counter := &st.OpenErrors
		reason := "other"
		switch {
		case errors.Is(err, errSymlink):
			reason, counter = "symlink", &st.Unsafe
		case errors.Is(err, listing.ErrNotDirectory):
			reason = "not_directory"
		case heldMissing(err), errors.Is(err, listing.ErrNotFound):
			reason = "not_found"
		case errors.Is(err, listing.ErrAuth):
			reason = "permission"
		case errors.Is(err, listing.ErrUnsupported):
			reason = "name_too_long"
		case errors.Is(err, listing.ErrOtherDevice):
			st.DirOpens.fail("other_device")
			st.OtherDevice++
			p.unread(st, r.prefix, err)
			return nil
		}
		st.DirOpens.fail(reason)
		st.note(counter, r.path, err)
		if heldAbsent(err) && !heldMissing(err) {
			err = fmt.Errorf("%w: %v", listing.ErrUnavailable, err)
		}
		p.unread(st, r.prefix, err)
		p.unreadableDir(r)
		return nil
	}
	defer f.Close()
	st.DirOpens.Opened++
	st.DirsRead++
	ents, err := readDir(f)
	if err != nil {
		p.readFailed(r, st, err)
	}
	parent := windows.Handle(f.Fd())
	rows := make([]Row, 0, len(ents))
	for _, d := range ents {
		if err := ctx.Err(); err != nil {
			return err
		}
		row := Row{Key: r.prefix + d.Name()}
		e := d.(*winEntry)
		fromFileInfo(&row.Data, e)
		heldReparseKind(&e.info, &row.Data)
		if row.Data.Kind == KindDir {
			row.Key += "/"
		}
		if p.opt.Fields == Links {
			p.fillHeldLinks(parent, e, &row, st)
		} else if row.Data.Kind == KindDir {
			fillHeldDirBlocks(p, parent, d.Name(), &row.Data)
		} else if row.Data.Kind == KindSymlink && p.opt.LinkTarget {
			h, err := openHeldName(parent, d.Name())
			if err == nil {
				err = fillHeldLinkTarget(h, &row.Data)
				windows.CloseHandle(h)
			}
			if err != nil {
				st.note(&st.ReadlinkErrors, row.Key, err)
			}
		}
		rows = append(rows, row)
	}
	if p.unsorted {
		st.Unsorted++
	} else {
		tree.SortRows(rows)
	}
	return p.emit(r, nil, rows, emit, st)
}

// fillHeldLinks supplements enumeration metadata from the same entry, opened
// relative to parent with reparse traversal disabled.
func (p *Provider) fillHeldLinks(parent windows.Handle, listed *winEntry, row *Row, st *Stats) {
	e := &row.Data
	if e.Kind == KindDir {
		st.Handles.Dirs++
		e.Present &^= HasBlocks
	} else {
		st.Handles.Files++
	}

	h, err := openHeldName(parent, listed.name)
	if err != nil {
		st.Handles.fail(err)
		return
	}
	defer windows.CloseHandle(h)
	var info windows.ByHandleFileInformation
	if err := windows.GetFileInformationByHandle(h, &info); err != nil {
		st.Handles.fail(err)
		return
	}
	if int64(info.VolumeSerialNumber) != p.dev {
		st.Handles.fail(errOtherDevice)
		return
	}
	if (info.FileAttributes^listed.info.FileAttributes)&surrogateDirectory != 0 ||
		e.Has(HasInode) && handleFileIndex(info) != e.Inode {
		st.Handles.fail(errHandleChanged)
		return
	}

	// Keep the enumerated inode, which is absent when the directory read omitted IDs.
	fillHeldIdentity(info, e)
	standard, err := readHandleStandard(h)
	if err != nil {
		st.Handles.fail(err)
	} else {
		e.Blocks, e.Present = standard.alloc, e.Present|HasBlocks
		if e.Kind != KindDir {
			e.Size = standard.size
		}
	}
	if e.Kind == KindSymlink && p.opt.LinkTarget {
		if err := fillHeldLinkTarget(h, e); err != nil {
			st.note(&st.ReadlinkErrors, row.Key, err)
		}
	}
}

func fillHeldIdentity(info windows.ByHandleFileInformation, e *Entry) {
	e.Dev = int64(info.VolumeSerialNumber)
	e.Nlink = info.NumberOfLinks
	e.Present |= HasDev | HasNlink
}

func fillHeldLinkTarget(h windows.Handle, e *Entry) error {
	target, err := heldLinkTarget(h)
	if err == nil {
		e.LinkTarget, e.Present = target, e.Present|HasLink
	}
	return err
}

// fillHeldDirBlocks supplements enumeration metadata with allocation from
// the same ordinary directory, when it is still reachable.
func fillHeldDirBlocks(p *Provider, parent windows.Handle, name string, e *Entry) {
	e.Present &^= HasBlocks
	h, err := openHeldName(parent, name)
	if err != nil {
		return
	}
	defer windows.CloseHandle(h)
	var info windows.ByHandleFileInformation
	if windows.GetFileInformationByHandle(h, &info) != nil || heldDirectory(info) != nil ||
		int64(info.VolumeSerialNumber) != p.dev {
		return
	}
	id := handleFileIndex(info)
	if e.Has(HasInode) && e.Inode != id {
		return
	}
	if blocks, ok := heldAllocation(h); ok {
		e.Blocks, e.Present = blocks, e.Present|HasBlocks
	}
}
