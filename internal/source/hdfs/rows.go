// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package hdfs

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"math"
	"slices"
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/varveio/swath/internal/schema"
	"github.com/varveio/swath/internal/source"
	"github.com/varveio/swath/internal/source/tree"
)

// errNotDirectory marks a path that is a file.
var errNotDirectory = errors.New("not a directory")

// lister is the walk's directory reader.
type lister struct{ client *client }

// ListFolder reads the page of the directory keyed prefix after the name
// token. Its names are in no order that matters: the NameNode's is of signed
// bytes, a gateway's of UTF-16, and the walk sorts each directory.
func (l lister) ListFolder(ctx context.Context, prefix, token string) (*tree.FolderPage[Entry], error) {
	dir := "/" + strings.TrimSuffix(prefix, "/")
	entries, more, err := l.client.list(ctx, dir, token)
	if err != nil {
		return nil, err
	}
	if len(entries) == 1 && entries[0].PathSuffix == "" && (entries[0].Type == "FILE" || entries[0].Type == "SYMLINK") {
		// The listing of what is no directory is its own status.
		return nil, source.Unsupported(fmt.Errorf("hdfs: %+q: %w", dir, errNotDirectory))
	}
	if token != "" && len(entries) > 0 && !signedLess(token, entries[0].PathSuffix) {
		return nil, source.Violation(fmt.Errorf("hdfs: %+q: the page after the name %+q starts at %+q, which is not after it", dir, token, entries[0].PathSuffix))
	}
	page := &tree.FolderPage[Entry]{Truncated: more}
	for i := range entries {
		st := &entries[i]
		if err := l.checkName(ctx, prefix, st); err != nil {
			return nil, err
		}
		row, err := rowOf(prefix, st)
		switch {
		case err != nil:
			return nil, err
		case row.Data.Kind == KindDir:
			page.Dirs = append(page.Dirs, row)
		default:
			page.Objects = append(page.Objects, row)
		}
	}
	if more && len(entries) > 0 {
		page.Token = entries[len(entries)-1].PathSuffix
	}
	return page, nil
}

// signedLess reports whether a comes before b in a NameNode's order, which
// compares names by their bytes as Java has them, signed.
func signedLess(a, b string) bool {
	return slices.CompareFunc([]byte(a), []byte(b), func(x, y byte) int { return cmp.Compare(int8(x), int8(y)) }) < 0
}

// checkName refuses a name that is no path component, is longer than HDFS
// creates, or is not UTF-8. WebHDFS writes U+FFFD for bytes that are not,
// so a name that holds it is looked up: only the name's own spelling finds
// the inode.
func (l lister) checkName(ctx context.Context, prefix string, st *fileStatus) error {
	name := st.PathSuffix
	if len(name) > MaxPathBytes {
		return source.Violation(fmt.Errorf("hdfs: directory %+q lists a name of %d bytes, over the %d of the longest path HDFS takes", prefix, len(name), MaxPathBytes))
	}
	if !validName(name) {
		return source.Violation(fmt.Errorf("hdfs: directory %+q lists the name %+q: empty, . or .., or holding / or NUL", prefix, name))
	}
	if !strings.ContainsRune(name, utf8.RuneError) {
		return nil
	}
	l.client.inc(cNameChecks)
	got, err := l.client.status(ctx, "/"+prefix+name)
	switch ex := exception(err); {
	case ex == unresolvedPath && st.Type == "SYMLINK": // a symbolic link, which WebHDFS finds but does not resolve
		return nil
	case err != nil && ex != fileNotFound && ex != unresolvedPath:
		return err
	case err != nil || got.FileID != st.FileID:
		return source.Unsupported(fmt.Errorf("hdfs: directory %+q holds a name that is not UTF-8 (listed as %+q), which WebHDFS cannot carry; an import of the NameNode's image can", prefix, name))
	}
	return nil
}

// rowOf is the row of st, listed in the directory keyed prefix: the one an
// import of the NameNode's image writes for the inode, but for its block
// count, which WebHDFS does not state.
func rowOf(prefix string, st *fileStatus) (schema.Row[Entry], error) {
	var none schema.Row[Entry]
	dir := st.Type == "DIRECTORY"
	key := tree.Key(prefix, st.PathSuffix, dir)
	if len(key) > MaxKey {
		return none, source.Unsupported(fmt.Errorf("hdfs: inode %d: a key of %d bytes, over the %d a key may be", st.FileID, len(key), MaxKey))
	}
	bad := func(what string) (schema.Row[Entry], error) {
		return none, source.Violation(fmt.Errorf("hdfs: %+q is listed with %s", key, what))
	}
	const maxMillis = math.MaxInt64 / 1000
	mode, err := strconv.ParseUint(st.Permission, 8, 16)
	switch {
	case err != nil:
		return bad("a permission that is not octal")
	case st.FileID <= 0:
		return bad("no file ID")
	case st.ModificationTime == nil:
		return bad("no modification time")
	case st.Type == "FILE" && (st.Length == nil || *st.Length < 0):
		return bad("no length, or a negative one")
	case max(*st.ModificationTime, st.AccessTime) > maxMillis, min(*st.ModificationTime, st.AccessTime) < -maxMillis:
		return bad("a time out of range")
	case max(len(st.Owner), len(st.Group), len(st.Symlink)) > MaxPathBytes:
		return bad(fmt.Sprintf("an owner, a group or a symlink target over %d bytes", MaxPathBytes))
	}

	// Hadoop 2 sets bits for ACLs and encryption above the sticky bit.
	e := Entry{Mtime: *st.ModificationTime * 1000, Inode: st.FileID, Mode: uint32(mode) & 0o1777, Owner: st.Owner, Group: st.Group}
	if st.Owner != "" {
		e.Present |= HasOwner
	}
	if st.Group != "" {
		e.Present |= HasGroup
	}
	if !dir { // a directory has no access time, and WebHDFS says 0
		e.Atime = st.AccessTime * 1000
		e.Present |= HasAtime
	}
	switch st.Type {
	case "DIRECTORY":
		e.Kind = KindDir
	case "SYMLINK":
		e.Kind, e.LinkTarget = KindSymlink, st.Symlink
		e.Present |= HasSize | HasLink
	case "FILE":
		e.Kind, e.Size = KindFile, *st.Length
		e.Present |= HasSize
		if !st.ECBit {
			e.Repl = st.Replication
			e.Present |= HasReplication
		}
	default:
		return bad("a type that is not FILE, DIRECTORY or SYMLINK")
	}
	return schema.Row[Entry]{Key: key, Data: e}, nil
}
