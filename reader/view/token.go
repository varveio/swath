// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package view

import (
	"bytes"
	"crypto/sha256"
	"encoding/base64"
	"strings"
	"unicode/utf8"

	seekparquet "github.com/varveio/seekparquet/go"

	"github.com/varveio/swath/reader/listing"
)

// tokenVersion begins every page token: "inv1.", then the base64url of
// the binding, then the SeekParquet cursor token (Cursor.Encode) after the
// page's last entry. A token of another version is refused.
const tokenVersion = "inv1"

// binding is the part of a token that ties it to one inventory, by the
// digest of its first manifest (Inventory.digest), and to one prefix: a
// token continues by key at a later snapshot of the same dataset. Limit
// bounds one page's work, not what the level holds, and may change from
// page to page. Tokens are not signed: the binding detects a token used
// with another inventory or prefix, not a forged one.
func (inv *Inventory) binding(prefix []byte) string {
	h := sha256.New()
	h.Write([]byte("swath view page token\x00"))
	h.Write(inv.digest[:])
	h.Write([]byte{0})
	h.Write(prefix)
	return base64.RawURLEncoding.EncodeToString(h.Sum(nil)[:16])
}

// encodeToken is the token that continues the level bind names after c.
func encodeToken(bind string, c *seekparquet.Cursor) (string, error) {
	cursor, err := c.Encode()
	if err != nil {
		return "", err
	}
	return tokenVersion + "." + bind + "." + cursor, nil
}

// decodeToken returns the cursor a token of prefix's level, bound as bind,
// carries: nil for the empty token, which starts the level. A token of
// another version or binding, or whose cursor is not after an entry of
// the level, is ErrInvalidToken.
func (inv *Inventory) decodeToken(prefix []byte, bind, token string) (*seekparquet.Cursor, error) {
	if token == "" {
		return nil, nil
	}
	parts := strings.SplitN(token, ".", 3)
	if len(parts) != 3 || parts[0] != tokenVersion {
		return nil, badToken("not a token of this version")
	}
	if parts[1] != bind {
		return nil, badToken("issued for another inventory or prefix")
	}
	c, err := seekparquet.ParseCursor(parts[2])
	if err != nil {
		return nil, badToken("its cursor does not parse")
	}
	row := c.Key != nil && c.Offset == 0 && (bytes.Equal(c.Key, prefix) || inv.isChild(prefix, c.Key) && !isDir(c.Key))
	if !row && !(inv.isChild(prefix, c.Prefix) && isDir(c.Prefix)) {
		return nil, badToken("its cursor is after no entry of the level")
	}
	return c, nil
}

// isChild reports whether a page of prefix can list key as a child: one name
// after prefix, which a "/" may end, with no NUL and, on an object store, in
// UTF-8. The name before the "/" may be empty ("a//" in "a/"): an object store
// allows it, and a page of a malformed tree inventory lists it.
func (inv *Inventory) isChild(prefix, key []byte) bool {
	name, ok := bytes.CutPrefix(key, prefix)
	return ok && len(name) > 0 && bytes.IndexByte(name[:len(name)-1], '/') < 0 &&
		bytes.IndexByte(key, 0) < 0 && (inv.rows.hierarchical() || utf8.Valid(key))
}

// isDir reports whether a child's key is a common prefix's or a directory's.
func isDir(key []byte) bool { return key[len(key)-1] == '/' }

// checkAfter refuses a PageRequest.After that is not the key of a child of
// prefix, or that has an empty name in a tree.
func (inv *Inventory) checkAfter(prefix, key []byte) error {
	empty := bytes.HasPrefix(key, []byte("/")) || bytes.HasSuffix(key, []byte("//"))
	if !inv.isChild(prefix, key) || inv.rows.hierarchical() && empty {
		return invalid("a page's After is not the key of a child of its Prefix")
	}
	return nil
}

// cursorAfter returns the cursor after a child's key, past every key under it
// when it ends in "/".
func cursorAfter(key []byte) *seekparquet.Cursor {
	if isDir(key) {
		return seekparquet.PrefixCursor(key)
	}
	return seekparquet.RowCursor(key, 0)
}

func badToken(reason string) error {
	return wrap(listing.ErrInvalidToken, reason)
}
