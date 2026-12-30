// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package view

import (
	"bytes"
	"crypto/sha256"
	"encoding/base64"
	"strings"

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
func decodeToken(prefix []byte, bind, token string) (*seekparquet.Cursor, error) {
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
	key := c.Key
	if key == nil {
		key = c.Prefix
	}
	dir, child := childOf(prefix, key)
	switch {
	case c.Key != nil && (c.Offset != 0 || !bytes.Equal(c.Key, prefix) && (!child || dir)):
		return nil, badToken("its cursor is after no entry of the level")
	case c.Prefix != nil && !dir:
		return nil, badToken("its cursor is after no entry of the level")
	}
	return c, nil
}

// childOf reports whether key has the form of a child of prefix, one name
// after it that a "/" may end, and whether one does: a common prefix or a
// directory, whose name an object store lets be empty ("a//" in "a/").
func childOf(prefix, key []byte) (dir, child bool) {
	name, ok := bytes.CutPrefix(key, prefix)
	if !ok || len(name) == 0 {
		return false, false
	}
	slash := bytes.IndexByte(name, '/')
	return slash == len(name)-1, slash < 0 || slash == len(name)-1
}

// cursorAfter returns the cursor after the child of prefix whose key is key
// (PageRequest.After), past every key under it when it ends in "/".
func cursorAfter(prefix, key []byte) (*seekparquet.Cursor, error) {
	dir, child := childOf(prefix, key)
	switch {
	case !child || bytes.IndexByte(key, 0) >= 0:
		return nil, invalid("a page's After is not the key of a child of its Prefix")
	case dir:
		return seekparquet.PrefixCursor(key), nil
	}
	return seekparquet.RowCursor(key, 0), nil
}

func badToken(reason string) error {
	return wrap(listing.ErrInvalidToken, reason)
}
