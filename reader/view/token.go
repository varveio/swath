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
// the level, is ErrInvalidToken. It does not judge the keys' form further: a
// page of a malformed inventory issues tokens for the keys that it lists.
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
	row := c.Key != nil && c.Offset == 0 && (bytes.Equal(c.Key, prefix) || isChild(prefix, c.Key) && !isDir(c.Key))
	if !row && !(isChild(prefix, c.Prefix) && isDir(c.Prefix)) {
		return nil, badToken("its cursor is after no entry of the level")
	}
	return c, nil
}

// isChild reports whether key is one name after prefix, which a "/" may end
// and which may be empty before it ("a//" in "a/").
func isChild(prefix, key []byte) bool {
	name, ok := bytes.CutPrefix(key, prefix)
	return ok && len(name) > 0 && bytes.IndexByte(name[:len(name)-1], '/') < 0
}

// isDir reports whether a child's key is a common prefix's or a directory's.
func isDir(key []byte) bool { return key[len(key)-1] == '/' }

// checkAfter refuses a PageRequest.After that no child of prefix can have as
// its key: with a NUL, with an empty name in a tree, or, on an object store,
// not UTF-8.
func (inv *Inventory) checkAfter(prefix, key []byte) error {
	valid := isChild(prefix, key) && bytes.IndexByte(key, 0) < 0
	if inv.rows.hierarchical() {
		valid = valid && key[0] != '/' && !bytes.HasSuffix(key, []byte("//"))
	} else {
		valid = valid && utf8.Valid(key)
	}
	if !valid {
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
