// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package fsimage

import (
	"context"
	"math"
	"unicode/utf8"
)

// StringTable is the STRING_TABLE section: the names behind the user, group
// (and ACL and xattr) string ids. Hadoop 3.x (SerialNumberManager) writes
// maskBits 3 and stores each id with its table's ordinal in the top bits:
// key = id | ordinal<<(32-maskBits), USER ordinal 1 and GROUP ordinal 2, ids
// at most 2^29-1. Hadoop 2.7 wrote maskBits 0 and one table shared by users
// and groups, keyed by the bare id. Every name is UTF-8. A StringTable is
// immutable: safe for concurrent use.
type StringTable struct {
	maskBits uint32
	m        map[uint32]string
}

// Len is the number of entries.
func (t StringTable) Len() int { return len(t.m) }

// User resolves a Permission.User id.
func (t StringTable) User(id uint32) (string, bool) { return t.lookup(1, id) }

// Group resolves a Permission.Group id.
func (t StringTable) Group(id uint32) (string, bool) { return t.lookup(2, id) }

func (t StringTable) lookup(ordinal, id uint32) (string, bool) {
	if id == 0 {
		return "", false
	}
	if t.maskBits != 0 {
		if id > math.MaxUint32>>t.maskBits {
			return "", false
		}
		id |= ordinal << (32 - t.maskBits)
	}
	s, ok := t.m[id]
	return s, ok
}

// stringTableMaskBits is the only nonzero maskBits Hadoop writes: the bits
// for its four serial-number tables.
const stringTableMaskBits = 3

// Strings decodes STRING_TABLE: a header with numEntry and maskBits, then
// exactly numEntry delimited entries. Duplicate ids, a name that is not
// UTF-8 (protobuf strings are) or longer than limits.StringBytes, a maskBits other than 0 or 3, a short count
// or trailing entries are rejected. An image without the section has an
// empty table.
func (im *Image) Strings(ctx context.Context) (StringTable, error) {
	var t StringTable
	if _, ok := im.top[SectionStringTable]; !ok {
		return t, nil
	}
	rec, st, err := im.first(SectionStringTable)
	if err != nil {
		return t, err
	}
	defer st.close()
	const m = "StringTableSection"
	var count uint32
	for b := rec; len(b) > 0; {
		num, typ, k, err := consumeTag(m, b)
		if err != nil {
			return t, err
		}
		b = b[k:]
		switch num {
		case 1:
			count, k, err = consumeUint32(m, num, typ, b)
		case 2:
			t.maskBits, k, err = consumeUint32(m, num, typ, b)
		default:
			k, err = skip(m, num, typ, b)
		}
		if err != nil {
			return t, err
		}
		b = b[k:]
	}
	if t.maskBits != 0 && t.maskBits != stringTableMaskBits {
		return t, unsupportedErr("string table maskBits %d (accepted 0 and %d)", t.maskBits, stringTableMaskBits)
	}
	t.m = make(map[uint32]string)
	err = st.records(ctx, func(rec []byte, i uint64) error {
		if i >= uint64(count) {
			return formatErr("STRING_TABLE holds more than its %d entries", count)
		}
		id, s, err := decodeStringEntry(rec, im.limits.StringBytes)
		if err != nil {
			return &recordErr{section: SectionStringTable, index: i, err: err}
		}
		if _, dup := t.m[id]; dup {
			return formatErr("STRING_TABLE repeats id %d", id)
		}
		t.m[id] = s
		return nil
	})
	if err != nil {
		return t, err
	}
	if len(t.m) != int(count) {
		return t, formatErr("STRING_TABLE holds %d of its %d entries", len(t.m), count)
	}
	return t, nil
}

// decodeStringEntry decodes one entry, refusing a string over maxBytes
// before it is copied.
func decodeStringEntry(b []byte, maxBytes int) (id uint32, s string, err error) {
	const m = "StringTableSection.Entry"
	for len(b) > 0 {
		num, typ, k, err := consumeTag(m, b)
		if err != nil {
			return 0, "", err
		}
		b = b[k:]
		switch num {
		case 1:
			id, k, err = consumeUint32(m, num, typ, b)
		case 2:
			var v []byte
			switch v, k, err = consumeBytes(m, num, typ, b); {
			case err != nil:
			case len(v) > maxBytes:
				err = limitErr("%s: a string of %d bytes, over %d", m, len(v), maxBytes)
			case !utf8.Valid(v):
				err = formatErr("%s: a name that is not UTF-8", m)
			default:
				s = string(v)
			}
		default:
			k, err = skip(m, num, typ, b)
		}
		if err != nil {
			return 0, "", err
		}
		b = b[k:]
	}
	return id, s, nil
}
