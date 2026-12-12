// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package fsimage

import (
	"io"
	"math"
)

// StringTable is the STRING_TABLE section: the names behind the user, group
// (and ACL and xattr) string ids. Hadoop 3.x (SerialNumberManager) writes
// maskBits 3 and stores each id with its table's ordinal in the top bits:
// key = id | ordinal<<(32-maskBits), USER ordinal 1 and GROUP ordinal 2, ids
// at most 2^29-1. Hadoop 2.7 wrote maskBits 0 and one table shared by users
// and groups, keyed by the bare id.
type StringTable struct {
	maskBits uint32
	m        map[uint32]string
}

// MaskBits is the table's recorded maskBits.
func (t StringTable) MaskBits() uint32 { return t.maskBits }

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
// exactly numEntry delimited entries. Duplicate ids, a maskBits other than 0
// or 3, a short count or trailing entries are rejected. An image without the
// section has an empty table.
func (im *Image) Strings() (StringTable, error) {
	t := StringTable{m: map[uint32]string{}}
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
	var buf []byte
	for i := uint32(0); i < count; i++ {
		if buf, err = st.next(buf[:0]); err != nil {
			if err == io.EOF {
				err = formatErr("STRING_TABLE holds %d of its %d entries", i, count)
			}
			return t, err
		}
		id, s, err := decodeStringEntry(buf)
		if err != nil {
			return t, &recordErr{section: SectionStringTable, index: uint64(i), err: err}
		}
		if _, dup := t.m[id]; dup {
			return t, formatErr("STRING_TABLE repeats id %d", id)
		}
		t.m[id] = s
	}
	if _, err := st.next(buf[:0]); err != io.EOF {
		if err == nil {
			err = formatErr("STRING_TABLE holds more than its %d entries", count)
		}
		return t, err
	}
	return t, nil
}

func decodeStringEntry(b []byte) (id uint32, s string, err error) {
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
			v, k, err = consumeBytes(m, num, typ, b)
			s = string(v)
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
