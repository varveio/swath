// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package fsimage

import (
	"math"

	"google.golang.org/protobuf/encoding/protowire"
)

// The helpers below decode one field value after its tag. Each checks the
// wire type against the schema and returns the bytes consumed or an ErrFormat
// error naming the message and field number. Unknown fields go through skip.

func consumeTag(m string, b []byte) (protowire.Number, protowire.Type, int, error) {
	num, typ, n := protowire.ConsumeTag(b)
	if n < 0 {
		return 0, 0, 0, formatErr("%s: bad field tag", m)
	}
	return num, typ, n, nil
}

func wireErr(m string, num protowire.Number, typ protowire.Type) error {
	return formatErr("%s field %d: unexpected wire type %d", m, num, typ)
}

func consumeVarint(m string, num protowire.Number, typ protowire.Type, b []byte) (uint64, int, error) {
	if typ != protowire.VarintType {
		return 0, 0, wireErr(m, num, typ)
	}
	v, n := protowire.ConsumeVarint(b)
	if n < 0 {
		return 0, 0, formatErr("%s field %d: bad varint", m, num)
	}
	return v, n, nil
}

// consumeUint32 decodes a proto uint32 or enum. Protobuf writers emit at most
// five bytes for these; a value above 32 bits is rejected, not truncated.
func consumeUint32(m string, num protowire.Number, typ protowire.Type, b []byte) (uint32, int, error) {
	v, n, err := consumeVarint(m, num, typ, b)
	if err != nil {
		return 0, 0, err
	}
	if v > math.MaxUint32 {
		return 0, 0, formatErr("%s field %d: value exceeds 32 bits", m, num)
	}
	return uint32(v), n, nil
}

func consumeFixed64(m string, num protowire.Number, typ protowire.Type, b []byte) (uint64, int, error) {
	if typ != protowire.Fixed64Type {
		return 0, 0, wireErr(m, num, typ)
	}
	v, n := protowire.ConsumeFixed64(b)
	if n < 0 {
		return 0, 0, formatErr("%s field %d: truncated fixed64", m, num)
	}
	return v, n, nil
}

func consumeBytes(m string, num protowire.Number, typ protowire.Type, b []byte) ([]byte, int, error) {
	if typ != protowire.BytesType {
		return nil, 0, wireErr(m, num, typ)
	}
	v, n := protowire.ConsumeBytes(b)
	if n < 0 {
		return nil, 0, formatErr("%s field %d: truncated length-delimited value", m, num)
	}
	// Capped, so that appending to the value cannot overwrite the record.
	return v[:len(v):len(v)], n, nil
}

// skip consumes the value of a field the schema does not name. The schema
// has no groups, so a group is damage, not an unknown field.
func skip(m string, num protowire.Number, typ protowire.Type, b []byte) (int, error) {
	if typ == protowire.StartGroupType || typ == protowire.EndGroupType {
		return 0, wireErr(m, num, typ)
	}
	n := protowire.ConsumeFieldValue(num, typ, b)
	if n < 0 {
		return 0, formatErr("%s field %d: bad unknown field", m, num)
	}
	return n, nil
}

// consumeRepeatedVarint decodes one occurrence of a repeated varint field,
// packed (one length-delimited run) or unpacked (one varint); protobuf
// readers must accept both. Each value is checked against max and passed to
// add; an error from add stops the decoding there.
func consumeRepeatedVarint(m string, num protowire.Number, typ protowire.Type, b []byte, max uint64, add func(uint64) error) (int, error) {
	switch typ {
	case protowire.VarintType:
		v, n := protowire.ConsumeVarint(b)
		if n < 0 {
			return 0, formatErr("%s field %d: bad varint", m, num)
		}
		if v > max {
			return 0, formatErr("%s field %d: value out of range", m, num)
		}
		if err := add(v); err != nil {
			return 0, err
		}
		return n, nil
	case protowire.BytesType:
		run, n := protowire.ConsumeBytes(b)
		if n < 0 {
			return 0, formatErr("%s field %d: truncated packed run", m, num)
		}
		for len(run) > 0 {
			v, k := protowire.ConsumeVarint(run)
			if k < 0 {
				return 0, formatErr("%s field %d: bad varint in packed run", m, num)
			}
			if v > max {
				return 0, formatErr("%s field %d: value out of range", m, num)
			}
			if err := add(v); err != nil {
				return 0, err
			}
			run = run[k:]
		}
		return n, nil
	}
	return 0, wireErr(m, num, typ)
}
