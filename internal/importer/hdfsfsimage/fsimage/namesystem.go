// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package fsimage

// NameSystem is the NS_INFO section. TransactionID is the last edit the
// checkpoint includes; it orders checkpoints of one namespace but is no
// wall-clock time. Its other fields (generation stamps, block IDs, a
// rolling upgrade) are skipped.
type NameSystem struct {
	NamespaceID   uint32
	TransactionID uint64
}

// NameSystem decodes NS_INFO.
func (im *Image) NameSystem() (NameSystem, error) {
	var s NameSystem
	b, err := im.only(SectionNSInfo)
	if err != nil {
		return s, err
	}
	const m = "NameSystemSection"
	for len(b) > 0 {
		num, typ, k, err := consumeTag(m, b)
		if err != nil {
			return s, err
		}
		b = b[k:]
		switch num {
		case 1:
			s.NamespaceID, k, err = consumeUint32(m, num, typ, b)
		case 6:
			s.TransactionID, k, err = consumeVarint(m, num, typ, b)
		default:
			k, err = skip(m, num, typ, b)
		}
		if err != nil {
			return s, err
		}
		b = b[k:]
	}
	return s, nil
}
