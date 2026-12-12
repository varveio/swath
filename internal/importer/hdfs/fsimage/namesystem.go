// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package fsimage

// NameSystem is the NS_INFO section. TransactionID is the last edit the
// checkpoint includes; it orders checkpoints of one namespace but is no
// wall-clock time.
type NameSystem struct {
	NamespaceID                 uint32
	GenstampV1                  uint64
	GenstampV2                  uint64
	GenstampV1Limit             uint64
	LastAllocatedBlockID        uint64
	TransactionID               uint64
	HasRollingUpgradeStartTime  bool
	RollingUpgradeStartTime     uint64
	LastAllocatedStripedBlockID uint64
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
		case 2:
			s.GenstampV1, k, err = consumeVarint(m, num, typ, b)
		case 3:
			s.GenstampV2, k, err = consumeVarint(m, num, typ, b)
		case 4:
			s.GenstampV1Limit, k, err = consumeVarint(m, num, typ, b)
		case 5:
			s.LastAllocatedBlockID, k, err = consumeVarint(m, num, typ, b)
		case 6:
			s.TransactionID, k, err = consumeVarint(m, num, typ, b)
		case 7:
			s.RollingUpgradeStartTime, k, err = consumeVarint(m, num, typ, b)
			s.HasRollingUpgradeStartTime = true
		case 8:
			s.LastAllocatedStripedBlockID, k, err = consumeVarint(m, num, typ, b)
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
