// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package fsimage

import (
	"context"
	"fmt"
)

// Frames is a batch of whole records framed from one section window, for
// decoding on another goroutine with DecodeINode or DecodeDirEntry. The
// receiver owns it: its bytes are not reused.
type Frames struct {
	// First is the window index of the batch's first record.
	First uint64
	data  []byte
	ends  []int
}

// Len is the number of records.
func (f *Frames) Len() int { return len(f.ends) }

// Bytes is the batch's record bytes.
func (f *Frames) Bytes() int { return len(f.data) }

// Record returns record i's message bytes.
func (f *Frames) Record(i int) []byte {
	start := 0
	if i > 0 {
		start = f.ends[i-1]
	}
	return f.data[start:f.ends[i]:f.ends[i]]
}

// offsetBytes is what a batch's budget counts for each record's offset.
const offsetBytes = 8

// Frames frames the records of window s (INODE, INODE_DIR, INODE_REFERENCE
// or one of the INODE or INODE_DIR sub-sections; the INODE header checked
// and skipped) sequentially and calls fn with batches of whole records. A
// batch is passed on once it holds budget bytes, counting each record's
// bytes and eight more for its offset, so it exceeds budget by less than its
// last record. It never splits a record. Framing is serial, as inflating a
// compressed section must be; decoding the batches can proceed in parallel.
func (im *Image) Frames(ctx context.Context, s Section, budget int, fn func(*Frames) error) error {
	var header bool
	switch s.Name {
	case SectionINode, SectionINodeSub:
		first, err := im.window(SectionINode, s)
		if err != nil {
			return err
		}
		header = first
	case SectionINodeDir, SectionINodeDirSub:
		if _, err := im.window(SectionINodeDir, s); err != nil {
			return err
		}
	case SectionINodeReference:
		if p, ok := im.top[s.Name]; !ok || p != s {
			return fmt.Errorf("fsimage: [%d,+%d) is not the INODE_REFERENCE section of this image", s.Offset, s.Length)
		}
	default:
		return fmt.Errorf("fsimage: cannot frame section %s", quoteName(s.Name))
	}
	if budget <= 0 {
		return fmt.Errorf("fsimage: frame budget must be positive")
	}
	st, err := im.open(s)
	if err != nil {
		return err
	}
	defer st.close()
	if header {
		if _, _, err := st.inodeHeader(); err != nil {
			return err
		}
	}
	f := &Frames{}
	err = st.records(ctx, func(rec []byte, i uint64) error {
		if f.data == nil {
			f.data = make([]byte, 0, min(budget, growStep))
		}
		f.data = append(f.data, rec...)
		f.ends = append(f.ends, len(f.data))
		if len(f.data)+offsetBytes*len(f.ends) < budget {
			return nil
		}
		full := f
		f = &Frames{First: i + 1}
		return fn(full)
	})
	if err != nil || len(f.ends) == 0 {
		return err
	}
	return fn(f)
}
