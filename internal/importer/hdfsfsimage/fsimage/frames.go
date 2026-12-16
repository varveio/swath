// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package fsimage

import (
	"context"
	"fmt"
)

// Frames is a batch of whole records framed from INODE or INODE_DIR, for
// decoding on another goroutine with DecodeINode or DecodeDirEntry. The
// receiver owns it: its bytes are not reused.
type Frames struct {
	// First is the section index of the batch's first record (the INODE
	// header not counted).
	First uint64
	data  []byte
	ends  []int
}

// Len is the number of records.
func (f *Frames) Len() int { return len(f.ends) }

// Record returns record i's message bytes.
func (f *Frames) Record(i int) []byte {
	start := 0
	if i > 0 {
		start = f.ends[i-1]
	}
	return f.data[start:f.ends[i]:f.ends[i]]
}

// Frames frames the records of section name, SectionINode (its header
// checked and skipped, its record count held to the header's) or
// SectionINodeDir, and calls fn with batches of whole records. A batch is
// passed on once it holds budget bytes, counting each record's bytes and
// eight more for its offset, so it exceeds budget by less than its last
// record. It never splits a record. Framing is serial, as inflating a
// compressed section must be; decoding the batches can proceed in
// parallel.
func (im *Image) Frames(ctx context.Context, name string, budget int, fn func(*Frames) error) error {
	if name != SectionINode && name != SectionINodeDir {
		return fmt.Errorf("fsimage: cannot frame section %s", quoteName(name))
	}
	if budget <= 0 {
		return fmt.Errorf("fsimage: frame budget must be positive")
	}
	st, err := im.open(im.top[name])
	if err != nil {
		return err
	}
	defer st.close()
	var count uint64 // INODE's records, per its header
	if name == SectionINode {
		h, err := st.inodeHeader()
		if err != nil {
			return err
		}
		count = h.Count
	}
	const offsetBytes = 8 // what a batch's budget counts for each record's offset
	f := &Frames{}
	err = st.records(ctx, func(rec []byte, i uint64) error {
		if name == SectionINode && i >= count {
			return tooManyINodes(count)
		}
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
	if err != nil {
		return err
	}
	if got := f.First + uint64(len(f.ends)); name == SectionINode && got != count {
		return formatErr("INODE holds %d inodes; its header says %d", got, count)
	}
	if len(f.ends) == 0 {
		return nil
	}
	return fn(f)
}
