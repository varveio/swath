// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package live

import (
	"time"

	"github.com/varveio/swath/internal/schema"
	"github.com/varveio/swath/reader/listing"
)

// Object is an object's entry: its size, its last-modified time (micros,
// Unix microseconds; 0 when not known) and its storage class ("" when not
// known).
func Object(key []byte, size, micros int64, class string) listing.Entry {
	e := listing.Entry{Key: key, Kind: listing.KindObject, Size: &size}
	if micros != 0 {
		t := time.UnixMicro(micros).UTC()
		e.LastModified = &t
	}
	if class != "" {
		e.StorageClass = &class
	}
	return e
}

// Objects are a range's rows as the contract's entries, each as Object
// makes it from the values of reads from the row's payload. The keys are
// copied; the strings are the rows' own, which share the page's until the
// walk hands the batch back. Its allocations are per batch, not per row.
func Objects[P any](rows []schema.Row[P], of func(*P) (size, micros int64, class string)) []listing.Entry {
	n := 0
	for i := range rows {
		n += len(rows[i].Key)
	}
	keys := make([]byte, 0, n)
	out := make([]listing.Entry, len(rows))
	sizes := make([]int64, len(rows))
	times := make([]time.Time, len(rows))
	classes := make([]string, len(rows))

	for i := range rows {
		size, micros, class := of(&rows[i].Data)
		at := len(keys)
		keys = append(keys, rows[i].Key...)
		sizes[i] = size
		out[i] = listing.Entry{Key: keys[at:len(keys):len(keys)], Kind: listing.KindObject, Size: &sizes[i]}
		if micros != 0 {
			times[i] = time.UnixMicro(micros).UTC()
			out[i].LastModified = &times[i]
		}
		if class != "" {
			classes[i] = class
			out[i].StorageClass = &classes[i]
		}
	}
	return out
}

// Unknown is a lookup that could not tell what is at the key, for reason.
func Unknown(reason error) listing.LookupResult {
	return listing.LookupResult{State: listing.LookupUnknown, Reason: reason}
}
