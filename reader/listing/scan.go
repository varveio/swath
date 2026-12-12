// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package listing

// ScanRequest asks an inventory for the next entries at or under a
// prefix, flat and in key order, from a key on: a page of the keys a Walk
// of the prefix hands on, resumable by key alone.
type ScanRequest struct {
	// Prefix is the scan's scope, as a WalkRequest's: the keys that begin
	// with it, its own entry included when it exists.
	Prefix []byte
	// After, when not empty, starts the scan after this key: at the first
	// key that sorts after it, whether or not After is a key of the
	// inventory. To continue a scan, pass the last page's Next. After
	// begins with Prefix and holds no NUL byte; another is
	// ErrInvalidRequest.
	After []byte
	// AfterSubtree starts the scan after every key that begins with After,
	// After's own included, instead of after exactly After: it skips a
	// subtree, such as a local directory "a/b/" or an object-store prefix,
	// with one seek. It needs a non-empty After.
	AfterSubtree bool
	// Limit is the most entries the page returns. It bounds the page's
	// reads too: Limit rows, and one more, which shows whether another
	// follows. It must be positive.
	Limit int
}

// ScanPage is one page of a scan: the first entries at or under the
// request's Prefix whose keys sort after After (after every key that
// begins with After, with AfterSubtree), at most Limit of them, in the
// order of the dataset's keys. That is unsigned byte order of the raw key
// bytes (bytes.Compare), with no delimiter, so "a/" and everything under
// it come between "a.txt" and "a0". A scan keeps no state between pages:
// each reads the one immutable dataset the inventory opened, from one
// seek to its start, so pages that continue each other by Next hand on
// every entry of the prefix exactly once.
type ScanPage struct {
	// Entries are the page's entries, of every kind: a local directory is
	// an entry of its own, ahead of the entries under it; an object
	// store's inventory has no KindPrefix entry.
	Entries []Entry
	// Next continues the scan: pass it as the next request's After, with
	// AfterSubtree unset. It is the key of the page's last entry when
	// another entry under Prefix follows it, the page then holding exactly
	// Limit entries. An empty Next ends the scan: no entry under Prefix
	// sorts after the page's.
	Next []byte
	// Unread are, on the page that ends the scan, the places the
	// inventory records that its reads could not read and that leave out
	// keys under Prefix, as a Walk of Prefix hands them on after its
	// entries; empty on every other page.
	Unread []Unread
	// Evidence says where the page came from.
	Evidence Evidence
}
