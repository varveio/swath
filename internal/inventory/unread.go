// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package inventory

import (
	"bytes"
	"sync"

	"github.com/varveio/swath/internal/places"
	"github.com/varveio/swath/reader"
	"github.com/varveio/swath/reader/listing"
)

// maxListingUnreadBytes bounds the bytes of the places a listing's
// manifest lists (coverage.unread): half of the budget a manifest keeps
// for places, which its later snapshots' refreshed ranges share. Tests
// lower it, and maxListingUnread.
var (
	maxListingUnreadBytes = 256 << 10
	maxListingUnread      = places.MaxListed
)

// unreadPlaces are the places a listing could not read and went on past,
// as its provider hands them on (registry.Env.Unread), from its workers
// at once: up to maxListingUnread of them and maxListingUnreadBytes of
// their bytes, and past either bound that there were more. It holds no
// more than the bound however many there are.
type unreadPlaces struct {
	mu   sync.Mutex
	list []reader.Unread
	// bytes are list's in a manifest (places.Bytes).
	bytes int
	// any: a place was handed on; truncated: one was not kept.
	any, truncated bool
	// wired: the listing's provider hands its places on to add, so that
	// the manifest records each, or that it does not (unread_recorded).
	wired bool
}

// add keeps u, by its key and its reason's class.
func (p *unreadPlaces) add(u listing.Unread) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.any = true
	if p.truncated {
		return
	}
	kept := reader.Unread{Key: bytes.Clone(u.Key), Reason: places.ReasonOf(u.Reason)}
	if len(p.list) >= maxListingUnread || p.bytes+places.Bytes(kept) > maxListingUnreadBytes {
		p.list, p.truncated = nil, true
		return
	}
	p.list = append(p.list, kept)
	p.bytes += places.Bytes(kept)
}

// coverage is what the listing's manifest records of its places, for
// coverage whose unreadable count it is told and the scope's prefix:
// the places in key order, each once, when every one lies in the scope
// under a key of its own (not the root's, "") and they locate each entry
// the listing counts as unreadable (as many as it counts, directories on
// another device aside); else that there were places it does not record
// (truncated), and nothing for a listing that handed on none. A resumed listing records no places: those an
// earlier attempt met are not journaled.
func (p *unreadPlaces) coverage(unreadable int64, prefix string, resumed bool) (list []reader.Unread, truncated bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if !p.any {
		return nil, false
	}
	if p.truncated || resumed {
		return nil, true
	}
	list = places.Sorted(p.list)
	var located int64
	for _, u := range list {
		if len(u.Key) == 0 || !bytes.HasPrefix(u.Key, []byte(prefix)) { // the root's own key, "", locates nothing a reader takes
			return nil, true
		}
		if u.Reason != reader.UnreadOtherDevice {
			located++
		}
	}
	if located < unreadable {
		return nil, true
	}
	return list, false
}
