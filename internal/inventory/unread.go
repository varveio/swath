// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package inventory

import (
	"bytes"
	"sync"

	"github.com/varveio/swath/internal/journal"
	"github.com/varveio/swath/internal/places"
	"github.com/varveio/swath/internal/source"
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

// maxRecordUnreadBytes bounds the places of one journal record, by the same
// measure: far within what the journal's reader searches to tell a record
// whose length was damaged from one never written whole (64 KiB).
const maxRecordUnreadBytes = 32 << 10

// unreadPlaces are the places a run could not read and went on past: those
// its journal has from earlier attempts, and those the provider hands on
// (registry.Env.Unread), from its workers at once. It holds up to
// maxListingUnread of them and maxListingUnreadBytes of their bytes however
// many there are, and past either bound counts them.
type unreadPlaces struct {
	mu   sync.Mutex
	list []reader.Unread // nil once truncated
	// bytes are list's in a manifest (places.Bytes).
	bytes int
	// any: there was a place; truncated: one was not kept.
	any, truncated bool
	// pending and more are what no journal record has yet: places kept, and
	// the number of unreadable ones that were not.
	pending []reader.Unread
	more    int64
	// before is the number of unreadable places of earlier attempts.
	before int64
}

// add keeps u, by its key and its reason's class.
func (p *unreadPlaces) add(u listing.Unread) {
	p.mu.Lock()
	defer p.mu.Unlock()
	kept := reader.Unread{Key: bytes.Clone(u.Key), Reason: places.ReasonOf(u.Reason)}
	if p.keep(kept) {
		p.pending = append(p.pending, kept)
	} else {
		p.more += unreadable(kept)
	}
}

// keep lists u for the manifest, and reports whether the bounds allow it.
func (p *unreadPlaces) keep(u reader.Unread) bool {
	p.any = true
	if p.truncated || len(p.list) >= maxListingUnread || p.bytes+places.Bytes(u) > maxListingUnreadBytes {
		p.list, p.truncated = nil, true
		return false
	}
	p.list = append(p.list, u)
	p.bytes += places.Bytes(u)
	return true
}

// unreadable is what u adds to a coverage's unreadable count: a directory
// on another device was not unreadable.
func unreadable(u reader.Unread) int64 {
	if u.Reason == reader.UnreadOtherDevice {
		return 0
	}
	return 1
}

// record takes what the journal's record of a part that ends at the key
// last is to hold (journal.Record.Unread): the places before last, which a
// resume does not visit again, and with the final part every other one,
// since nothing is visited after it. The rows after a place are handed on
// only once it was read, so each place before last is here by now. A place
// at last or after it is met again by a resume. Past maxRecordUnreadBytes
// the record has their number alone. Those that were counted alone from the
// start have no key to tell by, and go with the next record: a resume can
// count one twice, and never misses one.
func (p *unreadPlaces) record(last string, final bool) (unread []reader.Unread, more int64) {
	p.mu.Lock()
	defer p.mu.Unlock()
	more = p.more
	after, size := p.pending[:0], 0
	for _, u := range p.pending {
		switch n := places.Bytes(u); {
		case !final && string(u.Key) >= last:
			after = append(after, u)
		case size+n > maxRecordUnreadBytes:
			more += unreadable(u)
		default:
			unread, size = append(unread, u), size+n
		}
	}
	p.pending, p.more = after, 0
	return unread, more
}

// resume takes the places of the journal's records.
func (p *unreadPlaces) resume(recs []journal.Record) {
	for _, r := range recs {
		for _, u := range r.Unread {
			p.keep(u)
			p.before += unreadable(u)
		}
		if r.UnreadMore > 0 {
			p.list, p.any, p.truncated = nil, true, true
			p.before += r.UnreadMore
		}
	}
}

// earlier adds to cov, this attempt's coverage, what earlier attempts of
// the run could not read.
func (p *unreadPlaces) earlier(cov *source.Coverage) {
	cov.Unreadable += p.before
	cov.Complete = cov.Complete && p.before == 0
}

// coverage is what the listing's manifest records of its places, for
// coverage whose unreadable count it is told and the scope's prefix:
// the places in key order, each once, when every one lies in the scope
// under a key of its own (not the root's, "") and they locate each entry
// the listing counts as unreadable (as many as it counts, directories on
// another device aside); else that there were places it does not record
// (truncated), and nothing for a listing that met none.
func (p *unreadPlaces) coverage(count int64, prefix string) (list []reader.Unread, truncated bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if !p.any {
		return nil, false
	}
	if p.truncated {
		return nil, true
	}
	list = places.Sorted(p.list)
	var located int64
	for _, u := range list {
		if len(u.Key) == 0 || !bytes.HasPrefix(u.Key, []byte(prefix)) { // the root's own key, "", locates nothing a reader takes
			return nil, true
		}
		located += unreadable(u)
	}
	if located < count {
		return nil, true
	}
	return list, false
}
