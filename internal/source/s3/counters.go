// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package s3

import (
	"slices"

	"github.com/varveio/swath/internal/counters"
	"github.com/varveio/swath/internal/source/objhttp"
)

// The provider's counters, after the client's.
const (
	cCredentialRefreshes = int(objhttp.NumCounters) + iota
	cCredentialExpired
	cB2LongKeyRestarts
	cTokenCheckPages
	cTokenCheckRequests
	cTokenCheckUnverified
	cTokenCheckRepaired
)

// clientCounters follow the range engine's in the S3 tally (the client's
// Counts.Store fills them), then the provider's (Stats fills them from a
// refreshed client).
var clientCounters = append(objhttp.CounterDefs("429/503/SlowDown"),
	counters.Def{Key: "credentials.refreshes", Kind: counters.Count, Unit: "refreshes", Help: "signing credentials fetched after the first: ahead of their expiry (by the smaller of 5 minutes and a quarter of their lifetime), or renewed; 0 for credentials that do not expire, --anonymous, a bearer token or a supplied client"},
	counters.Def{Key: "credentials.expired_refreshes", Kind: counters.Count, Unit: "refreshes", Help: "renewals fetched after an expired-token answer (ExpiredToken, ExpiredTokenException, TokenRefreshRequired) to credentials that can expire, its request retried once: one per generation of credentials, however many requests it refused"},
	counters.Def{Key: "b2.long_key_restarts", Kind: counters.Count, Unit: "pages", Help: "Backblaze B2 pages that ended on a key over 1,023 bytes, continued by start-after its longest prefix that B2 takes (B2 refuses its own continuation token there), the keys at or below the page's last dropped"},
	counters.Def{Key: "token_check.pages", Kind: counters.Count, Unit: "pages", Help: "range-engine pages that ended on an entry XML cannot carry (a C0 control other than tab and newline, U+FFFE, U+FFFF, invalid UTF-8) with a continuation token, whose next page was checked against a start-after listing (a store that writes the key into the token as text changes it there)"},
	counters.Def{Key: "token_check.requests", Kind: counters.Count, Unit: "requests", Help: "start-after list requests sent to check those tokens"},
	counters.Def{Key: "token_check.unverified", Kind: counters.Count, Unit: "pages", Help: "of token_check.pages, those not checked: the entry after the page's last was more than 4 pages past the bound, or behind another such entry"},
	counters.Def{Key: "token_check.repaired", Kind: counters.Count, Unit: "pages", Help: "pages that ended on an entry XML cannot carry whose continuation token was that entry as XML text (each such character U+FFFD, as versitygw and Tigris write it); continued from the entry itself"})

// The range listing's counters, after the client's: current objects' and
// versions' (versionsCounters extends them); the folder walk checks its
// pages itself (tree.violations.raw_prefix).
const cRawPrefix = cTokenCheckRepaired + 1

var rangeCounters = append(slices.Clone(clientCounters),
	counters.Def{Key: "violations.raw_prefix", Kind: counters.Count, Unit: "pages", Help: "pages holding an object, version or common prefix whose raw bytes do not start with the request's prefix (a store that matched the prefix another way: SeaweedFS folds \"//\" to \"/\"): the run stops, protocol"})

// refreshed is implemented by clients that sign with refreshable
// credentials (client.Client).
type refreshed interface {
	CredentialRefreshes() (refreshes, forced int64)
}
