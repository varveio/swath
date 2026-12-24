// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"fmt"
	"io"
	"text/tabwriter"
)

// The AWS pages that state the documented rules.
const (
	docListV2        = "https://docs.aws.amazon.com/AmazonS3/latest/API/API_ListObjectsV2.html"
	docListVersions  = "https://docs.aws.amazon.com/AmazonS3/latest/API/API_ListObjectVersions.html"
	docKeys          = "https://docs.aws.amazon.com/AmazonS3/latest/userguide/object-keys.html" // keys sort by their UTF-8 bytes
	docObject        = "https://docs.aws.amazon.com/AmazonS3/latest/API/API_Object.html"
	docObjectVersion = "https://docs.aws.amazon.com/AmazonS3/latest/API/API_ObjectVersion.html"
	docPutObject     = "https://docs.aws.amazon.com/AmazonS3/latest/API/API_PutObject.html"
	// The order of ListObjectVersions is stated in the SDK's reference.
	docVersionsOrder = "https://docs.aws.amazon.com/AWSJavaSDK/latest/javadoc/com/amazonaws/services/s3/AmazonS3.html"
)

// docTitles names each AWS page, as a link to it reads.
var docTitles = map[string]string{
	docListV2:        "ListObjectsV2",
	docListVersions:  "ListObjectVersions",
	docKeys:          "Naming Amazon S3 objects",
	docObject:        "Object",
	docObjectVersion: "ObjectVersion",
	docPutObject:     "PutObject",
	docVersionsOrder: "AWS SDK for Java: AmazonS3.listVersions",
}

// The rules every listing check relies on, whatever it asks: a finding
// against one in a check whose own rule does not include it names the
// rule it breaks.
var (
	ruleListed = rule{
		text: "a listing returns each key under its prefix once, in byte order, and no other",
		doc:  docListV2,
		impact: map[severity]string{
			silent: "An inventory can finish successfully while omitting objects, or listing objects that are not there.",
			stop:   "A client that relies on byte order, as a resumed or merged listing does, finds an entry out of order or twice and stops.",
		},
	}
	ruleBound = rule{
		text:   "start-after lists only the entries after it",
		doc:    docListV2,
		impact: map[severity]string{stop: "A client that resumes from start-after gets entries at or before its bound and stops."},
	}
	ruleTokens = rule{
		text:   "a truncated page carries a continuation token, a final page none, and a listing ends",
		doc:    docListV2,
		impact: map[severity]string{stop: "Pagination stops early or loops, so the client cannot finish the listing."},
	}
	ruleShape = rule{
		text: "a listing returns only keys that begin with its prefix, and with a delimiter rolls each key holding it past the prefix into a common prefix ending at that delimiter",
		doc:  docListV2,
		impact: map[severity]string{
			silent: "A client gets keys from outside the prefix it asked for and counts them as its own.",
			stop:   "A client walking folders gets a key or common prefix that does not fit the delimiter and stops.",
		},
	}
	ruleEncodedList = rule{
		text: "the request asks for encoding-type=url, under which S3 URL-encodes the keys and markers it returns; " +
			"AWS's warning that an answer may hold characters XML 1.0 parsers refuse applies without it",
		doc:    docListV2,
		impact: map[severity]string{stop: "A strict XML parser, or a client decoding keys as the AWS SDKs do, rejects the listing, stopping pagination."},
	}
	ruleEncodedVersions = rule{
		text:   ruleEncodedList.text,
		doc:    docListVersions,
		impact: ruleEncodedList.impact,
	}
	ruleVersionsListed = rule{
		text: "ListObjectVersions returns every version and delete marker once",
		doc:  docVersionsOrder,
		impact: map[severity]string{
			silent: "A versions inventory or a restore can finish successfully while omitting versions or delete markers, or listing ones that are not there.",
			stop:   "A client gets a version or delete marker twice and stops.",
		},
	}
	ruleVersionsPaged = rule{
		text:   "a truncated ListObjectVersions page names the key and version its successor starts after, and the listing ends",
		doc:    docListVersions,
		impact: map[severity]string{stop: "Pagination through versions stops early or loops, so the client cannot finish the listing."},
	}
	// ruleAnswered is no page's: a listing that never answers is a stop
	// whatever a check asked.
	ruleAnswered = rule{
		text:   "S3 answers a request",
		impact: map[severity]string{stop: "The listing hangs until the client gives up."},
	}
)

// listing are the rules a check owns whose own rule is about what a
// listing returns.
var listing = []*rule{&ruleListed, &ruleBound, &ruleTokens, &ruleShape}

// catalog is every check, in the order they run. key-charset runs first:
// what the store refuses there explains the Refused of later fixtures.
// Where each store was seen to deviate or differ is the published page's
// (docs/sources/s3-compatible.md), not the catalog's.
func catalog(seed uint64) []check {
	return []check{
		{id: "key-charset", group: keysGroup, writes: true, basis: capability, run: checkKeyCharset,
			rule: "S3 stores keys of up to 1,024 bytes holding any character but NUL, C0 controls, DEL and . segments included, and lists them",
			asks: "PUTs a key for each C0 control and DEL, keys with . and .. segments and an empty segment, and a 1,024-byte key; then a 1,025-byte key and a key holding NUL, which AWS refuses; then lists the prefix and compares it with the keys stored.",
			impact: map[severity]string{
				difference: "Objects cannot be copied between this store and AWS S3 under keys that one of them takes and the other refuses.",
			}},
		{id: "order-prefix-key", group: orderGroup, basis: documented, doc: docKeys, owns: listing, run: checkOrderPrefixKey,
			rule: "ListObjectsV2 returns keys in UTF-8 binary order: a key before the keys it begins",
			asks: "Lists the prefix and compares the keys, and their order, with the keys planted.",
			impact: map[severity]string{
				silent: "A listing can finish successfully while omitting keys, or listing keys that are not there.",
				stop:   "A client that relies on byte order, as a resumed or merged listing does, finds a key out of order or twice, or a page it cannot continue, and stops.",
			}},
		{id: "order-unnormalized", group: orderGroup, basis: documented, doc: docKeys, owns: listing, run: checkOrderUnnormalized,
			rule: "keys sort by their bytes as stored, not by a Unicode normal form",
			asks: "Lists the prefix and compares it with the keys planted, in the byte order of their spellings as written.",
			impact: map[severity]string{
				silent: "A listing can finish successfully while omitting keys, or listing one spelling of a name for another.",
				stop:   "A client that relies on byte order finds keys sorted by another form than their bytes, or a page it cannot continue, and stops.",
			}},
		{id: "prefix-raw-bytes", group: prefixGroup, basis: documented, doc: docListV2, owns: listing, run: checkPrefixRawBytes,
			rule: "prefix matches the stored bytes: e matches a decomposed é, é does not",
			asks: "Lists the prefixes e, é (precomposed) and e with a combining acute, and compares each listing with the keys that begin with its bytes.",
			impact: map[severity]string{
				silent: "A listing of a prefix returns keys that do not begin with its bytes, or leaves out keys that do, and the client cannot tell.",
				stop:   "A client listing a prefix finds keys out of order or twice, or a page it cannot continue, and stops.",
			}},
		{id: "prefix-invalid-utf8", group: prefixGroup, basis: established, run: checkPrefixInvalidUTF8,
			rule: "a prefix that is not valid UTF-8 is refused when signed (AWS signs its U+FFFD form), or read as U+FFFD",
			asks: "Lists, signed, the prefix that ends in the byte 0xC3 alone: a refusal conforms, and a listing must hold the keys that begin with U+FFFD there.",
			impact: map[severity]string{
				difference: "A client that lists with a prefix that is not valid UTF-8 gets other keys than AWS S3 lists for it.",
			}},
		{id: "nfd-nfc-distinct", group: keysGroup, writes: true, basis: established, run: checkNFDNFCDistinct,
			rule: "the NFD and NFC spellings of a name are two keys, two objects (AWS documents keys as UTF-8 bytes, not normalization; AWS keeps both, and a store that folds them differs)",
			asks: "Lists the prefix, then GETs each spelling and compares its body with the one written to it.",
			impact: map[severity]string{
				difference: "A client that writes both spellings of a name keeps one object: the second write replaces the first, or one spelling cannot be read back.",
			}},
		{id: "start-after-exclusive", group: startAfterGroup, basis: documented, doc: docListV2, owns: listing, run: checkStartAfterExclusive,
			rule: "start-after lists the keys after it, whether it is a key, a gap, the prefix or before it",
			asks: "Lists the prefix from start-after a stored key, a gap between keys, the check's prefix with and without its slash, a bound after every key, and the last key.",
			impact: map[severity]string{
				silent: "A client that resumes a listing from start-after misses keys after its bound, or gets keys that are not there, and cannot tell.",
				stop:   "A client that resumes from start-after gets entries at or before its bound, out of order, or a page it cannot continue, and stops.",
			}},
		{id: "start-after-byte-order", group: startAfterGroup, basis: documented, doc: docListV2, owns: listing, run: checkStartAfterByteOrder,
			rule: "start-after compares in byte order: after q:7 comes q:8, never q",
			asks: "Lists the prefix from start-after q:7, q and q9, and compares each listing with the keys after the bound in byte order.",
			impact: map[severity]string{
				silent: "A client that resumes a listing from start-after misses keys that follow its bound in byte order, or gets keys that are not there, and cannot tell.",
				stop:   "A client that resumes from start-after gets entries at or before its bound, or a page it cannot continue, and stops.",
			}},
		{id: "start-after-in-folder", group: startAfterGroup, basis: documented, doc: docListV2, owns: listing, run: checkStartAfterInFolder,
			rule: "start-after a folder name lists the folder's keys, whatever sorts between them",
			asks: "Lists the prefix from start-after a/ at max-keys 5 and 10, and from a/1 at max-keys 5, while the ten keys a-x/01 to a-x/10 sort between the name a and the folder a/.",
			impact: map[severity]string{
				silent: "A client that resumes a listing from a folder's name misses the folder's keys and finishes as if it had them all.",
				stop:   "A client that resumes from a folder's name gets entries at or before its bound, or a page it cannot continue, and stops.",
			}},
		{id: "start-after-tokens", group: startAfterGroup, basis: documented, doc: docListV2, owns: listing, run: checkStartAfterTokens,
			rule: "a listing from start-after, continued by tokens, stays above the bound to its end",
			asks: "Lists the prefix from start-after d/ at max-keys 3 and 1, and from d/4 at max-keys 2, following each continuation token to the end.",
			impact: map[severity]string{
				silent: "A client that resumes from start-after and pages by tokens misses keys, or gets keys that are not there, and cannot tell.",
				stop:   "A client that resumes from start-after and pages by tokens gets entries at or before its bound, or a page it cannot continue, and stops.",
			}},
		{id: "bounds-special", group: startAfterGroup, basis: documented, doc: docListV2, owns: listing, run: checkBoundsSpecial,
			rule: "a start-after holding space, + or % means its own bytes",
			asks: "Lists the prefix from no bound, then from start-after each key planted: a b, a+b, a%20b, a%2Bb, a%, a%%, a and b.",
			impact: map[severity]string{
				silent: "A client that resumes from a key holding a space, + or % misses keys, or gets keys that are not there, and cannot tell.",
				stop:   "A client that resumes from a key holding a space, + or % gets entries at or before its bound, or a page it cannot continue, and stops.",
			}},
		{id: "delimiter-spellings", group: delimiterGroup, basis: documented, doc: docListV2, owns: listing, run: checkDelimiterSpellings,
			rule: "a delimiter rolls keys up by their bytes: two spellings of a folder are two common prefixes",
			asks: "Lists the prefix with delimiter /, then each of the folders é/ (precomposed) and é/ (decomposed) with delimiter /.",
			impact: map[severity]string{
				silent: "A client walking folders misses a folder, or gets one that is not there, where two folders differ only in their Unicode spelling.",
				stop:   "A client walking folders gets common prefixes out of order or twice, a key not rolled up, or a page it cannot continue, and stops.",
			}},
		{id: "prefixes-encoded-order", group: delimiterGroup, basis: documented, doc: docKeys, owns: listing, run: checkPrefixesEncodedOrder,
			rule: "common prefixes come in byte order of their decoded names",
			asks: "Lists the prefix with delimiter / and compares the common prefixes, and their order, with the folders planted, whose encoded and decoded names sort differently.",
			impact: map[severity]string{
				silent: "A client walking folders misses a folder, or gets one that is not there, and cannot tell.",
				stop:   "A client that relies on the order of common prefixes, as a resumed folder walk does, finds them out of byte order and stops.",
			}},
		{id: "delimiter-paginated", group: delimiterGroup, basis: documented, doc: docListV2, owns: listing, run: checkDelimiterPaginated,
			rule: "a delimited listing continued by tokens returns each common prefix once, and a folder's marker under the folder",
			asks: "Lists the prefix with delimiter / at max-keys 1, 2 and 3, following each token, then the folders d/ and i/, each holding its own marker object, at max-keys 1.",
			impact: map[severity]string{
				silent: "A client walking folders page by page misses a folder's keys, or gets entries that are not there, and cannot tell.",
				stop:   "A client walking folders page by page gets a common prefix twice or out of order, or a page it cannot continue, and stops.",
				minor:  "A client that reads KeyCount, rather than counting a page's entries, misjudges the page; the listing itself is right.",
			}},
		{id: "delimiter-start-after", group: delimiterGroup, basis: documented, doc: docListV2, owns: listing, run: checkDelimiterStartAfter,
			rule: "a delimited listing from start-after returns no common prefix at or below the bound",
			asks: "Lists the prefix with delimiter / from start-after g/1, g/, g and h.",
			impact: map[severity]string{
				silent: "A folder walk resumed from start-after misses entries after the bound, or gets entries that are not there, and cannot tell.",
				stop:   "A folder walk resumed from start-after gets the bound's own folder again, or a page it cannot continue, and stops.",
			}},
		{id: "long-key-bounds", group: startAfterGroup, basis: documented, doc: docListV2, owns: listing, run: checkLongKeyBounds,
			rule: "a 1,024-byte key can be a start-after, and the token after it continues",
			asks: "Lists the prefix from start-after a stored 1,024-byte key, and at max-keys 1, so that each continuation token follows a 1,024-byte key.",
			impact: map[severity]string{
				silent: "A client that resumes after a 1,024-byte key misses keys, or gets keys that are not there, and cannot tell.",
				stop:   "A client cannot resume after a 1,024-byte key: the store refuses the bound or its token, and the listing stops.",
			}},
		{id: "encoding-roundtrip", group: pagesGroup, basis: documented, doc: docListV2, owns: append([]*rule{&ruleEncodedList}, listing...), run: checkEncodingRoundtrip,
			rule: "with encoding-type=url the answer says so and every key decodes to its stored bytes",
			asks: "Lists the prefix with encoding-type=url and decodes each key as the AWS SDKs do (+ is a space), comparing them with the keys planted.",
			impact: map[severity]string{
				silent: "A client that decodes keys as S3 encodes them reads other keys than the ones stored, and cannot tell.",
				stop:   "A client cannot parse or decode the listing, finds its keys out of order, or gets a page it cannot continue, and stops.",
			}},
		{id: "token-resume", group: pagesGroup, basis: documented, doc: docListV2, owns: listing, run: checkTokenResume,
			rule: "a continuation token resumes right after the page's last entry, whatever that entry holds",
			asks: "Lists the prefix at max-keys 1 and 2, with and without delimiter /, following every continuation token, so that keys XML cannot carry (C0 controls, U+FFFF) end pages beside siblings that sort between them and their U+FFFD forms, and keys holding %, + and a space end pages beside siblings that sort between them and their URL-encoded or decoded forms.",
			impact: map[severity]string{
				silent: "A client paging by continuation tokens skips keys, or gets entries that are not there, and finishes as if its listing were right.",
				stop:   "A client paging by continuation tokens gets a token it already followed, or entries twice or out of order, and stops.",
			}},
		{id: "page-shape", group: pagesGroup, basis: documented, doc: docListV2, owns: listing, run: checkPageShape,
			rule: "a page holds at most max-keys entries, KeyCount counts them, and a truncated page has a token",
			asks: "Lists the prefix at max-keys 3, at max-keys 2 with delimiter /, and at max-keys 1,500, checking each page's size, KeyCount and token.",
			impact: map[severity]string{
				silent: "A paged listing misses keys, or holds keys that are not there, and the client cannot tell.",
				stop:   "A client gets more entries than max-keys asked for, or a truncated page it cannot continue, and stops.",
				minor:  "A client that reads KeyCount, rather than counting a page's entries, misjudges the page; the listing itself is right.",
			}},
		{id: "metadata", group: pagesGroup, writes: true, basis: documented, doc: docObject, run: checkMetadata,
			rule: "a listed object has its size, ETag and modification time; a time far from this machine's clock only differs",
			asks: "Lists the prefix and reads each listed object's Size, ETag and LastModified, comparing them with the bodies written and this machine's clock.",
			impact: map[severity]string{
				silent:     "An inventory records wrong sizes, and the totals built on them are wrong, without an error.",
				stop:       "A client cannot read an object's modification time and stops.",
				minor:      "A client that compares objects by ETag has none to compare.",
				difference: "A client that compares modification times with its own clock misjudges which objects are recent.",
			}},
		{id: "versions-order", group: versionsGroup, writes: true, basis: documented, doc: docVersionsOrder, versions: true, run: checkVersionsOrder,
			owns: []*rule{&ruleVersionsListed, &ruleVersionsPaged},
			rule: "ListObjectVersions returns every version and delete marker once, keys in byte order, each key's newest first",
			asks: "Lists the versions of the prefix at max-keys 1,000, 3 and 1, following key and version-id markers, and compares the entries and their order with the version ids the writes answered.",
			impact: map[severity]string{
				silent: "A versions inventory or a restore can finish successfully while omitting versions or delete markers, or listing ones that are not there.",
				stop:   "A client paging through versions gets an entry twice or out of order, or a page it cannot continue, and stops.",
			}},
		{id: "versions-interleave", group: versionsGroup, writes: true, basis: established, versions: true, run: checkVersionsInterleave,
			rule: "Version and DeleteMarker entries are sent as one sequence in that order",
			asks: "Lists the versions of the prefix at max-keys 1,000 and 3 and compares the order of the Version and DeleteMarker entries with the writes'.",
			impact: map[severity]string{
				difference: "A client that takes the entries in the order sent, as AWS S3 sends them, gets a key's versions and delete markers out of order.",
			}},
		{id: "versions-latest", group: versionsGroup, writes: true, basis: documented, doc: docObjectVersion, versions: true, run: checkVersionsLatest,
			rule: "exactly one entry of a key is marked latest, its newest, on every page size",
			asks: "Lists the versions of the prefix at max-keys 1,000, 3 and 1 and checks that each key has one entry marked latest, its newest.",
			impact: map[severity]string{
				silent: "A client that takes the entry marked latest as an object's current state reads an old version, or a deleted object as present.",
			}},
		{id: "conditional-put", group: writesGroup, writes: true, basis: documented, doc: docPutObject, run: checkConditionalPut,
			rule:   "PUT honors If-None-Match: * and If-Match",
			plants: "One object, c, written with If-None-Match: *.",
			asks:   "PUTs c again with If-None-Match: *, with If-Match and a wrong ETag, with If-Match and its ETag, and the missing key absent with If-Match, reading each key back with GET.",
			impact: map[severity]string{
				silent: "An exclusive create or a compare-and-swap write can overwrite an object it was meant to leave alone, or report a write it did not make.",
				stop:   "A client cannot make conditional writes as on S3: the store refuses them, or answers with another status, and the client stops.",
			}},
		{id: "max-keys-cap", group: pagesGroup, basis: documented, doc: docListV2, costly: true, owns: listing, run: checkMaxKeysCap,
			rule: "max-keys above 1,000 returns at most 1,000 keys",
			asks: "Lists 1,001 keys at max-keys 1,500, following tokens, and counts each page's keys.",
			impact: map[severity]string{
				silent: "A listing of over 1,000 keys misses keys, or holds keys that are not there, and the client cannot tell.",
				stop:   "A client paging through over 1,000 keys gets entries twice or out of order, or a page it cannot continue, and stops.",
				minor:  "A client that sizes its buffers for at most 1,000 entries a page gets more.",
			}},
		{id: "order-random", group: orderGroup, basis: documented, doc: docKeys, costly: true, owns: listing, run: checkOrderRandom(seed),
			rule: "a random corpus of order-sensitive keys lists in byte order",
			asks: "Lists the prefix and compares it, in byte order, with the keys stored.",
			impact: map[severity]string{
				silent: "A listing can finish successfully while omitting keys, or listing keys that are not there.",
				stop:   "A client that relies on byte order, as a resumed or merged listing does, finds keys out of order or twice, or a page it cannot continue, and stops.",
			}},
	}
}

// printCatalog is the list of checks: a line a check, in the order a run
// runs them, with its group, its basis, what a run needs to run it, and
// its rule; then where to read more.
func printCatalog(w io.Writer, checks []check) {
	tw := tabwriter.NewWriter(w, 0, 4, 2, ' ', 0)
	fmt.Fprintln(tw, "ID\tGROUP\tBASIS\tNEEDS\tRULE")
	for _, c := range checks {
		needs := "-"
		switch {
		case c.versions:
			needs = "--versions-bucket"
		case c.costly:
			needs = "--costly"
		}
		fmt.Fprintf(tw, "%s\t%s\t%s\t%s\t%s\n", c.id, c.group, c.basis, needs, c.rule)
	}
	tw.Flush()
	fmt.Fprintf(w, "\nA check's AWS page, fixture and impact: %s explain CHECK. --only and --skip take a check's id or its group.\n", name)
}
