// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"cmp"
	"fmt"
	"io"
	"text/tabwriter"
)

// The AWS pages that state the documented checks' rules.
const (
	docListV2        = "https://docs.aws.amazon.com/AmazonS3/latest/API/API_ListObjectsV2.html"
	docKeys          = "https://docs.aws.amazon.com/AmazonS3/latest/userguide/object-keys.html" // keys sort by their UTF-8 bytes
	docObject        = "https://docs.aws.amazon.com/AmazonS3/latest/API/API_Object.html"
	docObjectVersion = "https://docs.aws.amazon.com/AmazonS3/latest/API/API_ObjectVersion.html"
	docPutObject     = "https://docs.aws.amazon.com/AmazonS3/latest/API/API_PutObject.html"
	// The order of ListObjectVersions is stated in the SDK's reference.
	docVersionsOrder = "https://docs.aws.amazon.com/AWSJavaSDK/latest/javadoc/com/amazonaws/services/s3/AmazonS3.html"
)

// catalog is every check, in the order they run. key-charset runs first:
// what the store refuses there explains the Refused of later fixtures.
// Where each store was seen to deviate or differ is the published page's
// (docs/sources/s3-compatible.md), not the catalog's.
func catalog(seed uint64) []check {
	return []check{
		{id: "key-charset", writes: true, basis: capability, run: checkKeyCharset,
			rule: "S3 stores keys of up to 1,024 bytes holding any character but NUL, C0 controls, DEL and . segments included, and lists them"},
		{id: "order-prefix-key", basis: documented, doc: docKeys, run: checkOrderPrefixKey,
			rule: "ListObjectsV2 returns keys in UTF-8 binary order: a key before the keys it begins"},
		{id: "order-unnormalized", basis: documented, doc: docKeys, run: checkOrderUnnormalized,
			rule: "keys sort by their bytes as stored, not by a Unicode normal form"},
		{id: "prefix-raw-bytes", basis: documented, doc: docListV2, run: checkPrefixRawBytes,
			rule: "prefix matches the stored bytes: e matches a decomposed \u00e9, \u00e9 does not"},
		{id: "prefix-invalid-utf8", basis: established, run: checkPrefixInvalidUTF8,
			rule: "a prefix that is not valid UTF-8 is refused when signed (AWS signs its U+FFFD form), or read as U+FFFD"},
		{id: "nfd-nfc-distinct", writes: true, basis: established, run: checkNFDNFCDistinct,
			rule: "the NFD and NFC spellings of a name are two keys, two objects (AWS documents keys as UTF-8 bytes, not normalization; AWS keeps both, and a store that folds them differs)"},
		{id: "start-after-exclusive", basis: documented, doc: docListV2, run: checkStartAfterExclusive,
			rule: "start-after lists the keys after it, whether it is a key, a gap, the prefix or before it"},
		{id: "start-after-byte-order", basis: documented, doc: docListV2, run: checkStartAfterByteOrder,
			rule: "start-after compares in byte order: after q:7 comes q:8, never q"},
		{id: "start-after-in-folder", basis: documented, doc: docListV2, run: checkStartAfterInFolder,
			rule: "start-after a folder name lists the folder's keys, whatever sorts between them"},
		{id: "start-after-tokens", basis: documented, doc: docListV2, run: checkStartAfterTokens,
			rule: "a listing from start-after, continued by tokens, stays above the bound to its end"},
		{id: "bounds-special", basis: documented, doc: docListV2, run: checkBoundsSpecial,
			rule: "a start-after holding space, + or % means its own bytes"},
		{id: "delimiter-spellings", basis: documented, doc: docListV2, run: checkDelimiterSpellings,
			rule: "a delimiter rolls keys up by their bytes: two spellings of a folder are two common prefixes"},
		{id: "prefixes-encoded-order", basis: documented, doc: docKeys, run: checkPrefixesEncodedOrder,
			rule: "common prefixes come in byte order of their decoded names"},
		{id: "delimiter-paginated", basis: documented, doc: docListV2, run: checkDelimiterPaginated,
			rule: "a delimited listing continued by tokens returns each common prefix once, and a folder's marker under the folder"},
		{id: "delimiter-start-after", basis: documented, doc: docListV2, run: checkDelimiterStartAfter,
			rule: "a delimited listing from start-after returns no common prefix at or below the bound"},
		{id: "long-key-bounds", basis: documented, doc: docListV2, run: checkLongKeyBounds,
			rule: "a 1,024-byte key can be a start-after, and the token after it continues"},
		{id: "encoding-roundtrip", basis: documented, doc: docListV2, run: checkEncodingRoundtrip,
			rule: "with encoding-type=url the answer says so and every key decodes to its stored bytes"},
		{id: "token-resume", basis: documented, doc: docListV2, run: checkTokenResume,
			rule: "a continuation token resumes right after the page's last entry, whatever that entry holds"},
		{id: "page-shape", basis: documented, doc: docListV2, run: checkPageShape,
			rule: "a page holds at most max-keys entries, KeyCount counts them, and a truncated page has a token"},
		{id: "metadata", writes: true, basis: documented, doc: docObject, run: checkMetadata,
			rule: "a listed object has its size, ETag and modification time; a time far from this machine's clock only differs"},
		{id: "versions-order", writes: true, basis: documented, doc: docVersionsOrder, versions: true, run: checkVersionsOrder,
			rule: "ListObjectVersions returns every version and delete marker once, keys in byte order, each key's newest first"},
		{id: "versions-interleave", writes: true, basis: established, versions: true, run: checkVersionsInterleave,
			rule: "Version and DeleteMarker entries are sent as one sequence in that order"},
		{id: "versions-latest", writes: true, basis: documented, doc: docObjectVersion, versions: true, run: checkVersionsLatest,
			rule: "exactly one entry of a key is marked latest, its newest, on every page size"},
		{id: "conditional-put", writes: true, basis: documented, doc: docPutObject, run: checkConditionalPut,
			rule: "PUT honors If-None-Match: * and If-Match"},
		{id: "max-keys-cap", basis: documented, doc: docListV2, costly: true, run: checkMaxKeysCap,
			rule: "max-keys above 1,000 returns at most 1,000 keys"},
		{id: "order-random", basis: documented, doc: docKeys, costly: true, run: checkOrderRandom(seed),
			rule: "a random corpus of order-sensitive keys lists in byte order"},
	}
}

// printCatalog is -list: a line a check, its doc last.
func printCatalog(w io.Writer, checks []check) {
	tw := tabwriter.NewWriter(w, 0, 4, 2, ' ', 0)
	fmt.Fprintln(tw, "ID\tBASIS\tRULE\tDOC")
	for _, c := range checks {
		basis := string(c.basis)
		if c.versions {
			basis += ", versions"
		}
		if c.costly {
			basis += ", -costly"
		}
		fmt.Fprintf(tw, "%s\t%s\t%s\t%s\n", c.id, basis, c.rule, cmp.Or(c.doc, "-"))
	}
	tw.Flush()
}
