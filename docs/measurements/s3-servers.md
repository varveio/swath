# S3 services and servers checked

## The stores

Which request caused the finding? Read the [results matrix](../sources/s3-compatible.md#hosted-services-and-servers) for each finding's severity and the [run configurations](../sources/s3-compatible.md#how-these-results-are-produced) for its UTC date, build, image and backend. The notes name what differs from AWS where AWS promises nothing, what was not judged, and the fixture keys a judged check went without because the store refused them. The raw receipts are outside this repository.

### AWS S3

On 2026-11-30 all 26 checks conformed in us-east-1. The checks sent 1,954 requests (1,734 PUTs), preflight seven and cleanup 3,474. Everything was deleted. AWS refused NUL in a key and answered a signed invalid-UTF-8 prefix with 403. An unsigned invalid prefix was read as U+FFFD. The checker expects these differences.

### Cloudflare R2

R2 listed `a.jpg` after `a.jpg.orig` and ordered keys by Unicode NFC form. Bounds, prefixes and delimiters followed this order and form, silently omitting names. Cloudflare's S3 page gave no ordering guarantee. Its separate Workers API described its listing as “ordered lexicographically.” [Workers reference, read 2026-11-30](https://developers.cloudflare.com/r2/api/workers/workers-api-reference/)

Differs from AWS: R2 stores NFC and NFD spellings as one object. Cloudflare says “Based on feedback from our users, we have chosen to NFC-normalize key names before storing by default.” GET on the NFD spelling returned the NFC upload. The checker uploaded NFC last and R2 listed that spelling, consistent with Cloudflare's documented normalization and last-upload rule. AWS preserves both spellings without promising to, so `nfd-nfc-distinct` reports **differs**. [Unicode interoperability, read 2026-11-30](https://developers.cloudflare.com/r2/reference/unicode-interoperability/)

Three checks expecting both names (`order-unnormalized`, `prefixes-encoded-order`, `order-random`) reported a silently missing name.

One `delimiter-spellings` listing answered 500 `InternalError`. The remaining listings were judged.

Differs from AWS: R2 refused dot or dot-dot segments and names ending in a dot or two dots with 403 `SignatureDoesNotMatch`. `order-random` was judged without the three keys refused this way.

On a missing key, `If-Match` answered 412 where AWS answers 404. Cloudflare lists “Fails” for a missing key and says “When a condition is not met, R2 returns a `412` status code”. [Conditional operations, read 2026-11-30](https://developers.cloudflare.com/r2/api/s3/conditional-operations/)

### Tigris

The text continuation token replaced a control character in the last key with U+FFFD. Resuming skipped keys or repeated one. The changed versions `NextKeyMarker` missed entries too. At `prefix=FOLDER/&delimiter=/&max-keys=1` the marker alone came back marked final. Six control-character versions may remain: DELETE by version ID returned 500 `InternalError` or timed out.

Differs from AWS: Tigris stored a 1,025-byte key. Version and DeleteMarker elements came in separate order, first differing from AWS at entry 3.

### Wasabi

[23 of 26 conformed](s3-wasabi.md)

### DigitalOcean Spaces

[21 of 26 conformed](s3-digitalocean.md)

### Backblaze B2

[17 of 26 conformed](s3-b2.md)

### MinIO

The community repository was archived on 2026-04-25. The pinned build returned an empty final page after a folder name while its keys remained, and after a common prefix at page size one.

Differs from AWS: it refused empty, dot or dot-dot segments, names ending in a dot or two dots, and the 1,024-byte fixtures (400 `XMinioInvalidObjectName` or `XMinioInvalidResourceName`). `order-random` was judged without the 16 corpus keys MinIO refused. MinIO documents a 1,024-byte name limit and 255 for "each ``/`` separated segment of an object name". The long fixtures exceed that segment limit. Its documentation says "On Unix-like operating systems, objects with a path name of ``.``, ``..``, or ``/`` return an error of ``file access denied``." [Thresholds, read 2026-11-30](https://github.com/minio/docs/blob/main/source/operations/concepts/thresholds.rst)

### SILO

`RELEASE.2026-12-07T07-00-00Z` fixed `start-after-in-folder` ([#363](https://github.com/pgsty/silo/issues/363)) and `delimiter-paginated` ([#373](https://github.com/pgsty/silo/issues/373)): 23 of 26 checks conform. Accepted keys under an object name (`a/x`, `ﬁÅ0/x`) are still silently omitted; MinIO's key-name refusals (`.`/`..`/empty segments, 1,024-byte keys) also remain. Earlier `RELEASE.2026-11-12T00-00-00Z` matched MinIO.

### Ceph RGW

With `encoding-type=url`, control characters or U+FFFF made echoed prefixes, key markers and continuation tokens invalid XML 1.0. RGW sent `…/x&#x01;` for the echoed marker but encoded its preceding next marker as `…%2Fx%01`. The checker stops at the first unparsable answer. A lenient reading on 2026-11-29 found the listings correct. Quoted ETag `If-Match` and missing-key `If-Match` returned 412 (AWS returns 404 for the missing key). Unquoted returned 200 on November 29, a request since retired.

On 2026-11-29 checker `fca0386f` answered alike across four runs: 11, seven and one index shards, and RGW 19.2.3 against the same 19.2.0 OSD/bucket-index code. Five checks then errored where later builds stop. The later checker did not judge these variants. The experimental SQLite `dbstore` failed many more checks than the deployed RADOS backend.

### SeaweedFS

On 4.57, `prefix-invalid-utf8` conforms ([#13348](https://github.com/seaweedfs/seaweedfs/issues/13348)) and 1,024-byte keys return 400 `KeyTooLongError` ([#13347](https://github.com/seaweedfs/seaweedfs/issues/13347)): 23 of 26 conform.

`d//x` still lists as `d/x`, and 13 random keys (leading `/`) become 11 others. Source: “NormalizeObjectKey normalizes object keys by removing duplicate slashes and converting backslashes.” Wiki: "Same path for both a file and a folder" as "No" (409). [Folding issue](https://github.com/seaweedfs/seaweedfs/issues/11908) · [Source, read 2026-11-30](https://github.com/seaweedfs/seaweedfs/blob/760f88e29488/weed/s3api/s3_constants/header.go) · [S3 API wiki, read 2026-11-30](https://github.com/seaweedfs/seaweedfs/wiki/Amazon-S3-API)

Differs from AWS: `.`/`..` segments (400 `InvalidRequest`) and 1,024-byte keys (400 `KeyTooLongError`, skipping `long-key-bounds`); five refused random keys excluded.

### versitygw

The POSIX backend folded `//`. A versions key contained U+FFFD for a control character. Walks repeated a continuation token or silently missed keys. NUL returned 500 `InternalError` (unjudged).

Differs from AWS: dot or dot-dot segments and names ending in a dot or two dots returned 400. A 1,024-byte key returned 400 `KeyTooLongError` (long-key check skipped). Invalid prefix `\xc3` listed `éy`, where AWS reads the prefix as U+FFFD. The random check excluded nine refused keys (400 or 409 `ObjectParentIsFile`). The backend says “A regular file used where a parent directory is needed returns `ObjectParentIsFile`.” [POSIX backend, read 2026-11-30](https://github.com/versity/versitygw/wiki/POSIX-Backend)

### Garage

Garage says “Garage does not (yet) support object versioning.” The three versions checks did not run. [S3 compatibility status, read 2026-11-30](https://garagehq.deuxfleurs.fr/documentation/reference-manual/s3-compatibility/)

An exclusive create with `If-None-Match: *` overwrote an existing object, so it cannot back an exclusive write.

Differs from AWS: Garage accepted NUL and 1,025-byte keys.

### Apache Ozone

On 2.1.0, 18 of 26 checks conformed. [Ozone findings](s3-ozone.md)

### TrueNAS

On 27.0.0 Community Edition, 19 of 26 checks conformed; versioning needs a license. [TrueNAS findings](s3-truenas.md)

## What the stores document

The vendor pages above were read on 2026-11-30. For the other deviations on R2, Tigris, MinIO, Ceph RGW, SeaweedFS, versitygw and Garage, that review found no statement in the store documentation. SeaweedFS's source describes slash folding; its wiki did not. A documented difference can still break an S3 client. [Send a correction or request a retest](../sources/s3-compatible.md#corrections-and-retests)
