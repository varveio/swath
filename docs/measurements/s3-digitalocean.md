# DigitalOcean Spaces checked

Does DigitalOcean Spaces list a bucket the way AWS does, and does Swath need anything special there? These runs used access keys against the hosted service on 2026-12-23, in `nyc3`. Swath listed every current object exactly and needs no compatibility flag. A listing with `--all-versions` stopped with an error on some folder names until a fix the same day. Two older S3 calls made boto3 skip keys without an error. [Using Swath with Spaces](../sources/s3-endpoints.md#digitalocean-spaces) · [The other stores](s3-servers.md)

## Listing checks

`swath-s3check run --costly`, built from `d04f47ff57c2`, ran all 26 checks: 21 conformed and five deviated. A client can see all five. [The matrix row](../sources/s3-compatible.md#digitalocean-spaces)

All five have one cause. The request asks for `encoding-type=url`, and Spaces encodes keys and common prefixes but not the other names it sends.

- **Continuation token.** ListObjectsV2's token is the page's last entry in plain text. When that entry held a control character, the answer was not valid XML.
- **Version markers.** `NextKeyMarker` was plain text too, with the same result in the three versions checks.
- **Prefix.** A prefix that was not valid UTF-8 was echoed as sent.

Swath reads these answers and resumes from the right key. The AWS SDK for Go and boto3 stopped at such a page. boto3 reported a 500 where Spaces had answered 200.

## Keys lost through the older calls

This is not in the checker's catalog. AWS documents that `NextKeyMarker` is encoded under `encoding-type=url`, and boto3 decodes it. Spaces sends it unencoded, and ListObjects' `NextMarker` as well. A key holding `%41` then reads as `A`, and the next page starts too far on.

With keys `k%41`, `k0`, `k5` and `kB` at one key a page, boto3's `list_objects` and `list_object_versions` returned only `k%41` and `kB`. Over 124,460 keys each left out 11,716, with no error. `list_objects_v2` returned all four and skipped nothing, so it is the safer call, but over the larger set it stopped with an error at 87,003 keys, on a token holding a control character. Swath uses ListObjectsV2 for current objects and reads such a token. With `--all-versions` it compares the marker, both decoded and as sent, with the page's last entry and continues from that entry.

## Outside the catalog

- Dot, dot-dot and empty segments, a leading slash, both NFC and NFD spellings, and an object beside a folder of its name were stored as distinct keys. A 1,024-byte key was stored and a 1,025-byte key refused (400 `InvalidObjectName`). Keys holding NUL were refused.
- ETags were MD5s, and S3's composite form for multipart uploads.
- `If-None-Match: *` and `If-Match` answered as AWS does, on multipart completion too for `If-None-Match`.
- 300 keys were listed right after a PUT, an overwrite and a DELETE. No answer was stale.
- On a bucket with versioning on, a key marker sent without a version id returned the marker key's own versions again. Swath drops them.
- Deleting a key whose newest entry was already a delete marker added no second marker.
- A bucket in another region answered 404 `NoSuchBucket`, without naming a region. The signing region did not matter at the right endpoint.
- A page of 1,000 entries took 0.12 to 0.15 s for objects and 0.14 to 0.36 s for versions. The time did not grow with depth, measured to 90% of 122,924 keys.
- Too many requests answered 503 `SlowDown` with `Retry-After: 60`.
- A multi-object delete over 1 MiB of XML, such as 1,000 keys of 1,024 bytes, answered 416 `InvalidRange`.

## Swath runs

The same build, but for the row marked fixed, listed 124,460 keys.

| Run | Result |
|---|---|
| 24 key sets, `list` and `du`, 64 workers | exact |
| all keys, 1, 8, 64 and 256 workers | exact, 11.2, 2.7, 2.9 and 4.9 s |
| all keys, `--s3-listing tree` | exact, 4.7 s, 3,547 requests |
| two such runs at once, 128 workers each | exact, 7.3 and 10.0 s, with 689 and 641 requests throttled and retried |
| SIGINT and SIGKILL, then `resume`, 1 and 8 workers | every key, in order |
| pages of 1 to 7 entries, objects and versions, 1 and 8 workers | exact |
| dataset written to a Spaces bucket, 1 and 104 parts | its keys identical when read back; a second write to the prefix refused |
| two such runs killed with SIGKILL, then `resume` | every key, in order |
| `--all-versions` of all keys, 1, 8 and 64 workers | exact, 11.3, 3.0 and 3.4 s |
| `--all-versions` of 4,354 entries over 1,542 keys, 1, 8 and 64 workers | exact, in order, with 953 delete markers and one key of 1,200 entries |
| `--all-versions` of 1,500 folders named like `c+00001/`, `100%-00001/` or `e=1%2000001/` | stopped, exit 1. Fixed the same day: exact at 1 and 64 workers |

**The stop.** A page that ends on a folder came with `NextVersionIdMarker` `null`. Swath expected none, decoded the folder's name, and refused the page with `did not advance continuation markers` or `invalid URL escape in NextKeyMarker`. It needs more than 1,000 entries at one folder level and a `+` or `%` in the name of the last folder on the page. No key was lost: the run ended with an error. Listing without `--all-versions` was exact on the same folders.

No run alone was throttled, and none timed out. The key sets were the ten test shapes and hand-made sets of awkward keys. The dataset parts were small; Swath's bucket writer separately stored a 24 MiB object as a multipart upload and refused to replace it.

## What DigitalOcean documents

"Spaces runs on Ceph". [Features, read 2026-12-23](https://docs.digitalocean.com/products/spaces/details/features/) New buckets have "a limit of 800 total operations per second", where "LIST requests may be rate-limited further". The same page lists as a known issue that "The Spaces API does not currently support list-objects-v2 pagination." These runs paged through it without missing a key. [Limits, read 2026-12-23](https://docs.digitalocean.com/products/spaces/details/limits/) "Use ListObjectsV2 for new applications." [S3 compatibility, read 2026-12-23](https://docs.digitalocean.com/products/spaces/reference/s3-compatibility/)

Those pages and the API reference had no statement on listing order, continuation markers, `encoding-type` or conditional writes. [Send a correction or request a retest](../sources/s3-compatible.md#corrections-and-retests)
