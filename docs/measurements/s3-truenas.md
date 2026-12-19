# TrueNAS checked

Does TrueNAS's own S3 service list a bucket the way AWS does, and does Swath need anything special there? TrueNAS 27 serves S3 itself ("TrueNAS Object Storage", labeled Early Access): a bucket is a ZFS dataset and an object a file in it. These runs used 27.0.0 Community Edition (`s3d` 0.1.0) on 2026-12-18, installed from the release image in a virtual machine under software emulation with one ZFS pool and the service's defaults. Times here compare with each other only. Swath needs no compatibility flag. [Using Swath with TrueNAS](../sources/s3-endpoints.md#truenas) · [The other stores](s3-servers.md)

## Listing checks

`swath-s3check run --costly`, built from `8506a81af0be`, ran 26 checks: 19 conformed, two deviated, one differed and four were skipped. [The matrix row](../sources/s3-compatible.md#truenas)

Versioning needs a paid license (`PutBucketVersioning` answered 403 `NotLicensed`), so the three versions checks did not run. Without a license every object is its only version.

A delimited listing from a start-after inside a folder returned that folder again when keys followed the bound in it. A continuation token did not. Swath sends such requests only where it already drops folders at or below the bound, so its listings were unaffected. On a missing key, `If-Match` answered 412 where AWS answers 404.

Differs from AWS: TrueNAS refused empty, dot or dot-dot segments and any segment over 255 bytes (400 `InvalidArgument` or `KeyTooLongError`). The long-key fixtures are one 960-byte segment, so `long-key-bounds` was skipped; a 1,024-byte key in shorter segments was stored. `order-random` was judged without the corpus keys refused this way.

## Outside the catalog

- An object and a folder could not share a name: `k` beside `k/z` answered 400 `InvalidRequest`.
- A folder outlived the keys deleted from it. It listed as a common prefix with no keys, still there 97 minutes later, and blocked an object of the same name.
- Every PUT returned a new UUID as its ETag, never an MD5. Swath's `etag` column holds those tokens, so identical bytes there and on another store never share an ETag.
- ListObjectVersions took longer the further its `key-marker` lay into the bucket: 39 ms for a page of 100 at the start of 110,926 keys, 1.0 s at 25%, 2.6 s at 50% and 5.1 s at 90%. ListObjectsV2 from `start-after` took under 30 ms at each.
- Control characters, U+FFFF, astral characters, case variants and both NFC and NFD spellings were stored as distinct keys and listed in byte order.

## Swath runs

With an access key, the same build listed a bucket of 112,427 keys. TrueNAS refused 4,028 of the generated keys at upload (doubled slashes, dot segments, long segments, a name that is both object and folder), which the comparison leaves out.

| Run | Result |
|---|---|
| 16 key sets, `list` and `du`, 64 workers | exact |
| whole bucket, 1, 8, 64 and 256 workers | exact, 7 to 31 s; 4 and 10 timeouts retried at 64 and 256 |
| whole bucket, `--s3-listing tree` | exact, 10 s, 3,294 requests |
| SIGINT and SIGKILL, then `resume`, 1 and 8 workers | every key, in order, byte-identical |
| dataset written to a TrueNAS bucket, 1 and 99 parts | read back identical; a second write to the prefix refused |
| `--all-versions`, 1 and 8 workers | exact, 348 s and 168 s |
| `--all-versions`, 64 workers | exit 75 `stuck`: 1,280 of 1,383 requests timed out, nothing written |

The key sets were the ten test shapes, 1,024-byte keys in 255-byte segments, and the sets that lose keys on Tigris and R2. The `stuck` run follows from the versions latency above: 64 workers each asking for a late `key-marker` outran the 30 s timeout. Use `-j 8` or fewer with `--all-versions` there.

## What TrueNAS documents

TrueNAS's page states the license that versioning needs and that the service "stores each object as a file in a folder hierarchy". That review found no statement on key names, folders left by deletes, ETags of plain uploads, conditional writes or listing from a start key. [Object Storage, read 2026-12-18](https://www.truenas.com/docs/scale/27/shares/s3objectstorage/) · [Send a correction or request a retest](../sources/s3-compatible.md#corrections-and-retests)
