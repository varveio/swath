# Wasabi checked

Does Wasabi list a bucket the way AWS does, and does Swath need anything special there? These runs used access keys against the hosted service on 2026-12-23, in `us-east-1` unless a line says otherwise (server header `WasabiS3/8.1.394-2026-10-30-fdbea752db`). Swath needs no compatibility flag. No check found a silent deviation. [Using Swath with Wasabi](../sources/s3-endpoints.md#wasabi) · [The other stores](s3-servers.md)

## Listing checks

`swath-s3check run --costly`, built from `10b6a03467c8`, ran all 26 checks: 23 conformed, two deviated and one differed. A second run in `eu-central-1` gave the same outcomes. [The matrix row](../sources/s3-compatible.md#wasabi)

- **Folders.** A delimited listing from a start-after inside a folder returned that folder again when keys followed the bound in it. A continuation token did not. Swath sends such requests only where it already drops folders at or below the bound, so its listings were unaffected.
- **Page size.** `max-keys` over 1,000 was honored: 1,500 returned 1,001 keys of a 1,001-key fixture, and 5,000 returned 5,000 elsewhere. AWS returns at most 1,000. Swath asks for 1,000.

Differs from AWS: Wasabi stored a key holding NUL.

## Continuation tokens

Wasabi's token is the page's last entry. With `encoding-type=url` it is URL-encoded, `b%6D` as `b%256D`, and decoded when it comes back. Following it one key a page listed all 33 awkward keys exactly: controls, NUL, U+FFFF, `%`, `+` and spaces among them. Versions listings did the same with the next key marker.

Without `encoding-type=url`, a control character or U+FFFF came back as U+FFFD in both the key and the token. A client that pages that way skipped neighboring keys at two keys a page, with no error, and got a repeated token at one. Swath, boto3 and the AWS CLI send `encoding-type=url`.

## Outside the catalog

- Dot, dot-dot and empty segments, a leading slash, both NFC and NFD spellings, and an object beside a folder of its name were stored as distinct keys. A 1,024-byte key was stored and a 1,025-byte key refused (400 `KeyTooLongError`).
- ETags were MD5s, and S3's composite form for multipart uploads.
- `If-None-Match: *` and `If-Match` answered as AWS does, on multipart completion too for `If-None-Match`.
- 300 keys were listed right after a PUT, an overwrite and a DELETE. No answer was stale.
- A bucket in another region answered 301 `PermanentRedirect` to every request tried, naming its region. The signing region did not matter at the right endpoint.
- A versions page of 1,000 entries took 1.2 to 1.9 s in the bucket with versioning on, and 0.2 to 0.6 s in the one where it had never been on. The time did not grow with depth.

## Swath runs

The same build listed 122,455 keys. Wasabi refused none of the generated keys.

| Run | Result |
|---|---|
| 22 key sets, `list` and `du`, 64 workers | exact |
| all keys, 1, 8, 64 and 256 workers | exact, 9.2, 2.5, 2.3 and 2.5 s |
| all keys, `--s3-listing tree` | exact, 3.8 s, 3,540 requests |
| SIGINT and SIGKILL, then `resume`, 1 and 8 workers | every key, in order |
| dataset written to a Wasabi bucket, 1 and 103 parts | read back identical; a second write to the prefix refused |
| `--all-versions` of all keys, 64 workers | exact, 3.0 s |
| `--all-versions` of 4,554 entries over 1,542 keys, 1, 8 and 64 workers | exact, in order, with 1,153 delete markers and one key of 1,200 entries |

One resume at eight workers had four of its 201 requests throttled and retried. No other run was throttled, and none timed out. boto3's three listing calls returned the same 122,455 keys in the same order. The key sets were the ten test shapes, 1,024-byte keys, the sets that lose keys on Tigris and R2, and three that end a page on a key holding `%` or `+`. The dataset parts were small; Swath's bucket writer separately stored a 24 MiB object as a multipart upload and refused to replace it.

## What Wasabi documents

Wasabi says its service "is built to be 100% bit-compatible" with the S3 API. Of a bucket's wrong regional URL it says that it "will enable you to do a GET, but not a PUT or DELETE function"; these runs got 301 for GET too. [Wasabi S3 API, read 2026-12-23](https://docs.wasabi.com/apidocs/wasabi-api) An object deleted before its minimum storage duration is still charged for the remaining days. [Minimum storage duration, read 2026-12-23](https://docs.wasabi.com/docs/how-does-wasabis-minimum-storage-duration-policy-work)

That review found no statement on listing order, `max-keys`, start keys, continuation tokens or conditional writes. [Send a correction or request a retest](../sources/s3-compatible.md#corrections-and-retests)
