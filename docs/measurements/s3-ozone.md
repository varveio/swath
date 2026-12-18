# Apache Ozone checked

Does Apache Ozone's S3 gateway list a bucket the way AWS does, and does Swath need anything special there? These runs used Ozone 2.1.0 on 2026-12-18: the pinned `apache/ozone` image with one SCM, OM and datanode, replication 1 and security off. Swath needs no compatibility flag, and it stops rather than write a wrong listing where Ozone's key order differs from S3's. [Using Swath with Ozone](../sources/s3-endpoints.md#apache-ozone) · [The other stores](s3-servers.md)

## Listing checks

`swath-s3check run --costly` ran 26 checks: 18 conformed, four deviated, one differed and three were skipped. [The matrix row](../sources/s3-compatible.md#ozone)

- **Key order.** Ozone lists keys in UTF-16 code-unit order, not byte order: a key with a character above U+FFFF, such as an emoji, comes before one with a character from U+E000 to U+FFFF at the same position. Paging through such keys, 25 of the random corpus were sent twice.
- **Tokens.** A page that ended on a key holding a control character carried it raw in `<NextMarker>`, which is not XML 1.0. A strict parser stops there.
- **Folders.** A delimited listing from a start-after inside a folder returned that folder again.
- **Writes.** `If-None-Match: *` on an existing key, and `If-Match` with a wrong ETag or on a missing key, wrote the object.
- **Versions.** The gateway ignores `?versioning` and `?versions`: asked for a bucket's versions, it answers 200 with an object listing. The three versions checks did not run.

Differs from AWS: Ozone stored a 1,025-byte key.

## The image's locale

The image runs Java in the POSIX locale. There the OM answered 500 `INVALID_PATH` to every PUT of a key that is not ASCII. With `LANG=C.utf8` in each service's environment the same keys were stored, and every run on this page used that setting.

## Swath runs

With that setting, build `80ab45ec` listed a bucket of 116,813 keys. Ozone refused none of the generated keys.

| Run | Result |
|---|---|
| 17 key sets, `list` and `du`, 64 workers | exact |
| whole bucket, 1, 8, 64 and 256 workers | exact, 2 to 8 s, no retries |
| whole bucket, `--s3-listing tree` | exact, 8 s, 4,345 requests |
| SIGINT and SIGKILL, then `resume`, 1 and 8 workers | every key, in order, byte-identical |
| dataset written to an Ozone bucket, 1 and 48 parts | read back with 10,000 and 116,813 rows; a second write to the prefix refused |
| two sets with keys in both character ranges above | exit 1, `listing out of order`, nothing written, at 1 and 64 workers and folder by folder |
| `--all-versions` | exit 1 in a second: `the store answered ListObjectVersions with an object listing … it does not list versions` |

The key sets were the ten test shapes, 1,024-byte keys, 3,000 keys with emoji and other characters above U+FFFF, and the sets that lose keys on Tigris and R2. A bucket whose keys hold emoji but nothing from U+E000 to U+FFFF listed exactly; only the mix stops, and Swath names the two keys.

Swath's exclusive create is not enforced by Ozone, so two runs writing one dataset prefix at once are not kept apart there. A later run is still refused, as Swath finds the first run's manifest. `--all-versions` cannot list Ozone. The build of that day retried the object listing Ozone sends in place of a versions listing until its stall timeout (exit 75 `stuck` after 10 minutes); Swath now stops at the first one.

## What Ozone documents

Ozone's S3 page lists the gateway's implemented operations; versions listings and bucket versioning are not among them. That review found no statement on key order, conditional writes, tokens or the locale. [S3 Protocol, 2.0.0, read 2026-12-18](https://ozone.apache.org/docs/2.0.0/interface/s3.html) · [Send a correction or request a retest](../sources/s3-compatible.md#corrections-and-retests)
