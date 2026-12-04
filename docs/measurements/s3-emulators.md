# S3 emulators checked

Which pinned emulator produced a listing a client could misread? These checks used scratch and versioned buckets on GitHub's Ubuntu runners on 2026-11-30 at 20:16 UTC, with the checker built from `5fa9d1c4bc39`, `--costly` and a 30 s timeout. The separate replay row has no receipt: the repository's `TestSwathReplay` exports the listing fixtures, serves their keys read-only and judges them. [Run configurations and images](../sources/s3-compatible.md#how-these-results-are-produced) · [Docker run](https://github.com/varveio/swath/actions/runs/46504213304)

## Test emulators

| Store | Keys and order | Start keys | Pages | Folders | Versions | Writes |
|---|---|---|---|---|---|---|
| [LocalStack](#localstack) 4.14.0 | ✓ | start-after `q9` misses `q:7` and `q:8` (silent); start-after `q:7` returns `q0` (stop) | at `max-keys` 1 and 2, keys missing (silent); one listing answers 500 (not judged); `max-keys` 1500 answers 1,001 keys (minor) | common prefixes not in byte order; the bound's folder returned (stop) | `NextKeyMarker` holds what XML 1.0 cannot carry under `encoding-type=url` (stop) | ✓ |
| [LocalStack](#localstack) 3.8 | ✓ | after `q:7`, `q9` and `a%2Bb`, keys missing (silent); a bound holding a space or `%` returns keys at or before it (stop) | at `max-keys` 2, with and without a delimiter, keys missing (silent); a continuation token already followed, and with a delimiter a key sent twice (stop); `max-keys` 1500 answers 1,001 keys (minor) | common prefixes not in byte order; the bound's folder returned (stop) | `NextKeyMarker` holds what XML 1.0 cannot carry under `encoding-type=url` (stop) | `If-Match` with a wrong ETag, or on a missing key, writes (silent) |
| [moto](#moto) 5.2.6.dev0 | ✓ | ✓ | `max-keys` 1500 answers 1,001 keys (minor) | ✓ | `Key` and `NextKeyMarker` hold what XML 1.0 cannot carry under `encoding-type=url` (stop) | ✓ |
| [s3proxy](#s3proxy) | not byte order: `A\uffff` after `A😀가;` (stop) | ✓ | not byte order: `q\uffff` after `q😀` (stop) | ✓ | ✓ | ✓ |
| `swath-replay` | `key-charset` and `nfd-nfc-distinct` not run (they write) | ✓ | ✓ | ✓ | read-only | read-only |

A ✓ means all checks in the group ran without a deviation. A skipped or unjudged check gives no evidence for that case. A repeated token is detectable (stop); missing keys on a different walk without repetition are silent. Each store's 'Differs from AWS' note concerns behavior AWS does not promise. [Full legend](../sources/s3-compatible.md#reading-the-tables) · [Check IDs by column](../reference/s3check.md#what-the-columns-check)

### LocalStack

With `encoding-type=url`, both versions compare `start-after` with each key URL-encoded rather than with its
bytes. 3.8 compares the bound as sent: after `q:7` it skips `q:8` (encoded `q%3A8`, which sorts before `q:7`), after
`a%2Bb` it skips `a+b`, and it returns keys at or before a bound holding a space or `%`. 4.14.0 encodes the bound
too: after `q:7` it returns `q0`, and after `q9` it skips `q:7` and `q:8`. On 4.14.0 one listing of `token-resume`
answered 500 `InternalError` while the check's prefix listed; the check's other listings were judged.

Differs from AWS, both versions: it stores keys holding NUL; a prefix that is not valid UTF-8 (`\xc3`) lists
nothing, where AWS reads it as U+FFFD; its versions listing does not send Version and DeleteMarker entries as one
sequence in key order.

### moto

The versions listing does not encode `Key` or `NextKeyMarker` under `encoding-type=url`.

Differs from AWS: it stores keys holding NUL, and 1,025-byte keys; it refuses a key ending in a newline (404); a
prefix that is not valid UTF-8 (`\xc3`) lists nothing, where AWS reads it as U+FFFD.

### s3proxy

It lists in UTF-16 order, so a key holding U+FFFF sorts after one holding an emoji.

Differs from AWS: it refuses keys with an empty, `.` or `..` segment, or ending in `.` or `..` (400
`InvalidArgument`). `order-random` was judged without 19 corpus keys it refused (400 `InvalidArgument`).
