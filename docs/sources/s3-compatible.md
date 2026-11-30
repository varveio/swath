# S3-compatible stores: what was checked

This page records how S3-compatible stores answer the listing checks of `swath-s3check`, the S3 listing contract
checker. Each result is for one endpoint and configuration, on the date given. It covers the checks that ran,
and certifies nothing else about the store. Stores change without notice: to check yours, see
[Check an S3 implementation's listing](s3check.md). How Swath lists each of these stores, and what it does about
their differences, is on the [Amazon S3 and S3-compatible stores](s3.md#s3-compatible-stores) page.

Uses no Swath listing code; maintained by Swath's authors.

## How these results are produced

Every row is a run of one build of the checker against the store, with `--costly` and, where the store
versions, a versioned bucket. AWS S3 is run with the same build as the control: a check that does not conform
there is a fault of the check, or a change at AWS, not a finding about other stores. Each row has its date, the
store's version or image digest where it is known, its configuration, and how to reproduce it. Receipts are never
edited: a reading that changed is shown as a new run.

Rows of a hosted service are reproduced by a run with the configuration below
([Check an S3 implementation's listing](s3check.md#run-it-in-five-minutes)); MinIO, SeaweedFS and versitygw by
`scripts/ci/s3check-local.sh STORE`, which starts the pinned image in Docker; the other stores by their image or
version as named, with a scratch bucket and, where it versions, a versioned one.

<!-- provenance:begin -->

| Store | Run (UTC) | Checker build | Version or image | Configuration |
|---|---|---|---|---|
| AWS S3 | 2026-11-30 | `BUILD` | the service | `us-east-1`, two scratch buckets, one with versioning on; temporary credentials |
| Cloudflare R2 | 2026-11-29, 20:24–20:32 | `b9219428` | not disclosed | an account endpoint, region `auto`; no versioning |
| Tigris | 2026-11-29, 20:24–20:32 | `b9219428` | not disclosed | `t3.storage.dev`, region `auto`; a scratch bucket, and one with snapshots (so versioning) on |
| MinIO | 2026-11-29, 20:14–20:19 | `5c0ee0b2`, with uncommitted changes | `cgr.dev/chainguard/minio`, the digest `bench/minio.sh` pins | Docker |
| Ceph RGW | 2026-11-29, 20:24–20:32 | `b9219428` | `quay.io/ceph/demo:latest-squid`: RGW 19.2.0 on BlueStore | a single-node cluster in Docker; the bucket index in 11 shards |
| SeaweedFS | 2026-11-29, 20:14–20:19 | `5c0ee0b2`, with uncommitted changes | 4.55, the digest `scripts/ci/s3check-local.sh` pins | the default filer store |
| versitygw | 2026-11-29, 20:14–20:19 | `5c0ee0b2`, with uncommitted changes | 1.11.0, the digest `scripts/ci/s3check-local.sh` pins | the POSIX backend |
| Garage | 2026-11-29, 20:24–20:32 | `b9219428` | 2.1.0 | SQLite metadata, one node; no versioning |
| LocalStack | 2026-11-29, 20:24–20:32 | `b9219428` | `localstack/localstack:4.14.0` and `:3.8` | 4.14.0 is the last tag that starts without an auth token |
| moto | 2026-11-29, 20:24–20:32 | `b9219428` | 5.2.6.dev0 | |
| s3proxy | 2026-11-29, 20:24–20:32 | `b9219428` | not recorded | the transient (in-memory) backend |
| `swath-replay` | – | no receipt | this repository | what the test `TestSwathReplay` asserts of `swath-replay` serving the keys `swath-s3check fixture export` writes, judged by `fixture judge` |

All runs but AWS S3's came from one 4-vCPU Linux host. The receipts of `5c0ee0b2` do not record its uncommitted
changes; the commits between `5c0ee0b2` and `b9219428` change documentation and a CI script, not the checker's
source. One cell is not its receipt's verdict: R2's `nfd-nfc-distinct` receipt says `deviates silent`, the
verdict that build gave one key listed for two spellings; the checker now gives `differs` where the two
spellings are one object, as on R2, and the page gives that.

<!-- provenance:end -->

## Reading the tables

A cell names what deviated, silent first, each with its severity. A deviation is **silent** when a client that
follows S3's rules gets wrong output and cannot tell, **stop** when it gets an answer it can see is wrong, and
**minor** when a listing is not harmed. Where a check's findings differ in severity, the cell gives each finding
its own. A check that was skipped or not judged (a key the store refused, an answer it could not give) covers
nothing, and the cell names it. ✓ means every check of the group ran and none deviated. A store that differs
from AWS where AWS promises nothing (**differs**) has it in its notes, not in the cells. `read-only` marks the
groups that a store that cannot be written does not run. Several checks can expose one defect, so the number of
cells filled does not rank stores.

A repeated continuation token is a stop, as a client can see it; where a cell names keys missing beside it, a
listing at another page size, whose tokens did not repeat, left them out.

### Hosted services and servers

| Store | Keys and order | Start keys | Pages | Folders | Versions | Writes |
|---|---|---|---|---|---|---|
| [AWS S3](#aws-s3), `us-east-1` | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ |
| [Cloudflare R2](#cloudflare-r2) | a prefix matches keys by their NFC form (silent); where the NFD and NFC spellings of a name are one object, checks that plant both and expect both listed find one missing (silent); not byte order (stop) | keys at or before the bound returned (stop) | ✓ | a prefix matches folders by their NFC form, and the NFD and NFC spellings of a folder are one (silent); keys and common prefixes not in byte order (stop); one listing answers 500, the rest of `delimiter-spellings` not judged | not run: no versioning | `If-Match` on a missing key is 412 (stop) |
| [Tigris](#tigris) | ✓ | ✓ | text tokens: at `max-keys` 2 keys skipped (silent) and one sent twice (stop); at `max-keys` 1 a token repeats (stop); `max-keys` above 1,000 honored (minor) | a folder marker ends a page as final (silent) | text markers skip entries (silent) | ✓ |
| [MinIO](#minio) | 2 random-corpus keys missing (silent) | inside a folder (silent); 1,024-byte bounds skipped (keys refused) | ✓ | at `max-keys` 1, the page after a common prefix is empty and final (silent); a folder marker ends a page as final (silent) | ✓ | ✓ |
| [Ceph RGW](#ceph-rgw), RADOS | an invalid-UTF-8 prefix echoed raw, not XML (stop) | ✓ | tokens holding control characters, not XML (stop) | ✓ | the echoed `KeyMarker` unencoded, not XML (stop) | `If-Match` with the quoted ETag, and on a missing key, is 412 (stop) |
| [SeaweedFS](#seaweedfs) 4.55 | `//` folded (silent); a 1,024-byte key answers 503, an invalid-UTF-8 prefix 500 (not judged) | 1,024-byte bounds skipped (keys answer 503) | ✓ | ✓ | ✓ | ✓ |
| [versitygw](#versitygw) 1.11.0 | `//` folded (silent); NUL answers 500 (not judged) | 1,024-byte bounds skipped (keys refused) | at `max-keys` 2, where tokens do not repeat, keys missing (silent) and one sent twice (stop); at `max-keys` 1 a token repeats (stop) | ✓ | control characters renamed (silent) | ✓ |
| [Garage](#garage) 2.1.0 | ✓ | ✓ | ✓ | the bound's folder returned (stop) | not run: no versioning | `If-None-Match: *` overwrites; `If-Match` with a wrong ETag, or on a missing key, writes (silent) |

Not yet run with `swath-s3check`: Backblaze B2 (what earlier checks found is under
[S3-compatible stores](s3.md#s3-compatible-stores) on the S3 page) and Wasabi.

### Test emulators

| Store | Keys and order | Start keys | Pages | Folders | Versions | Writes |
|---|---|---|---|---|---|---|
| [LocalStack](#localstack) 4.14.0 | ✓ | compared with keys URL-encoded (silent) | keys missing (silent), then 500; 1,001 keys (minor) | common prefixes out of byte order; the bound's folder returned (stop) | raw markers, not XML (stop) | ✓ |
| [LocalStack](#localstack) 3.8 | ✓ | compared with keys URL-encoded (silent) | at `max-keys` 2, where tokens do not repeat, keys missing (silent) and, with a delimiter, one sent twice (stop); at `max-keys` 1 a token repeats (stop); 1,001 keys (minor) | common prefixes out of byte order; the bound's folder returned (stop) | raw markers, not XML (stop) | `If-Match` with a wrong ETag, or on a missing key, writes (silent) |
| [moto](#moto) 5.2.6.dev0 | ✓ | ✓ | 1,001 keys (minor) | ✓ | `encoding-type` ignored, not XML (stop) | ✓ |
| [s3proxy](#s3proxy) | UTF-16 order (stop) | ✓ | UTF-16 order (stop) | ✓ | ✓ | ✓ |
| `swath-replay` | `key-charset` and `nfd-nfc-distinct` not run (they write) | ✓ | ✓ | ✓ | read-only | read-only |

### What the columns check

Swath relies on each of these when it lists a store ([how](s3.md#s3-compatible-stores)).

- **Keys and order** (`key-charset`, `order-prefix-key`, `order-unnormalized`, `prefix-raw-bytes`,
  `nfd-nfc-distinct`, `prefix-invalid-utf8`, `encoding-roundtrip`, `order-random`). Keys are listed in ascending
  byte order of the key as uploaded, and a key comes back exactly as it was written.
- **Start keys** (the four `start-after-*` checks, `bounds-special`, `long-key-bounds`). `start-after` lists only
  what follows it, wherever it falls, including inside a folder and at a 1,024-byte key. Swath lists key ranges
  in parallel, each from a start key.
- **Pages** (`token-resume`, `page-shape`, `max-keys-cap`). A continuation token resumes right after the page it
  came from, and a page ends early only with a token.
- **Folders** (`delimiter-spellings`, `prefixes-encoded-order`, `delimiter-paginated`, `delimiter-start-after`).
  With a delimiter, keys roll up into common prefixes, in byte order, across pages, and none at or before
  `start-after`.
- **Versions** (the three `versions-*` checks; Swath's `--all-versions`). Versions and delete markers form one
  sequence in key order, newest first, one marked latest a key, and the markers resume where the page ended.
- **Writes** (`conditional-put`, `metadata`; Swath's `-o` to the store). `If-None-Match` and `If-Match` refuse
  what they should, and do not change the object when they refuse.

`swath-s3check list` gives each check's group, basis and rule; `swath-s3check explain CHECK` gives, for a
documented one, the AWS page that states it, and for each what it plants, what it asks, and what each deviation
means for a client.

## The stores

### AWS S3

The control. A run of the build named [above](#how-these-results-are-produced) conformed on all 26 checks,
sending 1,734 PUTs and 1,954 requests in all for its checks. On AWS a key holding NUL is refused, and a signed
request whose prefix is not valid UTF-8 is refused (403), while an unsigned one is read as U+FFFD; the checks
expect both.

### Cloudflare R2

Its listing order is not byte order: a key that is a prefix of another sorts among the keys it begins, and keys
sort by their Unicode NFC form. `start-after`, prefixes and delimiters follow that order and form, so keys are
skipped without a sign. R2 keeps one object for the NFD and NFC spellings of a name, which `nfd-nfc-distinct`
reports as a difference (AWS keeps both, without promising to), while `order-unnormalized`,
`prefixes-encoded-order` and `order-random`, which plant both spellings and expect both listed, report the folded
one as missing (silent).

Differs from AWS: the NFD and NFC spellings of a name are one object; it refuses keys with `.` and `..`
segments.

### Tigris

- The continuation token is the page's last key written as text, so a key holding a character XML cannot carry
  makes the next page skip keys or repeat one.
- The versions listing's `NextKeyMarker` is written the same way, and the page after it is empty and final.
- `prefix=FOLDER/&delimiter=/&max-keys=1` answers the folder's marker alone, marked final, while keys follow.
- A version of a key holding a control character cannot be deleted by id (500), so the versions checks leave
  versions behind there.

Differs from AWS: it stores a 1,025-byte key; its versions listing sends versions before delete markers, not as
one sequence.

### MinIO

MinIO's community repository was archived on 2026-04-25; these results are for the pinned build only. A
`start-after` inside a folder answers an empty or short page marked final while keys remain.

Differs from AWS: it refuses keys with empty, `.` and `..` segments, and 1,024-byte keys.

### Ceph RGW

With `encoding-type=url`, RGW does not encode the `Prefix` and `KeyMarker` it echoes from the request, nor the
continuation tokens, though it encodes the `NextKeyMarker` it sends (the echoed `KeyMarker` of `…/x\x01` comes
back as `…/x&#x01;`, the `NextKeyMarker` before it as `…%2Fx%01`), so a key holding a control character or
U+FFFF comes back as XML that XML 1.0 forbids, which strict parsers refuse; read leniently, those listings are
correct. `If-Match` with the ETag exactly as RGW serves it, quoted, answers 412 (unquoted, 200), and `If-Match`
on a missing key answers 412, not 404.

Four runs with an earlier build of the checker (`fca0386f`), which ended five checks in an error where this one
stops, answered alike: 11, 7 and 1 index shards, and an RGW 19.2.3 against the same cluster, whose OSD (and so
the bucket-index code that runs in it) stayed 19.2.0. They show that the shard count and that RGW release changed
nothing that build saw; they were not judged by the current checker. RGW's experimental SQLite backend
(`dbstore`) fails many more checks; that is not how Ceph is deployed.

### SeaweedFS

A key holding `//` is stored as `/`, so 13 keys of the random corpus came back as 11 others. Once such a key
ending in `//` is deleted, HEAD on it still answers 200 (the folder it made), though nothing lists under its
name; the cleanup counts it deleted.

Differs from AWS: it refuses keys with `.` and `..` segments.

### versitygw

`//` is folded as on SeaweedFS; a key holding a control character is listed in the versions listing with U+FFFD
in its place; a continuation token is repeated. A key that is also a folder could not be deleted while keys under
it remained.

Differs from AWS: it refuses keys with `.` and `..` segments, and 1,024-byte keys; an invalid-UTF-8 prefix is
matched as raw bytes.

### Garage

It does not support versioning. `If-None-Match: *` overwrites an existing key, so it cannot back an exclusive
write.

Differs from AWS: it stores keys holding NUL, and 1,025-byte keys.

### LocalStack

With `encoding-type=url`, both versions compare `start-after` with each key URL-encoded rather than with its
bytes, so after `q:7` they skip `q:8` (encoded `q%3A8`, which sorts before `q:7`). 4.14.0 encodes the bound too;
3.8 compares it as sent, so it also returns keys at or before a bound holding a space or `%`, and skips one after
`a%2Bb`.

Differs from AWS, both versions: it stores keys holding NUL; an invalid-UTF-8 prefix lists nothing; its versions
listing sends delete markers before versions.

### moto

The versions listing ignores `encoding-type=url`.

Differs from AWS: it stores keys holding NUL, and 1,025-byte keys; it refuses a key ending in a newline; an
invalid-UTF-8 prefix lists nothing.

### s3proxy

It lists in UTF-16 order, so a key holding U+FFFF sorts after one holding an emoji.

Differs from AWS: it refuses keys with empty, `.` and `..` segments.

## Corrections and retests

A provider, or anyone, can send a correction or ask for a retest by opening an
[issue](https://github.com/varveio/swath/issues): with the receipt of a run that shows a different answer, the
finding disputed and why, or the version that changes the result. A retest replaces the store's row and its line
above with the new run's date, build and version. How to run the checker and dispute a finding is on
[Check an S3 implementation's listing](s3check.md#dispute-a-finding).
