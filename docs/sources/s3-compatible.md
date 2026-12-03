# S3-compatible stores: what was checked

This page records how S3-compatible stores answer the listing checks of `swath-s3check`, the S3 listing contract
checker. Each result is for one endpoint and configuration, on the date given. It covers the checks that ran,
and certifies nothing else about the store. Stores change without notice: to check yours, see
[Check an S3 implementation's listing](s3check.md). How to list one of these stores with Swath is on the
[Amazon S3 and S3-compatible stores](s3.md#s3-compatible-stores) page; what Swath does about each difference is in
the contributor notes on [the S3 provider](../internals/providers/s3.md#support-and-differences).

Uses no Swath listing code; maintained by Swath's authors.

## How these results are produced

Each row is a run of the checker against the store, with `--costly` and, where the store versions, a versioned
bucket. The table below gives each row's date, the build of the checker as its receipt records it, the store's
version or image, and its configuration. AWS S3 is the control: a check that does not conform there is a fault of
the check, or a change at AWS, not a finding about other stores. Receipts are never edited: a reading that changed
is shown as a new run.

The nine stores the `s3check-local.yml` workflow runs in Docker (MinIO, SILO, SeaweedFS, versitygw, LocalStack 3.8 and 4.14.0, moto, s3proxy and
Garage) are reproduced by `scripts/ci/s3check-local.sh STORE`, which starts the image it pins and runs the checker
as the workflow does; a hosted service by a run with the configuration below
([Check an S3 implementation's listing](s3check.md#run-it-in-five-minutes)); Ceph RGW by its image, with a scratch
bucket and a versioned one.

<!-- provenance:begin -->

| Store | Run (UTC) | Checker build | Version or image | Configuration |
|---|---|---|---|---|
| AWS S3 | 2026-11-30 18:11 | `0.5.0-rc.1.0.20261130181024-236af7b952b8` | the service | `us-east-1`; two scratch buckets, one with versioning on |
| Cloudflare R2 | 2026-11-30 18:18 | `0.5.0-rc.1.0.20261130181024-236af7b952b8` | not disclosed | an account endpoint, region `auto`; one bucket (no versioning) |
| Tigris | 2026-11-30 17:59 | `0.5.0-rc.1.0.20261130174332-ea8aac278523` | not disclosed | `t3.storage.dev`, region `auto`; a scratch bucket, and one with versioning on |
| MinIO | 2026-11-30 20:16 | `devel (5fa9d1c4bc39)` | `cgr.dev/chainguard/minio@sha256:869ca3178831…` | scratch and versioned buckets |
| SILO | 2026-12-03 09:02 | `devel (3ad00cc402a9)` | `RELEASE.2026-11-12T00-00-00Z`, `pgsty/silo@sha256:c20d112390b9…` | scratch and versioned buckets |
| SeaweedFS | 2026-12-03 10:21 | `devel (989f3822e25d)` | 4.56, `chrislusf/seaweedfs@sha256:01e431db4f26…` | the default filer store; scratch and versioned buckets |
| versitygw | 2026-11-30 20:16 | `devel (5fa9d1c4bc39)` | 1.11.0, `versity/versitygw@sha256:8319a530d08d…` | the POSIX backend; scratch and versioned buckets |
| Garage | 2026-11-30 20:16 | `devel (5fa9d1c4bc39)` | 2.1.0, `dxflrs/garage@sha256:4c9b34c113e6…` | SQLite metadata, one node; one bucket (no versioning) |
| LocalStack 4.14.0 | 2026-11-30 20:16 | `devel (5fa9d1c4bc39)` | `localstack/localstack@sha256:3ebc37595918…` | the last tag that starts without an auth token; scratch and versioned buckets |
| LocalStack 3.8 | 2026-11-30 20:16 | `devel (5fa9d1c4bc39)` | `localstack/localstack@sha256:b279c01f4cfb…` | scratch and versioned buckets |
| moto | 2026-11-30 20:16 | `devel (5fa9d1c4bc39)` | 5.2.6.dev0, `motoserver/moto@sha256:344e076f31ad…` | scratch and versioned buckets |
| s3proxy | 2026-11-30 20:16 | `devel (5fa9d1c4bc39)` | `andrewgaul/s3proxy@sha256:5158d3f0ffb7…` | the transient (in-memory) backend; scratch and versioned buckets |
| Ceph RGW | 2026-11-30 20:18 | `0.5.0-rc.1.0.20261130201249-5fa9d1c4bc39` | `quay.io/ceph/demo@sha256:522483cf07cf…` (`latest-squid`): RGW 19.2.0 on BlueStore | a single-node cluster in Docker, the bucket index in 11 shards; scratch and versioned buckets |
| `swath-replay` | – | no receipt | this repository | what the test `TestSwathReplay` asserts of `swath-replay` serving the keys `swath-s3check fixture export` writes, judged by `fixture judge` |

The three hosted services ran builds of the checker made from commits of a branch that are not in `main`'s history;
each is named here by the version string its receipt records. AWS S3 and Cloudflare R2 ran one build from one Linux
host. Tigris ran, from the same host, a build two commits earlier: those commits change how a listing a store
answers with a server error is recorded (not judged, where it was an error of the run) and the report's layout, not
what a check asks or how it judges an answer. The eight stores in Docker ran in one run of the `s3check-local.yml`
workflow on `main`, on GitHub's `ubuntu-latest` runners, with the build that workflow made of the commit
`5fa9d1c4bc39f1bb0095f0a886b0da62a648924f` (`devel` and that hash); each image is the one
`scripts/ci/s3check-local.sh` pins, and every outcome matched the store's expectations file in
`scripts/ci/s3check-expect/`. Ceph RGW ran a build of the same commit, from an arm64 Linux host that ran the image
(amd64) under emulation. SILO ran later, alone, in a run of the same workflow on `main`, with its build of the commit
`3ad00cc402a9c1c7510e9e7e805ffbfdf74b4a68`, which adds SILO to the workflow and changes no check; its outcomes
matched its expectations file too. SeaweedFS ran alone in the same way when its pin moved to 4.56, with the build of
the commit `989f3822e25d5d238ab0a7b4ffad0298e518818a`, which changes only that pin and the header of its expectations
file; its outcomes are those of 4.55 and of its expectations file.

<!-- provenance:end -->

## Reading the tables

A cell names what deviated, silent first, each with its severity. A deviation is **silent** when a client that
follows S3's rules gets wrong output and cannot tell, **stop** when it gets an answer it can see is wrong, and
**minor** when a listing is not harmed. Where a check's findings differ in severity, the cell gives each finding
its own. A check that was skipped (a key the store refused, an answer it could not give) covers nothing, nor
does a listing not judged (one the store answered with a server error while it listed the check's prefix); the
cell names both. ✓ means every check of the group ran and none deviated. A store that differs
from AWS where AWS promises nothing (**differs**) has it in its notes, not in the cells. `read-only` marks the
groups that a store that cannot be written does not run. Several checks can expose one defect, so the number of
cells filled does not rank stores.

A continuation token already followed is a stop, as a client can see it; where a cell names keys missing beside
it, another listing of the check, whose tokens did not repeat, left them out.

### Hosted services and servers

| Store | Keys and order | Start keys | Pages | Folders | Versions | Writes |
|---|---|---|---|---|---|---|
| [AWS S3](#aws-s3), `us-east-1` | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ |
| [Cloudflare R2](#cloudflare-r2) | a prefix matches keys by their NFC form (silent); 2 spellings of `Å` and 4 random-corpus keys missing (silent); not byte order: `a.jpg` after `a.jpg.orig`, keys sorted by their NFC form (stop) | keys at or before the bound returned (stop) | ✓ | a prefix matches folders by their NFC form, and a folder of two spellings is listed once (silent); keys, common prefixes and a folder's marker not in byte order (stop); one listing answers 500 (not judged) | not run: no versioning | `If-Match` on a missing key is 412, not 404 (stop) |
| [Tigris](#tigris) | ✓ | ✓ | at `max-keys` 2, with and without a delimiter, keys missing (silent); a continuation token already followed, and a key sent twice (stop); `max-keys` 1500 answers 1,001 keys (minor) | at `max-keys` 1, a folder's marker answered alone and marked final, its keys missing (silent) | at `max-keys` 3 and 1, entries missing (silent) | ✓ |
| [MinIO](#minio) | 2 random-corpus keys missing (silent) | start-after a folder's name: an empty page marked final, the folder's keys missing (silent); `long-key-bounds` skipped: 1,024-byte keys refused | ✓ | at `max-keys` 1, the page after a common prefix empty and final, 6 entries missing; a folder with its marker, 2 keys missing (silent) | ✓ | ✓ |
| [SILO](#silo) | 2 random-corpus keys missing (silent) | start-after a folder's name: an empty page marked final, the folder's keys missing (silent); `long-key-bounds` skipped: 1,024-byte keys refused | ✓ | at `max-keys` 1, the page after a common prefix empty and final, 6 entries missing; a folder with its marker, 2 keys missing (silent) | ✓ | ✓ |
| [Ceph RGW](#ceph-rgw), RADOS | an invalid-UTF-8 prefix echoed raw, not XML (stop) | ✓ | tokens holding control characters, not XML (stop) | ✓ | the echoed `KeyMarker` unencoded, not XML (stop) | `If-Match` with the quoted ETag, and on a missing key, is 412 (stop) |
| [SeaweedFS](#seaweedfs) 4.56 | `d//x` listed as `d/x`, and 13 random-corpus keys as 11 others (silent); a 1,024-byte key answers 503 (not judged); `prefix-invalid-utf8` skipped: an invalid-UTF-8 prefix answers 500 (not judged) | `long-key-bounds` skipped: 1,024-byte keys answer 503 | ✓ | ✓ | ✓ | ✓ |
| [versitygw](#versitygw) 1.11.0 | `d//x` listed as `d/x`, and 13 random-corpus keys as 11 others (silent); a key holding NUL answers 500 (not judged) | `long-key-bounds` skipped: 1,024-byte keys refused | at `max-keys` 2, with and without a delimiter, keys missing (silent); a continuation token already followed, and a key sent twice (stop) | ✓ | a key holding a control character listed with U+FFFD in its place: its entries missing, others listed (silent) | ✓ |
| [Garage](#garage) 2.1.0 | ✓ | ✓ | ✓ | start-after `g/` and `g/1` return the folder `g/` (stop) | not run: no versioning | `If-None-Match: *` on an existing key, and `If-Match` with a wrong ETag or on a missing key, write (silent) |

Not yet run with `swath-s3check`: Backblaze B2 (what earlier checks found is in the contributor notes on
[the S3 provider](../internals/providers/s3.md#s3-compatible-stores)) and Wasabi.

### Test emulators

| Store | Keys and order | Start keys | Pages | Folders | Versions | Writes |
|---|---|---|---|---|---|---|
| [LocalStack](#localstack) 4.14.0 | ✓ | start-after `q9` misses `q:7` and `q:8` (silent); start-after `q:7` returns `q0` (stop) | at `max-keys` 1 and 2, keys missing (silent); one listing answers 500 (not judged); `max-keys` 1500 answers 1,001 keys (minor) | common prefixes not in byte order; the bound's folder returned (stop) | `NextKeyMarker` holds what XML 1.0 cannot carry under `encoding-type=url` (stop) | ✓ |
| [LocalStack](#localstack) 3.8 | ✓ | after `q:7`, `q9` and `a%2Bb`, keys missing (silent); a bound holding a space or `%` returns keys at or before it (stop) | at `max-keys` 2, with and without a delimiter, keys missing (silent); a continuation token already followed, and with a delimiter a key sent twice (stop); `max-keys` 1500 answers 1,001 keys (minor) | common prefixes not in byte order; the bound's folder returned (stop) | `NextKeyMarker` holds what XML 1.0 cannot carry under `encoding-type=url` (stop) | `If-Match` with a wrong ETag, or on a missing key, writes (silent) |
| [moto](#moto) 5.2.6.dev0 | ✓ | ✓ | `max-keys` 1500 answers 1,001 keys (minor) | ✓ | `Key` and `NextKeyMarker` hold what XML 1.0 cannot carry under `encoding-type=url` (stop) | ✓ |
| [s3proxy](#s3proxy) | not byte order: `A\uffff` after `A😀가;` (stop) | ✓ | not byte order: `q\uffff` after `q😀` (stop) | ✓ | ✓ | ✓ |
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

These columns group the checks for this page; `swath-s3check list` gives each check's own group, which `--only`
and `--skip` take, with its basis and rule; `swath-s3check explain CHECK` gives, for a
documented one, the AWS page that states it, and for each what it plants, what it asks, and what each deviation
means for a client.

## The stores

A store's notes name what the run found beyond its cells: what differs from AWS where AWS promises nothing, what
was not judged, and the fixture keys a check that was judged went without because the store refused them.

### AWS S3

The control. On 2026-11-30 all 26 checks conformed. The checks sent 1,954 requests, 1,734 of them PUTs; the
preflight 7, and the cleanup 3,474, which deleted everything the run wrote. On AWS a key holding NUL is refused, and
a signed request whose prefix is not valid UTF-8 is refused (403), while an unsigned one is read as U+FFFD; the
checks expect both.

### Cloudflare R2

Its listing order is not byte order: a key that is a prefix of another sorts among the keys it begins (`a.jpg`
after `a.jpg.orig`), and keys sort by their Unicode NFC form. `start-after`, prefixes and delimiters follow that
order and form, so keys are skipped without a sign. Cloudflare does not document this order, as far as we found:
its S3 API page says nothing of order, and its Workers API reference says of that API's own listing "The returned
list of objects is ordered lexicographically."
([Workers API reference](https://developers.cloudflare.com/r2/api/workers/workers-api-reference/), read 2026-11-30).

R2 keeps one object for the NFD and NFC spellings of a name. That is its documented design: "Based on feedback
from our users, we have chosen to NFC-normalize key names before storing by default." ([Unicode
interoperability](https://developers.cloudflare.com/r2/reference/unicode-interoperability/), read 2026-11-30). A
GET of the NFD spelling returns what was uploaded under the NFC one, and the listing holds one key for both: the
NFC spelling, which the check uploads last, as Cloudflare says a listing returns the last one uploaded.
`nfd-nfc-distinct` reports the folding as a difference (AWS keeps both, without promising to).
`order-unnormalized`, `prefixes-encoded-order` and `order-random` plant both spellings and expect two keys listed;
R2, by that design, holds one object for both, so one of the two names is not in the listing, and no answer says
so. The checks report that name as missing (silent), which is what a client written for S3's rules meets.

One delimited listing of `delimiter-spellings` answered 500 `InternalError` while the check's prefix listed; the
check's other listings were judged.

`If-Match` on a missing key answers 412, where S3 answers 404. Cloudflare documents it: its table of conditions
gives "Fails" for `If-Match` "If the key does not exist", and "When a condition is not met, R2 returns a `412`
status code"
([Conditional operations](https://developers.cloudflare.com/r2/api/s3/conditional-operations/), read 2026-11-30).

Differs from AWS: the NFD and NFC spellings of a name are one object; it refuses keys with a `.` or `..` segment
or ending in `.` or `..`, answering 403 `SignatureDoesNotMatch`. `order-random` was judged without the 3 corpus
keys it refused that way.

### Tigris

- The continuation token is the page's last key written as text, a control character in it replaced by U+FFFD,
  so the next page skips keys or repeats one.
- The versions listing's `NextKeyMarker` is written the same way, and the listing continued from it misses
  entries.
- `prefix=FOLDER/&delimiter=/&max-keys=1` answers the folder's marker alone, marked final, while its keys follow.
- The cleanup could not delete six versions of keys holding a control character: DELETE by version id answered
  500 `InternalError`, or nothing within the request timeout; the store may still hold them.

Differs from AWS: it stores a 1,025-byte key; its versions listing does not send Version and DeleteMarker entries
as one sequence in key order (the first difference at entry 3).

### MinIO

MinIO's community repository was archived on 2026-04-25; these results are for the pinned build only. A
`start-after` inside a folder answers an empty page marked final while the folder's keys remain, and at `max-keys`
1 the page after a common prefix is empty and final.

Differs from AWS: it refuses keys with an empty, `.` or `..` segment, ending in `.` or `..`, and of 1,024 bytes
(400 `XMinioInvalidObjectName` or `XMinioInvalidResourceName`). `order-random` was judged without the 16 corpus keys
it refused that way. MinIO documents two of these limits
([thresholds](https://github.com/minio/docs/blob/main/source/operations/concepts/thresholds.rst), read 2026-11-30):
a maximum of 255 for "each ``/`` separated segment of an object name", which the checks' 1,024-byte keys exceed (a
long last segment), with 1,024 for the name itself; and "On Unix-like operating systems, objects with a path name
of ``.``, ``..``, or ``/`` return an error of ``file access denied``."

### SILO

SILO, formerly `pgsty/minio`, is a community fork of MinIO. The pinned SILO and MinIO builds have the same verdict
and severity on every check, and the same differences from AWS. The `start-after` defect is tracked in
[pgsty/silo#363](https://github.com/pgsty/silo/issues/363).

### Ceph RGW

With `encoding-type=url`, RGW does not encode the `Prefix` and `KeyMarker` it echoes from the request, nor the
continuation tokens, though it encodes the `NextKeyMarker` it sends (the echoed `KeyMarker` of `…/x\x01` comes
back as `…/x&#x01;`, the `NextKeyMarker` before it as `…%2Fx%01`), so a key holding a control character or U+FFFF
comes back as XML that XML 1.0 forbids, which strict parsers refuse. Read leniently on 2026-11-29, those listings
were correct; the checker stops at the first answer it cannot parse. `If-Match` with the ETag exactly as RGW
serves it, quoted, answers 412 (unquoted it answered 200 on 2026-11-29, a request the checker no longer sends),
and `If-Match` on a missing key answers 412, not 404.

Four runs on 2026-11-29 with an earlier build of the checker (`fca0386f`), which ended five checks in an error
where later builds stop, answered alike: 11, 7 and 1 index shards, and an RGW 19.2.3 against the same cluster,
whose OSD (and so the bucket-index code that runs in it) stayed 19.2.0. They show that the shard count and that
RGW release changed nothing that build saw; they were not judged by a later checker. RGW's experimental SQLite
backend (`dbstore`) fails many more checks; that is not how Ceph is deployed.

### SeaweedFS

A key holding `//` is stored as `/`: `d//x` is listed as `d/x`, and 13 keys of the random corpus came back as 11
others; a write or delete through the `//` spelling changes the other key
([seaweedfs#11908](https://github.com/seaweedfs/seaweedfs/issues/11908)). An empty object with a 1,024-byte key
answered 503 `ServiceUnavailable` ([seaweedfs#13347](https://github.com/seaweedfs/seaweedfs/issues/13347)), so
`key-charset` names it not judged and `long-key-bounds` is skipped; a listing with an invalid-UTF-8 prefix answered
500 `InternalError` while the check's prefix listed
([seaweedfs#13348](https://github.com/seaweedfs/seaweedfs/issues/13348)), so `prefix-invalid-utf8` is skipped.

Differs from AWS: it refuses keys with a `.` or `..` segment or ending in `.` or `..` (400 `InvalidRequest`).
`order-random` was judged without 5 corpus keys it refused (400 `InvalidRequest`, 409 `ExistingObjectIsFile`).

SeaweedFS's source states the folding, in a comment: "NormalizeObjectKey normalizes object keys by removing
duplicate slashes and converting backslashes."
([header.go](https://github.com/seaweedfs/seaweedfs/blob/760f88e29488/weed/s3api/s3_constants/header.go), read
2026-11-30); its wiki does not mention it, as far as we found. The wiki's comparison with Amazon S3 does give "Same
path for both a file and a folder" as "No" for SeaweedFS
([Amazon S3 API](https://github.com/seaweedfs/seaweedfs/wiki/Amazon-S3-API), read 2026-11-30), which is the 409
above.

### versitygw

`//` is folded as on SeaweedFS. A key holding a control character is listed in the versions listing with U+FFFD in
its place. A continuation token is repeated, and where it is not, keys are missing. A key holding NUL answered 500
`InternalError`, so `key-charset` names it not judged.

Differs from AWS: it refuses keys with a `.` or `..` segment or ending in `.` or `..` (400), and 1,024-byte keys
(400 `KeyTooLongError`), so `long-key-bounds` is skipped; a prefix that is not valid UTF-8 (`\xc3`) lists `éy`,
where AWS reads it as U+FFFD. `order-random` was judged without 9 corpus keys it refused (400, 409
`ObjectParentIsFile`). versitygw documents the last for its POSIX backend: "A regular file used where a parent
directory is needed returns `ObjectParentIsFile`."
([POSIX backend](https://github.com/versity/versitygw/wiki/POSIX-Backend), read 2026-11-30).

### Garage

It does not support versioning, so the versions checks did not run; Garage documents it: "Garage does not (yet)
support object versioning."
([S3 compatibility status](https://garagehq.deuxfleurs.fr/documentation/reference-manual/s3-compatibility/), read
2026-11-30). `If-None-Match: *` overwrites an existing key, so it cannot back an exclusive write.

Differs from AWS: it stores keys holding NUL, and 1,025-byte keys.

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

## What the stores document

Where a store's own documentation states a behavior reported here, the store's notes above quote it, with the
date it was read. That does not change a verdict: a check reports what a client that follows S3's rules meets,
whether or not the store says so. For every other deviation on this page we found no statement in the store's
documentation (Cloudflare R2, Tigris, MinIO, Ceph RGW, SeaweedFS, versitygw and Garage, read on 2026-11-30;
SeaweedFS's `//` folding is stated in its source, not in its wiki); a pointer to one is a correction we want.

## Corrections and retests

A provider, or anyone, can send a correction or ask for a retest by opening an
[issue](https://github.com/varveio/swath/issues): with the receipt of a run that shows a different answer, the
finding disputed and why, or the version that changes the result. A retest replaces the store's row and its line
above with the new run's date, build and version. How to run the checker and dispute a finding is on
[Check an S3 implementation's listing](s3check.md#dispute-a-finding).
