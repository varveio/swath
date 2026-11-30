# S3-compatible stores: what was checked

Swath lists any store that answers S3's `ListObjectsV2` as AWS does. This page records how the stores tested
so far answer, as `swath-s3check`, the S3 listing contract checker, measured them, and what Swath does about
each difference. How to list a store is on the [Amazon S3 and S3-compatible stores](s3.md) page.

Each result is for one endpoint and configuration, on the date given. It covers the checks that ran, and
certifies nothing else about the store. Stores change without notice; [check yours](#check-your-store).

## What Swath needs from a store

- **Key order.** Keys are listed in ascending byte order of the key as uploaded, and a key comes back exactly
  as it was written.
- **Start keys.** `start-after` lists only what follows it, wherever it falls, including inside a folder and
  at a 1,024-byte key. Swath lists key ranges in parallel, each from a start key.
- **Pages.** A continuation token resumes right after the page it came from, and a page ends early only with a
  token.
- **Folders.** With a delimiter, keys roll up into common prefixes, in byte order, across pages, and none at or
  before `start-after`.
- **Versions** (`--all-versions`). Versions and delete markers form one sequence in key order, newest first,
  one marked latest a key, and the markers resume where the page ended.
- **Conditional writes** (`-o` to the store). `If-None-Match` and `If-Match` refuse what they should, and do
  not change the object when they refuse.

## Results

A cell says what deviated or differed. ✓ means every check of the group that ran there conformed; a check
that was skipped or not judged (a key the store refused, an answer it could not give) covers nothing, and a
cell names it rather than count it as a pass; `read-only` marks the groups a store that cannot be written
does not run. A deviation is **silent** when a
client that follows S3's rules gets wrong output and cannot tell, **stop** when it gets an answer it can see is
wrong, and **minor** when a listing is not harmed. **Differs** is unlike AWS where AWS promises nothing. Every
row but AWS S3's comes from a run of the checker at `b9219428` on 2026-11-29, 20:20 to 21:00 UTC, from one
4-vCPU Linux host, with `-costly` and a versioned bucket where the store versions; the local stores ran the
images pinned in `scripts/ci/s3check-local.sh` or listed under [The stores](#the-stores), and the hosted
services do not disclose their versions.

| Store | Keys and order | Start keys | Pages | Folders | Versions | Writes |
|---|---|---|---|---|---|---|
| [AWS S3](#aws-s3), `us-east-1` | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ |
| [Cloudflare R2](#cloudflare-r2) | not byte order (stop); NFC look-alikes are one object (differs), so keys are missing from listings (silent); refuses `.` and `..` segments (differs) | keys at or before the bound returned (stop) | ✓ | NFD and NFC folders merged (silent); a marker after its folder's keys (stop); one listing answers 500 | no versioning | `If-Match` on a missing key is 412 (stop) |
| [Tigris](#tigris) | stores a 1,025-byte key (differs) | ✓ | text tokens skip keys (silent), and repeat tokens and a key (stop); `max-keys` above 1,000 honored (minor) | a folder marker ends a page as final (silent) | text markers skip entries; versions and markers not one sequence (silent) | ✓ |
| [MinIO](#minio) | 2 random-corpus keys missing (silent); refuses empty, `.` and `..` segments and 1,024-byte keys (differs) | inside a folder (silent); 1,024-byte bounds skipped (keys refused) | ✓ | a folder marker ends a page as final (silent) | ✓ | ✓ |
| [Ceph RGW](#ceph-rgw), RADOS | an invalid-UTF-8 prefix echoed raw, not XML (stop) | ✓ | tokens holding control characters, not XML (stop) | ✓ | the echoed `KeyMarker` unencoded, not XML (stop) | `If-Match` with the quoted ETag, and on a missing key, is 412 (stop) |
| [LocalStack](#localstack) 4.14.0 | stores NUL; an invalid-UTF-8 prefix lists nothing (differs) | byte order (silent) | keys missing (silent), then 500; 1,001 keys (minor) | common prefixes out of byte order; the bound's folder returned (stop) | raw markers, not XML (stop); delete markers before versions (differs) | ✓ |
| [LocalStack](#localstack) 3.8 | stores NUL; an invalid-UTF-8 prefix lists nothing (differs) | byte order; `start-after` decoded twice (silent) | repeated tokens, a key sent twice (stop); at `max-keys` 2, where tokens do not repeat, keys missing (silent); 1,001 keys (minor) | common prefixes out of byte order; the bound's folder returned (stop) | raw markers, not XML (stop); delete markers before versions (differs) | `If-Match` with a wrong ETag, or on a missing key, writes (silent) |
| [SeaweedFS](#seaweedfs) 4.55 | `//` folded (silent); refuses `.` and `..` segments (differs); a 1,024-byte key answers 503, an invalid-UTF-8 prefix 500 (not judged) | 1,024-byte bounds skipped (keys answer 503) | ✓ | ✓ | ✓ | ✓ |
| [versitygw](#versitygw) 1.11.0 | `//` folded (silent); refuses `.` and `..` segments and 1,024-byte keys (differs); NUL answers 500 (not judged); an invalid-UTF-8 prefix matched as raw bytes (differs) | 1,024-byte bounds skipped (keys refused) | repeated tokens, a key sent twice (stop); at `max-keys` 2, where tokens do not repeat, keys missing (silent) | ✓ | control characters renamed (silent) | ✓ |
| [Garage](#garage) 2.1.0 | stores NUL and 1,025-byte keys (differs) | ✓ | ✓ | the bound's folder returned (stop) | no versioning | `If-None-Match: *` overwrites; `If-Match` with a wrong ETag, or on a missing key, writes (silent) |
| [moto](#moto) 5.2.6.dev0 | stores NUL and 1,025-byte keys; refuses a key ending in a newline; an invalid-UTF-8 prefix lists nothing (differs) | ✓ | 1,001 keys (minor) | ✓ | `encoding-type` ignored, not XML (stop) | ✓ |
| [s3proxy](#s3proxy) | UTF-16 order (stop); refuses empty, `.` and `..` segments (differs) | ✓ | UTF-16 order (stop) | ✓ | ✓ | ✓ |
| `swath-replay` | `key-charset` and `nfd-nfc-distinct` skipped (they write); the rest ✓ | ✓ | ✓ | ✓ | read-only | read-only |

Not yet run with `swath-s3check`: Backblaze B2 (what earlier checks found is under
[S3-compatible stores](s3.md#s3-compatible-stores) on the S3 page) and Wasabi.

The groups: **keys and order** is `key-charset`, `order-prefix-key`, `order-unnormalized`, `prefix-raw-bytes`,
`nfd-nfc-distinct`, `prefix-invalid-utf8`, `encoding-roundtrip` and `order-random`; **start keys** is the four
`start-after-*` and `bounds-special` checks and `long-key-bounds`; **pages** is `token-resume`, `page-shape`
and `max-keys-cap`; **folders** is `delimiter-spellings`, `prefixes-encoded-order`, `delimiter-paginated` and
`delimiter-start-after`; **versions** is the three `versions-*` checks; **writes** is `conditional-put` and
`metadata`. `swath-s3check -list` gives each check's rule and, for a documented one, the AWS page that states it.

AWS S3's row comes from a run of the checker at `fca0386f`, earlier that day; a run at `b9219428` is pending.
Since `fca0386f` the checker reports an entry at or before `start-after` as a stop,
not silent, a 200 whose body holds what XML 1.0 cannot carry as a stop, not an error (the checks ask for
`encoding-type=url`, under which AWS encodes what it returns; without it AWS
[warns](https://docs.aws.amazon.com/AmazonS3/latest/API/API_ListObjectVersions.html) that such keys can make a
response XML 1.0 parsers refuse), the three rules AWS documents (1,000 keys a page; no common prefix at or
before `start-after`; common prefixes in byte order) as deviations, not differences, and Garage's 403 to a
signed invalid-UTF-8 prefix, when the same credentials list a valid one, as the refusal AWS gives, so it
conforms. Those readings apply to the AWS row as well. Since `b9219428` the checker reports a store that holds
the NFD and NFC spellings of a name as one key (`nfd-nfc-distinct`, whose basis is established) as a
difference, not a silent deviation; the R2 cell uses that reading. A repeated continuation token is a stop, as
a client can see it; where the table says keys are missing beside it, a listing at another page size, whose
tokens did not repeat, left them out.

## The stores

### AWS S3

The reference. Two scratch buckets in `us-east-1`, one with versioning on, signed with temporary credentials:
all 27 checks of that run conform (1,734 PUTs, 1,954 requests; one of them, a race of a plain PUT with a
multipart upload, has since been removed). A check that fails on AWS needs investigating: the check, or AWS, has
changed. The first run on AWS corrected two checks: AWS refuses a key holding NUL, and a signed request whose
prefix is not valid UTF-8 is refused (403), while unsigned it is read as U+FFFD.

### Cloudflare R2

An account endpoint, region `auto`, no versioning. Its listing order is not byte order: a key that is a prefix
of another sorts among the keys it begins, and keys sort by their Unicode NFC form. `start-after`, prefixes and
delimiters follow that order and form, so keys are skipped without a sign. **Swath lists R2 folder by folder**
by default ([Cloudflare R2](s3.md#cloudflare-r2)), which these checks do not exercise. By key ranges, one live
listing of 40 folders, each with a marker, exited 0 with all 40 markers missing.

### Tigris

`t3.storage.dev`, region `auto`, a scratch bucket and one with snapshots (so versioning) on.

- The continuation token is the page's last key written as text, so a key holding a character XML cannot carry
  makes the next page skip keys or repeat one. **Swath checks such tokens** on listings by key ranges
  ([S3-compatible stores](s3.md#s3-compatible-stores)).
- The versions listing's `NextKeyMarker` is written the same way, and the page after it is empty and final.
  Swath's versions listing does not check this: `--all-versions` on Tigris can miss entries.
- `prefix=FOLDER/&delimiter=/&max-keys=1` answers the folder's marker alone, marked final, while keys follow.
- A version of a key holding a control character cannot be deleted by id (500), so the versions checks leave
  versions behind there.

### MinIO

The image `bench/minio.sh` pins (`cgr.dev/chainguard/minio`), in Docker. MinIO's community repository was
archived on 2026-04-25; these results are for that build only. A `start-after` inside a folder answers an empty
or short page marked final while keys remain: **Swath checks such pages** and stops the run with `omitted_keys`
when the keys stay missing ([S3-compatible stores](s3.md#s3-compatible-stores)); a versions listing is not
checked that way.

### Ceph RGW

A single-node cluster in Docker (`quay.io/ceph/demo:latest-squid`: RGW 19.2.0 on BlueStore, and RGW 19.2.3
against the same cluster), the bucket index in 11, 7 and 1 shards: the same results each time, and 20 checks
conform. With `encoding-type=url`, RGW does not encode the `Prefix` and `KeyMarker` it echoes from the request,
nor the continuation tokens, though it encodes the `NextKeyMarker` it sends (the echoed `KeyMarker` of
`…/x\x01` comes back as `…/x&#x01;`, the `NextKeyMarker` before it as `…%2Fx%01`), so a key holding a control
character or U+FFFF comes back as XML that XML 1.0 forbids, which strict parsers refuse; read leniently, those
listings are correct. `If-Match` with the ETag exactly as RGW serves it,
quoted, answers 412 (unquoted, 200), and `If-Match` on a missing key answers 412, not 404. RGW's experimental
SQLite backend (`dbstore`) fails many more checks; that is not how Ceph is deployed.

### LocalStack

`localstack/localstack:3.8` and `4.14.0`, the last tag that starts without an auth token. 3.8 decodes
`start-after` twice, so a key holding `%` used as a start key skips keys; 4.14.0 does not.

### SeaweedFS

4.55, the default filer store. A key holding `//` is stored as `/`, so 13 keys of the random corpus came back
as 11 others. Once such a key ending in `//` is deleted, HEAD on it still answers 200 (the folder it made),
though nothing lists under its name; the cleanup counts it deleted.

### versitygw

1.11.0, the POSIX backend. `//` is folded as on SeaweedFS; a key holding a control character is listed in the
versions listing with U+FFFD in its place; a continuation token is repeated. A key that is also a folder could
not be deleted while keys under it remained.

### Garage

2.1.0, SQLite metadata, one node. It does not support versioning. `If-None-Match: *` overwrites an existing
key, so it cannot back an exclusive write.

### moto

5.2.6.dev0. The versions listing ignores `encoding-type=url`.

### s3proxy

The transient (in-memory) backend. It lists in UTF-16 order, so a key holding U+FFFF sorts after one holding
an emoji.

## Check your store

```bash
go build -o swath-s3check ./cmd/swath-s3check
./swath-s3check -list
./swath-s3check -endpoint https://STORE -region REGION -bucket SCRATCH \
  -versions-bucket SCRATCH-VERSIONED -costly -receipt run.json
```

It writes small fixtures under a fresh prefix of the scratch buckets, deletes exactly what it wrote, and then
lists that prefix: whatever is still there is named, and deleted only if it is a key the run wrote; it
prints a verdict for each check, and with `-v`, for each check that does not conform, its rule and every
finding. `-receipt` keeps each check's
requests and the store's answers (bodies cut at 64 KiB; request headers and bodies, and the preflight's and the
cleanup's exchanges, are not kept), with signing echoes, owner ids, the run's keys and session tokens, and
account-like host labels scrubbed (a scrub aimed at those, not a guarantee; the receipt is written readable by
its owner only). Exit status 0 means no check that ran deviated or erred:
each conforms, differs or was skipped, and a skipped check (the versions checks without `-versions-bucket`)
covers nothing. 1 means one deviates; a check's listing that gets no answer within `-timeout` (30 s) counts as
the store deviating (a stop), not as an error. 2 means an error of the run: a check not judged, any other answer
lost (a write's or a read's, a cut connection, a request of the preflight or the cleanup), or objects it could not
show deleted; for those it keeps the journal and prints the command that finishes the cleanup, naming the program
as it was run (under `go run`, `go run`), as it does after `-keep` for what the run kept. `-cleanup` takes only
the flags that say where the buckets are, and `-report` none. `go run` reports any failure as 1, so build the binary to tell them apart. A store that can only be listed is checked on a fixture: `-fixture FILE -root ROOT` writes the keys,
and `-read-only -root ROOT` judges them. How the checks and the cleanup work is in the
[S3 internals](../internals/providers/s3.md#store-conformance). From a checkout,
`scripts/ci/s3check-local.sh` runs it against MinIO, SeaweedFS or versitygw in Docker, as the manual
`s3check-local.yml` workflow does, and passes only when the checks that deviate are the ones it expects of
that store's pinned image.

`-report run.json > report.md` turns a receipt into a Markdown report for the store's provider: what Swath and
the checker are, the run, each check that did not conform (its rule, the AWS page that states a documented one,
and the requests and answers behind it), and the command that repeats it. It reads only the receipt, so it needs no credentials.

For the breadth of the S3 API beyond listing, see Ceph's
[`s3-tests`](https://github.com/ceph/s3-tests) and Tigris's
[`s3-api-compat-tests`](https://github.com/tigrisdata-community/s3-api-compat-tests).

A result for a store not listed here, or a correction, is welcome as an issue with the receipt.
