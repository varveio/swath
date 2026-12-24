# S3 listing check results

<a id="s3-compatible-stores-what-was-checked"></a>

Can a client that follows S3's rules trust the keys this endpoint returns? Read across the row for your store, then follow its name for the findings. Each row applies to one configuration and date. To use Swath with the store, see [S3-compatible stores](s3-endpoints.md#s3-compatible-stores). For Swath's handling of differences, see [the S3 provider](../internals/providers/s3.md#support-and-differences).

## How these results are produced

Each receipt-backed run selected the full catalog with `--costly`, a 30 s timeout and a second, versioned bucket where supported. The replay row comes from a read-only test with no receipt. AWS S3 is the control. A check that fails there needs investigation for a checker defect or an AWS change.

The checker uses no Swath listing code. During the checks it sends one request at a time. The largest fixture has 1,001 keys. A pass covers the completed checks on that endpoint, configuration and date. It does not establish behavior at scale, with concurrent clients, in another region or bucket configuration, or for other S3 operations. A skipped check covers nothing. Receipts are never edited: a changed reading is a new run.

The [per-store runner](../../scripts/ci/s3check-local.sh) starts the ten pinned Docker configurations below. For Ceph, use the listed cluster configuration. TrueNAS has no container: install the listed release. For a hosted service, use its endpoint, region and buckets with the [checker quickstart](s3check.md#run-it-in-five-minutes).

The raw receipts are outside this repository. See the [dated counts and previous runs](../internals/measurements.md#s3-compatible-store-conformance-swath-s3check-2026-11-30), the [eight Docker reruns](https://github.com/varveio/swath/actions/runs/46504213304), the [SILO run](https://github.com/varveio/swath/actions/runs/47071968198) and the [SeaweedFS 4.56 run](https://github.com/varveio/swath/actions/runs/47085209111).

<!-- provenance:begin -->

| Store | Run (UTC) | Checker build | Version or image | Configuration |
|---|---|---|---|---|
| AWS S3 | 2026-11-30 18:11 | `0.5.0-rc.1.0.20261130181024-236af7b952b8` | the service | `us-east-1`; two scratch buckets, one with versioning on |
| Cloudflare R2 | 2026-11-30 18:18 | `0.5.0-rc.1.0.20261130181024-236af7b952b8` | not disclosed | an account endpoint, region `auto`; one bucket (no versioning) |
| Tigris | 2026-11-30 17:59 | `0.5.0-rc.1.0.20261130174332-ea8aac278523` | not disclosed | `t3.storage.dev`, region `auto`; a scratch bucket, and one with versioning on |
| Wasabi | 2026-12-23 13:38 | `0.6.1-0.20261223133741-d04f47ff57c2` | not disclosed; `WasabiS3/8.1.394-2026-10-30-fdbea752db` in its `Server` header | `s3.us-east-1.wasabisys.com`; two scratch buckets, one with versioning on |
| DigitalOcean Spaces | 2026-12-23 13:41 | `0.6.1-0.20261223133741-d04f47ff57c2` | not disclosed; DigitalOcean says it runs on Ceph | `nyc3.digitaloceanspaces.com`, signed for `us-east-1`; two scratch buckets, one with versioning on |
| Backblaze B2 | 2026-12-23 13:39 | `0.6.1-0.20261223133741-d04f47ff57c2` | not disclosed | `s3.us-east-005.backblazeb2.com`; two scratch buckets, both versioned, B2's default |
| MinIO | 2026-11-30 20:16 | `devel (5fa9d1c4bc39)` | `cgr.dev/chainguard/minio@sha256:869ca3178831…` | scratch and versioned buckets |
| SILO | 2026-12-08 07:52 | `devel (62e49f531ba9)` | `RELEASE.2026-12-07T07-00-00Z`, `pgsty/silo@sha256:03a0c8c46c8d…` | scratch and versioned buckets |
| SeaweedFS | 2026-12-08 07:51 | `devel (62e49f531ba9)` | 4.57, `chrislusf/seaweedfs@sha256:ac75168c58bd…` | the default filer store; scratch and versioned buckets |
| versitygw | 2026-11-30 20:16 | `devel (5fa9d1c4bc39)` | 1.11.0, `versity/versitygw@sha256:8319a530d08d…` | the POSIX backend; scratch and versioned buckets |
| Garage | 2026-11-30 20:16 | `devel (5fa9d1c4bc39)` | 2.1.0, `dxflrs/garage@sha256:4c9b34c113e6…` | SQLite metadata, one node; one bucket (no versioning) |
| LocalStack 4.14.0 | 2026-11-30 20:16 | `devel (5fa9d1c4bc39)` | `localstack/localstack@sha256:3ebc37595918…` | the last tag that starts without an auth token; scratch and versioned buckets |
| LocalStack 3.8 | 2026-11-30 20:16 | `devel (5fa9d1c4bc39)` | `localstack/localstack@sha256:b279c01f4cfb…` | scratch and versioned buckets |
| moto | 2026-11-30 20:16 | `devel (5fa9d1c4bc39)` | 5.2.6.dev0, `motoserver/moto@sha256:344e076f31ad…` | scratch and versioned buckets |
| s3proxy | 2026-11-30 20:16 | `devel (5fa9d1c4bc39)` | `andrewgaul/s3proxy@sha256:5158d3f0ffb7…` | the transient (in-memory) backend; scratch and versioned buckets |
| Apache Ozone | 2026-12-18 15:16 | `devel (1bba4c2c80b0)` | 2.1.0, `apache/ozone@sha256:431e296dab0c…` | SCM, OM, one datanode and the gateway in one container, replication 1, `LANG=C.utf8`; one bucket (no versioning) |
| Ceph RGW | 2026-11-30 20:18 | `0.5.0-rc.1.0.20261130201249-5fa9d1c4bc39` | `quay.io/ceph/demo@sha256:522483cf07cf…` (`latest-squid`): RGW 19.2.0 on BlueStore | a single-node cluster in Docker, the bucket index in 11 shards; scratch and versioned buckets |
| TrueNAS | 2026-12-18 11:50 | `devel (8506a81af0be)` | 27.0.0 Community Edition, `s3d` 0.1.0 | a virtual machine, one ZFS pool, the service's defaults; one bucket (versioning needs a license) |
| `swath-replay` | – | no receipt | this repository | what the test `TestSwathReplay` asserts of `swath-replay` serving the keys `swath-s3check fixture export` writes, judged by `fixture judge` |

AWS S3, Cloudflare R2 and Tigris ran builds of the checker made from commits of a branch that are not in `main`'s history;
each is named here by the version string its receipt records. AWS S3 and Cloudflare R2 ran one build from one Linux
host. Tigris ran, from the same host, a build two commits earlier: those commits change how a listing a store
answers with a server error is recorded (not judged, where it was an error of the run) and the report's layout, not
what a check asks or how it judges an answer. The eight stores in Docker ran in one run of the `s3check-local.yml`
workflow on `main`, on GitHub's `ubuntu-latest` runners, with the build that workflow made of the commit
`5fa9d1c4bc39f1bb0095f0a886b0da62a648924f` (`devel` and that hash); each image is the one
`scripts/ci/s3check-local.sh` pins, and every outcome matched the store's expectations file in
`scripts/ci/s3check-expect/`. Ceph RGW ran a build of the same commit, from an arm64 Linux host that ran the image
(amd64) under emulation. SILO (`RELEASE.2026-12-07T07-00-00Z`) and SeaweedFS (`4.57`) ran individually in
`s3check-local.yml` on 2026-12-08 with commit `62e49f53` (changing only those two image pins; no checker changes),
verifying upstream fixes for `pgsty/silo#363`, `pgsty/silo#373`, `seaweedfs#13347` and `seaweedfs#13348`.
TrueNAS ran a build of `main`'s commit `8506a81a` from a Linux host, against a 27.0.0 install in a virtual machine
on that host under QEMU's software emulation; no workflow reruns it. Wasabi ran a build of commit
`d04f47ff` from a Linux host, whose `token-resume` also plants keys holding `%`, `+` and a space; runs of `10b6a034`
the same day there and in `eu-central-1` gave the same outcomes. Backblaze B2 and DigitalOcean Spaces
ran the same build from the same host. The other stores' receipts predate those keys.

<!-- provenance:end -->

The [earlier receipts](../internals/measurements.md#s3-compatible-store-conformance-swath-s3check-2026-11-29) used earlier rules. For example, R2's November 29 receipt called NFC folding `deviates silent`; the current distinct-spellings check calls it `differs`. The earlier AWS control also included a since-retired multipart race.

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
| <a id="aws-s3"></a>[AWS S3](../measurements/s3-servers.md#aws-s3), `us-east-1` | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ |
| <a id="cloudflare-r2"></a>[Cloudflare R2](../measurements/s3-servers.md#cloudflare-r2) | a prefix matches keys by their NFC form (silent); 2 spellings of `Å` and 4 random-corpus keys missing (silent); not byte order: `a.jpg` after `a.jpg.orig`, keys sorted by their NFC form (stop) | keys at or before the bound returned (stop) | ✓ | a prefix matches folders by their NFC form, and a folder of two spellings is listed once (silent); keys, common prefixes and a folder's marker not in byte order (stop); one listing answers 500 (not judged) | not run: no versioning | `If-Match` on a missing key is 412, not 404 (stop) |
| <a id="tigris"></a>[Tigris](../measurements/s3-servers.md#tigris) | ✓ | ✓ | at `max-keys` 2, with and without a delimiter, keys missing (silent); a continuation token already followed, and a key sent twice (stop); `max-keys` 1500 answers 1,001 keys (minor) | at `max-keys` 1, a folder's marker answered alone and marked final, its keys missing (silent) | at `max-keys` 3 and 1, entries missing (silent) | ✓ |
| <a id="wasabi"></a>[Wasabi](../measurements/s3-wasabi.md) | ✓ | ✓ | `max-keys` 1500 answers 1,001 keys (minor) | start-after `g/1` returns the folder `g/` (stop) | ✓ | ✓ |
| <a id="digitalocean-spaces"></a>[DigitalOcean Spaces](../measurements/s3-digitalocean.md) | an invalid-UTF-8 prefix echoed raw, not XML (stop) | ✓ | tokens holding control characters, not XML (stop) | ✓ | `NextKeyMarker` unencoded, not XML for a control character (stop) | ✓ |
| <a id="backblaze-b2"></a>[Backblaze B2](../measurements/s3-b2.md) | ✓ | start-after a 1,024-byte key, and the continuation token after one, refused with 400 (stop) | ✓ | at `max-keys` 1, the page after a folder's marker empty and final, 2 keys missing (silent); start-after `g/1` returns the folder `g/`; common prefixes in the order of their URL-encoded names (stop) | at `max-keys` 3 and 1, the first entry of a key on a later page marked latest again (silent) | conditional writes not supported: `If-None-Match: *` is 501 (stop) |
| <a id="minio"></a>[MinIO](../measurements/s3-servers.md#minio) | 2 random-corpus keys missing (silent) | start-after a folder's name: an empty page marked final, the folder's keys missing (silent); `long-key-bounds` skipped: 1,024-byte keys refused | ✓ | at `max-keys` 1, the page after a common prefix empty and final, 6 entries missing; a folder with its marker, 2 keys missing (silent) | ✓ | ✓ |
| <a id="silo"></a>[SILO](../measurements/s3-servers.md#silo) | 2 random-corpus keys missing (silent) | `long-key-bounds` skipped: 1,024-byte keys refused | ✓ | ✓ | ✓ | ✓ |
| <a id="ceph-rgw"></a>[Ceph RGW](../measurements/s3-servers.md#ceph-rgw), RADOS | an invalid-UTF-8 prefix echoed raw, not XML (stop) | ✓ | tokens holding control characters, not XML (stop) | ✓ | the echoed `KeyMarker` unencoded, not XML (stop) | `If-Match` with the quoted ETag, and on a missing key, is 412 (stop) |
| <a id="seaweedfs"></a>[SeaweedFS](../measurements/s3-servers.md#seaweedfs) 4.57 | `d//x` listed as `d/x`, and 13 random-corpus keys as 11 others (silent) | `long-key-bounds` skipped: 1,024-byte keys refused | ✓ | ✓ | ✓ | ✓ |
| <a id="versitygw"></a>[versitygw](../measurements/s3-servers.md#versitygw) 1.11.0 | `d//x` listed as `d/x`, and 13 random-corpus keys as 11 others (silent); a key holding NUL answers 500 (not judged) | `long-key-bounds` skipped: 1,024-byte keys refused | at `max-keys` 2, with and without a delimiter, keys missing (silent); a continuation token already followed, and a key sent twice (stop) | ✓ | a key holding a control character listed with U+FFFD in its place: its entries missing, others listed (silent) | ✓ |
| <a id="garage"></a>[Garage](../measurements/s3-servers.md#garage) 2.1.0 | ✓ | ✓ | ✓ | start-after `g/` and `g/1` return the folder `g/` (stop) | not run: no versioning | `If-None-Match: *` on an existing key, and `If-Match` with a wrong ETag or on a missing key, write (silent) |
| <a id="ozone"></a>[Apache Ozone](../measurements/s3-ozone.md) 2.1.0 | UTF-16 order, not byte order, and 25 random-corpus keys sent twice (stop) | ✓ | tokens holding control characters, not XML (stop) | start-after `g/1` returns the folder `g/` (stop) | not run: `?versions` answers an object listing | `If-None-Match: *` on an existing key, and `If-Match` with a wrong ETag or on a missing key, write (silent) |
| <a id="truenas"></a>[TrueNAS](../measurements/s3-truenas.md) 27.0.0 | ✓ | `long-key-bounds` skipped: key segments over 255 bytes refused | ✓ | start-after `g/1` returns the folder `g/` (stop) | not run: versioning needs a license | `If-Match` on a missing key is 412, not 404 (stop) |

<a id="the-stores"></a>
<a id="what-the-stores-document"></a>

Read [the store findings](../measurements/s3-servers.md#the-stores) and [what the stores document](../measurements/s3-servers.md#what-the-stores-document).

<a id="what-the-columns-check"></a>

Look up [what the columns check](../reference/s3check.md#what-the-columns-check).

<a id="test-emulators"></a>

### Emulator results

Read [the emulator and read-only replay matrix](../measurements/s3-emulators.md#test-emulators).

<a id="localstack"></a>[LocalStack findings](../measurements/s3-emulators.md#localstack).

<a id="moto"></a>[moto findings](../measurements/s3-emulators.md#moto).

<a id="s3proxy"></a>[s3proxy findings](../measurements/s3-emulators.md#s3proxy).

## Corrections and retests

A provider, or anyone, can add a store, send a correction or ask for a retest by opening an
[issue](https://github.com/varveio/swath/issues): with the receipt of a run that shows a different answer, the
finding disputed and why, or the version that changes the result. Include the store's configuration. Read the receipt before sharing it. The scrub removes known credentials but can leave identifying information. A retest replaces the store's row and its provenance with the new run's date, build and version. How to run the checker and dispute a finding is on
[Check an S3 implementation's listing](s3check.md#dispute-a-finding).

For the rest of the S3 API, Ceph's S3 compatibility tests are maintained in the Ceph repository,
[`src/test/rgw/s3-tests`](https://github.com/ceph/ceph/tree/main/src/test/rgw/s3-tests); their former repository,
[`ceph/s3-tests`](https://github.com/ceph/s3-tests), was archived on 2026-10-12. MinIO's
[Mint](https://github.com/minio/mint), which runs the SDKs and tools of several languages against a server, was
archived, read-only, on 2026-03-26. Tigris publishes
[`s3-api-compat-tests`](https://github.com/tigrisdata-community/s3-api-compat-tests), which runs S3 operations
against several providers.
