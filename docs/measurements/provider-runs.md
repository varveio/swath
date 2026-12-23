# Provider qualifications

Listing, publication and resume evidence by credential mode.

## What has run against the real service

Local sources have filesystem tests. Swath listing and destination tests use fakes, emulators and replayed recordings ([testing](../internals/testing.md)).
What has also run against the service itself, as recorded in [measurements](../internals/measurements.md):

| Source | Listing | Every version | A dataset written to it | Credentials |
|---|---|---|---|---|
| Local and mounted filesystems | real filesystems; benchmarks on synthetic trees | – | yes | – |
| Amazon S3 | 0.6.0 on five public buckets of 0.70 to 10.29 billion objects each; 35 earlier production listings of 50.6 billion in all | seven small public buckets | fakes only | anonymous only |
| [Cloudflare R2](../sources/s3-endpoints.md#cloudflare-r2) | folder by folder: exact on 21 test shapes and on 83,435 keys at 256 workers | not supported: R2 keeps no versions | one dataset of 83,435 rows | access keys |
| [Backblaze B2](../sources/s3-endpoints.md#backblaze-b2) | 108,517 keys exact at 1 to 256 workers, and 108,520 folder by folder, 1,024-byte keys included | 110,931 entries over 108,519 keys, matching B2's native listing | refused: B2 has no conditional writes | access keys |
| [Wasabi](../sources/s3-endpoints.md#wasabi) | 122,455 keys exact at 1 to 256 workers and folder by folder | exact: 4,554 entries over 1,542 keys, and all 122,455 keys | two datasets, 11,200 and 122,455 rows | access keys |
| [DigitalOcean Spaces](../sources/s3-endpoints.md#digitalocean-spaces) | 124,460 keys exact at 1 to 256 workers and folder by folder | exact: 4,354 entries over 1,542 keys, and all 124,460 keys | two datasets, 11,200 and 124,460 rows | access keys |
| [MinIO](../sources/s3-endpoints.md#minio) | stops with `omitted_keys` where MinIO leaves keys out of a listing | stops likewise | none recorded | access keys |
| Tigris | exact, once Swath sent the key itself in place of Tigris's text tokens and markers | the same | none recorded | access keys |
| [Apache Ozone](../sources/s3-endpoints.md#apache-ozone) 2.1.0 | 116,813 keys exact at 1 to 256 workers and folder by folder; keys in UTF-16 order stop with `protocol` | not listed: the gateway has no versions listing, and Swath says so | two datasets, 10,000 and 116,813 rows; exclusive create not enforced | any key (security off) |
| [TrueNAS](../sources/s3-endpoints.md#truenas) 27.0.0 | 112,427 keys exact at 1 to 256 workers and folder by folder | exact at 1 and 8 workers, no versioning license; `stuck` at 64 | two datasets, 9,800 and 112,427 rows | access keys |
| [Other S3-compatible stores](../sources/s3-endpoints.md#other-stores) | Ceph RGW, LocalStack, SeaweedFS, versitygw, Garage, moto and s3proxy: checked with `swath-s3check`, not listed at scale ([what was checked](../sources/s3-compatible.md)) | – | – | – |
| Google Cloud Storage | a bucket of 5.1 million objects; public buckets | one small public bucket | yes: the datasets of the 35 S3 buckets | default credentials, anonymous |
| Azure Blob Storage | a public container of 1.84 million blobs; a public hierarchical-namespace container of 1,041 entries, exact | fakes only | fakes only | anonymous only; SAS, Shared Key and Entra ID not run |
| Vercel Blob | private store: 1,041 objects, compared with two independent listings; CLI and Parquet at one/eight workers on 29 edge-case objects | not supported | not supported | store read-write token |

The small versioned runs and MinIO include live kill/resume checks. The R2 range tests below cover the eight clean shapes only. Other kill/resume cases use fakes and replays.

### Amazon S3 and Google Cloud Storage

On 2026-12-18 Swath 0.6.0 anonymously listed five public S3 buckets of 0.70 to 10.29 billion current objects, one run each. The 2026-11-13 production record covers 35 public S3 listings by 0.4.0-rc.2 (50.6 billion objects), writing sorted datasets to GCS with default credentials. AWS S3 destination coverage is fake-only; credential renewal during a listing remains unqualified. [Hosts, commands, outputs and clocks](listing-runs.md) · [Production record](../internals/measurements.md#spill-at-billion-scale-and-a-spill-cap-too-small-2026-11-13)

On 2026-11-06 the pre-campaign Go build listed a private 5.1-million-object GCS bucket in-region. The JSON API runs took 29.5–32.4 s end to end and the XML API runs 34.4–39.8 s. Java on XML took 49–52 s, including 23–28 s for listing. The Go runs averaged about 16 of 64 requests in flight. The live command was not recorded. [GCS route measurements](../internals/measurements.md#gcs-route-parity)

On 2026-11-08 Swath compared seven small public S3 buckets and one public GCS bucket with independent serial listings. Checks covered up to 40,000 versions, pages of 1 to 1,000 entries and interrupted and resumed runs. Larger historical listings remain unmeasured. Median S3 versions requests took about 1.85 times as long as current-object requests. Pages of old versions were slow to first byte, and more versions required more pages. GCS listed generations at the cost of live objects. Per-request timings and full commands are unavailable. [Versions record](https://github.com/varveio/swath/commit/a1177c7f071c1d45731f6cf63a22150b92f14138)

### S3-compatible stores

**Cloudflare R2.** The folder-walk run of 2026-11-27 used access keys on a test bucket. The walk returned the exact sorted keys on 21 test shapes and 83,435 keys at 256 workers (3,090 requests). The dataset held the exact keys. A prefix with both NFC and NFD spellings of a folder name stopped with `protocol`. R2 folds equivalent names into one object and can list a key after its extensions. R2 keeps no versions. Folder-walk resume has run against the R2 fake. [Folder-walk comparisons](../internals/providers/s3.md#s3-compatible-stores)

The earlier 2026-11-27 range experiment (`f579bd64`) used empty objects. Its two interrupted runs on the eight clean shapes used eight workers and 32 KiB parts. SIGINT and SIGKILL at 6 s left 3,724 and 10,531 published rows respectively. Both resumes recovered exactly 83,435 keys. No resume was tried on shapes containing prefix keys. On 40 folders at 32 workers, a range listing exited 0 with 1,200 of 1,240 keys and all 40 markers missing. On R2, `swath list` and `swath du` refuse new range listings (exit 2). Diagnostics and resumes of recorded range listings allow them with a warning. R2 destination publication committed four parts for 83,435 rows, all below the 8 MiB multipart threshold. [R2 commands and verification limits](../internals/measurements.md#cloudflare-r2-first-run-2026-11-27)

**Backblaze B2.** In `us-east-005` on 2026-11-27, access-key listings returned 107,516 current keys exactly at 64 and 256 workers, including 1,024-byte keys. A current-object resume after a 1,024-byte key was exact. The separate versions comparison matched B2's native API row for row on 1,115 entries over eight keys at page sizes 1,000, 7 and 1 with one or eight workers. On 2026-12-23 versions continued past 1,024-byte keys exactly. B2 refuses conditional writes, so Swath refuses a B2 dataset destination. [B2 findings](s3-b2.md) · [Current-key and resume comparison](https://github.com/varveio/swath/commit/a8f6fedf)

**MinIO.** With access keys on 2026-11-25 against the pinned Chainguard image `RELEASE.2026-11-23T00-10-37Z`, a current listing of the first 250,000 NARA keys stopped with exit 1, `omitted_keys`, at one, eight and 64 workers. Resume stopped the same way. On 2026-11-29 a versions fixture held 16,000 keys and 16,480 entries. Before the end check, Swath listed 13,600 entries at eight and 64 workers and 10,201 at page size two, all exit 0. The checked build stopped with `omitted_keys`. One worker at page size 1,000 stayed exact. [Current-object run](../internals/measurements.md#the-end-check-of-s3-listings-2026-11-25) · [Versions run](../internals/range-engine.md)

**Tigris.** With access keys on 2026-11-29 Tigris returned 1,200 of 2,000 folder keys when a continuation token changed a control character. Current and versions listings were exact with the key restored in the tested text tokens and markers. The same current-object token repair worked on versitygw 1.11 (POSIX), where the changed token yielded only 1,000 of 6,000 keys. MinIO and Tigris have no recorded destination run here. For Ceph RGW, LocalStack, SeaweedFS, versitygw, Garage, SILO, moto and s3proxy, the checker tests selected properties on small fixtures. [Token measurements](../internals/providers/s3.md) · [Checker configurations](../sources/s3-compatible.md)

**TrueNAS, Apache Ozone, Wasabi, Spaces.** December 2026: [TrueNAS](s3-truenas.md#swath-runs), [Ozone](s3-ozone.md#swath-runs), [Wasabi](s3-wasabi.md#swath-runs), [Spaces](s3-digitalocean.md#swath-runs)

### Azure Blob Storage

On 2026-11-10 build `5803bf93` counted 1,840,967 public blobs in `azureopendatastorage/citydatacontainer` anonymously, using Arrow and 64 workers on a 4-vCPU GCP VM. On 2026-11-27 production source `67cc5a2c` listed a public hierarchical-namespace prefix from Linux arm64 with eight workers. Both normal and 20-entry pages matched all 1,041 Data Lake oracle entries, directories included. The addresses filter matched 66. Azure versions and bucket publication have fake-only coverage. SAS, Shared Key and Entra ID remain unqualified. [Flat runs](../internals/measurements.md#azure-page-size-2026-11-10) · [HNS commands and ordered comparisons](../internals/measurements.md#azure-hns-live-verification-2026-11-27)

Microsoft recommends fewer than 1,000 versions per blob for listing performance. [Source](https://github.com/varveio/swath/blob/33153742c0b2d537f1c2360b32060299198d7f6c/docs/all-versions.md).

### Vercel Blob and filesystems

On 2026-11-27 two independent HTTP walks of a private Vercel store in iad1 agreed on 1,041 objects (20,634 bytes). With a read-write token, the CLI ran at one and eight workers on 29 objects (411 bytes), including Parquet and live and saved totals. The live Parquet files used the draft time column. The current column was verified offline from the captured rows. Live peak concurrency was four under the since-removed four-page reservation; higher live concurrency is unmeasured. The historical deadline exited 124 after one request, without a manifest, and resume exited 2. Public stores, overwrite timestamps, folded order across cursors, live lookup and live resume remain unqualified. Vercel has neither versions listing nor dataset destinations. [Vercel build, fixtures and results](../internals/measurements.md#vercel-blob-conformance-2026-11-27)

[Local filesystem measurements](local-runs.md#filesystems) cover directory traversal and allocation.

Before relying on another store, compare a representative prefix with an independent listing. [Check a store before you rely on it](../sources/s3-endpoints.md#check-a-store-before-you-rely-on-it)
