# Choose a source

Choose the address you want to list. Swath reads names and metadata without reading or changing object contents. An object-store listing
sends requests the provider may charge for. Vercel needs a read-write token even for a listing.
The other stores can grant listing permission alone.

| Source and address | Current listing | With `--all-versions` | Resume an interrupted dataset | Use as a destination |
|---|---|---|---|---|
| [Local and mounted filesystems](local.md) · a path | Files and directories, or one file | — | Start again | Directory |
| [Amazon S3](s3.md) · `s3://BUCKET[/PREFIX]` | Objects in a general-purpose bucket | Versions and delete markers | Yes | Bucket prefix |
| [S3-compatible endpoints](s3-endpoints.md) · `s3://BUCKET[/PREFIX]` and endpoint | Objects, folder by folder on R2 | Versioned stores using key ranges only | Yes | Conditional writes required. R2 qualifies, B2 is refused. |
| [Google Cloud Storage](gcs.md) · `gs://BUCKET[/PREFIX]` | Objects | Live and noncurrent generations | Yes | Bucket prefix |
| [Azure Blob Storage](azure.md) · `az://ACCOUNT/CONTAINER[/PREFIX]` | Blobs, plus directory rows on hierarchical accounts | Versions, snapshots and soft-deleted blobs on flat accounts | Flat accounts only | Container prefix |
| [Vercel Blob](vercel.md) · `vercel://store_ID[/prefix]` | Current blobs | — | Yes | Source only |

Scheme names ignore case. Azure also accepts `https://ACCOUNT.blob.core.windows.net/CONTAINER[/PREFIX]`.
A string prefix such as `logs` includes both `logs/` and `logs-old/`. Use `logs/` for the first
alone. On an Azure hierarchical namespace the prefix must name a directory and end in `/`.

Save any source to a new local directory with `-o DIR`. A bucket destination needs its own
credentials, a fresh prefix and a local `--work-dir DIR`. Readers with destination access can
see the inventory. [Write to a bucket](../production.md#writing-to-a-bucket).

- <a id="credentials-on-every-object-store"></a>[Choose credentials](../reference/store-connections.md#credentials-on-every-object-store) for signed or anonymous requests.
- <a id="endpoints-and-tls"></a>[Configure endpoints and TLS](../reference/store-connections.md#endpoints-and-tls) for a custom host.
- <a id="object-store-requests"></a>[Limit object-store requests](../reference/store-connections.md#object-store-requests) and [interpret the AWS S3 or GCS cost estimate](../measurements/listing-runs.md#cost).
- [Check which operations have run against the real service](#what-has-run-against-the-real-service).

## To move: docs/measurements/provider-runs.md

### What has run against the real service

Local sources have filesystem tests. Swath listing and destination tests use fakes, emulators and replayed recordings ([testing](../internals/testing.md)).
What has also run against the service itself, as recorded in [measurements](../internals/measurements.md):

| Source | Listing | Every version | A dataset written to it | Credentials |
|---|---|---|---|---|
| Local and mounted filesystems | real filesystems; benchmarks on synthetic trees | – | yes | – |
| Amazon S3 | one bucket of 1.09 billion objects; 35 public buckets of 50.6 billion in all | seven small public buckets | fakes only | anonymous only |
| [Cloudflare R2](s3-endpoints.md#cloudflare-r2) | folder by folder: exact on 21 test shapes and on 83,435 keys at 256 workers | not supported: R2 keeps no versions | one dataset of 83,435 rows | access keys |
| [Backblaze B2](s3-endpoints.md#backblaze-b2) | 107,516 keys exact, 1,024-byte keys included | 1,115 entries over 8 keys, matching B2's native listing | refused: B2 has no conditional writes | access keys |
| [MinIO](s3-endpoints.md#minio) | stops with `omitted_keys` where MinIO leaves keys out of a listing | stops likewise | none recorded | access keys |
| Tigris | exact, once Swath sent the key itself in place of Tigris's text tokens and markers | the same | none recorded | access keys |
| [Other S3-compatible stores](s3-endpoints.md#other-stores) | Ceph RGW, LocalStack, SeaweedFS, versitygw, Garage, moto and s3proxy: checked with `swath-s3check`, not listed at scale ([what was checked](s3-compatible.md)) | – | – | – |
| Google Cloud Storage | a bucket of 5.1 million objects; public buckets | one small public bucket | yes: the datasets of the 35 S3 buckets | default credentials, anonymous |
| Azure Blob Storage | a public container of 1.84 million blobs; a public hierarchical-namespace container of 1,041 entries, exact | fakes only | fakes only | anonymous only; SAS, Shared Key and Entra ID not run |
| Vercel Blob | private store: 1,041 objects, compared with two independent listings; CLI and Parquet at one/eight workers on 29 edge-case objects | not supported | not supported | store read-write token |

The small versioned runs above and MinIO include real kill/resume checks. On R2, earlier range listings interrupted with SIGINT and SIGKILL each resumed on the eight clean shapes. Resume was not tried on a prefix with prefix keys. [R2 run conditions and verification](../internals/measurements.md#cloudflare-r2-first-run-2026-11-27). Other kill/resume cases use fakes and replays. Credential renewal during a run has not been seen against a real
service. Each source's other limits are under "Limits and known differences" on its page. Before relying on a
store other than AWS, compare one prefix's object count with an independent listing
([Check a store before you rely on it](s3-endpoints.md#check-a-store-before-you-rely-on-it)).
