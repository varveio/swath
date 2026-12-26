# Choose a source

Choose the address you want to list. Swath reads names and metadata without reading or changing object contents. An object-store listing
sends requests the provider may charge for. Vercel needs a read-write token even for a listing.
The other stores can grant listing permission alone.

| Source and address | Current listing | With `--all-versions` | Resume an interrupted dataset | Use as a destination |
|---|---|---|---|---|
| [Local and mounted filesystems](local.md) · a path | Files and directories, or one file | — | Start again | Directory |
| [Amazon S3](s3.md) · `s3://BUCKET[/PREFIX]` | Objects in a general-purpose bucket | Versions and delete markers | Yes | Bucket prefix |
| [S3-compatible endpoints](s3-endpoints.md) · `s3://BUCKET[/PREFIX]` with `--endpoint-url` (`--s3-compat` for R2 or B2 behavior) | Objects, folder by folder on R2 | Versioned stores using key ranges only | Yes | Conditional writes required. R2 qualifies, B2 is refused. |
| [Google Cloud Storage](gcs.md) · `gs://BUCKET[/PREFIX]` | Objects | Live and noncurrent generations | Yes | Bucket prefix |
| [Azure Blob Storage](azure.md) · `az://ACCOUNT/CONTAINER[/PREFIX]` | Blobs, plus directory rows on hierarchical accounts | Versions, snapshots and soft-deleted blobs on flat accounts | Flat accounts only | Container prefix |
| [Vercel Blob](vercel.md) · `vercel://store_ID[/prefix]`; token in `BLOB_READ_WRITE_TOKEN` or the variable `--vercel-token-env` names | Current blobs | — | Yes | Source only |
| [HDFS](hdfs.md) (experimental) · `hdfs://NAMESERVICE[/path]` with `--hdfs-namenode URL` | Files, directories and symlinks, over WebHDFS | — | Yes | Source only |

Scheme names ignore case. Azure also accepts `https://ACCOUNT.blob.core.windows.net/CONTAINER[/PREFIX]`.

<a id="string-prefixes"></a>

A string prefix such as `logs` includes both `logs/` and `logs-old/`. Use `logs/` for the first
alone. On an Azure hierarchical namespace the prefix must name a directory and end in `/`.

Save any source to a new local directory with `-o DIR`. A bucket destination needs its own
credentials, a fresh prefix and a local `--work-dir DIR`. Readers with destination access can
see the inventory. [Write to a bucket](../guide/write-to-a-bucket.md#writing-to-a-bucket).

- <a id="credentials-on-every-object-store"></a>[Choose credentials](../reference/store-connections.md#credentials-on-every-object-store) for signed or anonymous requests.
- <a id="endpoints-and-tls"></a>[Configure endpoints and TLS](../reference/store-connections.md#endpoints-and-tls) for a custom host.
- <a id="object-store-requests"></a>[Limit object-store requests](../reference/store-connections.md#object-store-requests) and [interpret the AWS S3 or GCS cost estimate](../measurements/listing-runs.md#cost).
- <a id="what-has-run-against-the-real-service"></a>[Check which operations have run against the real service](../measurements/provider-runs.md#what-has-run-against-the-real-service).
