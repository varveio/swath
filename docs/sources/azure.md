# Azure Blob Storage

Use `az://ACCOUNT/CONTAINER[/PREFIX]` or `https://ACCOUNT.blob.core.windows.net/CONTAINER[/PREFIX]`.
Swath lists current blobs by key ranges on a flat account and directory by directory on a
hierarchical namespace (Data Lake Storage Gen2). The latter also produces directory rows.

## The smallest command

This reads listing metadata under one public Azure Open Datasets prefix without an Azure account.
Azure may charge the account for requests. Swath saves sorted Parquet locally. Anyone with access
to the new `inventory` directory can read the names.

<!-- azure-prefix:begin -->
```sh
swath list az://azureopendatastorage/citydatacontainer/Crime/ --anonymous -o inventory
```
<!-- azure-prefix:end -->

Check the closing coverage verdict. Omit the destination to print rows. For totals alone, list the prefix one level down.

<!-- azure-totals:begin -->
```sh
swath du az://azureopendatastorage/citydatacontainer/Crime/ -d 1 --anonymous
```
<!-- azure-totals:end -->

## Authentication and permissions

Grant permission to list the container's blobs, for example SAS list permission or an Entra ID
data role that allows listing. On a flat account this also permits listing versions, snapshots
and soft-deleted blobs, including anonymously where public container listing is allowed.

For signed requests, omit `--anonymous`. Swath uses the first available credential in this order:

1. A SAS in `--azure-sas-token`, then the source URL query, then `AZURE_STORAGE_SAS_TOKEN`.
2. Shared Key through `AZURE_STORAGE_KEY`.
3. Entra ID through the SDK default chain, including environment, workload identity, managed
   identity, Azure CLI and Developer CLI logins.

Swath redacts the URL query as `?sig=[redacted]`. Supply the SAS again on resume through the flag
or environment. A SAS containing a List Blobs parameter Swath sets (`comp`, `restype`, `prefix`,
`marker`, among others) is refused at startup, regardless of case. Exit 2 names the parameter.
[Shared credential rules](../reference/store-connections.md#credentials-on-every-object-store).

## Namespace and scope

Swath checks account information and, where applicable, filesystem properties. For current blobs,
a directory listing can establish a hierarchical namespace if the checks are inconclusive.
`--azure-refuse-hns` refuses a hierarchical account (exit 2) and skips this listing probe.
An unresolved namespace needs `--azure-assume-flat` to proceed. This assertion never overrides
a positive hierarchical result. Rejected credentials can end admission with exit 1, cause
`auth`. Swath retries transient failures until an answer or a run limit, including the stall
timeout (exit 75).

On a hierarchical account select the container or a directory prefix ending in `/`. A partial
name is refused (exit 2). Each listed directory has a trailing slash followed in byte order by
its subtree. The source directory has no row. Large directories can split across workers. Small
directories each need a listing request. Recursive excludes such as `dir/**` can skip a subtree.

Hierarchical runs refuse resume, `--seed-from`, `--all-versions` and the diagnostic controls
`--sequential` and `--max-keys` (exit 2). `--trace` stops with exit 1. In `diagnostics.source.stats`,
`namespace` says how Swath established the namespace and `listing: tree` identifies the directory walk.

## Options for this source

List Blobs includes size, timestamps, ETag, MD5, content and blob types, access tier and change
time, archive status, last access time where tracked, encryption, lease state and tag count.
These options increase response size and are part of resume identity:

| Option | Columns | Permission |
|---|---|---|
| `--azure-fetch-metadata` | `metadata` (user metadata as JSON) | List |
| `--azure-fetch-tags` | `tags` (index tags as JSON) | List plus SAS `t` or an Entra role that reads tags. Anonymous access cannot read them. |
| `--azure-fetch-immutability` | `immutability_policy_until`, `immutability_policy_mode`, `legal_hold` | List |

Azure refuses the entire request without tag permission. Swath stops and names the required
permission. These optional fields stay null on hierarchical directory rows. Filter on the
access tier (Hot, Cool, Cold, Archive) with `--storage-class`. The column is `storage_class`.
`--endpoint-url` replaces the Blob service base and puts the account first in the request path.
For Azurite use `http://127.0.0.1:10000` and `--azure-assume-flat`.

Flat-account `--all-versions` writes `swath/azure-versions/v1`. Each retained version,
snapshot or soft-deleted blob has its own row. Read `version_id`, `snapshot`, `is_deleted`,
`deleted_at` and `remaining_retention_days`. A name's rows are consecutive, oldest versions
and snapshots first, current blob last (`is_latest`). Soft-deleted rows expire with account
retention. [List every version](../all-versions.md).

## Writing a dataset to Azure Blob Storage

Use `-o az://ACCOUNT/CONTAINER/PREFIX --work-dir DIR`. Destination authentication uses
`--output-azure-sas-token TOKEN`, else Entra ID through `DefaultAzureCredential`.
Source credentials and anonymous mode never carry over. Destination account keys and connection
strings are unsupported. Make a SAS from the key. Give the destination SAS on every resume:
it is never recorded and no environment variable substitutes for it.

Grant read, write and delete on blobs. Use `sp=rwd` with a container SAS (`sr=c`), or a blob-service
account SAS with `srt=o`. Container listing is unnecessary. For Entra ID grant Storage Blob Data
Contributor on the account or container, or a custom data role with
`Microsoft.Storage/storageAccounts/blobServices/containers/blobs/read`, `…/blobs/write`
(Put Blob, Put Block and Put Block List) and `…/blobs/delete` (orphans). Control-plane Contributor
alone is insufficient.

`--output-endpoint-url` defaults to `https://ACCOUNT.blob.core.windows.net`, ignores endpoint
environment variables and stays fixed. A custom base takes the account as its first path segment.
Entra ID requires HTTPS. Use a SAS for an HTTP emulator.

Uncommitted blocks expire one week after the last block was staged. Deleted orphans still incur
retention with soft delete. With versioning they become billed previous versions: configure
`daysAfterCreationGreaterThan` on `version` under the dataset prefixes.
[Bucket publication and cleanup](../guide/write-to-a-bucket.md#writing-to-a-bucket).

## Limits and known differences

Azure lists in UTF-16 order. Swath reorders to byte order. The Azure dataset schema limits keys to
3,072 UTF-8 bytes. Swath counts the trailing slash in hierarchical directory keys and refuses longer
keys without truncation. An include's literal prefix
can narrow requests. If the URL cannot carry it alongside a SAS, Swath filters the original listing
(`invocation.narrowing` = `provider_declined_prefix`). Hierarchical narrowing keeps matching directory
rows and skips unrelated subtrees before applying the exact filter. Resuming a narrowed include
started by 0.4.0 is refused (exit 2). Finish with 0.4.0 or start again.

Swath gives no Azure cost estimate. A seed with key pages ending at names over 1,024 bytes fails:
start a fresh listing without `--seed-from`. [Azure seed limits](../guide/known-limits.md#an-azure-seed-contains-a-long-name).

The 2026-11-27 anonymous hierarchical checks covered the normal listing, small-page splits and a
filtered directory. Versions and Azure destinations have fake-only coverage. SAS, Shared Key and
Entra ID remain unqualified live. [All three runs and their limits](../internals/measurements.md#azure-hns-live-verification-2026-11-27).
