# Choose a job

<a id="start-here"></a>

Swath reads listing metadata, including names, sizes, times and storage fields. It never reads, changes or deletes file or object contents. Choose a local or mounted directory, or an address beginning with `s3://`, `gs://`, `az://`, `vercel://` or `hdfs://`. [Choose a source](sources/README.md).

## Pick a job

- [Find where the space went](totals.md) for a live size summary. Choose a depth to get totals per directory or prefix.
- [Export listing rows](output.md) to see individual entries, pipe them to another command, or save a compressed TSV or JSONL file.
- [Save your first inventory](first-inventory.md) to inspect coverage, total the same rows again or [query them with DuckDB](query.md). The walkthrough uses a directory on your machine and needs no credentials.

## When Swath fits

For a small directory, the system’s `du` and `find` may already answer your question. Swath walks directories concurrently and can save the result, including on slow network mounts. For a bucket, alternatives include recursive listings with the AWS CLI, Google Cloud CLI and rclone’s fast list. On stores that support key ranges Swath lists ranges concurrently, even for a single large prefix. See [measured runs on buckets of millions to billions of keys](measurements/listing-runs.md).

For a recurring bucket report, compare the cost of repeated LIST requests with S3 Inventory, GCS Storage Insights or Azure Blob inventory if daily or weekly results suffice. On AWS, S3 Metadata also offers a queryable live inventory table after its initial backfill, typically updated within an hour of a change.

Use Swath for an answer now, for a source without an inventory service, or for a common dataset across providers. Use a separate tool to copy data, schedule runs, compare inventories or send alerts. [Install Swath](install.md).
