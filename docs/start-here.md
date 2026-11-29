# Start here

Swath lists what an object store or a filesystem holds, and reports what it found. It reads listing metadata
only: names, sizes, times and storage fields. It never reads, changes or deletes the contents.

A source is a local or mounted directory, `s3://bucket/prefix`, `gs://bucket/prefix`,
`az://account/container/prefix` or `vercel://store_ID/prefix` ([sources](sources/README.md)).

## Pick a job

| You want to | Run | Read |
|---|---|---|
| Find where the space went | `swath du SOURCE`, or `-d N` for totals to a fixed depth | [Your first inventory](first-inventory.md) |
| List every entry, or export rows for a script | `swath list SOURCE`, or `-o rows.tsv.zst` | [Output](output.md) |
| Save a sorted Parquet inventory to query later | `swath list SOURCE -o DIR` | [Query an inventory](query.md) |

New to Swath? [Install](install.md) it, then follow [Your first inventory](first-inventory.md) on a local
directory. It needs no account and no credentials.

## When Swath fits

- **`du` and `find`** answer most questions about a small directory. Swath walks a directory with many workers
  at once, which helps on a large directory or a slow network mount, and it can save the walk as a dataset.
- **`aws s3 ls --recursive`, `gcloud storage ls --recursive` and `rclone lsf -R --fast-list`** list a bucket
  one page of keys after another. Swath divides the key space into ranges and lists them in parallel, which
  matters once a bucket holds tens of millions of keys.
- **Scheduled inventories** (S3 Inventory, GCS Storage Insights, Azure Blob inventory) can cost less than
  listing the whole bucket again and again, when a daily or weekly report is fresh enough. On AWS, S3
  Metadata's live inventory table keeps every object of a bucket in a queryable table, typically within an hour
  of a change, once its initial backfill is done. Use Swath when you need the answer now, for a bucket or prefix
  that has neither set up, for the same dataset across providers, or for a source without one, such as a local
  or mounted filesystem.

Swath only lists: it does not copy data, schedule runs, compare inventories or send alerts.
