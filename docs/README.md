# Swath documentation

Start with a directory you can read. [Install Swath](install.md), then [save your first inventory](first-inventory.md) and [check what the listing covers](results.md).

## Daily use

- [Choose a job](start-here.md) for a live total, a row stream or a saved inventory.
- [Find where the space went](totals.md) in a directory or bucket, or [total a saved listing](guide/total-a-listing.md#totals-from-a-saved-dataset).
- [Choose a source](sources/README.md) for Amazon S3 and S3-compatible stores, Google Cloud Storage, Azure Blob Storage, Vercel Blob, HDFS (experimental), and local or mounted filesystems.
- [Filter a listing](filters.md) and [export rows](output.md) for a script.
- [Query a listing](query.md) with DuckDB or [load its rows into pandas or Spark](guide/read-in-python-or-spark.md).
- [Convert an S3 or Google Cloud Storage inventory](commands/swath-import.md) into a listing (experimental).

## Long runs and recovery

- [Size a run](size-a-run.md), [save a bucket listing](running.md) and [watch its progress](watch-a-run.md).
- [Resume](resume-and-refresh.md) or [repeat a listing](guide/repeat-a-listing.md), [list every version](all-versions.md) or [schedule a run](production.md).
- [Troubleshoot a listing](troubleshooting.md) or [check a known limit](guide/known-limits.md).

## Reference and integrations

- [Look up a command](commands/swath.md), [interpret an exit code](reference/exit-codes.md) or [identify a log event](reference/log-events.md).
- [Read a progress file](reference/progress.md) or [inspect a run report](reference/run-report.md).
- [Read the dataset format](dataset.md), [open saved rows in Go](../reader/README.md) or [use Swath from Go](library.md).
- [Import a listing into Varve](guide/use-with-varve.md) for reports over a saved inventory.
- [Check an S3 implementation](sources/s3check.md), [look up tested stores](sources/s3-compatible.md) or [compare measured listing runs](measurements/listing-runs.md).
- [Verify a release download](guide/verify-a-download.md), [run the container image](guide/run-the-container.md) or [build Swath from source](guide/build-from-source.md).
