# Replace or seed a listing

<a id="list-it-again"></a><a id="warm-start-for-repeat-listings"></a>

Make a new inventory of the source as it is listed today. A previous dataset can tell Swath how to divide the work. Every key is listed again and no row is copied from yesterday's result.

## Before you begin

Keep the previous committed dataset, here `inventory`. Use a fresh output directory, especially if anyone still reads the old one. For the previous row count and source scope, inspect its summary with `swath show`.

<a id="seeding-a-refresh-from-the-previous-dataset"></a><a id="refresh-from-the-previous-dataset"></a>

## 1. Choose a matching seed

Use a prior for a listing by key ranges on S3, GCS or flat-namespace Azure Blob. Swath checks the dataset's source kind, bucket or container, and effective prefix, including any narrowing by an include filter. A listing of `logs/` cannot seed `logs/2026/`. A mismatch is refused before listing (exit 2). The refusal names both prefixes.

<!-- TestDocsBucketPages executes the bounded examples against local fixtures. -->
<!-- refuse-prefix:begin -->
```console
$ swath list s3://bkt/logs/2026/ -o wrong-scope --seed-from inventory --no-stats
stderr> swath: --seed-from inventory: unusable prior: the prior was taken under the prefix "logs/", the run lists "logs/2026/"
```
<!-- refuse-prefix:end -->

Check the endpoint and region yourself. For Azure, check the account too. The dataset records the account but the comparison uses the container.

A filesystem, an Azure hierarchical namespace, Vercel Blob and an S3 folder walk (the default on Cloudflare R2) refuse a seed (exit 2). Omit it. For a local source the refusal ends with `the local source does not list in key ranges`. A folder walk can still resume its own interrupted run. A source-side distribution supplied as a standalone cut file carries no identity. For a prior in a bucket, copy its own `cuts.txt` to a local path. [Cut-file checks and limits](../reference/cut-file.md)

## 2. List into a fresh directory

The command sends a new set of billable LIST requests and writes a complete new generation under `inventory-2`. The owner, or the requester on a requester-pays bucket, pays for those requests. The old generation stays available to its readers.

<!-- seeded-list:begin -->
```sh
swath list s3://bkt/logs/ -o inventory-2 --seed-from inventory --max-duration 6h --no-stats
```
<!-- seeded-list:end -->

With a counted distribution, Swath can start similarly sized ranges and keep work nearer the writer. Requests can approach one per 1,000 keys on S3 and GCS or one per 5,000 on flat Azure with its default page policy. Counts describe the previous listing. If one part of the key space has grown substantially, many workers and a small spill cap can leave the run crawling or timing out. Allow more disk or a larger cap, lower the worker count, or omit the seed. Azure seed boundaries longer than 1,024 bytes can fail again on resume. Start a fresh listing without that seed. [Known limits](known-limits.md)

On resume you may give a different `--seed-from` or clear it with `--seed-from=`. If the recorded prior cannot be read, Swath warns and continues without it.

<a id="overwrite-and-refresh"></a><a id="start-over-with---overwrite"></a>

## 3. Switch readers after publication

Check the new manifest and coverage before switching a generation pointer, database row or symlink outside the datasets. Remove the old directory only once its last reader has finished.

If readers can stay out during installation, `--overwrite` can replace a recognized local dataset or discard an interrupted attempt. Without it, a nonempty output is refused (exit 2). Swath refuses an unrelated directory even with the flag. On a local source, it also refuses to replace a dataset inside the listed tree. Use a new directory outside the tree. It also refuses to use the prior itself as the output. For an interrupted output the message says `it holds an interrupted run (swath resume DIR continues it; --overwrite starts over)`.

<!-- refuse-nonempty:begin -->
```console
$ swath list s3://bkt/logs/ -o inventory --no-stats
stderr> swath: inventory: output directory is not empty (use --overwrite to replace a previous dataset)
```
<!-- refuse-nonempty:end -->

If you have stopped readers and intend to replace `inventory`, this lists and pays for the prefix again. It discards the old generation on successful installation. Keep `inventory-2` as a separate generation.

<!-- replace-listing:begin -->
```sh
swath list s3://bkt/logs/ -o inventory --overwrite --max-duration 6h --no-stats
```
<!-- replace-listing:end -->

Swath stages the replacement under `.swath/next/`. A stop before installation leaves the previous result readable. A journaled replacement can resume, or another overwrite can start over. During installation part names are reused and old parts removed. A concurrent reader can see missing or replaced parts. An interrupted installation can leave the old result or no manifest until resume or overwrite finishes. Windows readers holding files open can prevent installation. [Output refusals](../troubleshooting.md#the-output-directory-is-refused)

Bucket destinations always require a fresh publication. [Write a dataset to a bucket](write-to-a-bucket.md)

## Check it worked

<!-- seeded-result:begin -->
```console
$ jq -c '{source:.invocation.prior.source,cuts_file:.invocation.prior.cuts_file,counted:.invocation.prior.counted,complete:.outcome.complete,rows:.output.rows_committed}' inventory-2/run.json
{"source":"dataset","cuts_file":"read","counted":true,"complete":true,"rows":2}
```
<!-- seeded-result:end -->

The previous listing contained `logs/a` and `logs/old`. Before the repeat, the source lost `logs/old` and gained `logs/b`. The new generation contains `logs/a` and `logs/b`. The repeat used the previous dataset's counted cuts and committed two rows. For the original 5,252-object NOAA prefix, the recorded seeded run used six counted cuts and seven requests versus 32 without a seed. See the commands, source, output, timings and report excerpt in the [recorded repeat listing](../examples/testdata/evidence/large-runs/seeded-repeat.txt).

<!-- example: seeded-repeat -->
```text
{
  "path": "noaa",
  "source": "dataset",
  "cuts": 6,
  "counted": true,
  "cuts_file": "read"
}
```

## Next

[Schedule bounded attempts](../production.md) or [size the disk for growth since the previous listing](../size-a-run.md#other-cases).
