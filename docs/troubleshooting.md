# Troubleshoot a listing

<a id="troubleshooting"></a>

Match stderr and the [exit code](reference/exit-codes.md) to a symptom. If listing started,
[troubleshoot the run](guide/troubleshoot-a-run.md). Usage and initial output refusals (exit 2) leave the destination, its parts and its journal unchanged.

## Credentials could not be loaded

<!-- key-pair:begin -->
```text
swath: could not obtain credentials (environment): AWS_ACCESS_KEY_ID is set without AWS_SECRET_ACCESS_KEY
```
<!-- key-pair:end -->

Exit 1, cause `auth`. Supply both variables to the listing account. Check its profile, bearer command or
credentials file, renew expired AWS SSO with `aws sso login`, or correct `GOOGLE_APPLICATION_CREDENTIALS`.

<!-- entra-chain:begin -->
```text
swath: could not obtain credentials (Entra ID, DefaultAzureCredential): DefaultAzureCredential: failed to acquire a token. For public storage use --anonymous; -v shows the details
```
<!-- entra-chain:end -->

Outside Azure the account may lack Entra ID credentials. Only failed automatic discovery suggests
`--anonymous` for a public source. Swath never switches automatically. Use `-v` for the full cause. A
configured credential that failed needs repair. A Vercel token that is missing, malformed or belongs to
another store also exits 1 before any request.
[Check the credential source](reference/store-connections.md#credentials-on-every-object-store).

## Access denied

> `AccessDenied`

Exit 1, cause `access_denied`. Listing reads metadata. Grant the listing identity `s3:ListBucket` for
current objects or `s3:ListBucketVersions`
for S3 versions. GCS needs `storage.objects.list`. An Azure SAS needs list permission.

Check a small authorized prefix. Listing requests can incur charges.
[Source permissions](sources/README.md).

## The bucket or container does not exist

> `NoSuchBucket` · `notFound` · `ContainerNotFound`

Exit 1, `not_found`. Correct the source name or endpoint and start over. An empty prefix can commit a
complete zero-row dataset.

Check which address failed. A generic Azure `ResourceNotFound` or missing destination bucket can lack a
cause. [Choose a source](sources/README.md).

## The source directory does not exist

Exit 1. Before the first listing response or directory read, stderr gives only the cause.

<!-- example: missing -->
```sh
swath list nosuchdir --report attempt-1.json
```

<!-- example: missing-message -->
```text
swath: nosuchdir: no such file or directory
```

Check the path from the listing account’s working directory. Retry with an absolute path and a fresh destination.

## The bucket is in another region

> `give --s3-region eu-west-1`

Exit 1, `region_redirect`. Start over with `--s3-region` or `AWS_REGION` set to the region S3
returned in `X-Amz-Bucket-Region`, and `--endpoint-url` if named.
[Amazon S3](sources/s3.md).

## Unknown flag

<!-- unknown-flag:begin -->
```text
swath: unknown flag --region (did you mean --s3-region?)
See 'swath list --help'.
```
<!-- unknown-flag:end -->

Exit 2. Use two dashes and the provider prefix. Old spellings include `--force-path-style` (now
`--s3-path-style`), `--idle-timeout` (now `--stall-timeout`) and `--compression` (use the output
suffix). Check installed help.
[Options changed since 0.3.2](https://github.com/varveio/swath/releases/tag/v0.4.0).

## The total-only option is refused

<!-- du-spelling:begin -->
```text
swath: unknown flag --summarize (the total alone is the default: --depth 0)
See 'swath du --help'.
```
<!-- du-spelling:end -->

Exit 2. Use `swath du` with `--depth 0`, the piped default. It also accepts GNU `du`’s `-x` and `--max-depth`.
[Size summary output](totals.md#totals-per-prefix).

## An option applies to another provider

<!-- provider-option:begin -->
```text
swath: --s3-profile applies to S3 sources, not to GCS sources
See 'swath list --help'.
```
<!-- provider-option:end -->

Exit 2. Check the URI scheme. Remove or replace the option for that source. [List options](commands/swath-list.md#options).

## The output directory is refused

<!-- output-not-empty:begin -->
```text
swath: inventory: output directory is not empty (use --overwrite to replace a previous dataset)
```
<!-- output-not-empty:end -->

Exit 2. Choose a new or empty directory. Check the source and coverage with `swath show` before
[discarding the dataset with `--overwrite`](guide/repeat-a-listing.md#start-over-with---overwrite). On Windows,
[check for an open file](#windows-cannot-replace-an-open-file).

## The directory holds other files

<!-- overwrite-a-stranger:begin -->
```text
swath: -o: inventory: output directory does not hold a previous swath dataset
```
<!-- overwrite-a-stranger:end -->

Exit 2. Keep those files. Choose a fresh sibling directory and verify its path.

## The output is inside the listed directory

<!-- output-inside-the-tree:begin -->
```text
swath: -o: tree/inventory: output directory is not empty, and cannot replace an output inside the listed root (write the dataset to a new directory outside the listed root)
```
<!-- output-inside-the-tree:end -->

Exit 2. The populated destination is protected. With `--overwrite` you see the shorter refusal below.

<!-- overwrite-inside-the-tree:begin -->
```text
swath: -o: tree/inventory: cannot replace an output inside the listed root (write the dataset to a new directory outside the listed root)
```
<!-- overwrite-inside-the-tree:end -->

Check that the new destination is outside the tree.

## The output inside the listed directory holds an interrupted run

<!-- interrupted-run-inside-the-tree:begin -->
```text
swath: -o: tree/inventory: output directory is not empty, and cannot replace an output inside the listed root: it holds an interrupted run (swath resume DIR continues it; a new dataset goes to a new directory outside the listed root)
```
<!-- interrupted-run-inside-the-tree:end -->

Exit 2. Inspect the recorded source with `swath show`. Resume that run or list the current tree into a fresh sibling.

## The output holds an interrupted run

<!-- interrupted-run:begin -->
```text
swath: inventory: output directory is not empty: it holds an interrupted run (swath resume DIR continues it; --overwrite starts over)
```
<!-- interrupted-run:end -->

Exit 2. Inspect the source and stopping reason with `swath show`. Resume to keep saved work. Overwrite discards it.
[Resume an interrupted listing](resume-and-refresh.md).

## Windows refuses a directory sync

> `journaled output needs directory syncs, which the output's filesystem refused, so a power loss could lose acknowledged parts; write the output on another filesystem`

Exit 1. A journaled object-store run or any resume checks directory syncs before listing. Use local NTFS
for the output or bucket work directory, or export text rows.
[Windows dataset destinations](guide/known-limits.md#windows-dataset-destinations).

## Windows cannot replace an open file

> `another program may hold it, or a file in it, open: close that program and run again`

Exit 1 after up to two seconds retrying a sharing violation. Close the reader or editor holding the part
or report open. Inspect an interrupted overwrite with `swath show`.

After successful rollback the previous dataset remains readable. Resume installs the replacement committed
alongside it. With `the rollback is incomplete`, neither version is installed. Resume after closing the
programs, then inspect the result.
[Replacing output](guide/repeat-a-listing.md#start-over-with---overwrite).

## `-o` names a format Swath does not write

<!-- csv-output:begin -->
```text
swath: -o x.csv: swath does not write .csv files; -o takes a dataset directory (any other name, or one ending in /), a GCS, S3 or Azure Blob prefix with --work-dir, NAME.tsv or NAME.jsonl (optionally .gz or .zst), or - for stdout
See 'swath list --help'.
```
<!-- csv-output:end -->

Exit 2. For a spreadsheet or SQL tool choose TSV and check the header.
[Text output](reference/text-rows.md#text-rows).

## A part could not be published

Swath could not install the part in `data/`.

<!-- example: publish-failure -->
```text
  failed: 5,252 objects, 383 GiB in 6.0s · 869 keys/s
swath: encode: publish part 0: renameat .swath/parts/part-00000.parquet.claimed data/part-00000.parquet: permission denied
```

Restore write access to the dataset’s `data/` directory. Check this attempt’s `error.json` for `resumable: true` before resuming. [Recorded failure](examples/testdata/evidence/large-runs/publish-failure.txt)

<a id="when-a-resume-is-refused"></a>

## The resume is refused

<!-- no-journal:begin -->
```text
swath: nothing to resume: no interrupted run in the output directory
```
<!-- no-journal:end -->

Exit 2. Check the directory with `swath show`. Resume bucket output from its local work directory. Rerun
local or hierarchical Azure listings. For a text export, repeat the listing.

<!-- example: text-resume -->
```sh
swath resume media.tsv
```

<!-- example: text-resume-result -->
```text
swath: text output (table, tsv, jsonl) is not resumable: it keeps no journal; run swath list again
```

<!-- example: partial-resume -->
```sh
swath resume inv
```

<!-- example: partial-resume-result -->
```text
swath: inv is partial: 1 unreadable entry: it cannot be resumed; list the tree again once it can be read
```

Exit 3. The partial dataset is already committed. Restore access and list into a new directory, or use
`--overwrite` to replace the partial dataset. Check the new coverage.

## An option is refused on resume

<!-- fixed-on-resume:begin -->
```text
swath: --metadata is fixed for the run and cannot change on resume
See 'swath resume --help'.
```
<!-- fixed-on-resume:end -->

Exit 2. Use only [resume options](commands/swath-resume.md#options), or start over with `swath list --overwrite`. The saved parts and journal are kept.

> `cannot resume: region was us-east-1, now eu-west-1 (start over with swath list --overwrite, or resume with the original settings)`

Exit 2. Restore the environment or S3 profile that selected the recorded endpoint and region. Identity mismatch
records `refused` in `error.json` and preserves the journal and parts. Supply `--azure-sas-token` or
`--s3-bearer-token-command` again if used (exit 2 if missing). A source SAS can also come from
`AZURE_STORAGE_SAS_TOKEN`. Secrets are never recorded.

## Another build started the run

> `this swath narrows the listing to the --include's literal prefix`

Exit 2. Finish the Azure run with the 0.4.0 build that started it.

> `the output directory holds an interrupted run written by swath 0.3, which cannot be resumed; --overwrite replaces it`

Exit 2. A 0.3 run (`.swath-state.json` or `.swath/checkpoint.sqlite`) needs a fresh listing. For a version error such as
`journal version 99 is not supported` (exit 1), finish with the matching build. Overwrite starts over and
discards saved work.
[Resume an interrupted listing](resume-and-refresh.md).

## Resume finds a lock or damaged state

> `another swath process owns this output directory`

Exit 1. Wait for the owner, including a surviving child. Stop the wrapper’s whole process group.
[Check the recorded outcome](reference/exit-codes.md#the-outcome-of-record) before retrying.

With `"resumable": false` in `error.json`, correct the cause (a missing bucket, another region, or an invalid page,
cause `protocol`) and list afresh. A corrupt journal, altered part or invalid page gives exit 1. For
`the journal's last record is damaged or torn and the source no longer reproduces its part`, the range may
have changed, or 0.6.0 died while committing that part (no data is lost). If another version started the run,
resume with it on the same machine before discarding the part in `.swath/suspect/`. A fresh directory preserves
evidence; removing `suspect/` accepts today’s source.
[Recovery rules](internals/durability.md#resume).

## `swath du` shows a size of `-`

A dash means unknown. A lower bound such as `>= 12.0 KiB` omits unknown sizes. A complete listing exits 0.
For local lengths and allocation use default `stat` metadata in place of `names`. Stores supply lengths
only. Check `size_missing` and `allocated_bytes_missing`.
[Apparent and allocated bytes](concepts/sizes.md#apparent-and-allocated-bytes).

## `swath du /` on macOS shows more than the disk holds

> `macOS firmlinks (/Users, /Applications, ...) are the directories under /System/Volumes/Data`

Exit 0 if complete. `firmlinks_counted_twice` means the walk reached Data twice. Pruning Data with
`--exclude` or stopping at its boundary with `-x` prevents the warning. Total each volume separately.

<!-- macos-volumes:begin -->
```sh
swath du -x /System/Volumes/Data
swath du -x /
```
<!-- macos-volumes:end -->

The first total covers Data, including users’ files and installed applications. The second covers the system volume.
[macOS volume boundaries](sources/local.md#limits-and-known-differences).

## Entries could not be read

A local listing can finish with exit 3. Here the account cannot enter `media/locked`. Ordinary stderr names up to five entries relative to the source, with causes. Elapsed time and part size vary.

<!-- example: unreadable -->
```sh
swath list media -o inv
```

<!-- example: unreadable-result -->
```text
swath: warning: unreadable entries:
  locked: permission denied
  partial: 1 unreadable entry; 2 entries, 1 B in 0.1s → inv (1 part, 3.49 KiB)
  next: swath show inv · swath du --from-dataset inv
```

With `-q`, stderr gives the same verdict in one line.

<!-- example: quiet -->
```sh
swath list media -q -o quiet-inv
```

<!-- example: quiet-result -->
```text
swath: 1 entry could not be read and is missing from the output
```

Restore access, list afresh and check the new report.

<!-- example: recovered -->
```sh
swath list media -q -o recovered --report attempt.json
jq -c '.outcome | {exit_code,complete,unreadable}' attempt.json
```

<!-- example: recovered-result -->
```text
{"exit_code":0,"complete":true,"unreadable":0}
```

[Interpret coverage and unreadable counts](results.md#coverage-and-unreadable-entries).

## Find a running or stopped job’s symptom

<a id="known-limits"></a>

[Known limits](guide/known-limits.md) covers platform, provider and scale restrictions.


- <a id="the-run-was-interrupted"></a> [Interrupted run](guide/troubleshoot-a-run.md#the-run-was-interrupted)
- <a id="the-listing-stopped-with-protocol-omitted_keys-or-folder_limit"></a> [Invalid or missing keys and folder limits](guide/troubleshoot-a-run.md#the-listing-stopped-with-protocol-omitted_keys-or-folder_limit)
- <a id="a-dataset-in-a-bucket-fails"></a> [Bucket destination](guide/troubleshoot-a-run.md#a-dataset-in-a-bucket-fails)
- <a id="the-run-stops-as-stuck-exit-75"></a> [Stalled run](guide/troubleshoot-a-run.md#the-run-stops-as-stuck-exit-75)
- <a id="the-run-crawls-under-throttling"></a> [Throttling](guide/troubleshoot-a-run.md#the-run-crawls-under-throttling)
- <a id="a-warning-repeats-about-failing-requests"></a> [Repeated failures](guide/troubleshoot-a-run.md#a-warning-repeats-about-failing-requests)
- <a id="the-endpoint-cannot-be-reached"></a> [Unreachable endpoint](guide/troubleshoot-a-run.md#the-endpoint-cannot-be-reached)
- <a id="the-disk-filled-exit-74"></a> [Full disk](guide/troubleshoot-a-run.md#the-disk-filled-exit-74)
- <a id="memory-is-higher-than---sort-buffer"></a> [High memory](guide/troubleshoot-a-run.md#memory-is-higher-than---sort-buffer)

<a id="reporting-a-problem"></a>

[Report a listing problem](guide/report-a-problem.md).
