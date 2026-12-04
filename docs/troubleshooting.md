# Troubleshoot a listing

<a id="troubleshooting"></a>

Match the message on stderr to an entry below. A run report also records the exit code, class and
cause. [Exit codes](reference/exit-codes.md).

## Credentials could not be loaded

> `could not obtain credentials (environment): AWS_ACCESS_KEY_ID is set without AWS_SECRET_ACCESS_KEY`

Swath stopped before listing with exit 1 and cause `auth`. Fix the credential source named in the
message. For a key pair, check that the same process receives both variables.

For a profile, token or credentials file, check that the listing account can load it. Renew an expired
AWS SSO login with `aws sso login`. Check that the file named by `GOOGLE_APPLICATION_CREDENTIALS` exists.

> `swath: could not obtain credentials (Entra ID, DefaultAzureCredential): DefaultAzureCredential: failed to acquire a token. For public storage use --anonymous; -v shows the details`

On a host outside Azure, the listing account may have no Entra ID credential.
If automatic credential discovery failed and the source permits public listing, select `--anonymous`
explicitly. With `-v`, the outcome message gives the full cause. A run report stores it in
`outcome.error`. [Source credentials](sources/README.md#credentials-on-every-object-store).

## Access denied

> `AccessDenied`

The service refused the listing (exit 1, cause `access_denied`).
Swath reads no objects, so object read permission is not needed. Check the identity's permission on
the named bucket or container. S3 needs `s3:ListBucket` for current objects or `s3:ListBucketVersions`
for versions.

GCS needs `storage.objects.list`. An Azure SAS needs list permission.

Retrying sends billable listing requests. Try a small prefix covered by the grant.
[Source permissions](sources/README.md).

## The bucket or container does not exist

> `NoSuchBucket` · `notFound` · `ContainerNotFound`

Check the source name and endpoint. These source errors produce exit 1 with cause `not_found`. An empty
prefix in an existing bucket can produce a complete listing with zero rows.

A generic Azure `ResourceNotFound` or a missing destination bucket can have no recorded cause. Check
which address the error names. [Choose a source](sources/README.md).

## The bucket is in another region

> `give --s3-region eu-west-1`

S3 returned its bucket region (exit 1, not resumable, cause `region_redirect`). Set `--s3-region` or
`AWS_REGION` to the region in your message. Check it against the bucket's configuration.
[Amazon S3](sources/s3.md).

## Unknown flag

<!-- unknown-flag:begin -->
```text
swath: unknown flag --region (did you mean --s3-region?)
```
<!-- unknown-flag:end -->

Exit 2; nothing was changed. Use the provider prefix on options such as `--s3-region`. Check the
command’s help for the spelling your build accepts.
[Options changed since 0.3.2](https://github.com/varveio/swath/releases/tag/v0.4.0).

## The total-only option is refused

<!-- du-spelling:begin -->
```text
swath: unknown flag --summarize (the total alone is the default: --depth 0)
```
<!-- du-spelling:end -->

Exit 2; nothing was changed. Use `--depth 0` for the total alone. In a pipe that is the default.
[Size summary output](totals.md#totals-per-prefix).

## An option applies to another provider

<!-- provider-option:begin -->
```text
swath: --s3-profile applies to S3 sources, not to GCS sources
```
<!-- provider-option:end -->

Exit 2; nothing was changed. The source address selects the provider. Remove the option or choose one
for that source. Check the URI scheme before changing credentials. [List options](commands/swath-list.md#options).

## The output directory is refused

<!-- output-not-empty:begin -->
```text
swath: inventory: output directory is not empty (use --overwrite to replace a previous dataset)
```
<!-- output-not-empty:end -->

Exit 2; nothing was changed. Choose a new or empty directory. To replace an existing Swath dataset,
first inspect its source and coverage with `swath show`. Use `--overwrite` only if you intend to
discard that dataset. For a Windows file in use, see
[Windows cannot replace an open file](#windows-cannot-replace-an-open-file).
[Replacing output](resume-and-refresh.md#start-over-with---overwrite).

## The directory holds other files

<!-- overwrite-a-stranger:begin -->
```text
swath: -o: inventory: output directory does not hold a previous swath dataset
```
<!-- overwrite-a-stranger:end -->

Exit 2; nothing was changed. Swath found no dataset it could replace. Keep those files and choose a
new sibling directory. Check its path before retrying.

## The output is inside the listed directory

<!-- output-inside-the-tree:begin -->
```text
swath: -o: tree/inventory: output directory is not empty, and cannot replace an output inside the listed root (write the dataset to a new directory outside the listed root)
```
<!-- output-inside-the-tree:end -->

Exit 2; nothing was changed. The destination is already populated. Swath refuses to replace it inside
the source, even with `--overwrite`. Check that the new destination sits outside the tree.

## The output inside the listed directory holds an interrupted run

<!-- interrupted-run-inside-the-tree:begin -->
```text
swath: -o: tree/inventory: output directory is not empty, and cannot replace an output inside the listed root: it holds an interrupted run (swath resume DIR continues it; a new dataset goes to a new directory outside the listed root)
```
<!-- interrupted-run-inside-the-tree:end -->

Exit 2; nothing was changed. Check which source the interrupted run recorded with `swath show`.
Resume that run if you want it. To list the current tree, choose a fresh sibling destination.

## The output holds an interrupted run

<!-- interrupted-run:begin -->
```text
swath: inventory: output directory is not empty: it holds an interrupted run (swath resume DIR continues it; --overwrite starts over)
```
<!-- interrupted-run:end -->

Exit 2; nothing was changed. Inspect the recorded source and stopping reason with `swath show`.
Resume to keep its saved work. Starting over with `--overwrite` discards that work.
[Resume an interrupted listing](resume-and-refresh.md).

## Windows refuses a directory sync

> `journaled output needs directory syncs, which the output's filesystem refused`

Swath exits 1 because it cannot safely record progress on that filesystem. Choose a local NTFS volume
for the output, or for the work directory of a bucket destination. Check the volume behind that path.
Text output is an option when you only need rows.
[Windows dataset destinations](guide/known-limits.md#windows-dataset-destinations).

## Windows cannot replace an open file

> `another program may hold it, or a file in it, open: close that program and run again`

An editor or dataset reader holding the named file open can make replacement fail with exit 1.
Close it. If an overwrite stopped during installation, inspect the destination with `swath show`.

The previous dataset stays readable if rollback succeeded. Once the program is closed,
`swath resume DIR` installs the replacement committed beside it. With `the rollback is incomplete`,
neither version is installed. Resume the destination to finish installation, then check the selected dataset.
[Replacing output](resume-and-refresh.md#start-over-with---overwrite).

## `-o` names a format Swath does not write

<!-- csv-output:begin -->
```text
swath: -o x.csv: swath does not write .csv files; -o takes a dataset directory (any other name, or one ending in /), a GCS, S3 or Azure Blob prefix with --work-dir, NAME.tsv or NAME.jsonl (optionally .gz or .zst), or - for stdout
```
<!-- csv-output:end -->

Exit 2. Choose a supported suffix. For a spreadsheet or SQL tool, write a TSV file and check its header.
[Text output](output.md#text-rows).

## The resume is refused

> `nothing to resume: no interrupted run in the output directory`

Exit 2. Check the directory with `swath show`. A remote destination resumes from its local work
directory. A local listing or an Azure hierarchical listing keeps no journal.

> `swath: inv is partial: 1 unreadable entry: it cannot be resumed; list the tree again once it can be read`

Exit 3. The partial dataset is already committed. Restore access and list again.

## An option is refused on resume

> `--NAME is fixed for the run and cannot change on resume`

Exit 2. Omit the named option. For an identity mismatch (exit 2), restore the recorded endpoint and
region. If an explicit SAS or bearer-token command is missing (exit 2), give it again.

## Another build started the run

> `this swath narrows the listing to the --include's literal prefix`

Exit 2. Finish the Azure run with the 0.4.0 build that started it.

> `the output directory holds an interrupted run written by swath 0.3, which cannot be resumed; --overwrite replaces it`

Exit 2. A 0.3 run needs a fresh listing. For an unsupported journal version (exit 1), finish with the
matching build.
[Resume refusals](resume-and-refresh.md#when-a-resume-is-refused).

## Resume finds a lock or damaged state

> `another swath process owns this output directory`

Exit 1. Wait for the original process to exit, including any child still running after its wrapper
stopped. Check the recorded outcome before retrying.

A corrupt journal, altered part or nonresumable protocol error also gives exit 1 and calls for a
fresh listing. If a part in `.swath/suspect/` cannot be reproduced (exit 1), its source range may
have changed. A fresh directory preserves the stopped output. Removing the suspect directory instead
accepts the source as it is now.
[Recovery rules](internals/durability.md#resume).

## `swath du` shows a size of `-`

A dash means the size is unknown. A complete listing still exits 0. With names-only metadata, files
lack both lengths and allocation. For lengths, list again without `--metadata names` (the default is `stat`).
An object store supplies lengths only. Check `size_missing` and
`allocated_bytes_missing` before using a total.
[Apparent and allocated bytes](totals.md#apparent-and-allocated-bytes).

## `swath du /` on macOS shows more than the disk holds

> `macOS firmlinks (/Users, /Applications, ...) are the directories under /System/Volumes/Data`

The `firmlinks_counted_twice` warning means the walk reached Data by both paths. A complete walk
still exits 0. Total the Data volume and the system volume separately.

<!-- macos-volumes:begin -->
```sh
swath du -x /System/Volumes/Data
swath du -x /
```
<!-- macos-volumes:end -->

Check that each total names the intended root.
[macOS volume boundaries](sources/local.md#limits-and-known-differences).

## Entries could not be read

> `swath: 1 entry could not be read and is missing from the output`

With quiet output this line accompanies exit 3.

> `swath: warning: unreadable entries:`

Without `-q`, stderr names up to five affected entries and their causes. The exit status is also 3.
Check access as the account that runs Swath. After restoring access, list into a new directory.
Check the saved coverage before using its totals.
[What a listing covers](results.md#coverage-and-unreadable-entries).

<a id="known-limits"></a>

[Known limits](guide/known-limits.md) covers platform, provider and scale restrictions.

## To move: docs/guide/troubleshoot-a-run.md

### The run was interrupted

A dataset run of an object store stopped by a signal (129, 130, 143), `--max-duration` (124), `--stall-timeout`
(75), a full disk or `--spill-wait-timeout` (74) keeps its published parts and journal. `swath show DIR` prints where it stopped,
`swath resume DIR` continues it. A local tree, an Azure hierarchical namespace, text output and `swath du` keep no journal: run them again.
A text file (`-o FILE.tsv`) is written only when the listing finishes; a stopped run discards it, and its
closing lines say `no file written`. After `--max-duration` the last line says which applies:

```text
swath: deadline: --max-duration reached (swath resume inv --max-duration 0 continues it without a deadline; a plain resume keeps the recorded one)
swath: deadline: --max-duration reached (it cannot be resumed: run it again with a longer --max-duration, or without one)
```

### The listing stopped with `protocol`, `omitted_keys` or `folder_limit`

Each is exit 1, with the cause in the last line on stderr, in the run report (`--report`) and, for a dataset
run, in `error.json`. The store answered in a way
Swath will not write a dataset from, or a folder was too large for the listing in use.

| Cause | What happened | What to do |
|---|---|---|
| `protocol`, an S3-compatible store | a page out of byte order, or otherwise not as S3 answers | say which store it is (`--s3-compat r2` or `b2` behind another host name), or list folder by folder (`--s3-listing tree`): [S3-compatible stores](sources/s3.md#s3-compatible-stores) |
| `protocol`, naming a folder that "could hold keys of the scope under another spelling" (Cloudflare R2) | the source prefix does not end in `/`, and R2 merges two spellings of a folder name | list a prefix that ends in `/`: the folder above it, or each folder you want ([Cloudflare R2](sources/s3.md#cloudflare-r2)) |
| `protocol`, a key with a second `is_latest` entry (`--all-versions`) | the store marked two versions of one key latest | not resumable: list again with `--overwrite`; on Backblaze B2 behind another host name give `--s3-compat b2` ([every version](all-versions.md)) |
| `omitted_keys` | the store ended a listing early while keys followed, and asking again did not bring them back | `swath resume`; if it repeats, the store needs fixing ([S3-compatible stores](sources/s3.md#s3-compatible-stores)) |
| `folder_limit` | a folder walk met a folder, or folders at once, larger than it holds in memory | fewer `--workers` when the message names the folders read at once (`swath resume` then continues the run); for one folder too large, which a resume would meet again, the folder's subfolders as separate sources, or `--s3-listing range` on a store other than R2 ([Cloudflare R2](sources/s3.md#cloudflare-r2), [Vercel Blob](sources/vercel.md#limits-and-known-differences)) |

A Vercel Blob token that is missing, malformed or another store's stops the run with exit 1, cause `auth`,
before any request ([Vercel Blob](sources/vercel.md)).

### A dataset in a bucket fails

| Message or exit | Meaning | What to do |
|---|---|---|
| exit 2, `-o gs://...` (or `s3://...`, `az://...`): `a dataset in a bucket needs --work-dir DIR` | the run has nowhere to keep its lock, journal and spill | give `--work-dir DIR`, a local directory of its own |
| exit 2, `a credentials file ... is for a GCS destination`, `a profile and a region ... are for an S3 destination`, `a shared access signature ... is for an Azure destination` | a destination option of another provider | drop it, or give the one for the destination's provider |
| exit 2, `the run in DIR was started with --output-azure-sas-token, which is never recorded` | the Azure destination's SAS is not in the journal | give `--output-azure-sas-token` to `swath resume DIR` again (a rotated one is fine) |
| an Azure destination's `AuthorizationPermissionMismatch` or `AuthorizationFailure` (403) | the SAS lacks a permission, or the Entra ID identity a data role ([writing to a bucket](production.md#writing-to-a-bucket)) | grant it, then `swath resume DIR` |
| `authorized requests are not permitted for non-TLS protected (https) endpoints` | Entra ID (no `--output-azure-sas-token`) on an `http://` endpoint, such as an emulator's | give the emulator a SAS |
| `destination: remote: destination configuration: ...` | the S3 destination's AWS configuration does not load: a missing `--output-s3-profile`, an unreadable CA bundle | fix the profile or the shared config files |
| exit 2, `the destination already holds a dataset` | the prefix has a `manifest.json`; datasets in a bucket are not replaced | write to another prefix |
| exit 2, `the destination overlaps the listed source` | the listing would list the dataset's own objects, or the dataset would sit inside the listed prefix | write to another bucket or a prefix outside the source's |
| exit 75, class `unresolved` | the manifest's creation failed in a way that does not say whether it happened, and no manifest is there yet; every part is kept | `swath resume DIR` creates the same manifest again; without a journal (a local tree), check the prefix for a manifest before deleting anything under it |
| exit 1, `cause` `lost_race` | another run created the prefix's manifest first; this run deleted its own parts (`output.remote.orphans_left` counts any it could not; resuming the work directory tries again) | write to another prefix |
| exit 2, `--report` names the work directory's `commit.json` | the commit marker's name is reserved | write the report elsewhere |
| exit 1, `cause` `remote_altered` | a part the journal records was replaced, deleted or changed in the bucket | start over at a new prefix |
| exit 1, `cause` `candidate_mismatch` | the work directory's saved manifest names other parts than the resume recovered (its journal lost the final record) and may still be created | read the prefix's manifest once no request can still be pending: if there is none, start over at a new prefix |
| exit 1, `cause` `unsafe_layout` | something in the work directory's `.swath/remote/` is a link or not what Swath made | inspect the work directory; start over with a new one |
| a warning that the commit's aftermath is not finished | the dataset is committed, but deleting this run's leftover parts or writing `run.json` failed | `swath resume DIR` finishes it and exits 0 |
| `output.remote.aborts_unconfirmed` above 0 (S3) | an aborted multipart upload's abort failed or could not be confirmed: its parts stay stored, unlisted and billed | nothing in the run: the bucket's lifecycle rule for incomplete multipart uploads removes them ([writing to a bucket](production.md#writing-to-a-bucket)) |

Errors never quote a resumable upload's session URL (its query is a credential for the upload), an S3
multipart upload's id, an Azure destination's SAS or its block ids: a URL in an error shows its scheme, host and
path only, an upload id is shown as `[upload-id]`, a block id as `[block-id]`, and a SAS signature an Azure
error body quotes back as `[redacted]`.

### The run stops as stuck (exit 75)

Nothing progressed for `--stall-timeout` (10 minutes). The `cause` says what kept rising: `stuck_throttle`
(the service throttled), `stuck_timeouts` (requests ran past `--request-timeout`), `stuck_empty_chain` (the
service answered only empty pages), `stuck_no_rows` (requests failed or hung). Swath wrote every goroutine's
stack to `DIR/.swath/stacks-stuck.txt` (without an output directory, to the file in the temporary directory
that its warning names; `-v` prints the stacks on stderr too). Resume once; if it happens again on the same output, keep that file and
the report: a person needs to look. A service that is slow for minutes at a time needs a larger
`--stall-timeout`. An Azure account busy before the listing starts (503 `ServerBusy` on its namespace check)
stops the same way: run the command again once the service answers.

### The run crawls under throttling

`throttles` rises in `progress.json` and the request limit falls below `--workers`. For a quota shared with
other clients, set `--request-rate N` below it. If the limit stays near 1 under sustained throttling, use
`--no-adaptive-limit --request-rate N` ([Throttling](watch-a-run.md#throttling)).

### A warning repeats about failing requests

```text
swath: warning: S3 127.0.0.1:9: 503 Service Unavailable (retrying; 14 attempts; the run stops as stuck after 10m0s without progress)
```

Every request has failed with one cause for 10 seconds. Swath keeps retrying until `--stall-timeout` or
`--max-duration`, as the warning says; check the endpoint, the network and `--endpoint-url`. A connection that
nothing has ever answered at is the next section's. A run that ends without any request
answered names the cause in its final error:

```text
swath: deadline: --max-duration reached; every request was failing: S3 127.0.0.1:1: connection refused (30 attempts)
```

### The endpoint cannot be reached

```text
swath: warning: S3 127.0.0.1:9000: connection refused (retrying; 25 attempts; nothing has answered: the run stops as unreachable 30s after the first attempt)
swath: list s3://bucket/: endpoint http://127.0.0.1:9000 cannot be reached (connection refused): nothing has answered in 30.4s; check the endpoint address, and that the service is running
```

Exit 75, cause `unreachable`: the run is stuck, found early. Nothing in the run has been answered, and for 30
seconds (at most half `--stall-timeout`) every connection was refused, its host was not found, or no route led
to it: a mistyped `--endpoint-url` (or `AWS_ENDPOINT_URL`, `STORAGE_EMULATOR_HOST`), or an emulator (MinIO,
Azurite, the GCS emulator) that is not running yet. Nothing was listed, so a dataset run removes its journal
and work files: run the corrected command again on the same `-o` (the outcome is in `--report`, not in
`error.json`). A resume whose run had published parts keeps its journal: once the endpoint answers,
`swath resume DIR` continues it. Once anything has answered,
connections that fail later are an outage instead: Swath retries them until `--stall-timeout`.

### The disk filled (exit 74)

A part, the journal or the manifest could not be written. Free space, or move the output directory to a
larger disk, and `swath resume DIR`. A sorted run of a large bucket spills almost every row once on the
output's filesystem, unless it is seeded from the previous dataset (`--seed-from`): size the disk as [disk sizing](size-a-run.md#disk-sizing) says, or cap spill with
`--spill-budget` (listing then waits instead of spilling).

A run that is far short of spill room keeps going at the output's pace, which on a very large bucket can be a
few rows a second. After 2 minutes of it Swath prints, and repeats every 30 minutes while it lasts:

```text
swath: spill cap too small: listing has waited on the output for 2m0s: the spill cap cannot hold the rows listed ahead of it (spill 91.0 GiB, cap 91.0 GiB, free-space reserve 1.00 GiB); the output writes 9,800 rows/s; the cap follows the spill disk: grow the disk, or free space on it, and listing continues, or let it run: it finishes, slowly
```

With a `--spill-budget` the remedy reads `stop the run and resume it with more disk or a larger --spill-budget (swath resume inventory --spill-budget SIZE)`.

`progress.json` has `order.spill_pressure_since` meanwhile, and the report `diagnostics.resources.spill.refused` above 0
([short of disk](watch-a-run.md#disk)). With the default cap, grow the spill filesystem
under the running process: the cap follows the disk, and listing continues once the next frame finds the room
(`diagnostics.resources.spill.cap_raises`). With a `--spill-budget`, stop it and resume with a larger one on a disk that has
the room (a plain resume keeps the recorded cap; with the default cap it derives one from the free space it
finds), or let it finish. With `--spill-wait-timeout DURATION` the run stops by itself once
the wait has lasted that long: exit 74, `cause` `spill_budget`, the error ending
`stopped by --spill-wait-timeout 30m0s: resume it with more disk or a larger --spill-budget (swath resume inventory --spill-budget SIZE)`.

### Memory is higher than `--sort-buffer`

`--sort-buffer` bounds the rows held between listing and encoding, not the process's memory: pages in flight,
directories being read, the encoders, the tail after listing and the garbage collector come on top, and Swath
sets no total-memory limit. Read `process.peak_rss_bytes` in the report of a representative run. To use less,
lower the budget together with `--workers` and `--encoders`: a lower budget alone can spill more without
lowering the peak ([Memory](size-a-run.md#memory)).

## To move: docs/guide/report-a-problem.md

### Reporting a problem

Report a bug or a confusing message as a [GitHub issue](https://github.com/varveio/swath/issues/new), with:

- the output of `swath --version`, the command line, the provider and region;
- the run report: `DIR/run.json` beside a dataset, `DIR/error.json` when the run did not complete, or the
  file of a rerun with `--report run.json` (redact bucket names and keys);
- for a stall or a forced exit, `DIR/.swath/stacks-stuck.txt` or `stacks-forced-exit.txt` (or the temporary
  file the warning named).

`-vv` on stderr shows each failed request and retry with its cause.

The internals of these records, `error.json`'s rules, the watchdog and the forced exit, are in
[Run lifecycle (internals)](internals/run-lifecycle.md); the workspace under `.swath/` in
[Durability and resume (internals)](internals/durability.md).
