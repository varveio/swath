# swath resume

`swath resume` continues an interrupted dataset run with the command its journal recorded.

## Synopsis

<!-- synopsis:begin -->
```text
swath resume DIR [OPTIONS]
```
<!-- synopsis:end -->

## Description

Give the local dataset directory, or the work directory for a bucket destination. Swath
replays the recorded listing, verifies each journaled part by size and SHA-256, and resumes
after the last published key. It lists unpublished rows again except where validated spill
can supply them. Only journaled object-store and HDFS runs support this restart. Local directories
and Azure hierarchical namespaces keep no journal.

The source, route (endpoint, addressing and region), filters, schema and part size stay fixed.
Only the options below and the [diagnostic resume options](../internals/diagnostics.md#options)
can change. Giving any other listing option exits 2 before listing. The last value wins. Use `--no-anonymous` to undo
`--anonymous`, or `--adaptive-limit` to undo `--no-adaptive-limit`.
See [Resume an interrupted run](../resume-and-refresh.md#resume-an-interrupted-run).

## Options

<!-- flags:begin -->
### Output

- <a id="option-output-gcs-credentials-file"></a>[`--output-gcs-credentials-file FILE`](#option-output-gcs-credentials-file)\
  credentials for a GCS -o (default: Application Default Credentials)

  A service account key or authorized-user JSON, with the read-write scope. The destination's own: the source's credentials and --anonymous never apply to it. A resumed listing may give another.

- <a id="option-output-s3-profile"></a>[`--output-s3-profile NAME`](#option-output-s3-profile)\
  the shared config profile an S3 -o takes credentials (and region) from

  Default: the AWS SDK chain (environment, AWS_PROFILE or default, SSO, web identity, IMDS). The destination's own: the source's credentials and --anonymous never apply to it, and its requests are always signed. A resumed listing may give another.

- <a id="option-output-azure-sas-token"></a>[`--output-azure-sas-token TOKEN`](#option-output-azure-sas-token)\
  a shared access signature for an Azure -o; never recorded

  Default: Entra ID (DefaultAzureCredential). The destination's own: the source's SAS, key and --anonymous never apply to it. A resumed listing needs it again, and may give another.

### Object stores

- <a id="option-anonymous"></a>[`--anonymous`](#option-anonymous)\
  send no credentials (a public bucket or container)

  Ignores any configured. For S3 it takes the region and the endpoint_url of the profile from the shared config file (\~/.aws/config) and reads nothing else of the AWS files, so a missing profile or a broken file fails nothing. Without it a source with no usable credentials fails (auth) before anything is read.

- <a id="option-ca-bundle"></a>[`--ca-bundle FILE`](#option-ca-bundle)\
  trust the certificates in this PEM file besides the system's

  For a service behind a private certificate authority. S3: default AWS_CA_BUNDLE.

- <a id="option-no-verify-ssl"></a>[`--no-verify-ssl`](#option-no-verify-ssl)\
  do not verify the service's TLS certificate (warns)

  For a test endpoint only. A resumed listing replays it, and warns again.

- <a id="option-no-anonymous"></a>[`--no-anonymous`](#option-no-anonymous)\
  undo a recorded --anonymous

- <a id="option-verify-ssl"></a>[`--verify-ssl`](#option-verify-ssl)\
  undo a recorded --no-verify-ssl

### Vercel Blob

- <a id="option-vercel-token-env"></a>[`--vercel-token-env NAME`](#option-vercel-token-env)\
  variable that holds the store's token (default `BLOB_READ_WRITE_TOKEN`)

  An environment variable named PREFIX_READ_WRITE_TOKEN, as Vercel names one for each store of a project. No variable of another form is read.

### S3

- <a id="option-s3-profile"></a>[`--s3-profile NAME`](#option-s3-profile)\
  the shared config profile: its credentials, region and endpoint

  Default: the AWS SDK chain (environment, AWS_PROFILE or default, SSO, web identity, IMDS).

- <a id="option-s3-credentials-file"></a>[`--s3-credentials-file FILE`](#option-s3-credentials-file)\
  read this shared credentials file in place of \~/.aws/credentials

  Default: AWS_SHARED_CREDENTIALS_FILE, else \~/.aws/credentials. A file that cannot be opened is refused. Credentials in the environment still come first, unless --s3-profile names a profile.

- <a id="option-s3-bearer-token-command"></a>[`--s3-bearer-token-command COMMAND`](#option-s3-bearer-token-command)\
  a shell command printing a bearer token, sent instead of SigV4

  For GCS's XML API: 'gcloud auth print-access-token'. Never recorded: swath resume needs it again.

- <a id="option-s3-bearer-token-refresh-interval"></a>[`--s3-bearer-token-refresh-interval DURATION`](#option-s3-bearer-token-refresh-interval)\
  run --s3-bearer-token-command again after this long (default `45m`)

  Units: w, d, h, m, s, ms, us and ns.

### GCS

- <a id="option-gcs-credentials-file"></a>[`--gcs-credentials-file FILE`](#option-gcs-credentials-file)\
  a service-account or authorized-user JSON file (default: ADC)

  Without it, Application Default Credentials.

### Azure Blob

- <a id="option-azure-sas-token"></a>[`--azure-sas-token TOKEN`](#option-azure-sas-token)\
  a shared access signature (a query string); never recorded

  Else a SAS in the source's query, else AZURE_STORAGE_SAS_TOKEN; with none, an account key in AZURE_STORAGE_KEY (Shared Key), else Entra ID (DefaultAzureCredential). Give it again to swath resume.

### Performance

- <a id="option-workers"></a>[`-j, --workers N`](#option-workers)\
  listing workers (normally 64; source-specific defaults may differ)

  Raise it (128, 256) for a large listing the service does not throttle: listing waits on round trips, not the CPU; lower it when it throttles at the default.

- <a id="option-encoders"></a>[`--encoders N`](#option-encoders)\
  Parquet encoders, or a .zst file's compression jobs (default: CPUs)

  Lower it to leave cores to other work; the default follows GOMAXPROCS, the descriptor limit and an encoder allowance of 1/16 of memory (as the default sort buffer, whatever --sort-buffer says; at most 1GiB). An explicit count is kept, with a warning when they cannot carry it.

- <a id="option-sort-buffer"></a>[`--sort-buffer SIZE`](#option-sort-buffer)\
  bytes buffered for sorted output; not a total-memory limit

  Covers rows ahead of output, queues and scheduler metadata. Rows spill above this budget or wait when spill is full. Request pages, directory reads, writers, compression and the Go runtime need additional memory. Draining can take another buffer. Encoders have a separate allowance. Default: 1/16 of the lowest detected physical memory, cgroup limit or GOMEMLIMIT, capped at 1GiB (128MiB if unknown). See diagnostics.sort_buffer in the report. Raise it to reduce spill if memory permits. To reduce memory use, lower it along with --workers and --encoders; a text listing that needs no order holds none of this with --no-sort.

- <a id="option-spill-budget"></a>[`--spill-budget SIZE`](#option-spill-budget)\
  fixed cap on spill (default: follows the spill disk's free space)

  By default spill may use the spill filesystem's free space after a reserve (half of it unless the dataset is in a bucket, as the output shares it), re-read while it holds listing back, so a disk grown under a live run is used. Set it when the filesystem is shared with other work. Past it, or at the reserve, listing waits instead of spilling.

- <a id="option-part-interval"></a>[`--part-interval DURATION`](#option-part-interval)\
  close a part with rows after this long, full or not (default `30s`)

  0: by size only. Lower it to close parts sooner on a slow listing (it bounds how long rows wait in an open part, not how much a resume repeats: a closed part still publishes in order); 0 for part boundaries independent of timing. Units: w, d, h, m, s, ms, us and ns. A bare 0, and no other zero, turns it off.

- <a id="option-seed-from"></a>[`--seed-from PATH`](#option-seed-from)\
  object stores: start from a previous listing's key distribution

  A committed dataset of the same source and scope (its cuts.txt, else its parts' key page index), or a cut file (one key per line, ascending bytewise, optionally TAB and the keys expected since the previous cut; a bucket dataset's cuts.txt is one); the engine still splits adaptively.

### Limits

- <a id="option-max-duration"></a>[`--max-duration DURATION`](#option-max-duration)\
  stop the run after this long (exit 124); 0: no limit

  Give every unattended run one. Only a dataset run of an object store (one with a journal) resumes where it stopped; text output and swath du run again. Units: w, d, h, m, s, ms, us and ns. A bare 0, and no other zero, turns it off.

- <a id="option-stall-timeout"></a>[`--stall-timeout DURATION`](#option-stall-timeout)\
  stop as stuck after this long without progress (exit 75) (default `10m`)

  0: never. Raise it for a service that is slow to answer for minutes at a time. Only a dataset run of an object store (one with a journal) resumes where it stopped. Units: w, d, h, m, s, ms, us and ns. A bare 0, and no other zero, turns it off.

- <a id="option-spill-wait-timeout"></a>[`--spill-wait-timeout DURATION`](#option-spill-wait-timeout)\
  stop after waiting this long on a full spill cap (exit 74); 0: wait

  Listing waits on the output while spill is refused, which on a large bucket can be close to a stall; after 2 minutes swath says so. Set it on an unattended run to stop instead (cause spill_budget), then resume with more disk or a larger --spill-budget. Only a dataset run of an object store (one with a journal) resumes where it stopped. Units: w, d, h, m, s, ms, us and ns. A bare 0, and no other zero, turns it off.

- <a id="option-request-timeout"></a>[`--request-timeout DURATION`](#option-request-timeout)\
  per-request timeout; a request over it is retried (default `30s`)

  Raise it for a slow endpoint or emulator whose pages take longer to answer. Units: w, d, h, m, s, ms, us and ns.

- <a id="option-request-rate"></a>[`--request-rate N`](#option-request-rate)\
  cap every HTTP attempt at N per second (0: no cap)

  Set it to stay under a request quota shared with other clients. Refused when the spacing exceeds half --stall-timeout.

- <a id="option-no-adaptive-limit"></a>[`--no-adaptive-limit`](#option-no-adaptive-limit)\
  do not lower concurrency when the service throttles requests

  Turn it off (with --request-rate) when a run crawls under sustained throttling with the limit near 1. Without it each of the --workers listing workers waits on one page at a time, and seed listings and structure probes run beside them.

- <a id="option-adaptive-limit"></a>[`--adaptive-limit`](#option-adaptive-limit)\
  undo a recorded --no-adaptive-limit

### Reporting

- <a id="option-report"></a>[`--report FILE`](#option-report)\
  write the run report (JSON) to FILE, or - for stdout, at the end

  Written on success or failure, not when the command does not parse. Refused before listing (exit 2): a directory; a missing parent, unless it is the -o directory list creates; - where stdout carries rows; the local source or an existing regular file or symlink inside it, even inside -o; a file another option reads. This covers every local operand, file:// URL and recorded resume source, even on a refused command. A resume that cannot tell what the run listed warns and keeps an existing FILE. Non-regular streams are allowed; a stream to a multiply linked regular file is refused. Failing the final write exits 1.

- <a id="option-verbose"></a>[`-v, --verbose`](#option-verbose)\
  a start line, progress records; -vv, -vvv: the request log

  -vv adds each failed request and retry with its cause, -vvv every request (credentials and tokens redacted).

- <a id="option-quiet"></a>[`-q, --quiet`](#option-quiet)\
  no warnings, no automatic progress or closing lines (-qq: no errors)

  With -qq the exit code and the reports stand alone.

- <a id="option-progress"></a>[`--progress`](#option-progress)\
  show progress on stderr (default: a terminal that rows do not share)

  Not by default with -q or -v (which appends progress records), nor while rows go to the same terminal, where swath list refuses it; swath du's table comes after the line is erased.

- <a id="option-no-progress"></a>[`--no-progress`](#option-no-progress)\
  no live progress on stderr

- <a id="option-progress-interval"></a>[`--progress-interval DURATION`](#option-progress-interval)\
  how often progress is printed (at least 1s); implies --progress

  Default 1s while the line redraws on a terminal, 30s for appended records. Units: w, d, h, m, s, ms, us and ns.

- <a id="option-stats"></a>[`--stats`](#option-stats)\
  print the closing lines on stderr, with the run's statistics

  The closing lines (the verdict, the count, the time, where the output went, what to run next) print by default for runs over 1.5 s, runs that write output, and runs that do not complete; not with -q, nor after a closed downstream pipe. --stats prints them always, followed by the requests, in flight, throttles, retries, the estimate and the peak RSS.

- <a id="option-no-stats"></a>[`--no-stats`](#option-no-stats)\
  no closing lines on stderr

- <a id="option-color"></a>[`--color auto|always|never`](#option-color)\
  color progress, closing lines, the help and du's view (default `auto`)

  auto: on a terminal, without NO_COLOR or TERM=dumb; CLICOLOR_FORCE forces it.

- <a id="option-log-format"></a>[`--log-format text|json`](#option-log-format)\
  stderr as text, or json: one JSON object per line (default `text`)

  json: warnings, the start line, progress records, the request log and the outcome as events, no redrawn line or closing lines.

<!-- flags:end -->

## Examples

After an interruption, use the directory on the `next:` line. Swath quotes a path the shell
would split or expand (single quotes on Unix, double quotes on Windows) and prefixes a leading
dash with `./`. A repeated resume on an already complete dataset exits 0.

<!-- example: complete -->
```console
$ swath resume media-inventory
media-inventory is already complete: nothing to resume
```

You can raise the worker count, set a new deadline and give this attempt a fresh report path.
Swath writes an external report only when the resume requests one. It never replays the earlier
attempt's `--report`. For a journaled listing of a bucket stopped after three published parts,
the following command keeps those parts, makes any remaining billable listing requests,
and writes a new report. With `-q` a successful restart prints no closing lines.

<!-- resume-journal:begin -->
```sh
swath resume logs-inventory --workers 128 --max-duration 1h --report attempt-2.json -q
```
<!-- resume-journal:end -->

Resupply a required SAS with `--azure-sas-token` for the source or
`--output-azure-sas-token` for the destination. Neither token is recorded.

Changing the part size exits 2 before listing. Omit it to resume with the recorded size.

<!-- example: fixed -->
```console
$ swath resume media-inventory --part-size 1MiB
stderr> swath: --part-size is fixed for the run and cannot change on resume
stderr> See 'swath resume --help'.
```

For an interrupted local listing, resume exits 2 and points to the saved status and restart instructions. [Example with a stopped directory](swath-show.md#examples).

## Exit status

The codes of [`swath list`](swath-list.md#exit-status). 2 also when the directory holds no interrupted run, or
when the environment resolves another route than the run's (another region or endpoint): the directory is
left as it was. 0 when the dataset is already complete; 3 when it is committed with partial coverage (a finalized
partial sample, or entries that could not be read). See [Exit codes](../reference/exit-codes.md).

## Environment

The provider's credential variables ([Sources](../sources/README.md)); a resume reads them again.

## Files

`DIR/.swath/journal` (the recorded command and the published parts; `swath show DIR --journal` prints it) and
`DIR/error.json` (the last attempt's outcome).

## See also

[`swath list`](swath-list.md), [`swath show`](swath-show.md), [Stop, resume and refresh](../resume-and-refresh.md#stopping-and-resuming),
[Exit codes](../reference/exit-codes.md)
