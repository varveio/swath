# swath list

List objects or filesystem entries as text rows or sorted Parquet.

## Synopsis

<!-- synopsis:begin -->
```text
swath list SOURCE [OPTIONS]
swath ls SOURCE [OPTIONS]
```
<!-- synopsis:end -->

## Description

Swath lists metadata in ascending key-byte order, unless [`--no-sort`](#option-no-sort). SOURCE can be a [bucket or prefix, a directory,
or a single file](../sources/README.md#choose-a-source). Store listings make billable requests. Requester-pays buckets charge the requester.

With no destination or with `-o -`, stdout carries a table on a terminal and TSV in a pipe.
Use `--format` to choose. A `.tsv` or `.jsonl` destination, optionally compressed, replaces
the named file once the listing finishes. A directory destination receives sorted Parquet parts.
Start with a new or empty directory, or use `--overwrite` to replace a previous Swath dataset.
A bucket destination (`-o gs://…`, `s3://…` or `az://…`) needs `--work-dir DIR`, a fresh prefix
and its own credentials. See
[Choosing an output](../output.md#choosing-an-output) and [Writing to a bucket](../guide/write-to-a-bucket.md#writing-to-a-bucket).

## Options

<!-- flags:begin -->
### Output

- <a id="option-output"></a>[`-o, --output PATH`](#option-output)\
  a dataset DIR, a .tsv or .jsonl file (.gz, .zst), or - (stdout)

  A name ending in .parquet is refused unless it ends in / (an explicit directory). A file's name says its format; a --format that agrees with it is accepted. The SOURCE file, or a file another option names for this command to read, is refused under any name (exit 2).

- <a id="option-format"></a>[`--format auto|table|tsv|jsonl`](#option-format)\
  on stdout: auto is the table on a terminal, TSV otherwise

- <a id="option-no-header"></a>[`--no-header`](#option-no-header)\
  TSV: leave out the header line of column names

  Not with the table, JSONL or a dataset; on a terminal the rows are then TSV.

- <a id="option-columns"></a>[`--columns NAME[,NAME...]`](#option-columns)\
  TSV and JSONL: these columns, in order (repeatable)

  By the dataset's column names; a name the source's schema lacks is refused, listing its columns. Not with the table or a dataset; on a terminal the rows are then TSV.

- <a id="option-overwrite"></a>[`--overwrite`](#option-overwrite)\
  replace a previous dataset in a local -o

- <a id="option-no-sort"></a>[`--no-sort`](#option-no-sort)\
  text rows: write each as it is listed, in no order

  No row is held to be sorted and nothing spills: memory is the pages in flight (a provider that reads a folder whole holds that folder), each worker's formatted batch and the ranges waiting to be listed, not the listing's size. The order changes from run to run, and a key's versions need not be adjacent. Each range's keys are still checked, but a key that two ranges list is written twice: only a sorted listing checks the whole stream. Not with a dataset, whose parts are sorted, or with the options of the sort (--sort-buffer, --spill-budget, --spill-wait-timeout).

- <a id="option-work-dir"></a>[`--work-dir DIR`](#option-work-dir)\
  the local directory for a run's working files, never the dataset

  A listing's lock, journal and spill, or an import's copies of files and spill. A dataset directory holds its own, where swath resume looks for them, so swath list takes this with a bucket -o (GCS, S3 or Azure Blob) alone, and needs it there: swath resume DIR continues the run. swath import, which is not resumed, takes it with any -o, makes a directory of its own there and removes it at the end; its default is the output's workspace, or for a bucket -o the system's temporary directory (TMPDIR). Size it for the spill budget and a reserve.

- <a id="option-output-gcs-credentials-file"></a>[`--output-gcs-credentials-file FILE`](#option-output-gcs-credentials-file)\
  credentials for a GCS -o (default: Application Default Credentials)

  A service account key or authorized-user JSON, with the read-write scope. The destination's own: the source's credentials and --anonymous never apply to it. A resumed listing may give another.

- <a id="option-output-s3-region"></a>[`--output-s3-region NAME`](#option-output-s3-region)\
  the region of an S3 -o

  Default: AWS_REGION, AWS_DEFAULT_REGION, the --output-s3-profile's, else us-east-1. A resumed listing keeps the region resolved.

- <a id="option-output-s3-profile"></a>[`--output-s3-profile NAME`](#option-output-s3-profile)\
  the shared config profile an S3 -o takes credentials (and region) from

  Default: the AWS SDK chain (environment, AWS_PROFILE or default, SSO, web identity, IMDS). The destination's own: the source's credentials and --anonymous never apply to it, and its requests are always signed. A resumed listing may give another.

- <a id="option-output-azure-sas-token"></a>[`--output-azure-sas-token TOKEN`](#option-output-azure-sas-token)\
  a shared access signature for an Azure -o; never recorded

  Default: Entra ID (DefaultAzureCredential). The destination's own: the source's SAS, key and --anonymous never apply to it. A resumed listing needs it again, and may give another.

- <a id="option-output-endpoint-url"></a>[`--output-endpoint-url URL`](#option-output-endpoint-url)\
  the endpoint of a bucket -o (default: the provider's)

  GCS's JSON API base, an S3-compatible endpoint URL, or an Azure blob service base. GCS: as the SDK takes it (https://storage.googleapis.com/storage/v1/). S3: addressed path-style; AWS_ENDPOINT_URL and AWS_ENDPOINT_URL_S3 are never applied to the destination. Azure: the account is its first path segment, as for an emulator (http://127.0.0.1:10000 serves ENDPOINT/ACCOUNT/CONTAINER). A resumed listing keeps it.

### Filters

- <a id="option-include"></a>[`--include GLOB`](#option-include)\
  keep keys this glob matches (repeatable: any of them)

  Matched against the key below SOURCE: with a '/' from SOURCE's root (logs/\*.gz), without one the last segment at any depth (\*.gz). \* and ? stay within a segment, \*\* is whole segments, \[a-z\], \[!a-z\], {a,b}, \\c. Anchored includes narrow the listed prefix; on S3, GCS and flat Azure in parallel mode, if the store refuses to list the prefix they share, Swath lists each include's own prefix (not on GCS with --anonymous, which answers 401). Recursive excludes can also prune local traversal.

- <a id="option-exclude"></a>[`--exclude GLOB`](#option-exclude)\
  drop keys this glob matches (repeatable; beats any include)

  Matched as --include is. dir/ drops a directory's own row, dir/\*\* the rows below it. Local trees skip traversal below directories covered by a terminal /\*\*; other excludes only filter rows.

- <a id="option-include-regex"></a>[`--include-regex REGEX`](#option-include-regex)\
  keep keys this RE2 regex matches anywhere in the key (repeatable)

  Matched against the key below SOURCE, as a glob is, on every source: ^b/ is SOURCE's b/. Any include, glob or regex, keeps a key. ^ with a literal prefix narrows the listed prefix as a glob's does.

- <a id="option-exclude-regex"></a>[`--exclude-regex REGEX`](#option-exclude-regex)\
  drop keys this RE2 regex matches anywhere in the key (repeatable)

- <a id="option-min-size"></a>[`--min-size SIZE`](#option-min-size)\
  keep objects (local: entries) of at least this size (1K, 1.5GiB)

  Every SIZE: a number, 1.5 too, of bytes, or of K, M, G, T, P, E or KiB, MiB, ... (powers of 1024) or KB, MB, ... (powers of 1000), in any case.

- <a id="option-max-size"></a>[`--max-size SIZE`](#option-max-size)\
  keep objects or entries of at most this size

- <a id="option-modified-since"></a>[`--modified-since TIME`](#option-modified-since)\
  keep objects or entries modified at or after TIME (2026-01-01, now-7d)

  Every TIME: an RFC 3339 time (2026-01-01T12:00:00Z, or with an offset), a date, or now-DURATION (now-7d; 7d is the same), that long before the run started. A date is its day in UTC, whatever TZ is: since its start, until its end. What it comes to is recorded, and a resume keeps it.

- <a id="option-modified-until"></a>[`--modified-until TIME`](#option-modified-until)\
  keep objects or entries modified at or before TIME (a date: its end)

- <a id="option-storage-class"></a>[`--storage-class NAME[,NAME...]`](#option-storage-class)\
  keep objects in these storage classes (STANDARD,GLACIER; repeatable)

  In any case; an object without one is in none. Azure Blob: the access tier (Hot, Cool, Cold, Archive).

### Object stores

- <a id="option-anonymous"></a>[`--anonymous`](#option-anonymous)\
  send no credentials (a public bucket or container)

  Ignores any configured. For S3 it takes the region and the endpoint_url of the profile from the shared config file (\~/.aws/config) and reads nothing else of the AWS files, so a missing profile or a broken file fails nothing. Without it a source with no usable credentials fails (auth) before anything is read.

- <a id="option-endpoint-url"></a>[`--endpoint-url URL`](#option-endpoint-url)\
  the service URL in place of the provider's own (emulators, MinIO)

  S3: path-style addressing unless --no-s3-path-style; default AWS_ENDPOINT_URL_S3, else AWS_ENDPOINT_URL, else the profile's endpoint_url. GCS: the JSON API base URL (fake-gcs-server). Azure Blob: the blob service URL, the account then its first path segment (Azurite). User information, a query and a fragment are refused. Part of the listing's resume identity.

- <a id="option-ca-bundle"></a>[`--ca-bundle FILE`](#option-ca-bundle)\
  trust the certificates in this PEM file besides the system's

  For a service behind a private certificate authority. S3: default AWS_CA_BUNDLE.

- <a id="option-no-verify-ssl"></a>[`--no-verify-ssl`](#option-no-verify-ssl)\
  do not verify the service's TLS certificate (warns)

  For a test endpoint only. A resumed listing replays it, and warns again.

- <a id="option-all-versions"></a>[`--all-versions`](#option-all-versions)\
  list every version of every key, not only the current objects

  S3: versions and delete markers (needs s3:ListBucketVersions). GCS: generations, live and noncurrent. Azure Blob: versions, snapshots and soft-deleted blobs. A key's rows are consecutive and never split across parts.

### Vercel Blob

- <a id="option-vercel-token-env"></a>[`--vercel-token-env NAME`](#option-vercel-token-env)\
  variable that holds the store's token (default `BLOB_READ_WRITE_TOKEN`)

  An environment variable named PREFIX_READ_WRITE_TOKEN, as Vercel names one for each store of a project. No variable of another form is read.

### S3

- <a id="option-s3-region"></a>[`--s3-region NAME`](#option-s3-region)\
  the bucket's region

  Default: AWS_REGION, AWS_DEFAULT_REGION, the profile's, else us-east-1.

- <a id="option-s3-profile"></a>[`--s3-profile NAME`](#option-s3-profile)\
  the shared config profile: its credentials, region and endpoint

  Default: the AWS SDK chain (environment, AWS_PROFILE or default, SSO, web identity, IMDS).

- <a id="option-s3-credentials-file"></a>[`--s3-credentials-file FILE`](#option-s3-credentials-file)\
  read this shared credentials file in place of \~/.aws/credentials

  Default: AWS_SHARED_CREDENTIALS_FILE, else \~/.aws/credentials. A file that cannot be opened is refused. Credentials in the environment still come first, unless --s3-profile names a profile.

- <a id="option-s3-requester-pays"></a>[`--s3-requester-pays`](#option-s3-requester-pays)\
  accept the request charges of a requester-pays bucket

- <a id="option-s3-path-style"></a>[`--s3-path-style`](#option-s3-path-style)\
  address the bucket in the path (default with --endpoint-url)

- <a id="option-no-s3-path-style"></a>[`--no-s3-path-style`](#option-no-s3-path-style)\
  address the bucket in the host name, also with --endpoint-url

- <a id="option-s3-fips"></a>[`--s3-fips`](#option-s3-fips)\
  use the FIPS endpoint (s3-fips.REGION.amazonaws.com)

  Default: AWS_USE_FIPS_ENDPOINT. Refused with --endpoint-url, where it would select nothing.

- <a id="option-no-s3-fips"></a>[`--no-s3-fips`](#option-no-s3-fips)\
  do not use FIPS, also with AWS_USE_FIPS_ENDPOINT

- <a id="option-s3-dualstack"></a>[`--s3-dualstack`](#option-s3-dualstack)\
  use the dual-stack (IPv6) endpoint

  Default: AWS_USE_DUALSTACK_ENDPOINT. Refused with --endpoint-url, where it would select nothing.

- <a id="option-no-s3-dualstack"></a>[`--no-s3-dualstack`](#option-no-s3-dualstack)\
  do not use dual stack, also with AWS_USE_DUALSTACK_ENDPOINT

- <a id="option-s3-bearer-token-command"></a>[`--s3-bearer-token-command COMMAND`](#option-s3-bearer-token-command)\
  a shell command printing a bearer token, sent instead of SigV4

  For GCS's XML API: 'gcloud auth print-access-token'. Never recorded: swath resume needs it again.

- <a id="option-s3-bearer-token-refresh-interval"></a>[`--s3-bearer-token-refresh-interval DURATION`](#option-s3-bearer-token-refresh-interval)\
  run --s3-bearer-token-command again after this long (default `45m`)

  Units: w, d, h, m, s, ms, us and ns.

- <a id="option-s3-compat"></a>[`--s3-compat auto|s3|r2|b2`](#option-s3-compat)\
  the S3-compatible store the bucket is on (default `auto`)

  auto: by the endpoint's host name: Cloudflare R2 (\*.r2.cloudflarestorage.com) is r2, Backblaze B2 (\*.backblazeb2.com) is b2, any other s3. r2 does not list keys in byte order, so --s3-listing auto lists it folder by folder; b2 has its versions pages repaired and its 1,024-byte keys listed past. Give r2 or b2 for that store behind another host name, s3 to allow for no difference; on an R2 host, s3 or b2 lists by key ranges, which only swath diag does.

- <a id="option-s3-listing"></a>[`--s3-listing auto|range|tree`](#option-s3-listing)\
  list by key ranges (range) or folder by folder (tree) (default `auto`)

  auto: key ranges, except on Cloudflare R2 (--s3-compat), which does not list keys in byte order: folder by folder there, and range only with swath diag. tree lists each folder by continuation tokens, read whole and sorted in memory; no --all-versions. Part of the resume identity.

- <a id="option-s3-fetch-owner"></a>[`--s3-fetch-owner`](#option-s3-fetch-owner)\
  fill owner_id and owner_display_name

### HDFS

- <a id="option-hdfs-namenode"></a>[`--hdfs-namenode URL`](#option-hdfs-namenode)\
  a NameNode's web address, http(s)://HOST:PORT (required; repeatable)

  Give each NameNode of a high-availability nameservice: Swath asks the next when one is a standby or does not answer. An HttpFS gateway's address serves too. The nameservice in the source is a label for the dataset, which Swath never resolves. Experimental. HDFS is listed as the user HADOOP_USER_NAME names (default: yours), or with the delegation token in HDFS_DELEGATION_TOKEN, and by 4 --workers unless you ask for more: every request takes the NameNode's time.

### GCS

- <a id="option-gcs-credentials-file"></a>[`--gcs-credentials-file FILE`](#option-gcs-credentials-file)\
  a service-account or authorized-user JSON file (default: ADC)

  Without it, Application Default Credentials.

- <a id="option-gcs-billing-project"></a>[`--gcs-billing-project NAME`](#option-gcs-billing-project)\
  bill a requester-pays bucket's requests to this project

### Azure Blob

- <a id="option-azure-sas-token"></a>[`--azure-sas-token TOKEN`](#option-azure-sas-token)\
  a shared access signature (a query string); never recorded

  Else a SAS in the source's query, else AZURE_STORAGE_SAS_TOKEN; with none, an account key in AZURE_STORAGE_KEY (Shared Key), else Entra ID (DefaultAzureCredential). Give it again to swath resume.

- <a id="option-azure-fetch-metadata"></a>[`--azure-fetch-metadata`](#option-azure-fetch-metadata)\
  fill the metadata column with each blob's user metadata

  A JSON object, keys sorted; {} for a blob without any, null for one encrypted with a customer-provided key. Up to 8 KiB a blob: it grows the responses, the memory a row holds and the dataset.

- <a id="option-azure-fetch-tags"></a>[`--azure-fetch-tags`](#option-azure-fetch-tags)\
  fill the tags column with each blob's index tags

  A JSON object, keys sorted; {} for a blob without any. Needs the right to read tags (a SAS with the t permission, or an Entra ID role such as Storage Blob Data Owner); without it every request fails, anonymous ones included.

- <a id="option-azure-fetch-immutability"></a>[`--azure-fetch-immutability`](#option-azure-fetch-immutability)\
  fill the immutability policy and legal hold columns

- <a id="option-azure-assume-flat"></a>[`--azure-assume-flat`](#option-azure-assume-flat)\
  assume a flat namespace where the account will not tell

  For when Get Account Information and the Data Lake host's Filesystem Get Properties are both refused or silent (a Data Lake host that refuses the account for soft delete or blob events already establishes a flat one); a hierarchical namespace that they or a probe listing show is listed directory by directory. Frozen for resume and shown in the report.

- <a id="option-azure-refuse-hns"></a>[`--azure-refuse-hns`](#option-azure-refuse-hns)\
  refuse an account with a hierarchical namespace instead of listing it

  The run fails as unsupported before any entry is listed, as swath did before 0.5.0. So does an account whose namespace the account calls cannot establish, without the listing that could show it; --azure-assume-flat still asserts a flat one.

### Local

- <a id="option-metadata"></a>[`--metadata names|stat|statx|links`](#option-metadata)\
  what is read per entry (statx: Linux; links: Windows) (default `stat`)

  statx adds created_at. links opens each entry for its link count, so that swath du counts a hard-linked file once; it costs an open per entry.

- <a id="option-no-dirs"></a>[`--no-dirs`](#option-no-dirs)\
  omit the directories' rows (kind dir)

- <a id="option-no-link-target"></a>[`--no-link-target`](#option-no-link-target)\
  do not read symbolic links' targets

- <a id="option-one-file-system"></a>[`-x, --one-file-system`](#option-one-file-system)\
  stop at other filesystems (macOS: volumes; Windows: junctions, mounts)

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

- <a id="option-part-size"></a>[`--part-size SIZE`](#option-part-size)\
  target size of a Parquet part (default `64MiB`)

  Smaller parts for readers that load whole parts, larger for fewer files on a very large dataset.

- <a id="option-part-interval"></a>[`--part-interval DURATION`](#option-part-interval)\
  close a part with rows after this long, full or not (default `30s`)

  0: by size only. Lower it to close parts sooner on a slow listing (it bounds how long rows wait in an open part, not how much a resume repeats: a closed part still publishes in order); 0 for part boundaries independent of timing. Units: w, d, h, m, s, ms, us and ns. A bare 0, and no other zero, turns it off.

- <a id="option-part-max-rows"></a>[`--part-max-rows N`](#option-part-max-rows)\
  also close a part at N rows (0: by size and --part-interval only)

  Set it when readers want parts of a bounded row count; it is fixed for the run.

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

## Dataset destinations

A directory destination receives the dataset; a fresh S3, GCS or Azure Blob destination prefix also needs a local `--work-dir` for spill and run metadata. Only supported dataset runs can resume. A destination whose final component ends in `.parquet` (case-insensitive) is refused unless you add a trailing separator to select a directory explicitly. This applies to local and bucket destinations and to the directory named by `swath resume`. A file or device such as `/dev/null` cannot be a dataset directory (exit 2): rows to stdout need no `-o`, and `swath du` counts without writing. [Write a dataset to a bucket](../guide/write-to-a-bucket.md#writing-to-a-bucket).

## Examples

In a directory named `media` with a four-byte file named `clip` and an empty subdirectory,
use the `ls` alias to print the file's name and size as TSV.

<!-- example: list-files -->
```console
$ swath ls media -q --no-dirs --format tsv --columns key,size
key	size
clip	4
```

## Exit status

0: completed, or the reader closed stdout early. 1: failed. 2: usage error or refusal.
3: partial result written. 74, 75, 124, 129, 130, 143: the run stopped early. An object-store
dataset run can resume if its outcome says `resumable`. See [Exit codes](../reference/exit-codes.md)
and [Which runs can resume](../resume-and-refresh.md#a-run-that-can-be-resumed).

## Environment

See [source credentials and endpoints](../sources/README.md) and the
[global environment variables](swath.md#environment).

## Files

Read the [manifest](../format/manifest.md) to find the committed parts. For a bucket destination,
`--work-dir` holds spill, the journal for a resumable run, and `.swath/remote/` with allocated names,
claim receipts and the candidate manifest. The work directory records failure in `error.json` or a
commit in `commit.json`. See [bucket publication and cleanup](../internals/durability.md#a-dataset-in-a-bucket).

## See also

[Export rows](../output.md), [Filter a listing](../filters.md), [Progress file](../reference/progress.md),
[Run report](../reference/run-report.md), [`swath du`](swath-du.md),
[`swath resume`](swath-resume.md), [`swath show`](swath-show.md)
