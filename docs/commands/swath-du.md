# swath du

Total objects or local files by prefix to see their count, size, newest modification time and, where available, space on disk.

## Synopsis

<!-- synopsis:begin -->
```text
swath du SOURCE [OPTIONS]
swath du --from-dataset DIR [SOURCE] [OPTIONS]
```
<!-- synopsis:end -->

## Description

A live total reads listing metadata. An object-store total sends billable requests. In a pipe,
the default is one TSV total. On a terminal the default is a tree. Use `-d N` for totals down
to N levels below SOURCE, including children in each parent's total. An explicit depth
(including zero), sort or non-auto format selects rows. Swath writes the totals to stdout.
<a id="totals-from-a-saved-dataset"></a>

With `--from-dataset DIR`, Swath reads the selected local dataset and can draw the same view
without listing the original source. See [Totals from a saved dataset](../guide/total-a-listing.md#totals-from-a-saved-dataset).

## Options

`swath du` refuses `swath list`'s output options (`-o`, `--overwrite`, `--columns` and the part and budget
sizes) with exit 2.

<!-- flags:begin -->
### Totals

- <a id="option-depth"></a>[`-d, --depth N`](#option-depth)\
  also total each prefix down to N levels below SOURCE (0: the total)

  A prefix ends at a '/'; each includes what is below it, as du. --max-depth N, GNU du's spelling, is the same. Without it, a terminal shows the view instead: the largest prefixes and objects at any depth.

- <a id="option-allocated"></a>[`--allocated`](#option-allocated)\
  local: show and --sort size by the space on disk, and require it

  The entries' st_blocks x 512 (on Windows the directory listing's allocation size), directories' included, as du counts them: a local tree's default where its listing reads them, so this only makes it required. A file without them fails the count; the names metadata tier, which reads none, refuses it. TSV and JSONL rows carry both figures either way.

- <a id="option-apparent-size"></a>[`-A, --apparent-size`](#option-apparent-size)\
  show and --sort size by the files' lengths, as du -A

  An object store's default, and a local tree's where its listing reads no blocks (the names metadata tier). Not with --allocated.

- <a id="option-count-links"></a>[`-l, --count-links`](#option-count-links)\
  local: count a file with several hard links under each of its names

  By default such a file counts once, as du counts it, under the first of its names in byte order. The names metadata tier, and the stat tier on Windows, read no links: every name counts there; on Windows the links metadata tier reads them.

- <a id="option-sort"></a>[`--sort name|size`](#option-sort)\
  order prefixes by name, or by size, largest first (default `name`)

  By size the prefixes below each parent are ordered, each still above its own; the total keeps its place (last in the table, first in TSV and JSONL), and a prefix of unknown size comes last.

- <a id="option-max-prefixes"></a>[`--max-prefixes N`](#option-max-prefixes)\
  fail past N prefixes held, the total row included (default `1000000`)

  It counts the prefixes of every depth down to --depth and the total's own row: swath du -d 1 over two prefixes holds 3. Raise it for a deep --depth over a wide tree when memory allows (about 150 bytes a prefix); it bounds memory, never the objects counted.

- <a id="option-max-inodes"></a>[`--max-inodes N`](#option-max-inodes)\
  local: the most hard-linked files to remember (default `1000000`)

  Unless --count-links. Raise it for a tree of more hard-linked files when memory allows (about 100 bytes each).

- <a id="option-from-dataset"></a>[`--from-dataset DIR`](#option-from-dataset)\
  total the dataset saved in DIR (swath list -o DIR) instead of listing

  An optional SOURCE, the dataset's source as listed or a path or URL below it, restricts the totals to it, sought rather than scanned. DIR is a local dataset directory; without this option swath du DIR totals DIR's own files. Options that shape a listing are refused. Stderr names the dataset's source, when it was listed and what its listing covered.

### Output

- <a id="option-format"></a>[`--format auto|table|tsv|jsonl`](#option-format)\
  on stdout: auto is the table on a terminal, TSV otherwise

- <a id="option-no-header"></a>[`--no-header`](#option-no-header)\
  TSV: leave out the header line of column names

  Not with the table, JSONL or a dataset; on a terminal the rows are then TSV.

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

  Every SIZE: a number, 1.5 too, of bytes, or of K, M, G, T, P, E or KiB, MiB, ... (powers of 1024) or KB, MB, ... (powers of 1000), in any case. An object of unknown size passes --min-size and --max-size.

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

  Ignores any configured. Without it a source with no usable credentials fails (auth) before anything is read.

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

## Saved listing options

You can change depth, filters, totals options, format, header and terminal reporting (`-v`, `-q`, `--color`, `--log-format`, `--no-progress`, `--no-stats`). Relative modification times count back from the new invocation. Provider, credential, performance, limit and report options that configure a live listing are refused by name, as is `--all-versions`. Options requiring a missing column (`--allocated`, `--count-links`, `--storage-class`) are refused, and so is a size or time filter on a listing with `--metadata names`, or where [the dataset has objects but no row has the value](../reference/filter-rules.md#metadata-refusals). An interrupted run directory is refused (exit 2) and points you to `swath show` and `swath resume`. Parts inconsistent with the schema give exit 1.

## The view

On a terminal Swath opens the largest children first, at any depth, and keeps the header and
total on screen. Each line gives bytes, file or object count (three significant digits), share
of the total, a bar, newest modification date in local time, and path. The root names SOURCE
and its time zone. Each child is indented two spaces.

A prefix with one child can share its line, including the first prefix's own directory blocks.
A folded `(N more)` line gives the remaining children's count, combined bytes and newest date.
On disk it includes the parent's own blocks when present. If every child has its own line,
their sizes sum to the parent less its own blocks. A zero-byte folded line disappears unless
it includes an unreadable directory. Visible counts can therefore omit empty files and directories.
A `!` after a size marks sums missing an unreadable directory.

An entry below 0.5% of the total (more on a short terminal) stays folded, so the view can
leave unused lines at the bottom. A narrow terminal shrinks the bar, then omits share and date.
A long path is clipped in the middle. Deep paths or a very narrow terminal can wrap.
The figures line below the tree gives the total and,
where available, the other byte measure. Folding affects only the display. The total includes
even the smallest entries. `TZ` sets the zone and `--color` and `NO_COLOR` control color.
`-q` suppresses the figures line. See
[how sizes are counted](../concepts/sizes.md#how-sizes-are-counted) and
[how to draw the view from Go](../go/summarize-a-walk.md#draw-the-view-as-swath-du-does).

The [2026-12-04 manual](https://github.com/varveio/swath/blob/d8a46a856b160d9bbe8cb92e6ffc236f827e5665/docs/totals.md#the-view)
preserves this view of a public NOAA prefix on a terminal 100 columns wide and 24 lines high.
The 2026-11-17 transcript gives no run date or binary revision.

<!-- example: noaa-view -->
```console
$ TZ=UTC swath du s3://noaa-gestofs-pds/stofs_2d_glo.20230113/ --anonymous --s3-region us-east-1
    size  objects  share                        newest          path
 383 GiB    5.25k   100%  ████████████████████  2023-01-14 UTC  s3://noaa-gestofs…s_2d_glo.20230113/
33.5 GiB       11   8.8%  █▊                    2023-01-14        18/rerun/
12.4 GiB        1   3.2%  ▋                     2023-01-14          stofs_2d_glo_fcst.64.nc
21.1 GiB       10   5.5%  █                     2023-01-14          (10 more)
33.5 GiB       11   8.8%  █▊                    2023-01-13        12/rerun/
12.4 GiB        1   3.2%  ▋                     2023-01-13          stofs_2d_glo_fcst.64.nc
21.1 GiB       10   5.5%  █                     2023-01-13          (10 more)
33.5 GiB       11   8.7%  █▋                    2023-01-13        06/rerun/
12.4 GiB        1   3.2%  ▋                     2023-01-13          stofs_2d_glo_fcst.64.nc
21.0 GiB       10   5.5%  █                     2023-01-13          (10 more)
33.4 GiB       11   8.7%  █▋                    2023-01-13        00/rerun/
12.4 GiB        1   3.2%  ▋                     2023-01-13          stofs_2d_glo_fcst.64.nc
21.0 GiB       10   5.5%  █                     2023-01-13          (10 more)
23.8 GiB        1   6.2%  █▏                    2023-01-13        stofs_2d_glo.t12…fields.cwl.vel.nc
23.8 GiB        1   6.2%  █▏                    2023-01-14        stofs_2d_glo.t18…fields.cwl.vel.nc
23.8 GiB        1   6.2%  █▏                    2023-01-13        stofs_2d_glo.t06…fields.cwl.vel.nc
23.8 GiB        1   6.2%  █▏                    2023-01-13        stofs_2d_glo.t00…fields.cwl.vel.nc
11.2 GiB        1   2.9%  ▌                     2023-01-13        stofs_2d_glo.t12z.fields.cwl.nc
 142 GiB    5.20k  37.2%  ███████▍              2023-01-14        (5,203 more)
  383 GiB in 5,252 objects
```

### Memory per prefix

Fixed-depth totals use about 150 bytes per distinct prefix including the total. Two prefixes
at depth one need three slots. Exceeding `--max-prefixes` fails the command. Increase the cap
for a wider or deeper tree if memory permits. The terminal view instead keeps fewer levels and
reports `levels below depth N are left out: more prefixes than --max-prefixes 1,000,000`
at the default limit. For fixed-depth totals, the error names the requested depth. With
one empty subdirectory under `media`, a cap of one cannot hold both the total and the
subdirectory. Swath exits 1 and prints no totals.

<!-- example: prefix-cap -->
```console
$ swath du media -q -A -d 1 --max-prefixes 1
stderr> swath: totals: more than 1 distinct prefixes at depth 1 (lower --depth, or raise --max-prefixes if memory allows: about 150 bytes a prefix)
```

See [filters before counting](../totals.md#filters-before-counting).

## Unreadable directories

For example, if `media/private` cannot be opened, the other totals still go to the output file. This command writes or replaces `totals.tsv` and exits 3 in that case.

<!-- example: unreadable-total -->
```bash
swath du --apparent-size -d 1 media > totals.tsv
```

<!-- example: unreadable-warning -->
```text
swath: warning: unreadable entries:
  private: permission denied
```

In this recorded listing, the account could see the directory named `private/` but could not enter it. The total includes that directory. Its children are missing.

<!-- example: unreadable-table -->
```text
$ swath du -d 1 media
 on disk  files  dirs  newest (CET)         path
 788 KiB      2     0  2026-11-02 10:30:00  archive/
6.12 MiB      3     2  2026-11-02 10:30:00  photos/
       -      -     -  -                    private/
29.6 MiB      1     0  2026-11-02 10:30:00  videos/
36.5 MiB      6     6  2026-11-02 10:30:00  media (total)
  36.5 MiB on disk in 6 files · 100 MiB of data
swath: warning: unreadable entries:
  private: permission denied
  partial: 1 unreadable entry; 6 files, 6 directories, 36.5 MiB on disk in 0.0s
```

<!-- example: unreadable-tree -->
```text
36.5 MiB !      6   100%  ████████████████████  2026-11-02 CET  media
...
4.00 KiB !      0   0.0%                                          (1 more)
  36.5 MiB on disk in 6 files · 100 MiB of data
! 1 directory could not be read (marked ! above); -v lists them
  partial: 1 unreadable entry; 6 files, 6 directories, 36.5 MiB on disk in 0.0s
```

For a smaller example, suppose `media` contains only the directory `locked/`. Run as an account that can see its name but cannot enter it. Each command exits 3.

<!-- example: denied-table -->
```bash
swath du media -A -d 1 --format table
```

<!-- example: denied-rows -->
```text
size  files  dirs  newest (UTC)         path
   -      -     -  -                    locked/
 0 B      0     1  -                    media (total)
```

The closing diagnostic below is from a 100-column, 24-line terminal. Use `-v` to see the names.

<!-- example: denied-tree -->
```bash
swath du -A --color never media
```

<!-- example: denied-warning -->
```text
! 1 directory could not be read (marked ! above); -v lists them
  partial: 1 unreadable entry; 0 files, 1 directory, 0 B in 0.0s
```

Verbose tree output names paths relative to the source. Quiet mode suppresses the closing summary. For several unreadable entries its warning is `swath: N entries could not be read and are missing from the output`, with the count in place of `N`.

This command replaces `partial.jsonl` with the available rows. The warning goes to stderr.

<!-- example: denied-quiet -->
```bash
swath du media -A -d 1 --format jsonl -q > partial.jsonl
```

<!-- example: quiet-warning -->
```text
swath: 1 entry could not be read and is missing from the output
```

## Examples

Show apparent bytes on a 100-column, 24-line terminal. Here `video/` shares a line with
its only file, `clip`. Two one-byte files at the root fold into `(2 more)`. The figures line
counts all three files. Dates follow the files’ modification times and allocation depends on the filesystem.

<!-- example: tree -->
```sh
swath du media -A
```

<!-- example: tree-rows -->
```text
    size  files  share                        newest          path
1.00 KiB      3   100%  ████████████████████  2026-12-04 UTC  media
1.00 KiB      1  99.8%  ███████████████████▉  2026-12-04        video/clip
     2 B      2   0.2%                        2026-12-04        (2 more)
  1.00 KiB in 3 files · 12.0 KiB on disk
```

For a directory containing a four-byte file and an empty subdirectory, request one level
and select the row type, prefix, files, directories and apparent bytes. The total includes the empty directory. Its own prefix contains no children.

<!-- example: depth -->
```bash
swath du media -q -A -d 1 --format jsonl | jq -c '[.row_type,.prefix,.objects,.dirs,.size]'
```

<!-- example: depth-rows -->
```jsonl
["total","",1,1,4]
["prefix","empty/",0,0,0]
```

## Exit status

0 when the totals are printed, also when the reader closes stdout early. 1 when the listing failed or the
prefixes passed `--max-prefixes`, and with `--from-dataset` when the dataset could not be read; 2 for a usage
error; 3 when the totals are printed but are incomplete: entries could not be read, or with `--from-dataset` the
dataset's listing did not cover its scope. An interrupted `swath du` is run again: it keeps no journal. See
[Exit codes](../reference/exit-codes.md).

## Environment

See [swath(1)](swath.md#environment) and [Sources](../sources/README.md).

## See also

[`swath list`](swath-list.md), [`swath show`](swath-show.md), [Output](../reference/du-rows.md#du-rows),
[Filters](../filters.md), [Sources](../sources/README.md)
