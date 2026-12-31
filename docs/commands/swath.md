# swath

Swath lists object stores and filesystems in parallel, into a sorted Parquet dataset, as text rows, or as
size totals.

## Synopsis

`swath COMMAND [OPTIONS] ...`

Use `-h` or `--help` for help and `-V` or `--version` for the installed version.

## Description

Swath reads listing metadata (names, sizes, times, storage classes) through each object store's listing API
or by walking a directory tree. Swath never reads or changes object or file contents. Choose a <a id="source"></a>[source address](../sources/README.md#choose-a-source) and a command below.

| Command | What it does |
|---|---|
| [`swath list`](swath-list.md) (also `swath ls`) | list SOURCE as text rows on stdout or into a `.tsv` or `.jsonl` file, or into a sorted Parquet dataset with `-o DIR` |
| [`swath du`](swath-du.md) | total SOURCE's objects and bytes, per prefix down to `-d` levels |
| [`swath resume`](swath-resume.md) | continue an interrupted dataset run |
| [`swath show`](swath-show.md) | print a dataset's summary, or an interrupted run's recorded command and progress |
| [`swath import`](swath-import.md) | convert an inventory of a store into a dataset (experimental) |
| [`swath completion`](swath-completion.md) | print a shell completion script |
| `swath help COMMAND` | the same as `swath COMMAND --help` |
| `swath version` | the same as `swath --version` |

`swath diag` runs `list` or a count with options meant for experiments and comparisons, not for operating the
tool; it is described with the [internals](../internals/diagnostics.md).

## Command line

Options are parsed GNU-style: short options bundle (`-vq`) and take attached values (`-d1`, `-oPATH`); long
options take `--name value` or `--name=value`; options and operands may come in any order; `--` ends the
options. A long name with one dash (`-depth`) is refused. A switch that is on by default is turned off by
its `--no-` spelling (`--no-progress`, `--no-s3-path-style`). A list option (`--columns key,size`,
`--storage-class STANDARD,GLACIER`) refuses an empty element (`key,`) with exit 2.

The [global options](#options) (`-v`, `-q`, `--color`, `--log-format`) may stand anywhere on the line, before
or after the command word, and count only before `--`. A command line refused early, an unknown option among
them, still reports in the `--log-format` it names. This exits 2:

<!-- example: unknown-json -->
```console
$ swath list media --bogus --log-format json
stderr> {"ts":"2026-12-04T11:22:52.569268Z","level":"error","event":"outcome","msg":"unknown flag --bogus","class":"usage","exit_code":2,"resumable":false,"status":"failed","complete":false}
```

An unknown option is a usage error that names the nearest one and the help to read:

<!-- example: region -->
```console
$ swath list media --region eu-west-1
stderr> swath: unknown flag --region (did you mean --s3-region?)
stderr> See 'swath list --help'.
```

An option that belongs to one provider carries its prefix (`--s3-region`, `--gcs-credentials-file`,
`--azure-sas-token`) and is refused, with exit 2, for another provider's source. Options every object store
shares (`--endpoint-url`, `--anonymous`) and the local tree's own (`--one-file-system`, `-x`) are bare. A familiar
spelling (`--endpoint`, `--profile`, `--region`, `--force-path-style`, `--idle-timeout`) gets the same
suggestion of the current name, and an option Swath does not have (`--compression`, `--output-type`) says
what does its work. A bad size exits 2 with the accepted units and the help command.

<!-- example: bad-size -->
```console
$ swath list media --min-size 1e3
stderr> swath: --min-size "1e3": want a size such as 1K, 1.5GiB or 256MB: bytes, or K, M, G, T, KiB, MiB, GiB, TiB (binary) or KB, MB, GB, TB (decimal)
stderr> See 'swath list --help'.
```

Swath redacts credential arguments: `--azure-sas-token`, `--output-azure-sas-token`,
`--s3-bearer-token-command`, and the user information, query or fragment of SOURCE or a URL
given to `-o` are `[redacted]` in errors, logs, the report and the journal. A value of `--endpoint-url`,
`--output-endpoint-url` or `--hdfs-namenode` is shown only when it is an `http` or
`https` URL with none of them, and is `[redacted]` whole otherwise.
The query of a signed URL in an address is redacted. A plain path is shown as typed: a local file's name that holds what
looks like a signed query (`x.parquet?X-Amz-Signature=…`) can be shown and recorded with it, as in the closing line and
run record of `-o`, or in a `--ca-bundle` or credentials-file error.

An address with the query of a signed URL is refused (exit 2), after `?` or `#`, percent-encoded or not: `X-Amz-…`, `X-Goog-…`,
`Signature`, `token` or a SAS's `sig`, `se`, `sp`, `sv`, `sr`. Any other `?` is part of the prefix. So is refused what an `s3://`
address has before its bucket, or after it and a colon (`s3://NAME:SECRET/`), but for a [tenant](../sources/s3.md#tenants).
An option that takes a local path refuses a URL, also without its slashes (`s3:b/p`, `https:/…`); write `./s3:b` for that file.
A path is refused too, as a SOURCE, an `-o` or the file or directory an option names, and is `[redacted]` in the refusal, when it
starts with a scheme and two or more slashes, whatever follows them (`s3//bkt/p`, `s3//NAME:SECRET/path`), or has `NAME:SECRET@` at
its start (`KEY:SECRET@bkt`, `me@example.org:SECRET@bkt`), after two slashes (`//KEY:SECRET@bkt`) or after a scheme and one
(`s3/KEY:SECRET@bkt`). `swath show` and `du --from-dataset` open, and name, a directory of such a name that is there.
NAME holds no slash; SECRET may, so this takes in local paths such as `2026-01-01T00:00/node_modules/@types` and `user@host:dir@snap`
(not `user@host:dir`). For a local path of either form write `./` before it (`./s3//bkt/p`), or give its full path; one that starts
with two slashes needs its full path. Other mistyped addresses are still read, and shown, as local paths: without a scheme and two
slashes, one that has no `NAME:SECRET@` (`NAME:SECRET/path`, `SECRET@bkt`, `s3/NAME:SECRET/path`), has it after one slash and a word that
is no scheme (`minio/KEY:SECRET@bkt`, or `s3` with a space before it) or after `..//` (`..//KEY:SECRET@bkt`), starts with a drive (one letter,
a colon and a slash: `a:/SECRET@bkt`), has the scheme's `:` or slashes, or a `://` before SECRET, percent-encoded (`s3%3A%2F%2FKEY:SECRET@bkt`, `KEY:%2F%2FSECRET@bkt`), or has it percent-encoded twice. A complete address whose credential reads as a host and its
port (`https://KEY:443/SECRET@host`) is shown as typed.

`-h` prints a command's short help (the usage, the examples and the most used options), `--help` all of it.
Both go to stdout and exit 0; `swath` alone prints its own short help. `swath list` and `swath du` refuse `-h`
given with anything else (exit 2): `du -h` users mean human-readable sizes, which the table already prints.

To inspect the installed command syntax offline, ask for help by command name. This extracts
both forms that accept a live source or a saved dataset.

<!-- example: help-du -->
```bash
swath help du | sed -n '/^Usage:/,/^$/ { /^$/!p; }'
```

<!-- example: usage -->
```text
Usage: swath du SOURCE [OPTIONS]
       swath du --from-dataset DIR [SOURCE] [OPTIONS]
```

### Sizes and durations

Every option that takes one of these reads it the same way, on every command.

A SIZE is a decimal number and an optional unit, in any case, with at most one space between them:

| Unit | Bytes |
|---|---|
| none, `B` | 1 |
| `K`, `M`, `G`, `T`, `P`, `E`, or `KiB`, `MiB`, ... `EiB` | powers of 1024 |
| `KB`, `MB`, `GB`, `TB`, `PB`, `EB` | powers of 1000 |

`64M` is 64 MiB, `64MB` 64,000,000 bytes. A size that comes to a fraction of a byte (`1.1K`, 1,126.4 bytes) is cut to
whole bytes, and rounded up for `--min-size`, which keeps what is at least that large. What Swath prints for people uses
powers of 1024 only (`KiB`, `MiB`, `GiB`); TSV, JSONL and the reports carry exact bytes.

A DURATION is numbers with units, added: `s`, `m`, `h`, `d` (24 hours) and `w` (7 days), as `90s`, `1h30m`, `1h 30m`,
`1.5h`, `1d12h`. The units are in lower case; there is no month or year. A duration is above zero. An option that limits or
spaces a run's own work (`--request-timeout`, `--max-duration`) also reads `ms`, `us` and `ns`; a time does not. A bare `0`
turns off the options whose help says so: `--max-duration`, `--stall-timeout`, `--spill-wait-timeout` and `--part-interval`.

A number has a digit on both sides of its point (`0.5G`). A sign, an exponent, a comma and a space around the value are
refused, in a SIZE, a DURATION and a TIME.

### Times

A TIME is one of these:

| Form | Example | Means |
|---|---|---|
| RFC 3339 | `2026-01-01T12:00:00Z`, `2026-01-01T12:00:00+02:00` | that instant |
| a minute in UTC | `2026-01-01 12:00 UTC` | that minute: from its first instant for `--modified-since`, to its last for `--modified-until` |
| a date | `2026-01-01` | that day in UTC, whatever `TZ` is: from its first instant for `--modified-since`, to its last for `--modified-until` |
| `now-DURATION`, `now` | `now-7d` | that long before the instant the run started; for `--modified-since` and `--modified-until`, `7d` alone is the same |

The year is 0001 to 9999. A time of day without `Z` or an offset is refused, as it would be another instant on another machine; the message shows
the time to type.

### stdout and stderr

stdout carries data only: text rows, totals, or the run report with `--report -`. A run that writes a dataset
(`-o DIR`) or a text file (`-o FILE`) prints nothing on stdout unless `--report -` puts the report there; `-o -`
sends the rows to stdout. Everything else goes to stderr:

- **Errors and warnings**, each one line starting `swath:`. A usage error adds the help to read.
- **The progress line**, on a terminal that does not also show the rows, redrawn every second.

  The objects listed and their bytes come first, then the elapsed time and the rate, the parts a dataset run
  has published, and last, for an object store, the requests in flight and sent and the cost estimate; a
  narrow terminal drops fields from the end. While every request fails, the cause being retried takes the
  rate's place (`retrying: connection refused`). A filesystem listing counts `entries` (and `entries/s`),
  `--all-versions` counts `rows`. When stderr is not a
  terminal, `--progress` appends the same record as a line every 30 seconds (`--progress-interval` sets it).
  There is no percentage or ETA: a listing does not know its total in advance. A warning erases the line and
  it is drawn again below.
- **The closing lines**, at the end of a run that took over 1.5 seconds, wrote output or did not complete.

  The first line is the verdict (`complete`, or with its cause `partial: 1 unreadable entry`,
  `stopped: --max-duration reached`, `interrupted`), then what the run counted and the bytes listed when
  known (none when a size is unknown, as with `--metadata names`), the time it took, the rate for a run of
  2 seconds or more, and where the output went (nothing for stdout). Rows the filters dropped follow the ones
  kept (`3 objects kept, 1 filtered out`); `swath du` counts from its total row (`7 files, 9 directories`),
  which counts an identified hard-linked file once by default, and gives the filters' account in rows after it
  (`1 file (2 entries kept, 1 filtered out)`); a dataset run that stopped says what it saved for a resume
  beside what it listed (`7,003 saved, 12,003 listed`), and a resume gives the dataset's total with the rows
  from earlier attempts apart. A dataset run adds a `next:` line: `swath show DIR · swath du --from-dataset
  DIR` once committed, `swath resume DIR` when it can be resumed. The warnings that explain a verdict come
  before the lines. `--stats` prints them always, followed by the run's statistics: the API calls with the
  mean and peak in flight, the throttles and retries when any, the cost estimate, and the peak RSS.
  `--no-stats` leaves the closing lines out. `--color` colors the progress line and the closing lines (the
  verdict in red when the output is partial or missing).

`-v` adds a line saying where the rows go (`swath: listing s3://bkt to all.tsv.zst (attempt 57ee1c0a)`) and
shows progress as appended records; `-vv` adds every failed request and retry with its cause; `-vvv` every
request, its credentials and tokens redacted. `-q` drops the warnings and the automatic progress and
statistics; `-qq` also drops the final error line, leaving the exit code and the reports.

When requests keep failing with one cause for 10 seconds without an answer, Swath says so without `-v`, and
again at most once a minute while it lasts. See the exact `request_failures` warning in [Log events](../reference/log-events.md). With `--log-format json`, stderr
carries one JSON event per line.

On Unix, `SIGUSR1` (and `SIGINFO`, Ctrl-T, on macOS and the BSDs) prints one progress record on stderr, whatever
the progress settings.

### Environment

| Variable | Effect |
|---|---|
| `NO_COLOR` | set and not empty: no color with `--color auto` |
| `CLICOLOR_FORCE` | with auto color, forces color on a nonterminal unless disabled by `NO_COLOR` or `TERM=dumb` |
| `TERM` | `dumb`: no color with `--color auto` |
| `TZ` | the time zone of the tables' local times |
| `TMPDIR` | where text rows on stdout spill (see [Size a run](../size-a-run.md)) |
| `SWATH_DUCKDB_EXTENSION_DIR` | the directory [`swath import`](swath-import.md#ordering) loads DuckDB's extensions from |
| `AWS_*`, `GOOGLE_APPLICATION_CREDENTIALS`, `AZURE_STORAGE_*` | credentials, regions and endpoints: [Sources](../sources/README.md) |

The development variables (profiles, engine switches) are in [Diagnostics](../internals/diagnostics.md#environment).

## Options

These options are taken by every command, before or after the command word. `-h, --help` and `-V, --version`
are described above.

<!-- flags:begin -->
- <a id="option-verbose"></a>[`-v, --verbose`](#option-verbose)\
  a start line, progress records; -vv, -vvv: the request log

  -vv adds each failed request and retry with its cause, -vvv every request (credentials and tokens redacted).

- <a id="option-quiet"></a>[`-q, --quiet`](#option-quiet)\
  no warnings, no automatic progress or closing lines (-qq: no errors)

  With -qq the exit code and the reports stand alone.

- <a id="option-color"></a>[`--color auto|always|never`](#option-color)\
  color progress, closing lines, the help and du's view (default `auto`)

  auto: on a terminal, without NO_COLOR or TERM=dumb; CLICOLOR_FORCE forces it.

- <a id="option-log-format"></a>[`--log-format text|json`](#option-log-format)\
  stderr as text, or json: one JSON object per line (default `text`)

  json: warnings, the start line, progress records, the request log and the outcome as events, no redrawn line or closing lines.

<!-- flags:end -->

## Examples

To list the names and sizes in a local directory as tab-separated rows, select the two
columns. This directory contains one four-byte file.

<!-- example: list-sizes -->
```sh
swath list media --columns key,size --format tsv
```

<!-- example: sizes -->
```text
key	size
clip	4
```

For working commands, see [listing to stdout or a dataset](swath-list.md),
[totals at a fixed depth](swath-du.md#examples) and [inspecting a dataset](swath-show.md#examples).

## Exit status

| Code | Meaning |
|---|---|
| 0 | completed (also a reader that closed the pipe early, as `head` does) |
| 1 | failed: a person fixes the cause; a run whose outcome says `resumable` then resumes |
| 2 | a usage error, or a refusal that is the caller's to fix |
| 3 | finished, but the output is incomplete; in a listing, entries could not be read |
| 74 | the output filesystem is full, or the configured spill wait timed out |
| 75 | stuck: no progress for `--stall-timeout`, an endpoint that never answered, or a bucket commit whose outcome is unknown |
| 124 | `--max-duration` reached |
| 129 | hung up (SIGHUP: a closed terminal or SSH session) |
| 130 | interrupted (SIGINT) |
| 143 | terminated (SIGTERM) |

What each one means and what to do: [Exit codes](../reference/exit-codes.md).

## See also

[`swath list`](swath-list.md), [`swath du`](swath-du.md), [`swath resume`](swath-resume.md),
[`swath show`](swath-show.md), [`swath import`](swath-import.md), [`swath completion`](swath-completion.md),
[Your first inventory](../first-inventory.md), [Output](../output.md), [Sources](../sources/README.md)
