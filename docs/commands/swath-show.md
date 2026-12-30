# swath show

`swath show` prints a committed dataset's summary, or an interrupted run's recorded command and progress.

## Synopsis

<!-- synopsis:begin -->
```text
swath show DIR [OPTIONS]
```
<!-- synopsis:end -->

## Description

Read the selected manifest to see the verdict, source, local listing interval, contents,
coverage and storage. Swath reads no rows. With a local `CURRENT` pointer it reads
`manifests/<sha256>.json`. A malformed pointer or missing or mismatched target fails the command
without fallback. For a bucket destination, give its local work directory. Swath reads the
committed candidate named by its records and reports whether cleanup finished.

For an interrupted run, Swath prints the journal's start time, recorded command, parts and
restart key. Without a journal it shows the recorded stop and how to list again. Use
[`swath resume`](swath-resume.md) to continue a journaled run. What a killed [`swath import`](swath-import.md) left is
shown as an interrupted import, with how to start it over.

## Options

<!-- flags:begin -->
- <a id="option-journal"></a>[`--journal`](#option-journal)\
  dump the journal's header and records as JSON lines (diagnostic: the journal's private format, which may change in any release)

<!-- flags:end -->

`swath show` also takes `-v`, `-q`, `--color` and `--log-format` ([swath(1)](swath.md#options)).

## Examples

For a saved directory with one four-byte file and one empty directory, inspect the manifest.
Here `{{workdir}}` stands for the absolute path of the working directory. The listing interval and Parquet size vary.

<!-- example: show -->
```sh
swath show media-inventory
```

<!-- example: contents -->
```text
media-inventory: complete
  source    {{workdir}}/media (whole tree)
  listed    2026-12-04 11:22:52 to 11:22:52 UTC (0.1s)
  contents  2 entries, 4 B; keys "clip" .. "empty/"
  coverage  nothing unreadable; no filters; no exclusions
  storage   1 part, 3.50 KiB of Parquet (schema swath/local-entries/v1)
```

The first line says `complete` or gives the reason for partial coverage, such as
`partial: 2 unreadable entries` or `partial: --max-keys reached` for a diagnostic sample.
Coverage names active rules (such as `filtered: include=*.jpg, min_size=200k`) and design
exclusions (such as an output directory inside the tree). A complete, unfiltered listing covers
the displayed source minus those exclusions. A dataset [`swath import`](swath-import.md) made has no
listing interval; an `imported` line says what it came from: an S3 Inventory report and when S3 began it,
or an HDFS image and its last transaction. The contents line omits unknown
object bytes and clips or omits the key range on a narrow terminal. Storage gives part count,
Parquet bytes and schema. With `-v`, it also gives the SeekParquet format and writer build.
For machine input, read the [selected manifest](../format/manifest.md) and
[coverage metadata](../format/swath-metadata.md#the-swath-extension).

For a bucket destination, `swath show DIR` ends with this line once cleanup finishes.
DIR is the local work directory. If cleanup is unfinished, the line gives the resume command.

<!-- work-directory:begin -->
```text
committed from the work directory DIR (finalized)
```
<!-- work-directory:end -->

For an interrupted run with a journal, `swath show DIR -v` adds the journal version to the
start line. Below the recorded command it prints the identity a resume must match.
It omits source settings with empty values. This journal records a region and a FIPS setting.

<!-- journal-identity:begin -->
```text
  identity  provider s3, schema swath/s3-objects/v1, writer swath/parquet-r5, part size 64.0 MiB, source s3://b/logs/, region us-east-1, fips false
```
<!-- journal-identity:end -->

The recorded command uses canonical option names followed by SOURCE. Arguments requiring shell quoting
use single quotes on Unix and double quotes on Windows.

For an interrupted local listing the stop line can say `deadline: --max-duration reached`. The resume line says
`none: it kept no journal (a local listing keeps none)`. Follow the printed
`swath list SOURCE -o DIR --overwrite` remedy to start again. If a process died before
recording an outcome, the stop line says `not recorded (a killed run records nothing)`.

<!-- example: stopped-local -->
```console
$ swath show photos-inventory
photos-inventory: interrupted run, not resumable
  started   2026-11-15 20:04:35 UTC
  stopped   deadline: --max-duration reached
  resume    none: it kept no journal (a local listing keeps none)
  next      swath list SOURCE -o photos-inventory --overwrite lists it again from the start
```

Resuming this directory exits 2.

<!-- example: resume-local -->
```console
$ swath resume photos-inventory
stderr> swath: nothing to resume: the interrupted run kept no journal (swath show photos-inventory prints its status)
```

To inspect a journaled run after three published parts, print its header and three part records.

<!-- show-journal:begin -->
```sh
swath show logs-inventory --journal
```
<!-- show-journal:end -->

This also works for a committed run that kept its journal. Swath redacts secrets from the
header. Its private JSON lines can change in any release. Programs can read the manifest,
run report, progress and error files instead. Asking for the journal of the committed local
listing above exits 1.

<!-- example: no-journal -->
```console
$ swath show media-inventory --journal
stderr> swath: media-inventory is a committed dataset, which keeps no journal (swath show media-inventory prints its summary)
```

## Exit status

0 when it printed the summary, or with `--journal` the journal (an interrupted run's, or the one a committed
dataset's run kept); 1 when DIR does not exist, holds neither a dataset nor an interrupted run, or with
`--journal` holds no journal (a committed dataset whose run kept none); 2 for a usage error.

## Files

`DIR/manifest.json`, `DIR/CURRENT` and `DIR/manifests/<sha256>.json` describe local datasets.
An interrupted run can have `DIR/error.json` and, for a journaled source, `DIR/.swath/journal`.
A bucket work directory holds `DIR/commit.json` and the manifest it committed under `DIR/.swath/`.

## See also

[`swath list`](swath-list.md), [`swath resume`](swath-resume.md), [Query an inventory](../query.md), [The Swath dataset format](../dataset.md)
