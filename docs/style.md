# Documentation style and terminology

This guide keeps Swath's public writing consistent without flattening the technical
detail that makes the project useful.

## Names and voice

- Write **Swath**, capitalized, when the text means the tool or the project: "Swath lists a
  bucket in parallel", "Swath's measurements", "Swath 0.5.0", a heading that names the tool.
  Write `swath`, lowercase and in code font, when the prose names the command, the binary,
  the Go module or a key such as the manifest's `swath` extension: "run `swath du`", "the
  `swath` binary". This is how Git and `git` are written.
- Leave the name as it stands wherever it is not prose: inside code spans and code fences,
  link targets, paths, URLs and attributes a program reads. Program output, quoted error
  messages and log lines keep exactly what the program prints.
- Use code formatting only for literal executables, commands, flags, paths, package names,
  and artifact identifiers: `swath`, `swath list`, `--sort`, and
  `ghcr.io/varveio/swath`.
- Use US English in first-party documentation: `behavior`, `color`, `analyze`.
- Prefer direct verbs—list, write, resume, query, sort, inspect—over abstract nouns such
  as surface, disposition, or seam in user-facing pages.
- State the action and consequence before implementation rationale.

Contributor specifications can use exact internal terminology when the term has a defined
contract. User guides should introduce an internal term only when the user must recognize
it in a command, file, report, or error message.

## Core terms

### Object, key, and prefix

Use **object** for an S3 object and **key** for its byte-exact name. Do not use **file** as
a synonym in technical claims. A broad introduction may say “objects—the files stored in
the bucket” once.

Use **prefix** for a key prefix. Directory or folder language is acceptable only when
describing a user interface or a dataset's physical output directory, with two exceptions.
**Folder** names a key prefix ending in `/` where a listing groups keys by `/`: the **folder
walk** (S3 `--s3-listing tree`, Vercel Blob), which "lists folder by folder". An Azure
hierarchical namespace has real **directories**, and is listed "directory by directory". The
other listing is "by key ranges"; "range engine" and "tree" are names for the internals pages
and the flag's value, not for user pages.

### Local trees: entry, file, and directory

In product copy the category is **filesystems** ("local and mounted filesystems") and one instance is **a
directory**; do not write "local tree" there. Name the sources in one place, the sources page, rather than
in headlines, cards, descriptions or the social card.

A local directory tree is not an object store, and its words are its own. Its rows are
**entries**: **files** (every kind that is not a directory: regular files, symbolic links,
devices) and **directories**. Do not call a local entry an object in prose or on the
terminal. Machine-readable names (report fields, TSV columns, JSON members) stay the same
for every source so one script reads them all: there `objects` counts a local tree's files and
never a directory, and a field that means rows, directories included, says `rows` (`rows_emitted`;
`progress.json`'s `rows_fetched`). A directory's own size is not an object's: it is in no object byte count.
On the terminal a rate takes the rows' noun (`entries/s` for a local tree, `keys/s` for a store,
`rows/s` with `--all-versions`), what Swath writes is a **part** (Parquet) or a **file** (a `.tsv` or
`.jsonl` output), and sizes are binary (`KiB`, `MiB`), as in the tables.

### Live listing, result, and snapshot

Swath performs a **live listing** and publishes a **listing result** or **inventory**.

Do not call the result a point-in-time snapshot. Use this standard qualification when
consistency matters:

> Swath publishes the complete result of the live listing it performed. It is not a
> point-in-time snapshot of a bucket that changes during the run.

`manifest.json` commits the initial dataset. When present, `CURRENT` selects the snapshot manifest to read: a version of the saved listing, not a
point-in-time snapshot of the source.
The selected manifest records how much of the source the listing covered.

### Swath dataset and SeekParquet dataset

- **Swath dataset** is the product term: a committed SeekParquet dataset that carries one of
  Swath's registered schema ids and a valid `extensions.swath`. Use it in product
  documentation, CLI output and downstream integrations. On first use in a beginner or
  workflow page, define it:

  > A Swath dataset is a directory of sorted Parquet parts and a `manifest.json` that
  > commits them, in the SeekParquet format, with one of Swath's registered schema ids
  > and valid Swath metadata ([the Swath dataset profile](dataset.md)).

- **SeekParquet dataset** is the format term: any dataset that satisfies the SeekParquet
  sorted-key format, whoever wrote it. Use it when the format itself matters:
  interoperability, generic readers, conformance and diagnostics.
- **Swath dataset profile** is Swath's contract on top of the format: its schema ids, the
  `extensions.swath` metadata and what it records.
  [`docs/dataset.md`](dataset.md) owns it.
- **Parquet part** is one Parquet file the manifest lists.

### Supported and experimental

Use these labels consistently:

- **Supported:** expected to work within the documented scope and covered by the normal
  compatibility gates.
- **Experimental:** implemented but not covered to the same stability or conformance
  level; behavior may change.
- **Diagnostic:** intended for controlled measurement or investigation, not ordinary
  configuration.
- **Planned:** not implemented. Planned controls must not be presented as selectable
  current behavior.

Name the release when the support differs between releases, and leave each source's exact
limits to its page under `docs/sources/`.

## Evidence and performance claims

Every prominent measured run should identify as much of the following as is available:

- Swath version and commit;
- date;
- target bucket or fixture;
- client machine and region;
- object-store region;
- full command;
- output mode;
- clock being reported; and
- machine-readable report or trace.

Label an observed number as an observation, not a portable limit or promise. Prefer:

> This run reached 655,346 keys/s on the stated machine and bucket.

over:

> Swath lists at 655,346 keys/s.

When provenance is incomplete, say so rather than inferring it.

## Information ownership

Give each detailed fact one canonical owner. Other pages may summarize it in one or two
sentences and link to that owner.

| Fact | Owner |
| --- | --- |
| Product promise, fit and release status | root `README.md` |
| First successful workflow | `docs/first-inventory.md`; result scope, coverage and observation time: `docs/results.md` |
| Go commands and options | `docs/commands/` (options generated from the flag table) and installed Go CLI help |
| Go output formats and filters | `docs/output.md`, `docs/filters.md` |
| Go sources, credentials and endpoints | `docs/sources/` (one page per source) |
| Go exit codes, run report and log events | `docs/reference/` |
| Go operations and recovery | `docs/running.md` (one run) and the pages it links: `docs/size-a-run.md`, `docs/watch-a-run.md`, `docs/resume-and-refresh.md`, `docs/all-versions.md`; scheduled runs and bucket destinations: `docs/production.md` |
| Go known limits | `docs/troubleshooting.md` |
| Go `swath du` totals | `docs/totals.md` |
| Querying and verifying a dataset | `docs/query.md` |
| Go schemas and dataset layout | `docs/dataset.md` |
| Go engine and providers | `docs/internals/` |
| Go dated measurements | `docs/internals/measurements.md` |
| Option syntax, accepted values, and defaults | installed CLI help |
| Dated raw evidence | `docs/ops/dev/field-investigations.md` |

Do not copy a detailed table into several pages. Summarize and link.

## Editing discipline

- Put a successful copy-pasteable command before architecture, tuning, or benchmarks.
- Keep a decision-critical warning beside the action it affects.
- Remove stale rollout history, review narration, and rejected alternatives from current
  guides; preserve durable rationale in an ADR, issue, or dated investigation.
- Avoid repeated declarations that a page is exact, canonical, authoritative, honest, or
  deliberate. Demonstrate rigor with clear ownership, tests, evidence, and current links.
- Prefer one short caveat over several overlapping qualifications.
- When a concept needs several paragraphs merely to explain a surprising CLI behavior,
  consider changing the interface before adding more prose.
