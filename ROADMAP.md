# Roadmap

Items here are intentions, not release commitments. Issues track actionable work.

## Planned work

### `swath inspect`

A cheap first look at a bucket or prefix: estimated scale, density, prefix structure,
and listing constraints, without performing a full inventory. The current `show`
command describes an existing dataset or interrupted run, not an unlisted source.

### Versioned-listing coverage

S3 `--all-versions`, GCS generations and Azure Blob versions, snapshots and soft-deleted blobs are listed,
each under its own schema. Large versioned-bucket measurements, a live check of Azure versions and snapshots
against a writable account, and GCS soft-deleted objects remain future work.

### Supplied keyspace hints

Swath already accepts `--seed-from` for a previous dataset or a cut file. Broader ways to
provide known keyspace structure still need a design that preserves disjoint ranges
and resume identity.

### Diff two listings

Compare buckets, prefixes or inventory datasets and emit missing or changed entries.
The user-facing contract and restart behavior still need design. Today comparisons
are downstream work, not a built-in Swath command.

### Additional source semantics

S3 directory buckets lack the global ordering that listing by key ranges needs, and stay refused: they need
explicit support, by the folder walk that now lists Cloudflare R2.

Folder walks and directory walks (S3 `--s3-listing tree`, Vercel Blob, Azure hierarchical namespaces) list and
write datasets, but do not yet take `--seed-from` or list every version, and a folder larger than the in-memory
bound is not spilled to disk. Of these, only Azure hierarchical namespaces do not yet resume.

### Resume retargeting

Move an interrupted run to a new output destination through an explicit identity-rewrite
operation. Ordinary `swath resume` keeps source and destination identity fixed.

## Library interfaces

The CLI is the product entry point. Internal engine packages are not a stable embedding
API. The [Go dataset reader](reader/README.md) and the
[object-store I/O library](objfile/README.md) document their own interfaces, and the root
module is importable by released version.

What exists: the `reader` packages hold an experimental contract of the questions Swath
answers about a listed location (`reader/listing`: Page, Lookup and Walk, an inventory's
Summarize, their evidence and error classes) and an inventory view that answers them from a dataset
(`reader/view`). Package `source` answers the same contract live, from an S3 or GCS
bucket, an Azure Blob Storage container or a local directory ([the Go library](docs/library.md)). All
three may change in any release. A whole run, with its output and exit codes, is reachable through the CLI, or
from a Go program: the command line in a child process it starts, or one `swath list` in its own process with
`command.List` (package `command`, experimental).
