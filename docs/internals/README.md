# Internals

How Swath works, what it promises and how that is tested and measured. The user's pages are
[../README.md](../README.md). In reading order:

1. [architecture.md](architecture.md): the pipeline, packages, goroutines and ownership.
2. [contracts.md](contracts.md): what is promised and which test holds it.
3. [ordering.md](ordering.md): the order stage, its budget, waits and spill.
4. [providers.md](providers.md): the provider contract, registry and capabilities, with a page per provider
   ([S3](providers/s3.md), [GCS](providers/gcs.md), [Azure Blob](providers/azblob.md),
   [local trees](providers/local.md), [HDFS](providers/hdfs.md); Vercel Blob in [providers.md](providers.md) itself) and
   [tree-sources.md](tree-sources.md) for the folder and directory walks; [clients.md](clients.md) for the list clients, request admission and
   retries; [range-engine.md](range-engine.md) for the range engine.
5. [parquet-output.md](parquet-output.md): schemas, parts and the writer.
6. [durability.md](durability.md): the journal, publication and resume.
7. [import.md](import.md): `swath import`: how an inventory's rows are put in order, and how to add a kind.
8. [run-lifecycle.md](run-lifecycle.md): outcome classification and recording, liveness, the forced exit,
   side-path checks, encoder sizing.
9. [counters.md](counters.md): every counter in the run report.
10. [diagnostics.md](diagnostics.md): `swath diag` and its options, tracing and profiling;
   [trace.md](trace.md) for the run trace's schema.
11. [dependencies.md](dependencies.md): the modules Swath depends on and why.
12. [testing.md](testing.md): test tiers, CI jobs, stress repeats, fixtures.
13. [measurements.md](measurements.md): the evidence, by run and date.

The replay server (`cmd/swath-replay`: a recorded listing served through the S3, GCS and Azure APIs for tests
and benchmarks): [swath-replay.md](swath-replay.md) (using it) and [replay.md](replay.md) (how it is built).

The packages a program imports on their own: [`reader`](../../reader/README.md) reads a dataset in Go (schema descriptors, the
manifest's `extensions.swath`, typed rows and current-object streaming);
[`objfile`](../../objfile/README.md) provides pinned ranged reads and conditional uploads in S3, GCS and Azure.

[contracts.md](contracts.md#the-invariants-i1i12) owns the load-bearing invariants I1–I12.

## Repository layout

| Path | What it is |
|---|---|
| `cmd/swath` | the `swath` binary, which runs the command line in `internal/command` |
| `source/` | the experimental Go library: a live `Source` ([library](../library.md)) |
| `source/s3`, `source/gcs`, `source/azblob`, `source/local` | the library's providers, each opening a `Source`: an S3 bucket, a Google Cloud Storage bucket, an Azure Blob Storage container, a directory the caller opened ([library](../library.md)) |
| `cmd/swath-replay` | the replay server ([swath-replay.md](swath-replay.md)) |
| `cmd/swath-s3check` | the S3 listing contract checker ([providers/s3.md](providers/s3.md#store-conformance)) |
| `internal/` | the lister's packages ([architecture](architecture.md#packages)) |
| `reader/`, `objfile/` | packages of the module, importable on their own ([`reader`](../../reader/README.md), [`objfile`](../../objfile/README.md)) |
| `docs/` | the documentation; `go test ./docs` checks the relative links of the repository's Markdown |
| `site/` | the website: a VitePress build of the user pages in `docs/` ([site/README.md](../../site/README.md)) |
| `bench/`, `verify.py` | benchmarks and the independent DuckDB verifier |

The gate is `go vet ./... && go test -race ./...` at the root, and the same in `objfile/` and `reader/`
([testing](testing.md)).

## History

[cli-inventory.md](cli-inventory.md) maps every option, output mode, exit code and report field of the
0.3 command line to this one, with the decision behind it; [replay-java.md](replay-java.md) records the replay
server's differences from its 0.3 predecessor. They are kept for readers migrating from 0.3.
