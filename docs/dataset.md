# Swath dataset profile

<a id="dataset-format"></a>

Use this profile to identify a saved inventory before interpreting its rows. A Swath dataset is a committed
SeekParquet dataset with a registered Swath schema and valid Swath metadata. The same profile applies to a
directory and a committed object-store prefix. A partial listing can satisfy it.

## Reference: the Swath dataset profile

| Layer | Required for a Swath dataset | Owner |
|---|---|---|
| Format | The selected manifest declares `format` = `seekparquet` and `format_version` = 0. Swath's initial `manifest.json` is draft revision 1. A selected snapshot can be revision 1 or 2. Each part has the format's footer stamps. | [Manifest and publication](format/manifest.md) |
| Row contract | Compare the complete `schema_id` byte for byte with a registered ID. Prefix matching, case folding or Unicode normalization would accept different identifiers. | [Row schemas](format/schemas.md#schema-registry) |
| Listing metadata | Require a well-formed `extensions.swath` with integer `version` 1. Its fields describe the source, scope, observation times and coverage. | [Listing metadata](format/swath-metadata.md#the-swath-extension) |

SeekParquet owns the manifest structure, snapshot selection, commit, part bounds, key ordering and footer
stamps. Only its defined members are allowed at the top level, in `key` and in each part entry.
Parse integer fields exactly. Reject duplicate JSON member names, invalid UTF-8 and unpaired surrogate escapes.
Producer metadata belongs in a nonempty namespace under `extensions`. Swath writes the `swath` namespace.
Generic SeekParquet readers can read a conforming dataset independently of its Swath schema or extension.

The pinned specification is `spec/format-1.md`, which defines `format_version` 0, draft revisions 1–2. The tag `go/v0.4.0` fixes revision 2.
Revision 1 was fixed at `go/v0.2.0`. The Go dependency is pinned separately to the API release
`github.com/varveio/seekparquet/go v0.6.0-rc.1` in this checkout. See the
[pinned specification](https://github.com/varveio/seekparquet/blob/go/v0.4.0/spec/format-1.md)
and [dependency record](internals/dependencies.md).

## What each check reads

| Check | What to check | Reads |
|---|---|---|
| Identification | Resolve the selected manifest, verify its digest when selected by `CURRENT`, recognize the format and schema ID, then parse the Swath extension. The Swath Go reader can open a registered schema with the entire extension absent. If present, it refuses an absent, null, non-integer or unsupported `version`, and malformed known members. Opening alone establishes neither authorship nor complete coverage. | `CURRENT` if present and the selected manifest |
| Schema validation | Check the key declaration (name and uniqueness), file size, footer stamps and every registered column in every part. Each must be top-level, non-repeated and have the declared type. A required column must be physically required. The reader also accepts a physically required column for a nullable field. Ignore unknown columns anywhere. | One footer per distinct file, key indexes and the pages needed to check selected row-group starts, entry bounds and slice boundaries |
| Copy verification | Compare the selected manifest bytes with a trusted original and hash the complete physical files it names. A slice still commits the bytes of the entire file. | Manifest bytes and all bytes of the selected parts |

The reader checks the first selected key of each nonempty selected row group, the last selected key of
each entry and the manifest bounds. For a slice it also checks neighboring physical rows by index or
by decoding their key pages. Schema validation does not scan every value or recompute part digests. Check coverage before treating a valid
dataset as a complete inventory. A listing that reaches the end with nothing unreadable is complete for its
recorded filters and exclusions. See [What a listing covers](results.md) and
[Verify a copied listing](guide/verify-a-copy.md).

**Footer stamps.** Every part declares `seekparquet.format_version`, `seekparquet.draft_revision`,
`seekparquet.schema_id`, `seekparquet.key_column` and `seekparquet.key_unique`. Require each stamp exactly once, with the canonical string value (including `true` or `false` for uniqueness). They match the manifest,
with revision 1 parts accepted in a revision 2 snapshot. Swath writes revision 1 parts, uses `key`
as the key column and adds no stamp of its own. Each nonempty row group declares the key ascending first in the standard Parquet `sorting_columns` field. A footer identifies the contract that part claims. The selected manifest establishes
membership, bounds and coverage.

## What stays stable across versions

A dataset carries three version identifiers. Each one moves only for the changes in its row:

| Identifier | May change without a new value | Forces a new value |
|---|---|---|
| SeekParquet `format_version` / `draft_revision` | editorial clarifications | any change to which bytes are accepted or what a query returns |
| `schema_id` | writer layout (row groups, pages, encodings, codecs) | an added, renamed or removed column (every part has every column of its id), a changed type, signedness, time unit or nullability, a changed key encoding or uniqueness, a changed meaning of a row; type widening is not automatically compatible |
| `extensions.swath.version` | added informative members that readers may ignore | a change to an existing member's meaning. When an older application could misread the dataset, the schema id changes too, because older readers ignore members they do not know |

Look columns up by name: physical column order is not part of the contract, and readers ignore columns they do
not know wherever they are placed, as they ignore extension members they do not define. Each part's
`created_by` names the build that wrote it, so a resumed run can hold parts from two builds. Swath's release
version moves independently of these identifiers. Who decides each change, and the identifiers private to a
run, are in [Contracts (internals)](internals/contracts.md#version-identifiers).

## Read the selected rows

<a id="what-is-in-a-dataset"></a>
<a id="what-a-swath-dataset-is"></a>

- [Select the local manifest and read its entries](format/manifest.md#what-is-in-a-dataset). An empty list selects zero rows. A refreshed manifest can select slices and patches.
- <a id="a-dataset-in-a-bucket"></a>[Read a dataset in a bucket](format/manifest.md#a-dataset-in-a-bucket). A prefix can hold unlisted files.
- <a id="the-swath-extension"></a>[Interpret the Swath extension](format/swath-metadata.md#the-swath-extension).
- <a id="schema-registry"></a>[Look up the row contract](format/schemas.md#schema-registry).
- <a id="keys-and-order"></a>[Compare keys and keep version rows in order](format/key-order.md#keys-and-order).
- <a id="query-an-inventory-with-duckdb"></a>[Query initial Parquet parts with DuckDB](query.md#query-an-inventory-with-duckdb). Other Parquet readers, including pandas and Spark, can read those files too.
- <a id="check-that-an-inventory-is-complete"></a>[Check what the listing covered](results.md#coverage-and-unreadable-entries).
- <a id="the-cut-file"></a>[Read the advisory cut file](reference/cut-file.md#the-cut-file) when seeding a repeat listing. Its absence does not affect dataset validity.
- [Read, page, look up, walk or sum a selected snapshot from Go](../reader/README.md#the-inventory-view).

The [writer's publication order](internals/parquet-output.md#publication-gate-and-order) and
[dataset guarantees](internals/contracts.md#dataset-guarantees-readers-rely-on-these) describe how Swath
produces these files.
