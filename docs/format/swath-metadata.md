# Listing metadata

Read `extensions.swath` from the **selected manifest**. This namespace belongs to Swath. SeekParquet
defines the surrounding manifest and permits other producers to write their own namespaces.
A generic SeekParquet reader can ignore this extension. A consumer of the Swath profile needs it
to decide whether the rows answer a question about a particular source, scope and time.

## The `swath` extension

Require the JSON integer `1` in `version`. Swath's readers, including `swath show` and `--seed-from`,
refuse missing, null, non-integer and unsupported versions of a present extension.
A dataset seed must also match the new run’s source kind, container and prefix.
Known descriptive fields must have the right JSON types. Ignore unknown members and member order.
Except for `version`, a descriptive member may be missing or null. Treat either as unknown.
In particular, a missing `complete` gives no verdict, and missing `filters` gives no assurance that
the listing was unfiltered. Individual refreshed ranges have additional requirements below.

| Member | Written value and meaning |
|---|---|
| `published_at` | RFC 3339 UTC timestamp when Swath wrote this manifest. Use the coverage or refreshed-range interval to date observations. |
| `written_by` | Object with `tool` (`swath`), `version` (release `X.Y.Z` or `X.Y.Z-rc.N`, source build `devel` or a Go pseudo-version), and `revision` (build commit, suffixed `-dirty` when modified, omitted when unknown). Absent in 0.4.0 and earlier. |
| `source.kind` | String. Current writers emit `s3`, `gcs`, `azure`, `vercel` and `local`. Readers identify the row contract by schema ID. |
| `source.uri` | Listed address (`s3://bucket/prefix`, `gs://…`, `az://account/container/…`, `vercel://store_ID/…` or an absolute local root). For a held directory, Swath records the URI supplied by the program without resolving it. Only the URI identifies the Azure account. |
| `source.container` | Bucket name, Azure container name or Vercel store ID. Absent for a filesystem. |
| `scope.kind`, `scope.prefix` | `whole` for the entire named bucket, container, store or directory, or `prefix` with the prefix that starts every key. A held directory can have a prefix. Swath omits the empty prefix. Dataset seeding checks the prefix against the new listing. |

### Coverage

| Member under `coverage` | What a reader can conclude |
|---|---|
| `complete` | Boolean. True when the listing reached the end of the declared scope with zero unreadable entries. Filters and exclusions are recorded beside it and do not make it false. False still describes a committed result. |
| `stop_reason` | `end_of_scope` even if some entries were unreadable. Other strings identify why Swath cannot claim the end, e.g. `max_keys` for a diagnostic sample or `unreported` for a source without a report. |
| `unreadable` | Integer count of missing entries. Includes local permission failures and directories replaced by symlinks or non-directories during the walk. Vanishing before stat or directory open does not count. A symlink whose target cannot be read keeps its row and adds nothing to this count. |
| `vanished_dirs` | Integer, including zero on a local listing. Counts vanished directories and, on native Linux, vanished entries whose type could not be resolved. A subset of the report's `vanished` count. Absent in older listings and for other sources. |
| `listing_started_at`, `listing_finished_at` | RFC 3339 timestamps bounding the original observations across resumes. On a changing source the rows reflect observations over that interval. |
| `exclusions` | Array of strings naming omissions by design, such as a destination inside the listed tree. |
| `own_output_exclusions` | Optional subset of `exclusions` identifying the run's own output directories by root-relative listing keys ending in `/`. |
| `filters` | Array of applied rules. Each object has a `filter` name and a string or null `value`. An empty array means no filters applied. |

A committed partial listing can exit 3. A directory can move to a place the walk already passed and take its subtree with it. Vanished
directories do not count as unreadable or make the listing incomplete. Later snapshots preserve
the initial count. Use the verdict, timestamps, source, exclusions and filters together when
[deciding whether the listing covers your question](../results.md).

<details>
<summary>Coverage of an unfiltered initial inventory</summary>

<!-- example: unfiltered-coverage -->
```bash
duckdb -c "SELECT c.complete, c.stop_reason, c.unreadable,
                  len(c.filters) AS filters, len(c.exclusions) AS exclusions
           FROM (SELECT extensions.swath.coverage AS c FROM read_json('inventory/manifest.json'))"
```

<!-- example: coverage-sql-rows -->
```text
┌──────────┬──────────────┬────────────┬─────────┬────────────┐
│ complete │ stop_reason  │ unreadable │ filters │ exclusions │
│ boolean  │   varchar    │   int64    │  int64  │   int64    │
├──────────┼──────────────┼────────────┼─────────┼────────────┤
│ true     │ end_of_scope │          0 │       0 │          0 │
└──────────┴──────────────┴────────────┴─────────┴────────────┘
```

</details>

### Filtered datasets

Swath records each pattern or storage class separately. The names are `include`, `include_regex`,
`exclude`, `exclude_regex`, `min_size`, `max_size`, `modified_since`, `modified_until` and `storage_class`.
The local rules `one_file_system` and `no_dirs` take a null value. Other values keep the supplied text,
except that a relative time such as seven days ago becomes the absolute RFC 3339 UTC time it named,
with six fractional digits. Resume retains these rules as part of run identity and refuses different ones.

For example, this projection reads a committed initial local listing saved with the include pattern
`song`. An application that needs the whole source reads a non-empty `coverage.filters` as a partial listing, even when the verdict is true.

<!-- example: coverage -->
```sh
jq -c '.extensions.swath | {source: .source.kind, complete: .coverage.complete, filters: .coverage.filters}' media-inventory/manifest.json
```

<!-- example: selected-fields -->
```text
{"source":"local","complete":true,"filters":[{"filter":"include","value":"song"}]}
```

## Collected fields and sizes

| Member | Meaning |
|---|---|
| `collected.metadata` | Local metadata tier (`names`, `stat`, `statx` or `links`). Absent for object stores. The names tier leaves stat fields null, so saved and live totals count each hard-link name. On Windows the links tier requests `nlink` and `dev`. |
| `collected.columns` | Array naming the optional columns requested. Local listings request `link_target` except at the names tier or with `--no-link-target`. S3 requests `owner_id` and `owner_display_name` with `--s3-fetch-owner`. Azure requests `metadata` with `--azure-fetch-metadata`, `tags` with `--azure-fetch-tags`, and `immutability_policy_until`, `immutability_policy_mode` and `legal_hold` with `--azure-fetch-immutability`. |
| `committed_object_bytes` | Integer sum of object sizes over committed parts, including the retained parts of a resumed run, recorded in the run report as `output.committed_object_bytes`. A resumed dataset states the same total as an uninterrupted one. Excludes local directories and S3 delete markers. Omitted for an unknown total (no size column or a counted object with null size). Zero is a known total. |
| `filesystem` | A local root's filesystem space at listing end. Integer `total_bytes`, `free_bytes` (includes reserved space), `available_bytes` (available to an unprivileged writer), and timestamp `measured_at`. Absent for remote or unmeasurable sources. On Windows the caller's quota can limit the total. |
| `root_directory` | A held local root's own `dev` (unsigned device ID) and `allocated_bytes` (allocation in bytes), read at listing end through the held directory. Each is absent when unknown. Zero allocation is meaningful. The member is absent for path-based listings, remote sources, older manifests and platforms that supply neither fact. |

For an opt-in column, a null in a requested field means there was no value for that row. A field
the run did not request can also be null. Use the [row schema](schemas.md) for inherently nullable fields.

The root has no row. Add its recorded allocation to the corresponding entry allocations when counting the
root's own blocks. When it is absent, a reader has no figure and must not stat the directory today to stand in for it.
Filesystem space measures the filesystem, independently of listing size. Volumes that share an APFS container or ZFS pool can report the
same free space. Summing them double-counts it. See [Local filesystem measurements](../internals/providers/local.md).

### Dataset and metadata

Vercel listings record `source.kind` `vercel` and the store ID in `source.container`; for row semantics see [Vercel](schemas.md#vercel).

## Refreshed ranges

A later snapshot prepared by Swath copies the base extension, sets `published_at` to the preparation
time, records the current build in `written_by`, and omits `committed_object_bytes`. It preserves
`filesystem`, `root_directory` and the original coverage. Two members describe the change:

- `initial_manifest_sha256` is the SHA-256 of the original `manifest.json` bytes, as 64 lowercase hex
  digits. Every later prepared snapshot retains it. Swath's explicit snapshot reader also verifies
  lineage against those initial bytes and refuses lineage fields on the original manifest.
- `refreshed_ranges` is an array in decoded key order. Each entry requires `start_key_base64` (inclusive)
  and `end_key_base64` (exclusive), both standard base64, plus RFC 3339 `listing_started_at` and
  `listing_finished_at`. Require a nonempty start, an end strictly after the start, both timestamps
  present and nonzero, and finish at or after start. Ranges may touch but must never overlap.

A later read replaces the earlier range evidence wherever they overlap. A range with zero rows proves
its keys were absent during its read. Refreshing an object-store prefix covers all keys starting with
that prefix. Refreshing a local directory `f/` covers the exact key `f` and all keys starting with
`f/`. For each ancestor directory `p/`, the exact keys `p` and `p/` are dated by its own lookup.
The Go result reports the publication time and the ranges replaced by that call. See the
[refresh procedure](../go/refresh-a-prefix.md#refresh-part-of-a-saved-listing).
