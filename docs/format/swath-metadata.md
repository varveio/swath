# Listing metadata

Read `extensions.swath` from the **selected manifest**. This namespace belongs to Swath. SeekParquet
defines the surrounding manifest and permits other producers to write their own namespaces.
A generic SeekParquet reader can ignore this extension. A consumer of the Swath profile needs it
to decide whether the rows answer a question about a particular source, scope and time.

## The `swath` extension

Require the JSON integer `1` or `2` in `version`. Swath writes `2` only for a later snapshot that holds a
[partial refreshed range](#partial-refreshed-ranges), so that a reader of version 1 alone refuses it rather than
take the range for a complete read. Swath's readers, including `swath show` and `--seed-from`,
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
| `source.kind` | String. Current writers emit `s3`, `gcs`, `azure`, `vercel`, `local`, `hdfs` and, from an import alone, `external` (a source Swath does not list). Readers identify the row contract by schema ID. |
| `source.uri` | Listed address (`s3://bucket/prefix`, `gs://…`, `az://account/container/…`, `vercel://store_ID/…`, `hdfs://NAMESERVICE/…` or an absolute local root). For a held directory, Swath records the URI supplied by the program without resolving it. Only the URI identifies the Azure account. |
| `source.container` | Bucket name, Azure container name, Vercel store ID or HDFS nameservice (the name `--hdfs-nameservice` gave). Absent for a filesystem. |
| `source.namespace` | Azure only: the storage account's namespace, `flat` or `hierarchical` (Data Lake Storage Gen2, whose directories each have a row). Absent when the account did not say (for a resumed run, at its last attempt), even under `--azure-assume-flat`, and in older datasets: absent does not mean flat. |
| `scope.kind`, `scope.prefix` | `whole` for the entire named bucket, container, store, HDFS namespace or directory, or `prefix` with the prefix that starts every key. A held directory can have a prefix. Swath omits the empty prefix. Dataset seeding checks the prefix against the new listing. |
| `origin` | Only in a dataset no listing made: what it was made from. Its `kind` is the [`swath import`](../commands/swath-import.md#kinds) KIND that made it. [`swath import s3-inventory`](../commands/swath-import-s3-inventory.md) writes `kind` `s3-inventory`, the report's `format` (`CSV`, `PARQUET` or `ORC`), its `manifest` (the path or `s3://` URI read), its `creation_timestamp` (RFC 3339, UTC: when S3 began the report, which dates its entries only loosely) and `source_files`, the number of data files read. [`swath import s3-metadata`](../commands/swath-import-s3-metadata.md) writes `kind` `s3-metadata`, the table's `table_arn`, the `snapshot_id` read (a decimal string: it uses all 64 bits) and its `snapshot_committed_at` (RFC 3339, UTC: when AWS wrote it, which dates the rows as a whole; both absent for a table without a snapshot), with the table's `namespace` and `table` when it was read from AWS, or its `table_uuid` and `location` (the directory) when from a local copy. [`swath import gcs-insights`](../commands/swath-import-gcs-insights.md) writes `kind` `gcs-insights`, the `project`, `dataset` and `view` read, the `snapshot_time` of its rows (RFC 3339, UTC: when Cloud Storage took the snapshot, which dates the rows as a whole) and the `job_id` of the BigQuery query that returned them (absent when the snapshot had none to return). [`swath import gcs-inventory`](../commands/swath-import-gcs-inventory.md) writes `kind` `gcs-inventory`, the report's `manifest` (the path or `gs://` URI read), its `snapshot_time` (RFC 3339, UTC: when Cloud Storage took the snapshot, which dates the rows as a whole) and `source_files`, the number of shards read. For `hdfs-fsimage` see [HDFS image](#hdfs-image). |
| `source_time` | Only in a dataset no listing made: the time its rows describe, as its source states it. An object with `basis`, who states the time (`report`: the store's own report or snapshot; `stated`: whoever ran the import, with `--listed-at`), and `at` (RFC 3339, UTC). It is not when Swath read anything. For an S3 Inventory `at` is the report's creation time, for a GCS inventory report or a Storage Insights dataset its snapshot's time, for an S3 Metadata table when AWS committed the snapshot read (its rows trail the bucket, usually by less than an hour). Absent when the source states no time, as an HDFS image and an S3 Metadata table without a snapshot do not, and from older `s3-metadata` and `gcs-insights` datasets, whose `origin` alone has the snapshot's time (`snapshot_committed_at`, `snapshot_time`). Without either the time is unknown, and `published_at` does not stand in for it. Accept a `basis` you do not know as a stated time. Do not assume `at` is present: without it the time is unknown. |

### HDFS image

[`swath import hdfs-fsimage`](../commands/swath-import-hdfs-fsimage.md) writes `origin` with `kind` `hdfs-fsimage` and:

| Member under `origin` | Meaning |
|---|---|
| `image`, `image_bytes`, `image_sha256` | The image file's name without its directory, its size and its lowercase hex SHA-256. |
| `layout_version` | The image's layout version, a negative integer as Hadoop numbers it. |
| `namespace_id`, `transaction_id` | The namespace's ID and the last transaction the image has. Transaction IDs order images of one namespace only: compare them where `namespace_id` matches, and `cluster_id` when both have it. |
| `cluster_id`, `blockpool_id` | From the VERSION file that `--hdfs-version-file` named. Absent without one. |

### Listing

[`swath import listing`](../commands/swath-import-listing.md) writes `origin` with `kind` `listing` and:

| Member under `origin` | Meaning |
|---|---|
| `source_files` | The number of files read. |
| `extra_columns` | The `name` and `type` of each column beyond the schema's ([External entries](schemas.md#external-entries)). |

### Coverage

| Member under `coverage` | What a reader can conclude |
|---|---|
| `complete` | Boolean. True when the listing reached the end of the declared scope with zero unreadable entries. Filters and exclusions are recorded beside it and do not make it false. False still describes a committed result. |
| `stop_reason` | `end_of_scope` even if some entries were unreadable. Other strings identify why Swath cannot claim the end, e.g. `max_keys` for a diagnostic sample, `unreported` for a source without a report, or `source_partial` for an imported listing said to lack entries (`--partial`). |
| `unreadable` | Integer count of missing entries. Includes local permission failures and local directories replaced by symlinks or non-directories during the walk. Vanishing before stat or directory open does not count. A symlink whose target cannot be read keeps its row and adds nothing to this count. For HDFS it counts the directories the user may not list, one each whatever they hold; their own rows are kept. |
| `vanished_dirs` | Integer, including zero on a local listing. Counts vanished directories and, on native Linux, vanished entries whose type could not be resolved. A subset of the report's `vanished` count. Absent in older listings and for other sources. |
| `listing_started_at`, `listing_finished_at` | RFC 3339 timestamps bounding the original observations across resumes. On a changing source the rows reflect observations over that interval. Absent in a dataset no listing made ([`swath import`](../commands/swath-import.md)), whose `origin` says what it was made from and whose `source_time` says what time it describes. |
| `consistency` | Only in a dataset no listing made: what its source promises of the rows. `eventual`: the report can lack recent writes and still hold recently deleted objects, so a key's absence does not prove that the object was absent at `source_time`. `complete` does not speak of this. Treat an unknown value, or none beside an `origin`, as `eventual`; the Go inventory view answers unknown, not absent, for a key such a dataset lacks. |
| `exclusions` | Array of strings naming omissions by design, such as a destination inside the listed tree. |
| `own_output_exclusions` | Optional subset of `exclusions` identifying the run's own output directories by root-relative listing keys ending in `/`. Such an exclusion does not stop `unread` from locating the listing's gaps, but nothing at or under it is proven. A refresh of a prefix holding it leaves it out, both spellings of its name included, and records the ranges around it. |
| `filters` | Array of applied rules. Each object has a `filter` name and a string or null `value`. An empty array means no filters applied. |
| `unread` | Optional array of the places the listing could not read, in the form of a refreshed range's [`unread`](#partial-refreshed-ranges), directories on another device included. Present only when every entry `unreadable` counts lies at or under one. |
| `unread_truncated` | `true` when the listing met places it does not record: more than 1,000, past a byte budget, not each of its unreadable entries, or one a reader refuses, such as the root's own. Never beside `unread`. With `unreadable` 0, every place was a directory on another device. |
| `unread_recorded` | `true` when the listing records its places as `unread` or `unread_truncated`, none included. Older listings lack it; a reader treats their nested mounts as unlocated. |

A committed partial listing can exit 3. A directory can move to a place the walk already passed and take its subtree with it. Vanished
directories do not count as unreadable or make the listing incomplete. Later snapshots preserve
the initial count and places.

A listing that records `unread` with `stop_reason` `end_of_scope`, no filters and no exclusions proves the rest of
its scope as a complete listing does. A key at or under a place is unknown, by the same rule as a range's place.
Without `unread`, as in older listings and over the bound, every unreadable entry stays unlocated. These members
need no new `version`: a reader that ignores them treats the unreadable count as unlocated. Use the verdict, timestamps, source, exclusions and filters together when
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
| `collected.metadata` | Local metadata tier (`names`, `stat`, `statx` or `links`). Absent for object stores. The names tier leaves stat fields null, so saved and live totals count each hard-link name. On Windows the links tier requests `nlink`. |
| `collected.columns` | Array naming the optional columns requested. Local listings request `link_target` except at the names tier or with `--no-link-target`. S3 requests `owner_id` and `owner_display_name` with `--s3-fetch-owner`. Azure requests `metadata` with `--azure-fetch-metadata`, `tags` with `--azure-fetch-tags`, and `immutability_policy_until`, `immutability_policy_mode` and `legal_hold` with `--azure-fetch-immutability`. |
| `committed_object_bytes` | Integer sum of object sizes over committed parts, including the retained parts of a resumed run, recorded in the run report as `output.committed_object_bytes`. A resumed dataset states the same total as an uninterrupted one. Excludes local directories and S3 delete markers. Omitted for an unknown total (no size column or a counted object with null size). Zero is a known total. Swath commits no dataset whose total is 2^63 or more. |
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
`filesystem`, `root_directory`, `origin`, `source_time` and the original coverage. Two members describe the change:

- `initial_manifest_sha256` is the SHA-256 of the original `manifest.json` bytes, as 64 lowercase hex
  digits. Every later prepared snapshot retains it. Swath's explicit snapshot reader also verifies
  lineage against those initial bytes and refuses lineage fields on the original manifest.
- `refreshed_ranges` is an array in decoded key order. Each entry requires `start_key_base64` (inclusive)
  and `end_key_base64` (exclusive), both standard base64, plus RFC 3339 `listing_started_at` and
  `listing_finished_at`. Require a nonempty start, an end strictly after the start, both timestamps
  present and nonzero, and finish at or after start. Ranges may touch but must never overlap.

A later read replaces the earlier range evidence wherever they overlap. A complete range with zero rows proves
its keys were absent during its read. Refreshing an object-store prefix covers all keys starting with
that prefix. Refreshing a local directory `f/` covers the exact key `f` and all keys starting with
`f/`. For each ancestor directory `p/`, the exact keys `p` and `p/` are dated by its own lookup.
The Go result reports the publication time and the ranges replaced by that call. See the
[refresh procedure](../go/refresh-a-prefix.md#refresh-part-of-a-saved-listing).

### Partial refreshed ranges

A refresh that its program let go on past places it could not read
([`AllowUnread`](../go/refresh-rules.md#when-replacement-is-refused)) records them on its walked range. A range
without these members is a complete read. Each is valid only in a manifest of version 2.

| Member of a range | Meaning |
|---|---|
| `unread` | Array in decoded key order, each key once. Each object has `key_base64`, the standard base64 key of a directory the read could not open or finish, of an entry it could not stat, or of a directory on another device it did not enter, and `reason`. |
| `unread_truncated` | `true` when the read could not read more places than a range lists (1,000, or a byte budget for the whole manifest): any key of the range may be missing. Never beside `unread`. |
| `unreadable` | Integer count of the places that could not be read, beside `unread_truncated`. Directories on another device are not counted, so 0 means every place was one. Absent once a later refresh clipped the range, unless it was 0. |

A `reason` is one of `permission_denied` (access refused), `io_error` (an I/O error, or the place changed while it
was read), `not_directory` (a symbolic link where a directory was opened, never followed), `unsupported` (a name
too long, or a directory too large to read), `other_device` and `other`. Read an unknown reason as `other`. Raw
system error text is never recorded. `other_device` marks a directory on another device or volume than the root's,
such as a nested mount. The read lists it and does not enter it. It was not unreadable, but the range proves nothing
under it.

A place leaves out its own key and everything under it, for the keys of its own range only. On a local listing,
`a/foo/` and the entry `a/foo` both leave out `a/foo`, `a/foo/` and every key that begins with `a/foo/`, never
`a/foobar` or `a/foo.txt`. The rest of the range is proven as a complete range's.

A later refresh supersedes the places of what it walks. What it leaves of an earlier range keeps the earlier
places that bear on the keys left, and a key restated by the lookup of a directory above the prefix proves only
itself. So refreshing `a/b/d/` after a read that could not read `a/b/` restates `a/b/` by its lookup and proves
`a/b/d/` whole, while `a/b/c` stays unproven. What is left of a range with `unread_truncated` keeps it.

A refresh never changes the listing's `coverage`, its `unread` list included. A listing's place leaves out only keys
that no refreshed range holds, by the same rule. So the current places are the refreshed ranges' places plus the
listing's places, each place limited to keys outside every refreshed range. A refresh of `a/b/` supersedes a listing's
place `a/b/`; a refresh of `a/b/d/` leaves the rest of `a/b/` unproven.

For example, a refresh of `a/` that could not open `a/b/d/` writes its range with
`"unread": [{"key_base64": "YS9iL2Qv", "reason": "permission_denied"}]` beside its keys and window.
