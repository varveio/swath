# Use a listing with Varve

Save the sizes and names under one directory, then attach that listing to a Varve filesystem. You can inspect the inventory before deciding whether anyone's reports should use it.

## Before you begin

Use an added Varve filesystem named `work`. From a directory on that filesystem, choose a readable `lab/runs/42` with one five-byte file, `out.dat`. Use a fresh sibling destination outside the source tree. The Varve server must be able to read the dataset at the supplied path. The example uses the standalone Swath binary, Bash and jq. Varve also exposes an embedded lister as `varve swath`.

## 1. Save measurable rows

Swath reads local metadata under `lab/runs/42` on this filesystem and writes it to `listing`. Anyone with access to that directory can read the names. Choose stat metadata for file lengths and allocation. Names-only rows cannot supply those measurements.

<!-- example: save -->
```bash
swath list lab/runs/42 --one-file-system --metadata stat -o listing
swath show listing
```

Check the source path and observation interval. The verdict is `listing: complete` for the named tree and its filesystem boundary. The only measured file should appear at both ends of the key range.

<!-- example: coverage -->
```text
  contents  1 entry, 5 B; keys "out.dat" .. "out.dat"
  coverage  nothing unreadable; filtered: one_file_system; no exclusions
```

Keep the whole Swath dataset together. Its sorted Parquet parts and committing manifest carry the registered row schema and Swath metadata in the [SeekParquet format](../dataset.md).

## 2. Attach the listing and inspect its ID

Varve records the inventory as external and reads it where it is. Moving or deleting the directory can break later reads. Use `--no-use` to leave the shared inventory selection alone. Capture the returned inventory ID and use it to look up the recorded scope.

<!-- example: import -->
```bash
receipt=$(varve inventory import work ./listing --no-use -o json)
id=$(jq -er '.inventory.id' <<< "$receipt")
varve inventory show "$id" -o json |
  jq --arg id "$id" '{same_id: (.id == $id), ownership, in_use, scope_prefix,
                      files: .result.file_count, bytes: .result.size_bytes}'
```

## Check it worked

The December 4, 2026 local import with Varve `d93afb70` returned this record. Your scope prefix is relative to the root of your added filesystem.

<!-- example: record -->
```json
{
  "same_id": true,
  "ownership": "external",
  "in_use": false,
  "scope_prefix": "swath-pkg-b.ZZgxWYNU/lab/runs/42",
  "files": 1,
  "bytes": 5
}
```

Check that the scope names your directory, ownership is external, and the counts match the file you listed. An inventory can cover a directory below the filesystem root. [Read how Varve uses inventories](https://varve.io/docs/concepts/inventories).

## Next

- [Import a listing and check the result in Varve](https://varve.io/docs/guide/import-a-listing).
- [Switch the inventory used by shared reports](https://varve.io/docs/guide/switch-inventories).
- [Find why an inventory is not in use](https://varve.io/docs/guide/troubleshooting#not-in-use-because).
