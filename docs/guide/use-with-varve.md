# Use a listing with Varve

Save the sizes and names under one directory, then attach that listing to a Varve filesystem. You can inspect the inventory before deciding whether anyone's reports should use it.

## Before you begin

[Add the disk to Varve](https://github.com/varveio/varve/blob/main/docs/guide/add-a-disk.md) with the slug `work`. Start at the root of `work`. Use a new or empty `lab/runs/42`, or one containing only the guide’s sample `out.dat`. The commands below create the directory if needed and write five bytes, replacing that file. Use a fresh `listing` directory outside the source tree. The Varve server must be able to read the dataset at the supplied path. The example uses the standalone Swath binary, Bash and jq. Varve also exposes an embedded lister as `varve swath`.

<!-- example: make-file -->
```bash
mkdir -p lab/runs/42
printf hello > lab/runs/42/out.dat
```

## 1. Save measurable rows

Swath reads local metadata under `lab/runs/42` on this filesystem and writes it to `listing`. Anyone who can read `listing` can see the names. Choose stat metadata for file lengths and allocation. Names-only rows cannot supply those measurements.

<!-- example: save -->
```bash
swath list lab/runs/42 --one-file-system --metadata stat -o listing
swath show listing
```

Check the source path and observation interval. The verdict is `listing: complete` for the named tree and its filesystem boundary. The only measured file should appear at both ends of the key range.

The source path starts with your current directory, shown here as a placeholder. Your listing interval will differ.

<!-- example: coverage -->
```text
listing: complete
  source    {{workdir}}/lab/runs/42 (whole tree)
  listed    2026-12-04 15:35:17 to 15:35:17 UTC (0.2s)
  contents  1 entry, 5 B; keys "out.dat" .. "out.dat"
  coverage  nothing unreadable; filtered: one_file_system; no exclusions
```

Keep the manifest and all parts of your [Swath dataset](../dataset.md) together.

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

The December 4, 2026 local import with the Varve binary identified in the [run record](../examples/testdata/evidence/use-with-varve/import.json) returned this record. Here the commands ran at the root of the added filesystem. If you start in a subdirectory, its path also appears at the start of `scope_prefix`.

<!-- example: record -->
```json
{
  "same_id": true,
  "ownership": "external",
  "in_use": false,
  "scope_prefix": "lab/runs/42",
  "files": 1,
  "bytes": 5
}
```

Check that the scope names your directory, ownership is external, and the counts match the file you listed. An inventory can cover a directory below the filesystem root. [Read how Varve uses inventories](https://github.com/varveio/varve/blob/main/docs/concepts/inventories.md).

## Next

- [Import a listing and check the result in Varve](https://github.com/varveio/varve/blob/main/docs/guide/import-a-listing.md).
- [Switch the inventory used by shared reports](https://github.com/varveio/varve/blob/main/docs/guide/switch-inventories.md).
- [Find why an inventory is not in use](https://github.com/varveio/varve/blob/main/docs/guide/troubleshooting.md#not-in-use-because).
