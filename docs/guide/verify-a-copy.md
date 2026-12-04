# Verify a copied listing

<a id="verify-a-dataset"></a>

Check that a local copy selects the same manifest bytes as its original and that the selected parts
still have their committed SHA-256 digests. This works for an initial listing, a refreshed snapshot
with slices, and a committed listing with zero parts.

## Before you begin

Use Bash, `cmp`, `jq` and GNU `sha256sum`. Keep the original and copy stable during the check.
Start in the directory containing the trusted original `media-inventory` and its copy `media-copy`.
For a bucket listing, obtain the committed `manifest.json` from the original prefix and put it in
`media-inventory`. Preserve the manifest-relative paths in the copy. An extra part in the bucket
can belong to an abandoned attempt.

## 1. Compare the selected manifest

Run the following two steps in the same Bash script. It reads local files and stops at the first
error. The original manifest is the reference even if someone replaced both a part and its digest
in the copy.

<!-- example: select -->
```bash
set -euo pipefail
original=../media-inventory
cd media-copy
cmp "$original/manifest.json" manifest.json
manifest=manifest.json
if [[ -e "$original/CURRENT" || -L "$original/CURRENT" ]]; then
  [[ -f "$original/CURRENT" && ! -L "$original/CURRENT" ]]
  [[ -f CURRENT && ! -L CURRENT ]]
  cmp "$original/CURRENT" CURRENT
  digest=$(cat CURRENT)
  [[ $digest =~ ^[0-9a-f]{64}$ ]]
  cmp CURRENT <(printf '%s\n' "$digest")
  manifest="manifests/$digest.json"
  cmp "$original/$manifest" "$manifest"
  printf '%s  %s\n' "$digest" "$manifest" | sha256sum -c
else
  [[ ! -e CURRENT && ! -L CURRENT ]]
fi
```

A missing or damaged pointer in the copy must fail if the original has one. A malformed pointer,
missing target or digest mismatch must stop the check. Falling back to the initial manifest can
silently verify yesterday's rows.

## 2. Hash the selected parts

Swath writes a digest for every part. Hash each distinct physical file in full, including bytes
outside a selected slice. Repeated slices of one file share a digest. The relative paths below
are the writer-generated filenames in the trusted manifest.

<!-- example: parts -->
```bash
if jq -e '.parts == []' "$manifest" > /dev/null; then
  printf '0 parts to verify\n'
else
  jq -er '.parts | unique_by(.path)[] | "\(.sha256)  \(.path)"' "$manifest" | sha256sum -c
fi
```

<!-- example: hashes -->
```text
data/part-00000.parquet: OK
```

## Check it worked

For this one-part initial listing the manifest comparison was silent, the named part printed
`OK`, and the script exited 0. A changed part prints `FAILED` and `sha256sum` exits 1.
Restore the named file from the trusted listing and repeat both steps. For zero parts, a successful
manifest check is sufficient. Feeding an empty checksum list directly to GNU `sha256sum -c` gives
`no properly formatted checksum lines found` and exits 1.

The checks cover the selected listing. A copy intended to retain other snapshots needs their manifests
and referenced files checked as well. Digest equality establishes byte integrity. Use the coverage
fields to decide whether the listing itself was complete.

## Next

- [Check the source, scope and coverage](../results.md).
- [Validate the format, key order and pages](../internals/parquet-output.md#validating-a-dataset).
  The repository's producer verifier expects an initial local writer layout. A built-in verification
  command is tracked in [issue #391](https://github.com/varveio/swath/issues/391).
