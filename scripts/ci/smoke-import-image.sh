#!/usr/bin/env bash
# Copyright 2026 Varve Systems Ltd
# SPDX-License-Identifier: Apache-2.0
#
# Smoke for the swath-import image (the Dockerfile): its DuckDB, which the swath image lacks.
#
#   smoke-import-image.sh <image-ref> [work-directory]
#
# As an arbitrary user without a home, on a read-only root with a writable /tmp, it loads each DuckDB
# extension the image holds, whose notices in the image must be for that build of it, then imports the repository's copy of an S3 Metadata table, which
# swath reads and sorts with duckdb.
# The rows are counted with the image's own duckdb, so the host needs only docker and jq, on either
# architecture. No network is needed.
set -euo pipefail

if [[ $# -lt 1 || $# -gt 2 ]]; then
  echo "usage: $0 <image-ref> [work-directory]" >&2
  exit 2
fi

image=$1
parent=${2:-${TMPDIR:-/tmp}}
testdata=$(dirname "$0")/../../internal/importer/s3metadata/testdata

command -v jq >/dev/null || { echo "smoke requires the jq CLI on PATH" >&2; exit 2; }

# A new directory in work-directory (default: the temporary directory): what the container writes in
# it belongs to its user, not to this one, who may not be able to remove it.
mkdir -p "$parent"
workdir=$(mktemp -d "$(cd "$parent" && pwd)/import-smoke.XXXXXX")
chmod 777 "$workdir"
run=(docker run --rm --network none --read-only --tmpfs /tmp --user 12345:12345)

echo "smoking $image"
extensions=$("${run[@]}" --entrypoint duckdb "$image" -bail -noheader -list -c "
  SET autoinstall_known_extensions=false;
  SET extension_directories=['/opt/duckdb/extensions'];
  LOAD avro; LOAD aws; LOAD httpfs; LOAD iceberg; LOAD orc;
  SELECT extension_name, extension_version FROM duckdb_extensions() WHERE loaded;")
echo "$extensions"
# An extension's version is the start of its commit, and that of one built into duckdb is duckdb's:
# the notices name each source with it.
container=$(docker create "$image")
trap 'docker rm "$container" >/dev/null' EXIT
docker cp -q "$container:/licenses/DUCKDB_NOTICES" "$workdir/DUCKDB_NOTICES"
while IFS='|' read -r name version; do
  case $name in
    avro | aws | httpfs | iceberg) source=duckdb/duckdb-$name ;;
    orc) source=alitrack/duckdb_orc ;;
    *) source=duckdb/duckdb ;;
  esac
  grep -qF -- "$source $version" "$workdir/DUCKDB_NOTICES" ||
    { echo "smoke failed: the image's DUCKDB_NOTICES are not for $source $version: run duckdb-notices.sh" >&2; exit 1; }
done <<<"$extensions"

tar -xzf "$testdata/versioned.tar.gz" -C "$workdir"
"${run[@]}" -v "$workdir:/out" "$image" import s3-metadata /out/versioned -o /out/imported

# Read from inside the dataset, so the SQL holds only the manifest's own relative paths.
parts=$(jq -r --arg q "'" '[.parts[] | $q + .path + $q] | join(", ")' "$workdir/imported/manifest.json")
got=$("${run[@]}" -v "$workdir:/out" -w /out/imported --entrypoint duckdb "$image" \
  -noheader -list -c "SELECT count(*) FROM read_parquet([$parts])")
want=$(jq '.current_keys | length' "$testdata/versioned.expected.json")
if [[ $got != "$want" ]]; then
  echo "smoke failed: the import holds $got objects, the table $want" >&2
  exit 1
fi

echo "import smoke passed: $image, $got objects"
