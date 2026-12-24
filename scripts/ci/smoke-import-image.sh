#!/usr/bin/env bash
# Copyright 2026 Varve Systems Ltd
# SPDX-License-Identifier: Apache-2.0
#
# Smoke for the swath-import image (the Dockerfile): its DuckDB, which the swath image lacks.
#
#   smoke-import-image.sh <image-ref> [work-directory]
#
# As an arbitrary user without a home, it loads each DuckDB extension the image holds, then
# imports the repository's copy of an S3 Metadata table, which swath reads and sorts with duckdb.
# The rows are counted with the host's DuckDB. No network is needed.
#
# Run by release.yml publish against the pushed digest, before its tags are applied, and by
# ci.yml go-build against the image it builds.
set -euo pipefail

if [[ $# -lt 1 || $# -gt 2 ]]; then
  echo "usage: $0 <image-ref> [work-directory]" >&2
  exit 2
fi

image=$1
workdir=${2:-importsmoke}
testdata=$(dirname "$0")/../../internal/importer/s3metadata/testdata

for tool in duckdb jq; do
  command -v "$tool" >/dev/null || { echo "smoke requires the $tool CLI on PATH" >&2; exit 2; }
done

# A new directory: what the container writes in it belongs to its user, not to this one.
mkdir "$workdir"
chmod 777 "$workdir"
workdir=$(cd "$workdir" && pwd)
run=(docker run --rm --network none --user 12345:12345)

echo "smoking $image"
"${run[@]}" --entrypoint duckdb "$image" -bail -c "
  SET autoinstall_known_extensions=false;
  SET extension_directories=['/opt/duckdb/extensions'];
  LOAD avro; LOAD aws; LOAD httpfs; LOAD iceberg; LOAD orc;
  SELECT extension_name, extension_version FROM duckdb_extensions() WHERE loaded;"

tar -xzf "$testdata/versioned.tar.gz" -C "$workdir"
"${run[@]}" -v "$workdir:/out" "$image" import s3-metadata /out/versioned -o /out/imported

# Read from inside the dataset, so the SQL holds only the manifest's own relative paths.
parts=$(jq -r --arg q "'" '[.parts[] | $q + .path + $q] | join(", ")' "$workdir/imported/manifest.json")
got=$(cd "$workdir/imported" && duckdb -noheader -list -c "SELECT count(*) FROM read_parquet([$parts])")
want=$(jq '.current_keys | length' "$testdata/versioned.expected.json")
if [[ $got != "$want" ]]; then
  echo "smoke failed: the import holds $got objects, the table $want" >&2
  exit 1
fi

echo "import smoke passed: $image, $got objects"
