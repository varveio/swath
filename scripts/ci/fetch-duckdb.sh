#!/usr/bin/env bash
# Copyright 2026 Varve Systems Ltd
# SPDX-License-Identifier: Apache-2.0
#
# The DuckDB of the swath image: the command line and every extension `swath import` loads.
#
#   fetch-duckdb.sh amd64|arm64 <new-directory>
#
# Writes <new-directory>/duckdb, LICENSE and extensions/vVERSION/linux_ARCH/NAME.duckdb_extension,
# where DuckDB looks extensions up. Each download must match its SHA-256 below before it is
# unpacked, and nothing downloaded is run: it may be for the other architecture.
#
# The Dockerfile's `duckdb` stage runs it. To raise DuckDB, change the version and every pin here with
# the version ci.yml, release.yml and acceptance.yml install. DuckDB serves an extension at an
# address without the extension's own version, so a rebuilt one fails its check until its pin is raised.
set -euo pipefail

if [[ $# -ne 2 ]]; then
  echo "usage: $0 amd64|arm64 <new-directory>" >&2
  exit 2
fi
arch=$1
out=$2

version=v2.0.0
cli=https://github.com/duckdb/duckdb/releases/download/$version/duckdb-cli-linux-$arch.tar.gz
license=https://raw.githubusercontent.com/duckdb/duckdb/$version/LICENSE
core=https://extensions.duckdb.org/$version/linux_$arch
community=https://community-extensions.duckdb.org/$version/linux_$arch

case $arch in
  amd64) pins="
    c6507206baf7793c6013dbd82368469a45f20dc0e17a6f92f204602f652ed2bc $cli
    35447cb42ade2f723f53416ee336dc9ee30ba3584f290e01165398c80f56fd92 $core/avro.duckdb_extension.gz
    f6e8b47c1f0aba8313fd571dc179ecf766c8c6c88842b04efbe54b5d9340f7bc $core/aws.duckdb_extension.gz
    ee6c7d7e60a5da1b6f6bf6156b4298b55ddce0496a5bfe628bd6ab6d47eb8e3e $core/httpfs.duckdb_extension.gz
    ddc8e8f4af60e6e3accffa1b38043c328c810db91215d6299f29cc933655bf1a $core/iceberg.duckdb_extension.gz
    a1e05a0a7211f53ab9c83d3d7928b2c75b1f9d475c1f5a567655227a8d3dd3ad $community/orc.duckdb_extension.gz
  " ;;
  arm64) pins="
    859e1875d2a9515fbb4bf8871061437a14af82320da68c753f094c4b776348fe $cli
    1d240802771737ae14695b9d544ecac170832f38dda9a3edcb674ee1d546c2ca $core/avro.duckdb_extension.gz
    73c715031b8e47c6e29700697d7df654517d53d9e26442b1e672d1672bfe767d $core/aws.duckdb_extension.gz
    f524888fc7d74cc0c6c4a8f7ed5beedac5b12e71cb426503f882c72ce6afbd43 $core/httpfs.duckdb_extension.gz
    dc5fc010b24a044ec2dc34294d8d251f481560cfbd5819c22f1fb1b6cc0032ae $core/iceberg.duckdb_extension.gz
    cc6072bd083d81d516fc64e9045a23d7a35fb55fe55f238093ffc76a3fcb62cf $community/orc.duckdb_extension.gz
  " ;;
  *) echo "no DuckDB pinned for $arch" >&2; exit 2 ;;
esac
pins+="075c33400ffcb0c586dd106a029d3e733e9da3693f8fcb9cebfc651c8a2f14e3 $license"

mkdir "$out"
extensions=$out/extensions/$version/linux_$arch
mkdir -p "$extensions"
download=$(mktemp)
trap 'rm -f "$download"' EXIT

while read -r sha256 url; do
  [[ -n $url ]] || continue
  echo "$url"
  curl -fsSL -o "$download" "$url"
  echo "$sha256  $download" | sha256sum --check --quiet -
  case $url in
    "$cli") tar -xzOf "$download" duckdb >"$out/duckdb" ;;
    "$license") cat "$download" >"$out/LICENSE" ;;
    *) gzip -dc <"$download" >"$extensions/$(basename "$url" .gz)" ;;
  esac
done <<<"$pins"

# DuckDB checks an extension's signature against its own key unless the .info file that INSTALL
# writes says the extension came from the community repository, whose key signed orc. This is that
# file with its origin alone, in DuckDB's serialization: field 100 (mode) 0, field 105
# (repository_type) 1, the end. The signature is still checked at every LOAD.
printf '\x64\x00\x00\x69\x00\x01\xff\xff' >"$extensions/orc.duckdb_extension.info"

# Read-only, whoever runs the image.
chmod 0555 "$out/duckdb"
chmod 0444 "$out/LICENSE" "$extensions"/*
chmod 0755 "$out" "$out/extensions" "$out/extensions/$version" "$extensions"
