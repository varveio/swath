#!/usr/bin/env bash
# Copyright 2026 Varve Systems Ltd
# SPDX-License-Identifier: Apache-2.0
#
# Writes the license texts and notices of what fetch-duckdb.sh downloads: DuckDB, its extensions
# and the libraries built into them.
#
#   duckdb-notices.sh > scripts/ci/duckdb-notices.txt
#
# Run by hand when DuckDB is raised (RELEASING.md); the image holds the committed file, so its build
# does not depend on these sources. The components are written down here because the binaries carry
# no list of them:
#
#   - an extension's commit is what duckdb_extensions() says of the pinned file (extension_version);
#   - a library's version is the one the extension's vcpkg.json resolves to, or, where the binary
#     names it (OpenSSL, zlib, curl, the AWS SDK, rustc), that one;
#   - the orc extension's crates are read from its Cargo.lock.
#
# Needs git, cargo and curl. It runs no build script.
set -euo pipefail

duckdb=$(sed -n 's/^version=//p' "$(dirname "$0")/fetch-duckdb.sh")
orc=e2bb83eb1f50531dddf3074b14eb56d85401b8f3

# A GitHub repository, a tag or commit, and the files to include.
components="
duckdb/duckdb-httpfs 77392a72077a85897db2519fae11e2c0da972b8a LICENSE
duckdb/duckdb-aws 16ae9c135300f750478d648c2496f2952a6f2827 LICENSE
duckdb/duckdb-iceberg 4c0c0874c48ec82a3e29910554891d04bcc0e988 LICENSE
duckdb/duckdb-avro 345c3f4e821940233b0b889e815582e5a5a33dfe LICENSE
duckdb/duckdb-avro-c aad036b7ad5d1eb183e68162132cf85e3bfba138 lang/c/LICENSE lang/c/NOTICE
unicode-org/icu release-77-1 LICENSE
openssl/openssl openssl-3.6.0 LICENSE.txt
curl/curl curl-8_21_0 COPYING
madler/zlib v1.3.2 LICENSE
google/snappy 1.2.2 COPYING
tukaani-project/xz v5.8.3 COPYING COPYING.0BSD
akheron/jansson v2.15.0 LICENSE
RoaringBitmap/CRoaring v4.7.1 LICENSE
aws/aws-sdk-cpp 1.11.820 LICENSE NOTICE.txt
aws/s2n-tls v1.7.3 LICENSE NOTICE
awslabs/aws-crt-cpp v0.40.1 LICENSE NOTICE
awslabs/aws-c-auth v0.10.3 LICENSE NOTICE
awslabs/aws-c-cal v0.9.14 LICENSE NOTICE
awslabs/aws-c-common v0.14.0 LICENSE NOTICE THIRD-PARTY-LICENSES.txt
awslabs/aws-c-compression v0.3.2 LICENSE NOTICE
awslabs/aws-c-event-stream v0.7.1 LICENSE NOTICE
awslabs/aws-c-http v0.11.0 LICENSE NOTICE
awslabs/aws-c-io v0.27.2 LICENSE NOTICE
awslabs/aws-c-mqtt v0.16.0 LICENSE NOTICE
awslabs/aws-c-s3 v0.12.6 LICENSE NOTICE
awslabs/aws-c-sdkutils v0.2.5 LICENSE NOTICE
awslabs/aws-checksums v0.2.11 LICENSE
rust-lang/rust 58cf8f9c35b355199727627d07ae34a4e2846d67 COPYRIGHT LICENSE-APACHE LICENSE-MIT
datafusion-contrib/orc-rust 2060e243cf997a297faa26f19754cc3086216ac7 LICENSE
duckdb/duckdb-rs v1.10505.0 LICENSE
google/flatbuffers v25.12.19 LICENSE
"
# Crates whose package has no license file: their repositories are above.
unpackaged=" duckdb-1.10505.0 flatbuffers-25.12.19 orc-rust-0.8.0 "

work=$(mktemp -d)
trap 'rm -rf -- "$work"' EXIT
mkdir "$work/texts"

# add NAME FILE: FILE is a text of NAME. A text several components share, the space at the ends of
# its lines aside, is printed once.
declare -A users
order=()
add() {
  local text sum
  text=$(sed -e 's/[[:space:]]*$//' "$2" | sed '/./,$!d')
  sum=$(sha256sum <<<"$text" | cut -d' ' -f1)
  if [[ -z ${users[$sum]:-} ]]; then
    order+=("$sum")
    printf '%s\n' "$text" >"$work/texts/$sum"
  fi
  users[$sum]+="- $1: $(basename "$2")"$'\n'
}

# checkout OWNER/REPO REF DIRECTORY
checkout() {
  git init -q "$3"
  git -C "$3" fetch -q --depth 1 "https://github.com/$1" "$2"
  git -C "$3" -c advice.detachedHead=false checkout -q FETCH_HEAD
}

checkout duckdb/duckdb "$duckdb" "$work/duckdb"
add "duckdb/duckdb $duckdb" "$work/duckdb/LICENSE"
while IFS= read -r file; do
  add "duckdb/duckdb $duckdb $(dirname "$file")" "$work/duckdb/$file"
done < <(git -C "$work/duckdb" ls-files third_party tools/shell | grep -E '/(LICENSE|NOTICE)[^/]*$')

while read -r repo ref files; do
  [[ -n $repo ]] || continue
  for file in $files; do
    dir=$work/fetched/$repo/$(dirname "$file")
    mkdir -p "$dir"
    curl -fsSL --retry 3 -o "$dir/$(basename "$file")" "https://raw.githubusercontent.com/$repo/$ref/$file"
    add "$repo $ref" "$dir/$(basename "$file")"
  done
done <<<"$components"

checkout alitrack/duckdb_orc "$orc" "$work/orc"
cargo vendor --quiet --locked --versioned-dirs --manifest-path "$work/orc/Cargo.toml" "$work/crates" >/dev/null
crates=$(cargo tree --quiet --locked --manifest-path "$work/orc/Cargo.toml" --edges normal,no-proc-macro \
  --target x86_64-unknown-linux-gnu --target aarch64-unknown-linux-gnu --prefix none --format '{p}' | sed 's/ (\*)$//' | grep . | LC_ALL=C sort -u)
while read -r name version _; do
  crate=$name-${version#v}
  [[ $name != duckdb_orc && $unpackaged != *" $crate "* ]] || continue
  found=
  mit=$(find "$work/crates/$crate" -maxdepth 1 -iname 'license[-_.]mit*')
  while IFS= read -r file; do
    # A crate offered under MIT or Apache-2.0 is taken under MIT, and zstd, offered under BSD or
    # GPL, under BSD.
    [[ -z $mit || ${file,,} != *apache* ]] || continue
    [[ $file != */zstd/COPYING ]] || continue
    add "crate $name ${version#v}" "$file"
    found=1
  done < <(find "$work/crates/$crate" -type f \( -iname 'licen[sc]e*' -o -iname 'copying*' -o -iname 'notice*' \
    -o -iname 'copyright*' -o -iname 'unlicense*' \) | LC_ALL=C sort)
  [[ -n $found ]] || { echo "crate $crate has no license file: add its repository" >&2; exit 1; }
done <<<"$crates"

cat <<EOF
Licenses and notices of DuckDB $duckdb and its avro, aws, httpfs, iceberg and orc extensions, as the
swath-import image holds them, and of the libraries built into them. Each text follows the
components it came from. Written by scripts/ci/duckdb-notices.sh.

The orc extension (alitrack/duckdb_orc $orc) has no license file. Its
DuckDB community extension description declares it MIT.
EOF
for sum in "${order[@]}"; do
  printf '\n================================================================================\n%s\n' "${users[$sum]}"
  cat "$work/texts/$sum"
done
