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
duckdb_commit=d54cbbe3df17e8e5ce68312f483b4155836112aa
orc=e2bb83eb1f50531dddf3074b14eb56d85401b8f3

# A GitHub repository, with the tag its version is known by if it has one; the commit; and the files
# to include. Only the commit is fetched: `git ls-remote REPOSITORY TAG 'TAG^{}'` gives a tag's.
components="
duckdb/duckdb-httpfs 77392a72077a85897db2519fae11e2c0da972b8a LICENSE
duckdb/duckdb-aws 16ae9c135300f750478d648c2496f2952a6f2827 LICENSE
duckdb/duckdb-iceberg 4c0c0874c48ec82a3e29910554891d04bcc0e988 LICENSE
duckdb/duckdb-avro 345c3f4e821940233b0b889e815582e5a5a33dfe LICENSE
duckdb/duckdb-avro-c aad036b7ad5d1eb183e68162132cf85e3bfba138 lang/c/LICENSE lang/c/NOTICE
unicode-org/icu@release-77-1 457157a92aa053e632cc7fcfd0e12f8a943b2d11 LICENSE
openssl/openssl@openssl-3.6.0 7b371d80d959ec9ab4139d09d78e83c090de9779 LICENSE.txt
curl/curl@curl-8_21_0 68720b4837284335b2d63cb358f8f6ce65f5bc55 COPYING
madler/zlib@v1.3.2 da607da739fa6047df13e66a2af6b8bec7c2a498 LICENSE
google/snappy@1.2.2 6af9287fbdb913f0794d0148c6aa43b58e63c8e3 COPYING
tukaani-project/xz@v5.8.3 4b73f2ec19a99ef465282fbce633e8deb33691b3 COPYING COPYING.0BSD
akheron/jansson@v2.15.0 4a9a6db73d5dc553164992e87426502ab2d54512 LICENSE
RoaringBitmap/CRoaring@v4.7.1 a461e1a0d062095469217d0968a600b15c71d324 LICENSE
aws/aws-sdk-cpp@1.11.820 58442a4d2516aa235f86527b39ec60cf72cfc818 LICENSE NOTICE.txt
aws/s2n-tls@v1.7.3 211695cb91f5b74b64a81ebb3045ec3d7d5ab264 LICENSE NOTICE
awslabs/aws-crt-cpp@v0.40.1 64429d60265ee8c30ae1c8f2ff8e1b9474eea455 LICENSE NOTICE
awslabs/aws-c-auth@v0.10.3 4cb7127fc2fe402310f9b2ccd7719baa348b2a19 LICENSE NOTICE
awslabs/aws-c-cal@v0.9.14 9edd8eac2b21ca6a04535b91d60d361c2f1bb60f LICENSE NOTICE
awslabs/aws-c-common@v0.14.0 48dd6cdff7bac0005a9c6b49c15a0765622c0e70 LICENSE NOTICE THIRD-PARTY-LICENSES.txt
awslabs/aws-c-compression@v0.3.2 d8264e64f698341eb03039b96b4f44702a9b3f83 LICENSE NOTICE
awslabs/aws-c-event-stream@v0.7.1 51bef3c44e1058b1689751539170b2e0f589ccdb LICENSE NOTICE
awslabs/aws-c-http@v0.11.0 8aefd899fc3210bfd0e3fd414011a3cb708bf6e4 LICENSE NOTICE
awslabs/aws-c-io@v0.27.2 9156a8f7970d615cbb689900f7adef70f2366c88 LICENSE NOTICE
awslabs/aws-c-mqtt@v0.16.0 2ef9605ec9c50bea3f921e08022ddd57eed70901 LICENSE NOTICE
awslabs/aws-c-s3@v0.12.6 e8bf59aaa77442d7f066a2df05604f40889f044a LICENSE NOTICE
awslabs/aws-c-sdkutils@v0.2.5 c70418c17d8f970ff1d80d88d08beeccd425a887 LICENSE NOTICE
awslabs/aws-checksums@v0.2.11 32fed6fc25a90146bd0ac7e5c639e3778b78fdf1 LICENSE
rust-lang/rust 58cf8f9c35b355199727627d07ae34a4e2846d67 COPYRIGHT LICENSE-APACHE LICENSE-MIT
datafusion-contrib/orc-rust 2060e243cf997a297faa26f19754cc3086216ac7 LICENSE
duckdb/duckdb-rs@v1.10505.0 88f673c5cdf09e287c010a910db53b97e523a9fa LICENSE
google/flatbuffers@v25.12.19 7e163021e59cca4f8e1e35a7c828b5c6b7915953 LICENSE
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

# checkout OWNER/REPO COMMIT DIRECTORY
checkout() {
  git init -q "$3"
  git -C "$3" fetch -q --depth 1 "https://github.com/$1" "$2"
  git -C "$3" -c advice.detachedHead=false checkout -q FETCH_HEAD
}

checkout duckdb/duckdb "$duckdb_commit" "$work/duckdb"
add "duckdb/duckdb $duckdb" "$work/duckdb/LICENSE"
while IFS= read -r file; do
  add "duckdb/duckdb $duckdb $(dirname "$file")" "$work/duckdb/$file"
done < <(git -C "$work/duckdb" ls-files third_party tools/shell | grep -E '/(LICENSE|NOTICE)[^/]*$')

while read -r source commit files; do
  [[ -n $source ]] || continue
  repo=${source%@*}
  if [[ $source == *@* ]]; then name="$repo ${source#*@}"; else name="$repo $commit"; fi
  for file in $files; do
    dir=$work/fetched/$repo/$(dirname "$file")
    mkdir -p "$dir"
    curl -fsSL --retry 3 -o "$dir/$(basename "$file")" "https://raw.githubusercontent.com/$repo/$commit/$file"
    add "$name" "$dir/$(basename "$file")"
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
