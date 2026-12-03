#!/usr/bin/env bash
# Requires Bash 4+ for the shared layout's associative arrays.
# Writes SET-THIRD_PARTY_NOTICES for each release archive set: ./notices.sh OUTPUT_DIRECTORY
#
# First a license gate: every module linked into any of the commands must carry a license that
# go-licenses classifies and that ALLOWED_LICENSES names, or the script fails. The list holds SPDX
# identifiers: permissive licenses (plus ISC, MIT-equivalent and common among Go modules) and the
# weak-copyleft EPL and CDDL, no GPL, LGPL or AGPL. Then the notices: an
# inventory of the linked modules and each one's license text, the NOTICE file of every linked
# module that ships one at its root (Apache-2.0 section 4(d)), and the Go distribution's own
# license, since its runtime and standard library are linked into every binary.
#
# Both run for each release GOOS, and the notices must agree, so a module linked on one target
# only cannot go unlisted. go-licenses is built with the toolchain that loads the packages, as its
# standard-library detection requires. It reads the license files from the module cache and
# looks their URLs up online.
set -euo pipefail
cd "$(dirname "$0")"

GO_LICENSES_VERSION=v2.0.1
ALLOWED_LICENSES=Apache-2.0,MIT,MIT-0,ISC,BSD-2-Clause,BSD-3-Clause,EPL-1.0,EPL-2.0,CDDL-1.0,CDDL-1.1,CC0-1.0
FIRST_PARTY=github.com/varveio/swath
# shellcheck source=scripts/ci/release-layout.sh
source ./scripts/ci/release-layout.sh
PACKAGES=("${COMMANDS[@]/#/./cmd/}")
GOOSES=(linux darwin windows)

[[ $# -eq 1 ]] || { echo "usage: $0 OUTPUT_DIRECTORY" >&2; exit 2; }
output=$1
mkdir -p "$output"

work=$(mktemp -d)
trap 'rm -rf -- "$work"' EXIT
go_version=$(go env GOVERSION)
GOTOOLCHAIN=$go_version GOBIN="$work" go install "github.com/google/go-licenses/v2@${GO_LICENSES_VERSION}"

cat > "$work/notices.tpl" <<'EOF'
Modules
{{range .}}
- {{.Name}} {{.Version}}: {{.LicenseName}}{{end}}
{{$prev := ""}}{{range .}}{{if ne .Name $prev}}
================================================================================
{{.Name}} {{.Version}}

{{.LicenseText}}{{end}}{{$prev = .Name}}{{end}}
EOF

for goos in "${GOOSES[@]}"; do
  GOOS=$goos "$work/go-licenses" check --ignore "$FIRST_PARTY" \
    --allowed_licenses "$ALLOWED_LICENSES" "${PACKAGES[@]}"
done

for archive_set in "${ARCHIVE_SETS[@]}"; do
  read -r -a commands <<< "${ARCHIVE_COMMANDS[$archive_set]}"
  packages=("${commands[@]/#/./cmd/}")
  for goos in "${GOOSES[@]}"; do
    GOOS=$goos "$work/go-licenses" report --ignore "$FIRST_PARTY" \
      --template "$work/notices.tpl" "${packages[@]}" > "$work/modules-$goos"
    # check passes a license file it cannot classify; the report names it Unknown.
    if grep -E '^- .*: Unknown$' "$work/modules-$goos" >&2; then
      echo "go-licenses could not classify the license of the modules above ($archive_set)" >&2
      exit 1
    fi
    cmp -s "$work/modules-${GOOSES[0]}" "$work/modules-$goos" || {
      echo "the modules linked for $archive_set on $goos differ from ${GOOSES[0]}'s:" >&2
      diff -u "$work/modules-${GOOSES[0]}" "$work/modules-$goos" >&2 || true
      exit 1
    }
  done

  # The NOTICE files of this set's linked modules (every GOOS) that ship one at their root.
  for goos in "${GOOSES[@]}"; do
    GOOS=$goos go list -deps -f '{{with .Module}}{{.Path}} {{.Version}} {{.Dir}}{{end}}' "${packages[@]}"
  done | sort -u | while read -r path version dir; do
    [[ -n $path && $path != "$FIRST_PARTY" && $path != "$FIRST_PARTY"/* ]] || continue
    find "$dir" -maxdepth 1 -type f -iname 'notice*' | sort | while read -r notice; do
      printf '\n================================================================================\n'
      printf '%s %s: %s\n\n' "$path" "$version" "$(basename "$notice")"
      cat "$notice"
    done
  done > "$work/module-notices"

  {
    command_list=$(IFS=,; echo "${commands[*]}")
    printf 'Third-party notices for the %s archive: %s\n\n' "$archive_set" "${command_list//,/, }"
    printf 'The binaries statically link the Go modules listed below, whose license texts follow\n'
    printf 'the list, then the NOTICE files of the modules that ship one, and the runtime and\n'
    printf 'standard library of the Go distribution (%s), whose license closes this file.\n\n' "$go_version"
    cat "$work/modules-${GOOSES[0]}"
    cat "$work/module-notices"
    printf '\n================================================================================\n'
    printf 'Go %s\n\n' "$go_version"
    cat "$(go env GOROOT)/LICENSE"
  } > "$output/$archive_set-$NOTICES"
done
