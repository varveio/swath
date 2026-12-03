#!/usr/bin/env bash
# Build, stage and verify the exact public release asset set: one archive per target holding
# swath, swath-replay and swath-s3check with the legal files and the third-party notices, the SPDX
# SBOM and SHA256SUMS. No release-facing
# glob belongs here: the set is named in full, so a stray file can never be published.
# "Signed" in the asset set's names is the Sigstore bundle beside each asset. The Apple signature
# inside a darwin binary is the code signature (codesign-darwin).
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/../.." && pwd)"

# The release targets, GOOS/GOARCH. Windows archives are zip, the others tar.gz.
TARGETS=(linux/amd64 linux/arm64 darwin/amd64 darwin/arm64 windows/amd64 windows/arm64)
COMMANDS=(swath swath-replay swath-s3check)
# The commands with an image (the Dockerfile's targets); swath-s3check ships in the archives only.
IMAGE_COMMANDS=(swath swath-replay)
LEGAL=(LICENSE NOTICE)
# Generated beside the binaries by notices.sh, which fails on a disallowed license.
NOTICES=THIRD_PARTY_NOTICES

usage() {
  echo "usage: $0 build <version> <binary-directory>" >&2
  echo "       $0 stage|image-context <version> <binary-or-asset-directory> <output-directory>" >&2
  echo "       $0 checksums|verify-unsigned|verify-signed|list-signable|list-release <version> <asset-directory>" >&2
  echo "       $0 binaries-digest|codesign-darwin <version> <binary-directory>" >&2
  echo "       $0 --self-test" >&2
  exit 2
}

validate_version() {
  [[ $1 =~ ^(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)(-rc\.[1-9][0-9]*)?$ ]] || {
    echo "invalid release version: $1" >&2
    exit 2
  }
}

# platform TARGET: the OS-ARCH directory and archive suffix of a GOOS/GOARCH target.
platform() { printf '%s-%s' "${1%/*}" "${1#*/}"; }

exe() { [[ ${1%/*} == windows ]] && printf .exe || true; }

archive_name() {
  local version=$1 target=$2
  if [[ ${target%/*} == windows ]]; then
    printf 'swath-%s-%s.zip' "$version" "$(platform "$target")"
  else
    printf 'swath-%s-%s.tar.gz' "$version" "$(platform "$target")"
  fi
}

payload_names() {
  local version=$1 target
  for target in "${TARGETS[@]}"; do
    archive_name "$version" "$target"
    printf '\n'
  done
  printf '%s\n' "swath-${version}.spdx.json"
}

unsigned_names() {
  local version=$1
  payload_names "$version"
  printf '%s\n' SHA256SUMS
}

signed_names() {
  local version=$1 name
  while IFS= read -r name; do
    printf '%s\n' "$name" "${name}.sigstore.json"
  done < <(unsigned_names "$version")
}

assert_exact() {
  local version=$1 directory=$2 set_name=$3 expected actual name
  [[ -d $directory ]] || { echo "release asset directory does not exist: $directory" >&2; exit 1; }

  case "$set_name" in
    payload) expected=$(payload_names "$version" | LC_ALL=C sort) ;;
    unsigned) expected=$(unsigned_names "$version" | LC_ALL=C sort) ;;
    signed) expected=$(signed_names "$version" | LC_ALL=C sort) ;;
    *) usage ;;
  esac
  actual=$(
    shopt -s nullglob dotglob
    entries=("$directory"/*)
    ((${#entries[@]} == 0)) || printf '%s\n' "${entries[@]##*/}"
  )
  actual=$(printf '%s\n' "$actual" | LC_ALL=C sort)
  if [[ $actual != "$expected" ]]; then
    echo "release asset set is not exact ($set_name expected)" >&2
    diff -u <(printf '%s\n' "$expected") <(printf '%s\n' "$actual") >&2 || true
    exit 1
  fi

  while IFS= read -r name; do
    [[ -f "$directory/$name" && ! -L "$directory/$name" && -s "$directory/$name" ]] || {
      echo "release asset is not a non-empty regular file: $name" >&2
      exit 1
    }
  done <<< "$expected"
}

# binary_names: every file of a binary directory, relative to it, in a fixed order.
binary_names() {
  local target cmd
  for target in "${TARGETS[@]}"; do
    for cmd in "${COMMANDS[@]}"; do
      printf '%s/%s%s\n' "$(platform "$target")" "$cmd" "$(exe "$target")"
    done
  done
  printf '%s\n' "$NOTICES"
}

assert_binaries() {
  local binaries=$1 name
  while IFS= read -r name; do
    [[ -f $binaries/$name && ! -L $binaries/$name && -s $binaries/$name ]] || {
      echo "release binary missing, empty or not a regular file: $binaries/$name" >&2
      exit 1
    }
  done < <(binary_names)
}

# binaries_digest: one SHA-256 over the names and digests of a binary directory's files. A job
# publishes it as an output and the next job compares it with what it downloaded, so the bytes
# that are code-signed and packed are the bytes that were built.
binaries_digest() {
  local binaries=$1 names
  assert_binaries "$binaries"
  mapfile -t names < <(binary_names)
  (cd "$binaries" && sha256sum "${names[@]}") | sha256sum | cut -d' ' -f1
}

# codesign_darwin: every darwin command signed with the Developer ID certificate, hardened runtime
# on, and notarized, in place. quill reads the certificate and the App Store Connect key from the
# environment, waits for Apple's answer and fails on a rejection. A bare executable cannot carry
# a stapled ticket: Gatekeeper asks Apple on first run.
codesign_darwin() {
  local binaries=$1 quill=${QUILL:-quill} target cmd name
  for name in QUILL_SIGN_P12 QUILL_SIGN_PASSWORD QUILL_NOTARY_KEY QUILL_NOTARY_KEY_ID QUILL_NOTARY_ISSUER; do
    [[ -n ${!name:-} ]] || { echo "codesign-darwin needs $name" >&2; exit 1; }
  done
  assert_binaries "$binaries"
  for target in "${TARGETS[@]}"; do
    [[ ${target%/*} == darwin ]] || continue
    for cmd in "${COMMANDS[@]}"; do
      echo "signing and notarizing $cmd for $target"
      "$quill" sign-and-notarize "$binaries/$(platform "$target")/$cmd"
    done
  done
  assert_binaries "$binaries"
}

# build: every command for every target through build.sh, stamped with the version (and
# $SWATH_REVISION, or the checkout's HEAD), into BINARIES/OS-ARCH/, and their third-party
# notices into BINARIES/THIRD_PARTY_NOTICES.
build() {
  local version=$1 binaries=$2 target cmd out
  [[ ! -e $binaries ]] || { echo "binary directory already exists: $binaries" >&2; exit 1; }
  mkdir -p "$binaries"
  binaries=$(cd "$binaries" && pwd)
  for target in "${TARGETS[@]}"; do
    for cmd in "${COMMANDS[@]}"; do
      out="$binaries/$(platform "$target")/$cmd$(exe "$target")"
      echo "building $cmd for $target"
      GOOS=${target%/*} GOARCH=${target#*/} SWATH_VERSION=$version \
        "$REPO_ROOT/build.sh" -o "$out" "./cmd/$cmd"
    done
  done
  "$REPO_ROOT/notices.sh" "$binaries/$NOTICES"
}

# stage: one archive per target, a top-level swath-VERSION-OS-ARCH/ directory holding the
# commands, the legal files and the notices, owned by root and with the commands executable.
stage() {
  local version=$1 binaries=$2 directory=$3 root=${SWATH_RELEASE_ROOT:-$REPO_ROOT}
  local target cmd file name tree work
  [[ ! -e $directory ]] || { echo "release asset directory already exists: $directory" >&2; exit 1; }
  assert_binaries "$binaries"
  for file in "${LEGAL[@]}"; do
    [[ -f $root/$file && -s $root/$file ]] || { echo "legal file missing or empty: $root/$file" >&2; exit 1; }
  done
  mkdir -p "$directory"
  directory=$(cd "$directory" && pwd)
  work=$(mktemp -d)
  for target in "${TARGETS[@]}"; do
    name="swath-${version}-$(platform "$target")"
    tree="$work/$name"
    mkdir -m 0755 "$tree"
    for cmd in "${COMMANDS[@]}"; do
      install -m 0755 "$binaries/$(platform "$target")/$cmd$(exe "$target")" "$tree/"
    done
    for file in "${LEGAL[@]}"; do
      install -m 0644 "$root/$file" "$tree/"
    done
    install -m 0644 "$binaries/$NOTICES" "$tree/"
    if [[ ${target%/*} == windows ]]; then
      (cd "$work" && python3 -m zipfile -c "$directory/$(archive_name "$version" "$target")" "$name")
    else
      tar -C "$work" --sort=name --owner=0 --group=0 --numeric-owner \
        -czf "$directory/$(archive_name "$version" "$target")" "$name"
    fi
  done
  rm -rf -- "$work"
}

# image-context: the linux commands of the images out of the staged archives, as the Dockerfile's
# build stage would have written them (out/linux-ARCH/, and the notices at out/), for
# `build-contexts: build=DIRECTORY`.
image_context() {
  local version=$1 assets=$2 context=$3 target name
  [[ ! -e $context ]] || { echo "image context already exists: $context" >&2; exit 1; }
  for target in "${TARGETS[@]}"; do
    [[ ${target%/*} == linux ]] || continue
    name="swath-${version}-$(platform "$target")"
    mkdir -p "$context/out/$(platform "$target")"
    tar -xzf "$assets/$(archive_name "$version" "$target")" -C "$context/out/$(platform "$target")" \
      --strip-components=1 "${IMAGE_COMMANDS[@]/#/$name/}"
  done
  tar -xzf "$assets/$(archive_name "$version" linux/amd64)" -C "$context/out" --strip-components=1 \
    "swath-${version}-$(platform linux/amd64)/$NOTICES"
}

# A stand-in for quill that appends a mark to the file it is given, so the test can tell which
# binaries were signed, and fails on the file named in $FAKE_QUILL_REJECT.
self_test_codesign() {
  local scratch=$1 version=$2 before after target cmd file marked
  local -a credentials=(QUILL_SIGN_P12=p12 QUILL_SIGN_PASSWORD=password QUILL_NOTARY_KEY=key
    QUILL_NOTARY_KEY_ID=id QUILL_NOTARY_ISSUER=issuer)
  cat > "$scratch/fake-quill" <<'FAKE'
#!/usr/bin/env bash
set -euo pipefail
[[ $1 == sign-and-notarize && $# -eq 2 ]] || { echo "unexpected quill arguments: $*" >&2; exit 2; }
[[ $2 != "${FAKE_QUILL_REJECT:-}" ]] || { echo "notarization rejected: $2" >&2; exit 1; }
printf ' code-signed' >> "$2"
FAKE
  chmod +x "$scratch/fake-quill"

  before=$("$0" binaries-digest "$version" "$scratch/bin")
  [[ $before == "$("$0" binaries-digest "$version" "$scratch/bin")" ]] || {
    echo "self-test failed: the binaries digest is not stable" >&2
    exit 1
  }
  if env QUILL="$scratch/fake-quill" "${credentials[@]:1}" "$0" codesign-darwin "$version" "$scratch/bin" >/dev/null 2>&1; then
    echo "self-test failed: darwin binaries were code-signed without a certificate" >&2
    exit 1
  fi
  [[ $before == "$("$0" binaries-digest "$version" "$scratch/bin")" ]] || {
    echo "self-test failed: a refused code-signing changed a binary" >&2
    exit 1
  }
  cp -R "$scratch/bin" "$scratch/bin-rejected"
  if env QUILL="$scratch/fake-quill" FAKE_QUILL_REJECT="$scratch/bin-rejected/darwin-arm64/swath-s3check" \
    "${credentials[@]}" "$0" codesign-darwin "$version" "$scratch/bin-rejected" >/dev/null 2>&1; then
    echo "self-test failed: a rejected notarization did not fail codesign-darwin" >&2
    exit 1
  fi
  rm -rf -- "$scratch/bin-rejected"

  env QUILL="$scratch/fake-quill" "${credentials[@]}" "$0" codesign-darwin "$version" "$scratch/bin" >/dev/null
  for target in "${TARGETS[@]}"; do
    for cmd in "${COMMANDS[@]}"; do
      file="$scratch/bin/$(platform "$target")/$cmd$(exe "$target")"
      marked=no
      [[ $(<"$file") != *' code-signed' ]] || marked=yes
      if [[ ${target%/*} == darwin && $marked == no ]]; then
        echo "self-test failed: $cmd for $target was not code-signed" >&2
        exit 1
      fi
      if [[ ${target%/*} != darwin && $marked == yes ]]; then
        echo "self-test failed: $cmd for $target was code-signed" >&2
        exit 1
      fi
    done
  done
  after=$("$0" binaries-digest "$version" "$scratch/bin")
  [[ $after != "$before" ]] || {
    echo "self-test failed: the binaries digest did not change with the darwin binaries" >&2
    exit 1
  }
}

self_test() {
  local scratch version=1.2.3 assets target cmd name listing
  scratch=$(mktemp -d)
  SELF_TEST_SCRATCH=$scratch
  trap 'rm -rf -- "${SELF_TEST_SCRATCH:?}"' EXIT
  assets=$scratch/assets
  for target in "${TARGETS[@]}"; do
    mkdir -p "$scratch/bin/$(platform "$target")"
    for cmd in "${COMMANDS[@]}"; do
      printf '%s %s' "$cmd" "$target" > "$scratch/bin/$(platform "$target")/$cmd$(exe "$target")"
    done
  done
  for name in "${LEGAL[@]}"; do printf '%s' "$name" > "$scratch/$name"; done

  if SWATH_RELEASE_ROOT=$scratch "$0" stage "$version" "$scratch/bin" "$assets" >/dev/null 2>&1; then
    echo "self-test failed: release assets were staged without third-party notices" >&2
    exit 1
  fi
  printf notices > "$scratch/bin/$NOTICES"

  mv "$scratch/bin/linux-arm64/swath" "$scratch/swath.moved"
  if SWATH_RELEASE_ROOT=$scratch "$0" stage "$version" "$scratch/bin" "$assets" >/dev/null 2>&1; then
    echo "self-test failed: a missing binary was staged" >&2
    exit 1
  fi
  mv "$scratch/swath.moved" "$scratch/bin/linux-arm64/swath"

  self_test_codesign "$scratch" "$version"

  SWATH_RELEASE_ROOT=$scratch "$0" stage "$version" "$scratch/bin" "$assets"
  printf sbom > "$assets/swath-${version}.spdx.json"
  "$0" checksums "$version" "$assets"
  "$0" verify-unsigned "$version" "$assets"

  # The archives hold the commands, legal files and notices under one directory, executable. Each
  # archive is listed once and the listing read whole: `grep -q` on the lister's pipe could exit
  # first and fail the lister, and so the check, with SIGPIPE.
  listing=$(tar -tvzf "$assets/swath-${version}-linux-amd64.tar.gz")
  for cmd in swath swath-replay swath-s3check; do
    grep -q "^-rwxr-xr-x 0/0 .* swath-${version}-linux-amd64/$cmd$" <<< "$listing" || {
      echo "self-test failed: the linux archive lacks an executable $cmd" >&2
      exit 1
    }
  done
  listing=$(tar -tzf "$assets/swath-${version}-darwin-arm64.tar.gz")
  grep -qx "swath-${version}-darwin-arm64/$NOTICES" <<< "$listing" || {
    echo "self-test failed: the darwin archive lacks $NOTICES" >&2
    exit 1
  }
  for arch in amd64 arm64; do
    listing=$(python3 -m zipfile -l "$assets/swath-${version}-windows-$arch.zip")
    for name in swath.exe swath-replay.exe swath-s3check.exe "$NOTICES"; do
      grep -q "^swath-${version}-windows-$arch/$name " <<< "$listing" || {
        echo "self-test failed: the windows-$arch archive lacks $name" >&2
        exit 1
      }
    done
  done

  # The image context carries the archived bytes of the images' commands, and no other command.
  "$0" image-context "$version" "$assets" "$scratch/context"
  for target in linux/amd64 linux/arm64; do
    [[ ! -e $scratch/context/out/$(platform "$target")/swath-s3check ]] || {
      echo "self-test failed: the image context's $target holds swath-s3check" >&2
      exit 1
    }
    for cmd in "${IMAGE_COMMANDS[@]}"; do
      cmp -s "$scratch/bin/$(platform "$target")/$cmd" "$scratch/context/out/$(platform "$target")/$cmd" || {
        echo "self-test failed: the image context's $target $cmd is not the archived one" >&2
        exit 1
      }
    done
  done
  cmp -s "$scratch/bin/$NOTICES" "$scratch/context/out/$NOTICES" || {
    echo "self-test failed: the image context lacks the archived $NOTICES" >&2
    exit 1
  }

  while IFS= read -r name; do
    printf bundle > "${name}.sigstore.json"
  done < <("$0" list-signable "$version" "$assets")
  "$0" verify-signed "$version" "$assets"
  printf unwanted > "$assets/swath-${version}-linux-386.tar.gz"
  if "$0" verify-signed "$version" "$assets" >/dev/null 2>&1; then
    echo "self-test failed: an unexpected asset was accepted" >&2
    exit 1
  fi
  echo "release asset self-test passed"
}

[[ $# -gt 0 ]] || usage
if [[ $1 == --self-test ]]; then
  [[ $# -eq 1 ]] || usage
  self_test
  exit
fi
command=${1:-}
case "$command" in
  stage|image-context) [[ $# -eq 4 ]] || usage ;;
  *) [[ $# -eq 3 ]] || usage ;;
esac
version=$2 directory=$3
validate_version "$version"

case "$command" in
  build)
    build "$version" "$directory"
    ;;
  binaries-digest)
    binaries_digest "$directory"
    ;;
  codesign-darwin)
    codesign_darwin "$directory"
    ;;
  stage)
    stage "$version" "$directory" "$4"
    ;;
  image-context)
    assert_exact "$version" "$directory" unsigned
    image_context "$version" "$directory" "$4"
    ;;
  checksums)
    assert_exact "$version" "$directory" payload
    payload=$(payload_names "$version")
    mapfile -t names <<< "$payload"
    (cd "$directory" && sha256sum "${names[@]}" > SHA256SUMS)
    assert_exact "$version" "$directory" unsigned
    ;;
  verify-unsigned)
    assert_exact "$version" "$directory" unsigned
    (cd "$directory" && sha256sum --check --status SHA256SUMS) || {
      echo "release asset checksum verification failed" >&2
      exit 1
    }
    ;;
  verify-signed)
    assert_exact "$version" "$directory" signed
    (cd "$directory" && sha256sum --check --status SHA256SUMS) || {
      echo "release asset checksum verification failed" >&2
      exit 1
    }
    ;;
  list-signable)
    assert_exact "$version" "$directory" unsigned
    while IFS= read -r name; do printf '%s/%s\n' "$directory" "$name"; done < <(unsigned_names "$version")
    ;;
  list-release)
    assert_exact "$version" "$directory" signed
    while IFS= read -r name; do printf '%s/%s\n' "$directory" "$name"; done < <(signed_names "$version")
    ;;
  *) usage ;;
esac
