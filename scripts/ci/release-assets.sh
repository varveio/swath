#!/usr/bin/env bash
# Build, stage and verify the exact public release asset set: swath and swath-tools archives
# per target, with their legal files and third-party notices, the SPDX SBOM and SHA256SUMS.
# Requires Bash 4+ (mapfile and the shared layout's associative arrays), Python 3 and GNU tar.
# No release-facing glob belongs here: the set is named in full, so a stray file can never be published.
# "Signed" in the asset set's names is the Sigstore bundle beside each asset. The Apple signature
# inside a darwin binary and the Authenticode signature inside a windows one are the code
# signatures (codesign-darwin, codesign-windows).
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/../.." && pwd)"

# The release targets, GOOS/GOARCH. Windows archives are zip, the others tar.gz.
TARGETS=(linux/amd64 linux/arm64 darwin/amd64 darwin/arm64 windows/amd64 windows/arm64)
# shellcheck source=scripts/ci/release-layout.sh
source "$SCRIPT_DIR/release-layout.sh"
# The commands with an image (the Dockerfile's targets); swath-s3check ships in the archives only.
IMAGE_COMMANDS=(swath swath-replay)
LEGAL=(LICENSE NOTICE)
# The subject of the certificate that signs the windows binaries, in any order of its parts.
WINDOWS_SIGNER="CN=Varve Systems Ltd, O=Varve Systems Ltd, L=Tel Aviv, C=IL"
# Microsoft's timestamping authority for Artifact Signing. Artifact Signing's certificates live
# three days, so a signature without a timestamp would stop validating when its certificate expires.
WINDOWS_TSA=http://timestamp.acs.microsoft.com/

usage() {
  echo "usage: $0 build <version> <binary-directory>" >&2
  echo "       $0 stage|image-context <version> <binary-or-asset-directory> <output-directory>" >&2
  echo "       $0 checksums|verify-unsigned|verify-signed|list-signable|list-release <version> <asset-directory>" >&2
  echo "       $0 list-archives <version>" >&2
  echo "       $0 binaries-digest|codesign-darwin|codesign-windows <version> <binary-directory>" >&2
  echo "       $0 --self-test" >&2
  exit 2
}

validate_version() {
  [[ $1 =~ ^(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)(-rc\.[1-9][0-9]*)?$ ]] || {
    echo "invalid release version: $1" >&2
    exit 2
  }
}

# platform TARGET: the OS-ARCH binary directory name of a GOOS/GOARCH target.
platform() { printf '%s-%s' "${1%/*}" "${1#*/}"; }

# archive_platform TARGET: the OS_ARCH archive suffix of a GOOS/GOARCH target, matching varve.
archive_platform() { printf '%s_%s' "${1%/*}" "${1#*/}"; }

exe() { [[ ${1%/*} == windows ]] && printf .exe || true; }

archive_name() {
  local _version=$1 target=$2 archive_set=$3
  if [[ ${target%/*} == windows ]]; then
    printf '%s_%s.zip' "$archive_set" "$(archive_platform "$target")"
  else
    printf '%s_%s.tar.gz' "$archive_set" "$(archive_platform "$target")"
  fi
}

archive_names() {
  local version=$1 target archive_set
  for target in "${TARGETS[@]}"; do
    for archive_set in "${ARCHIVE_SETS[@]}"; do
      archive_name "$version" "$target" "$archive_set"
      printf '\n'
    done
  done
}

payload_names() {
  local version=$1
  archive_names "$version"
  printf '%s\n' "swath.spdx.json"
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
  local target cmd archive_set
  for target in "${TARGETS[@]}"; do
    for cmd in "${COMMANDS[@]}"; do
      printf '%s/%s%s\n' "$(platform "$target")" "$cmd" "$(exe "$target")"
    done
  done
  for archive_set in "${ARCHIVE_SETS[@]}"; do
    printf '%s-%s\n' "$archive_set" "$NOTICES"
  done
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
# environment, waits for Apple's answer and fails on a rejection. The commands go to Apple at the
# same time, since each waits minutes for its answer; all are waited for, their output is printed
# in order, and one failure fails the lot. A bare executable cannot carry a stapled ticket:
# Gatekeeper asks Apple on first run.
codesign_darwin() {
  local binaries=$1 quill=${QUILL:-quill} target cmd name logs failed=0
  local -a pids=() labels=()
  for name in QUILL_SIGN_P12 QUILL_SIGN_PASSWORD QUILL_NOTARY_KEY QUILL_NOTARY_KEY_ID QUILL_NOTARY_ISSUER; do
    [[ -n ${!name:-} ]] || { echo "codesign-darwin needs $name" >&2; exit 1; }
  done
  assert_binaries "$binaries"
  logs=$(mktemp -d)
  for target in "${TARGETS[@]}"; do
    [[ ${target%/*} == darwin ]] || continue
    for cmd in "${COMMANDS[@]}"; do
      "$quill" sign-and-notarize "$binaries/$(platform "$target")/$cmd" > "$logs/${#pids[@]}" 2>&1 &
      pids+=($!)
      labels+=("$cmd for $target")
    done
  done
  for name in "${!pids[@]}"; do
    if wait "${pids[$name]}"; then
      echo "signed and notarized ${labels[$name]}"
    else
      echo "signing or notarizing ${labels[$name]} failed" >&2
      failed=1
    fi
    cat "$logs/$name"
  done
  rm -rf -- "$logs"
  [[ $failed -eq 0 ]] || exit 1
  assert_binaries "$binaries"
}

# subject_parts SUBJECT: the parts of a certificate subject, one per line in a fixed order.
subject_parts() { printf '%s\n' "${1//, /$'\n'}" | LC_ALL=C sort; }

# verify_authenticode JSIGN FILE COPY: FILE carries an Authenticode signature by WINDOWS_SIGNER with
# an RFC 3161 timestamp. jsign writes the signature it extracts beside the file it reads, so it
# reads COPY, a path outside the binary directory. Checks the certificates the signature carries,
# not a Windows trust store's verdict.
verify_authenticode() {
  local jsign=$1 file=$2 copy=$3 certificates structure line expected signer=no
  cp -- "$file" "$copy" || return 1
  "$jsign" extract --format PEM "$copy" > /dev/null || { echo "no Authenticode signature in $file" >&2; return 1; }
  certificates=$(openssl pkcs7 -in "$copy.sig.pem" -print_certs -noout) || return 1
  structure=$(openssl asn1parse -in "$copy.sig.pem") || return 1
  expected=$(subject_parts "$WINDOWS_SIGNER")
  while IFS= read -r line; do
    [[ $line == subject=* ]] || continue
    line=${line#subject=}
    [[ $(subject_parts "${line// = /=}") != "$expected" ]] || signer=yes
  done <<< "$certificates"
  [[ $signer == yes ]] || { echo "the signature of $file names no certificate for $WINDOWS_SIGNER" >&2; return 1; }
  [[ $structure == *:id-smime-ct-TSTInfo* ]] || { echo "the signature of $file has no RFC 3161 timestamp" >&2; return 1; }
}

# codesign_windows: every windows command signed in place with the certificate of Varve's Azure
# Artifact Signing profile, in one jsign run, and timestamped. jsign reads the access token from
# the environment variable --storepass names, so the token is on no command line. Each signature is
# read back and checked (verify_authenticode), and the binary directory holds the same files after.
codesign_windows() {
  local binaries=$1 jsign=${JSIGN:-jsign} name endpoint listing work target cmd i
  local -a files=()
  for name in AZURE_SIGNING_TOKEN AZURE_SIGNING_ENDPOINT AZURE_SIGNING_ACCOUNT AZURE_SIGNING_PROFILE; do
    [[ -n ${!name:-} ]] || { echo "codesign-windows needs $name" >&2; exit 1; }
  done
  # jsign takes the endpoint's host.
  endpoint=${AZURE_SIGNING_ENDPOINT#https://}
  endpoint=${endpoint%/}
  [[ $endpoint =~ ^[A-Za-z0-9.-]+$ ]] || { echo "AZURE_SIGNING_ENDPOINT is not https://HOST/" >&2; exit 1; }
  assert_binaries "$binaries"
  listing=$(cd "$binaries" && find . | LC_ALL=C sort)
  for target in "${TARGETS[@]}"; do
    [[ ${target%/*} == windows ]] || continue
    for cmd in "${COMMANDS[@]}"; do
      files+=("$binaries/$(platform "$target")/$cmd$(exe "$target")")
    done
  done
  "$jsign" sign --storetype TRUSTEDSIGNING --keystore "$endpoint" --storepass env:AZURE_SIGNING_TOKEN \
    --alias "$AZURE_SIGNING_ACCOUNT/$AZURE_SIGNING_PROFILE" --alg SHA-256 \
    --tsaurl "$WINDOWS_TSA" --tsmode RFC3161 "${files[@]}"
  work=$(mktemp -d)
  for i in "${!files[@]}"; do
    verify_authenticode "$jsign" "${files[$i]}" "$work/$i.exe" || { rm -rf -- "$work"; exit 1; }
    echo "signed ${files[$i]#"$binaries"/} for $WINDOWS_SIGNER, timestamped"
  done
  rm -rf -- "$work"
  [[ $(cd "$binaries" && find . | LC_ALL=C sort) == "$listing" ]] || {
    echo "codesign-windows changed the files of $binaries" >&2
    exit 1
  }
  assert_binaries "$binaries"
}

# build: every command for every target through build.sh, stamped with the version (and
# $SWATH_REVISION, or the checkout's HEAD), into BINARIES/OS-ARCH/, and their third-party
# notices into BINARIES/SET-THIRD_PARTY_NOTICES.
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
  "$REPO_ROOT/notices.sh" "$binaries"
}

# stage: each archive is flat (matching varve), holding its commands, legal files and notices
# directly at the archive root, owned by root and with the commands executable.
stage() {
  local version=$1 binaries=$2 directory=$3 root=${SWATH_RELEASE_ROOT:-$REPO_ROOT}
  local target cmd file name tree work archive_set
  local -a commands members
  [[ ! -e $directory ]] || { echo "release asset directory already exists: $directory" >&2; exit 1; }
  assert_binaries "$binaries"
  for file in "${LEGAL[@]}"; do
    [[ -f $root/$file && -s $root/$file ]] || { echo "legal file missing or empty: $root/$file" >&2; exit 1; }
  done
  mkdir -p "$directory"
  directory=$(cd "$directory" && pwd)
  work=$(mktemp -d)
  for target in "${TARGETS[@]}"; do
    for archive_set in "${ARCHIVE_SETS[@]}"; do
      name="${archive_set}_$(archive_platform "$target")"
      tree="$work/$name"
      mkdir -m 0755 "$tree"
      members=()
      read -r -a commands <<< "${ARCHIVE_COMMANDS[$archive_set]}"
      for cmd in "${commands[@]}"; do
        install -m 0755 "$binaries/$(platform "$target")/$cmd$(exe "$target")" "$tree/"
        members+=("$cmd$(exe "$target")")
      done
      for file in "${LEGAL[@]}"; do
        install -m 0644 "$root/$file" "$tree/"
        members+=("$file")
      done
      install -m 0644 "$binaries/$archive_set-$NOTICES" "$tree/$NOTICES"
      members+=("$NOTICES")
      mapfile -t members < <(printf '%s\n' "${members[@]}" | LC_ALL=C sort)
      if [[ ${target%/*} == windows ]]; then
        (cd "$tree" && python3 -m zipfile -c "$directory/$(archive_name "$version" "$target" "$archive_set")" "${members[@]}")
      else
        tar -C "$tree" --sort=name --owner=0 --group=0 --numeric-owner \
          -czf "$directory/$(archive_name "$version" "$target" "$archive_set")" "${members[@]}"
      fi
    done
  done
  rm -rf -- "$work"
}

# image-context: the images' linux commands and each archive set's notices, in the
# Dockerfile's build-stage layout, for `build-contexts: build=DIRECTORY`.
image_context() {
  local version=$1 assets=$2 context=$3 target archive_set cmd
  local -a commands
  [[ ! -e $context ]] || { echo "image context already exists: $context" >&2; exit 1; }
  for target in "${TARGETS[@]}"; do
    [[ ${target%/*} == linux ]] || continue
    mkdir -p "$context/out/$(platform "$target")"
    for archive_set in "${ARCHIVE_SETS[@]}"; do
      read -r -a commands <<< "${ARCHIVE_COMMANDS[$archive_set]}"
      for cmd in "${commands[@]}"; do
        [[ " ${IMAGE_COMMANDS[*]} " == *" $cmd "* ]] || continue
        tar -xzf "$assets/$(archive_name "$version" "$target" "$archive_set")" \
          -C "$context/out/$(platform "$target")" "$cmd"
      done
    done
  done
  for archive_set in "${ARCHIVE_SETS[@]}"; do
    tar -xOzf "$assets/$(archive_name "$version" linux/amd64 "$archive_set")" \
      "$NOTICES" > "$context/out/$archive_set-$NOTICES"
  done
}

# A stand-in for quill that appends a mark to the file it is given, so the test can tell which
# binaries were signed, and fails on the file named in $FAKE_QUILL_REJECT. With $FAKE_QUILL_BARRIER
# (a directory and a count) it marks nothing until that many of it are running at once, and fails
# if they never are: run one after another, the first would wait for the rest forever.
self_test_codesign() {
  local scratch=$1 version=$2 before after target cmd file marked
  local -a credentials=(QUILL_SIGN_P12=p12 QUILL_SIGN_PASSWORD=password QUILL_NOTARY_KEY=key
    QUILL_NOTARY_KEY_ID=id QUILL_NOTARY_ISSUER=issuer)
  cat > "$scratch/fake-quill" <<'FAKE'
#!/usr/bin/env bash
set -euo pipefail
[[ $1 == sign-and-notarize && $# -eq 2 ]] || { echo "unexpected quill arguments: $*" >&2; exit 2; }
[[ $2 != "${FAKE_QUILL_REJECT:-}" ]] || { echo "notarization rejected: $2" >&2; exit 1; }
if [[ -n ${FAKE_QUILL_BARRIER:-} ]]; then
  read -r barrier want <<< "$FAKE_QUILL_BARRIER"
  : > "$barrier/$$"
  for _ in $(seq 100); do
    running=("$barrier"/*)
    [[ ${#running[@]} -lt $want ]] || break
    sleep 0.1
  done
  [[ ${#running[@]} -ge $want ]] || { echo "only ${#running[@]} of $want running at once" >&2; exit 3; }
fi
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
  # The rejected command fails the lot, and the others were still waited for and signed.
  [[ $(<"$scratch/bin-rejected/darwin-arm64/swath") == *' code-signed' ]] || {
    echo "self-test failed: a rejection stopped the other notarizations from finishing" >&2
    exit 1
  }
  rm -rf -- "$scratch/bin-rejected"

  mkdir "$scratch/barrier"
  env QUILL="$scratch/fake-quill" FAKE_QUILL_BARRIER="$scratch/barrier 6" "${credentials[@]}" \
    "$0" codesign-darwin "$version" "$scratch/bin" >/dev/null || {
    echo "self-test failed: the darwin commands were not notarized at the same time" >&2
    exit 1
  }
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

# fake_signature SCRATCH CERTIFICATE NAME [OPTION...]: SCRATCH/NAME.pem, a PKCS #7 signature over
# nothing by SCRATCH/CERTIFICATE.crt, with openssl cms's OPTIONs.
fake_signature() {
  local scratch=$1 certificate=$2 name=$3
  openssl cms -sign -nodetach -binary -signer "$scratch/$certificate.crt" -inkey "$scratch/$certificate.key" \
    "${@:4}" -in /dev/null -outform DER | openssl pkcs7 -inform DER -outform PEM -out "$scratch/$name.pem"
}

# A stand-in for jsign that notes each run in $FAKE_JSIGN_CALLS. `sign` checks its arguments and
# the token in the environment, then appends a mark to each file it is given; it signs nothing when
# one of them is $FAKE_JSIGN_REJECT. `extract` puts $FAKE_JSIGN_SIGNATURE beside a marked file and
# fails on an unmarked one, as jsign does on a file with no signature. The signatures are CMS ones
# openssl makes: the right subject or another, with or without a timestamp token's content type.
self_test_codesign_windows() {
  local scratch=$1 version=$2 before after target cmd file marked name label signature rejected
  local -a credentials=(AZURE_SIGNING_TOKEN=token AZURE_SIGNING_ENDPOINT=https://signing.example/
    AZURE_SIGNING_ACCOUNT=account AZURE_SIGNING_PROFILE=profile)
  cat > "$scratch/fake-jsign" <<'FAKE'
#!/usr/bin/env bash
set -euo pipefail
echo "$1" >> "${FAKE_JSIGN_CALLS:-/dev/null}"
case $1 in
  sign)
    want=(sign --storetype TRUSTEDSIGNING --keystore signing.example --storepass env:AZURE_SIGNING_TOKEN
      --alias account/profile --alg SHA-256 --tsaurl http://timestamp.acs.microsoft.com/ --tsmode RFC3161)
    [[ "${*:1:${#want[@]}}" == "${want[*]}" ]] || { echo "unexpected jsign arguments: $*" >&2; exit 2; }
    [[ ${AZURE_SIGNING_TOKEN:-} == token ]] || { echo "no token in AZURE_SIGNING_TOKEN" >&2; exit 2; }
    shift ${#want[@]}
    for file; do [[ $file != "${FAKE_JSIGN_REJECT:-}" ]] || { echo "signing refused: $file" >&2; exit 1; }; done
    for file; do printf ' authenticode' >> "$file"; done
    ;;
  extract)
    [[ $# -eq 4 && $2 == --format && $3 == PEM ]] || { echo "unexpected jsign arguments: $*" >&2; exit 2; }
    [[ $(<"$4") == *' authenticode' ]] || { echo "jsign: No signature found in $4" >&2; exit 1; }
    cp "$FAKE_JSIGN_SIGNATURE" "$4.sig.pem"
    ;;
  *) echo "unexpected jsign command: $1" >&2; exit 2 ;;
esac
FAKE
  chmod +x "$scratch/fake-jsign"
  # A real certificate's subject is in this order, the reverse of WINDOWS_SIGNER's.
  for name in "signer:/C=IL/L=Tel Aviv/O=Varve Systems Ltd/CN=Varve Systems Ltd" "other:/C=IL/O=Varve Systems Ltd/CN=Someone Else"; do
    openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:P-256 -nodes -days 1 -subj "${name#*:}" \
      -keyout "$scratch/${name%%:*}.key" -out "$scratch/${name%%:*}.crt" 2>/dev/null
  done
  fake_signature "$scratch" signer timestamped -econtent_type id-smime-ct-TSTInfo
  fake_signature "$scratch" signer untimestamped
  fake_signature "$scratch" other other-signer -econtent_type id-smime-ct-TSTInfo

  before=$("$0" binaries-digest "$version" "$scratch/bin")
  for name in "${!credentials[@]}"; do
    # -u: an inherited value of the omitted credential would otherwise stand in for it.
    if env -u "${credentials[$name]%%=*}" JSIGN="$scratch/fake-jsign" FAKE_JSIGN_SIGNATURE="$scratch/timestamped.pem" \
      FAKE_JSIGN_CALLS="$scratch/jsign-calls" "${credentials[@]:0:name}" "${credentials[@]:name+1}" \
      "$0" codesign-windows "$version" "$scratch/bin" >/dev/null 2>&1; then
      echo "self-test failed: windows binaries were code-signed without ${credentials[$name]%%=*}" >&2
      exit 1
    fi
  done
  [[ ! -e $scratch/jsign-calls ]] || {
    echo "self-test failed: codesign-windows ran jsign without its credentials" >&2
    exit 1
  }
  [[ $before == "$("$0" binaries-digest "$version" "$scratch/bin")" ]] || {
    echo "self-test failed: a refused windows code-signing changed a binary" >&2
    exit 1
  }
  # A refused signing, a signature by another subject and one with no timestamp each fail it.
  for name in "a refused signing:timestamped:windows-amd64/swath-replay.exe" \
    "another signer:other-signer:" "no timestamp:untimestamped:"; do
    IFS=: read -r label signature rejected <<< "$name"
    cp -R "$scratch/bin" "$scratch/bin-failed"
    if env JSIGN="$scratch/fake-jsign" FAKE_JSIGN_SIGNATURE="$scratch/$signature.pem" \
      FAKE_JSIGN_REJECT="${rejected:+$scratch/bin-failed/$rejected}" \
      "${credentials[@]}" "$0" codesign-windows "$version" "$scratch/bin-failed" >/dev/null 2>&1; then
      echo "self-test failed: codesign-windows passed with $label" >&2
      exit 1
    fi
    rm -rf -- "$scratch/bin-failed"
  done

  find "$scratch/bin" | LC_ALL=C sort > "$scratch/bin-files"
  env JSIGN="$scratch/fake-jsign" FAKE_JSIGN_SIGNATURE="$scratch/timestamped.pem" "${credentials[@]}" \
    "$0" codesign-windows "$version" "$scratch/bin" >/dev/null || {
    echo "self-test failed: codesign-windows failed" >&2
    exit 1
  }
  [[ $(find "$scratch/bin" | LC_ALL=C sort) == "$(<"$scratch/bin-files")" ]] || {
    echo "self-test failed: codesign-windows added or removed a file of the binary directory" >&2
    exit 1
  }
  for target in "${TARGETS[@]}"; do
    for cmd in "${COMMANDS[@]}"; do
      file="$scratch/bin/$(platform "$target")/$cmd$(exe "$target")"
      marked=no
      [[ $(<"$file") != *' authenticode' ]] || marked=yes
      if [[ ${target%/*} == windows && $marked == no ]]; then
        echo "self-test failed: $cmd for $target was not Authenticode-signed" >&2
        exit 1
      fi
      if [[ ${target%/*} != windows && $marked == yes ]]; then
        echo "self-test failed: $cmd for $target was Authenticode-signed" >&2
        exit 1
      fi
    done
  done
  after=$("$0" binaries-digest "$version" "$scratch/bin")
  [[ $after != "$before" ]] || {
    echo "self-test failed: the binaries digest did not change with the windows binaries" >&2
    exit 1
  }
}

self_test() {
  local scratch version=1.2.3 assets target cmd name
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
  for name in "${ARCHIVE_SETS[@]}"; do
    printf '%s notices' "$name" > "$scratch/bin/$name-$NOTICES"
  done
  for name in "${ARCHIVE_SETS[@]}"; do
    mv "$scratch/bin/$name-$NOTICES" "$scratch/notices.moved"
    if SWATH_RELEASE_ROOT=$scratch "$0" stage "$version" "$scratch/bin" "$assets" >/dev/null 2>&1; then
      echo "self-test failed: release assets were staged without $name notices" >&2
      exit 1
    fi
    mv "$scratch/notices.moved" "$scratch/bin/$name-$NOTICES"
  done

  mv "$scratch/bin/linux-arm64/swath" "$scratch/swath.moved"
  if SWATH_RELEASE_ROOT=$scratch "$0" stage "$version" "$scratch/bin" "$assets" >/dev/null 2>&1; then
    echo "self-test failed: a missing binary was staged" >&2
    exit 1
  fi
  mv "$scratch/swath.moved" "$scratch/bin/linux-arm64/swath"

  self_test_codesign "$scratch" "$version"
  self_test_codesign_windows "$scratch" "$version"

  SWATH_RELEASE_ROOT=$scratch "$0" stage "$version" "$scratch/bin" "$assets"
  printf sbom > "$assets/swath.spdx.json"
  "$0" checksums "$version" "$assets"
  "$0" verify-unsigned "$version" "$assets"

  # Check every archive's exact payload independently of the production command table,
  # including versionless filenames, flat layout, executable modes on Unix and Windows
  # and the set-specific notices.
  python3 - "$assets" "$version" "$0" "${TARGETS[@]}" <<'PYTEST'
import pathlib
import subprocess
import tarfile
import zipfile
import sys

assets, version = pathlib.Path(sys.argv[1]), sys.argv[2]
sets = {"swath": ["swath"], "swath-tools": ["swath-s3check", "swath-replay"]}
expected_archives = {
    f"{name}_{target.replace('/', '_')}{'.zip' if target.startswith('windows/') else '.tar.gz'}"
    for target in sys.argv[4:] for name in sets
}
listed_archives = subprocess.check_output([sys.argv[3], "list-archives", version], text=True).splitlines()
assert set(listed_archives) == expected_archives and len(listed_archives) == len(expected_archives), "list-archives: missing, duplicate or unexpected archive"
archives = [path for path in assets.iterdir() if path.name.endswith((".tar.gz", ".zip"))]
assert {path.name for path in archives} == expected_archives, "missing or unexpected archive"
for path in sorted(archives):
    suffix = ".zip" if path.suffix == ".zip" else ".tar.gz"
    stem = path.name.removesuffix(suffix)
    archive_set = next(name for name in sets if stem.startswith(name + "_"))
    commands = [cmd + (".exe" if suffix == ".zip" else "") for cmd in sets[archive_set]]
    expected = set(commands + ["LICENSE", "NOTICE", "THIRD_PARTY_NOTICES"])
    if suffix == ".zip":
        with zipfile.ZipFile(path) as archive:
            entries = archive.infolist()
            actual = [entry.filename for entry in entries]
            modes = {entry.filename: entry.external_attr >> 16 for entry in entries}
            notices = archive.read("THIRD_PARTY_NOTICES")
    else:
        with tarfile.open(path) as archive:
            entries = archive.getmembers()
            actual = [entry.name + ("/" if entry.isdir() else "") for entry in entries]
            modes = {entry.name: entry.mode for entry in entries}
            assert all(entry.uid == entry.gid == 0 for entry in entries), path
            assert all(entry.isfile() for entry in entries), path
            notices = archive.extractfile("THIRD_PARTY_NOTICES").read()
    assert set(actual) == expected and len(actual) == len(expected), f"{path.name}: unexpected payload {actual}"
    for cmd in commands:
        assert modes[cmd] & 0o777 == 0o755, f"{path.name}: {cmd} is not executable"
    assert notices == (archive_set + " notices").encode(), f"{path.name}: wrong notices"
PYTEST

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
  for name in "${ARCHIVE_SETS[@]}"; do
    cmp -s "$scratch/bin/$name-$NOTICES" "$scratch/context/out/$name-$NOTICES" || {
      echo "self-test failed: the image context lacks the archived $name notices" >&2
      exit 1
    }
  done

  while IFS= read -r name; do
    printf bundle > "${name}.sigstore.json"
  done < <("$0" list-signable "$version" "$assets")
  "$0" verify-signed "$version" "$assets"
  printf unwanted > "$assets/swath_linux_386.tar.gz"
  if "$0" verify-signed "$version" "$assets" >/dev/null 2>&1; then
    echo "self-test failed: an unexpected asset was accepted" >&2
    exit 1
  fi
  rm -f -- "$assets/swath_linux_386.tar.gz"
  printf unwanted > "$assets/swath-${version}-linux-amd64.tar.gz"
  if "$0" verify-signed "$version" "$assets" >/dev/null 2>&1; then
    echo "self-test failed: a legacy versioned archive name was accepted" >&2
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
  list-archives) [[ $# -eq 2 ]] || usage ;;
  stage|image-context) [[ $# -eq 4 ]] || usage ;;
  *) [[ $# -eq 3 ]] || usage ;;
esac
version=$2 directory=${3:-}
validate_version "$version"

case "$command" in
  list-archives)
    archive_names "$version"
    ;;
  build)
    build "$version" "$directory"
    ;;
  binaries-digest)
    binaries_digest "$directory"
    ;;
  codesign-darwin)
    codesign_darwin "$directory"
    ;;
  codesign-windows)
    codesign_windows "$directory"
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
