#!/usr/bin/env bash
# swath-s3check against a local S3-compatible server in Docker: what the s3check-local workflow
# runs, one store a job, and the same on a laptop.
#
#   s3check-local.sh STORE [OUT]
#   s3check-local.sh --compare STORE RECEIPT
#
# STORE is minio, seaweedfs or versitygw, each image pinned by digest (MinIO's is bench/minio.sh's).
# The script starts the store on 127.0.0.1:PORT with throwaway keys and its data on a tmpfs, creates
# a scratch bucket and a second one with versioning on, builds swath-s3check from this checkout
# (build.sh) and runs it with -versions-bucket, -costly and -v. OUT (default build/s3check) gets
# STORE.json (the receipt), STORE.out (the checker's output), STORE.journal and STORE-server.log
# (the store's log). The container is removed on exit, and its data with it; KEEP=1 leaves it
# running.
#
# The images are pinned, so the checks that deviate on each are known: a run is compared with the
# expectation below (expected_deviations), and passes only when the checks that deviate in its
# receipt are exactly those expected of the checks that ran. --compare does only that, on a receipt
# already written (one a workflow run uploaded, say).
#
# Exit status: 0 the checks that deviate are the expected ones (swath-s3check exited 0 or 1); 4
# they are not (the difference is printed); 2 swath-s3check's 2 (a check could not be judged, the
# cleanup did not show everything deleted, or the run was interrupted), or a receipt that cannot be
# read; 3 the store could not be set up.
#
# Environment: PORT (default the store's own port), CONTAINER (default swath-s3check-STORE),
# SWATH_S3CHECK (a built swath-s3check to run instead of building one), SKIP (checks to skip,
# comma-separated; none by default), KEEP.
set -Eeuo pipefail

usage() {
  echo "usage: $0 minio|seaweedfs|versitygw [OUT]" >&2
  echo "       $0 --compare minio|seaweedfs|versitygw RECEIPT" >&2
  exit 3
}

# expected_deviations STORE: the checks that deviate on STORE at the image pinned below.
# EXPECTATION, at the pinned digests: derived from the results table in
# docs/sources/s3-compatible.md (runs of the checker at b9219428) and the checks each quirk there
# turns; confirm it against a run's receipt whenever a pin or the checker changes.
expected_deviations() {
  case $1 in
    # a start-after inside a folder; a folder marker ending a page as final; random-corpus keys missing
    minio) echo delimiter-paginated order-random start-after-in-folder ;;
    # // folded
    seaweedfs) echo key-charset order-random ;;
    # // folded; repeated tokens; control characters renamed in the versions listing
    versitygw) echo key-charset order-random token-resume versions-interleave versions-latest versions-order ;;
    *) return 1 ;;
  esac
}

# compare STORE RECEIPT: 0 when the checks that deviate in RECEIPT are those expected of STORE,
# among the checks that ran (-skip leaves some out); else 4, printing the difference.
compare() {
  local store=$1 receipt=$2 expected ran got want
  expected=$(expected_deviations "$store") || usage
  if ! ran=$(jq -r '.results[].id' "$receipt" | LC_ALL=C sort) ||
    ! got=$(jq -r '.results[] | select(.verdict == "deviates") | .id' "$receipt" | LC_ALL=C sort); then
    echo "s3check-local: cannot read the receipt $receipt" >&2
    return 2
  fi
  want=$(LC_ALL=C comm -12 <(tr ' ' '\n' <<< "$expected" | LC_ALL=C sort) <(printf '%s\n' "$ran"))
  if [[ $got == "$want" ]]; then
    echo "s3check-local: $store: the checks that deviate are the expected ones: ${got//$'\n'/ }"
    return 0
  fi
  echo "s3check-local: $store: the checks that deviate are not the expected ones (-: expected, not deviating; +: deviating, not expected):" >&2
  diff <(printf '%s' "${want:+$want$'\n'}") <(printf '%s' "${got:+$got$'\n'}") | sed -n 's/^< /- /p; s/^> /+ /p' >&2
  return 4
}

if [[ ${1:-} == --compare ]]; then
  [[ $# -eq 3 ]] || usage
  status=0
  compare "$2" "$3" || status=$?
  exit "$status"
fi
[[ $# -ge 1 && $# -le 2 ]] || usage
store=$1
expected_deviations "$store" > /dev/null || usage
REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"

# Throwaway keys: the store lives on loopback for one run.
AK=swath-s3check SK=swath-s3check-secret
REGION=us-east-1 BUCKET=scratch VBUCKET=scratch-versioned
case $store in
  minio)
    image=cgr.dev/chainguard/minio@sha256:869ca3178831d9f521ea02258a0f0d4fbc1e9f84302e707514e1f861b860865d
    port=9000 ;;
  # 4.55 (a98c9e271), the default filer store. A 1,024-byte key answers 503 however long the
  # checker backs off (refused: long-key-bounds is skipped; key-charset names it not judged), and
  # an invalid-UTF-8 prefix 500 (prefix-invalid-utf8 skipped, not judged).
  seaweedfs)
    image=chrislusf/seaweedfs@sha256:7ca46aeae2f223b37e5d91593c17ab37738eec6df6ab69b48a0487f7643342b9
    port=8333 ;;
  # 1.11.0 (e42ae7ab), the POSIX backend. A 1,024-byte key answers 400 KeyTooLongError (refused:
  # long-key-bounds is skipped), and a key holding NUL 500 (key-charset names it not judged).
  versitygw)
    image=versity/versitygw@sha256:8319a530d08d537426e2f855bae5280709795dc73a3f0c347973ef915d6343c5
    port=7070 ;;
  *) usage ;;
esac
PORT=${PORT:-$port}
SKIP=${SKIP:-}
CONTAINER=${CONTAINER:-swath-s3check-$store}
endpoint=http://127.0.0.1:$PORT

trap 'echo "s3check-local: setting up $store failed (line $LINENO)" >&2; exit 3' ERR
mkdir -p "${2:-build/s3check}"
out=$(cd "${2:-build/s3check}" && pwd)
rm -f -- "$out/$store".{json,out,journal} "$out/$store-server.log" # the previous run's, before any of this run's
work=$(mktemp -d)
# On every way out, KEEP=1 included: the store's log first, then the container.
cleanup() {
  if docker container inspect "$CONTAINER" > /dev/null 2>&1; then
    docker logs "$CONTAINER" > "$out/$store-server.log" 2>&1 || true
  fi
  if [[ ${KEEP:-} == 1 ]]; then
    echo "s3check-local: $CONTAINER left running at $endpoint (docker rm -f $CONTAINER)" >&2
  else
    docker rm -f "$CONTAINER" > /dev/null 2>&1 || true
  fi
  rm -rf -- "$work"
}
trap cleanup EXIT

# s3 METHOD PATH [curl args]: a request signed with the throwaway keys (curl's SigV4).
s3() {
  local method=$1 path=$2
  shift 2
  curl --silent --show-error --fail-with-body --max-time 30 --aws-sigv4 "aws:amz:$REGION:s3" \
    --user "$AK:$SK" -X "$method" "$endpoint$path" "$@"
}

docker rm -f "$CONTAINER" > /dev/null 2>&1 || true
publish=(--name "$CONTAINER" -p "127.0.0.1:$PORT:$port")
case $store in
  minio)
    docker run -d "${publish[@]}" --tmpfs /data:rw,mode=1777 \
      -e MINIO_ROOT_USER="$AK" -e MINIO_ROOT_PASSWORD="$SK" "$image" server /data > /dev/null ;;
  seaweedfs)
    # The S3 gateway's one identity, copied in rather than mounted, so that any Docker host works.
    printf '{"identities":[{"name":"admin","credentials":[{"accessKey":"%s","secretKey":"%s"}],"actions":["Admin","Read","List","Tagging","Write"]}]}\n' \
      "$AK" "$SK" > "$work/s3.json"
    chmod 0644 "$work/s3.json"
    # The volume server's default 8 volumes run out: the first object with data grows 7 for the
    # default collection, and each bucket is a collection of its own.
    docker create "${publish[@]}" --tmpfs /data "$image" \
      server -s3 -s3.config=/etc/swath-s3.json -dir=/data -volume.max=32 > /dev/null
    docker cp "$work/s3.json" "$CONTAINER:/etc/swath-s3.json"
    docker start "$CONTAINER" > /dev/null ;;
  versitygw)
    # Without --versioning-dir, PutBucketVersioning answers VersioningNotConfigured.
    docker run -d "${publish[@]}" --tmpfs /data --tmpfs /versions "$image" \
      --access "$AK" --secret "$SK" --port ":$port" posix --versioning-dir /versions /data > /dev/null ;;
esac

# Ready when a signed ListBuckets answers 200.
for _ in $(seq 1 60); do
  s3 GET / > /dev/null 2>&1 && break
  sleep 1
done
s3 GET / > /dev/null || { docker logs "$CONTAINER" 2>&1 | tail -n 50 >&2; false; }

s3 PUT "/$BUCKET" > /dev/null
s3 PUT "/$VBUCKET" > /dev/null
s3 PUT "/$VBUCKET?versioning" -H 'Content-Type: application/xml' --data-binary \
  '<VersioningConfiguration xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><Status>Enabled</Status></VersioningConfiguration>' > /dev/null
s3 GET "/$VBUCKET?versioning" | grep -q '<Status>Enabled</Status>' || {
  echo "s3check-local: versioning is not on in $VBUCKET" >&2
  false
}

check=${SWATH_S3CHECK:-}
if [[ -z $check ]]; then
  check=$work/swath-s3check
  "$REPO_ROOT/build.sh" -o "$check" ./cmd/swath-s3check
fi
trap - ERR

# Only the throwaway keys: no session token, profile or endpoint of the caller's reaches the checker.
# Ctrl-C reaches the checker, which cleans up; the script goes on to keep the store's log.
status=0
trap ':' INT TERM
env -u AWS_SESSION_TOKEN -u AWS_PROFILE -u AWS_ENDPOINT_URL -u AWS_ENDPOINT_URL_S3 \
  AWS_ACCESS_KEY_ID="$AK" AWS_SECRET_ACCESS_KEY="$SK" \
  AWS_CONFIG_FILE=/dev/null AWS_SHARED_CREDENTIALS_FILE=/dev/null \
  "$check" -endpoint "$endpoint" -region "$REGION" -bucket "$BUCKET" -versions-bucket "$VBUCKET" \
  -costly -v -skip "$SKIP" -receipt "$out/$store.json" -journal "$out/$store.journal" 2>&1 |
  tee "$out/$store.out" || status=$?
echo "s3check-local: $store: swath-s3check exited $status"
if [[ $status == 0 || $status == 1 ]]; then
  status=0
  compare "$store" "$out/$store.json" || status=$?
fi
exit "$status"
