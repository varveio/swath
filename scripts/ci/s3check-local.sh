#!/usr/bin/env bash
# swath-s3check against a local S3-compatible server in Docker: what the s3check-local workflow
# runs, one store a job, and the same on a laptop.
#
#   s3check-local.sh STORE [OUT]
#
# STORE is minio, seaweedfs or versitygw, each image pinned by digest (MinIO's is bench/minio.sh's).
# The script starts the store on 127.0.0.1:PORT with throwaway keys and its data on a tmpfs, creates
# a scratch bucket and a second one with versioning on, builds swath-s3check from this checkout
# (build.sh) and runs it with -versions-bucket, -costly and -v. OUT (default build/s3check) gets
# STORE.json (the receipt), STORE.out (the checker's output), STORE.journal and STORE-server.log
# (the store's log). The container is removed on exit, and its data with it; KEEP=1 leaves it
# running.
#
# Exit status: 0 no check deviates, 1 a check deviates, as swath-s3check's; 2 a check could not
# be judged, the cleanup did not show everything deleted, or the run was interrupted; 3 the store
# could not be set up. A store's known gaps are listed below: the checks swath-s3check cannot
# finish there (`unjudged`), which make it exit 2 and the script 1 or 0 by the other verdicts, and
# those it skips (`skip`; SKIP overrides the list, and SKIP= runs every check).
#
# Environment: PORT (default the store's own port), CONTAINER (default swath-s3check-STORE),
# SWATH_S3CHECK (a built swath-s3check to run instead of building one), SKIP, KEEP.
set -Eeuo pipefail

usage() {
  echo "usage: $0 minio|seaweedfs|versitygw [OUT]" >&2
  exit 3
}
[[ $# -ge 1 && $# -le 2 ]] || usage
store=$1
REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"

# Throwaway keys: the store lives on loopback for one run.
AK=swath-s3check SK=swath-s3check-secret
REGION=us-east-1 BUCKET=scratch VBUCKET=scratch-versioned
case $store in
  minio)
    image=cgr.dev/chainguard/minio@sha256:869ca3178831d9f521ea02258a0f0d4fbc1e9f84302e707514e1f861b860865d
    port=9000 unjudged='' skip='' ;;
  # 4.55 (a98c9e271), the default filer store. A 1,024-byte key answers 503 however long the
  # checker backs off (key-charset, long-key-bounds), an invalid-UTF-8 prefix 500
  # (prefix-invalid-utf8). order-random is skipped: its keys ending in // fold into a folder
  # that, emptied, still answers HEAD with 200, so the cleanup cannot show them deleted
  # (key-charset's d//x shows the folding).
  seaweedfs)
    image=chrislusf/seaweedfs@sha256:7ca46aeae2f223b37e5d91593c17ab37738eec6df6ab69b48a0487f7643342b9
    port=8333 unjudged=key-charset,prefix-invalid-utf8,long-key-bounds skip=order-random ;;
  # 1.11.0 (e42ae7ab), the POSIX backend. A key holding NUL (key-charset) and planting a
  # 1,024-byte key (long-key-bounds) answer 500.
  versitygw)
    image=versity/versitygw@sha256:8319a530d08d537426e2f855bae5280709795dc73a3f0c347973ef915d6343c5
    port=7070 unjudged=key-charset,long-key-bounds skip='' ;;
  *) usage ;;
esac
PORT=${PORT:-$port}
SKIP=${SKIP-$skip}
CONTAINER=${CONTAINER:-swath-s3check-$store}
endpoint=http://127.0.0.1:$PORT

trap 'echo "s3check-local: setting up $store failed (line $LINENO)" >&2; exit 3' ERR
mkdir -p "${2:-build/s3check}"
out=$(cd "${2:-build/s3check}" && pwd)
work=$(mktemp -d)
cleanup() {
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
rm -f -- "$out/$store".{json,out,journal} "$out/$store-server.log"
trap - ERR

# Only the throwaway keys: no session token, profile or endpoint of the caller's reaches the checker.
status=0 interrupted=
trap 'interrupted=1' INT TERM
env -u AWS_SESSION_TOKEN -u AWS_PROFILE -u AWS_ENDPOINT_URL -u AWS_ENDPOINT_URL_S3 \
  AWS_ACCESS_KEY_ID="$AK" AWS_SECRET_ACCESS_KEY="$SK" \
  AWS_CONFIG_FILE=/dev/null AWS_SHARED_CREDENTIALS_FILE=/dev/null \
  "$check" -endpoint "$endpoint" -region "$REGION" -bucket "$BUCKET" -versions-bucket "$VBUCKET" \
  -costly -v -skip "$SKIP" -receipt "$out/$store.json" -journal "$out/$store.journal" 2>&1 |
  tee "$out/$store.out" || status=$?
docker logs "$CONTAINER" > "$out/$store-server.log" 2>&1 || true
echo "s3check-local: $store: swath-s3check exited $status"

# An exit 2 that the receipt puts down to the store's known unjudged checks alone, with every
# object deleted, is the store's known result: 1 or 0 by the other verdicts.
if [[ $status == 2 && -z $interrupted && -s $out/$store.json ]]; then
  status=$(python3 -I - "$out/$store.json" "$unjudged" <<'EOF'
import json
import sys

receipt = json.load(open(sys.argv[1]))
known = set(filter(None, sys.argv[2].split(',')))
unjudged = {r['id'] for r in receipt['results'] if r['verdict'] == 'error' or r.get('error')}
for check in sorted(known & {r['id'] for r in receipt['results']} - unjudged):
    print(f's3check-local: {check} is now judged: take it off the known list', file=sys.stderr)
if receipt.get('leftovers') or unjudged - known:
    if unjudged - known:
        print('s3check-local: not known to err here: ' + ', '.join(sorted(unjudged - known)),
              file=sys.stderr)
    print(2)
else:
    print('s3check-local: only the known unjudged checks erred: ' + ', '.join(sorted(unjudged)),
          file=sys.stderr)
    print(1 if any(r['verdict'] == 'deviates' for r in receipt['results']) else 0)
EOF
  ) || status=2
fi
exit "$status"
