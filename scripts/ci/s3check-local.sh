#!/usr/bin/env bash
# swath-s3check against a local S3-compatible server in Docker: what the s3check-local workflow
# runs, one store a job, and the same on a laptop.
#
#   s3check-local.sh STORE [OUT]
#
# STORE is one of the stores below, each image pinned by digest (MinIO's is bench/minio.sh's). The
# script starts the store with throwaway keys and its data in the container (a tmpfs where the store
# allows), creates a scratch bucket and, where the store versions, a second one with versioning on,
# builds swath-s3check from this checkout (build.sh) and runs it with --costly and -v. OUT (default
# build/s3check) gets STORE.json (the receipt), STORE.xml (the JUnit report), STORE.out (the
# checker's output), STORE.journal and STORE-server.log (the store's log). The container is removed
# on exit, and its data with it; KEEP=1 leaves it running.
#
# The images are pinned, so what each store answers is known: scripts/ci/s3check-expect/STORE.expect
# lists the checks that do not conform there, and the run compares each outcome with it (--expect).
# A store with no expectations file yet is run without one; its last line says so.
#
# Exit status: the checker's. With expectations, 0 every outcome is the expected one; 1 one is not
# (the change is printed). Without, 0 whatever the checks found (the checker exited 0 or 1). 2 an
# error of the run: a check that could not finish, the cleanup did not show everything deleted, or the run was
# interrupted. 3 the store could not be set up.
#
# Environment: PORT (the published port; default the store's own), ADDRESS (published, the
# default: the endpoint is 127.0.0.1:PORT; container: no port is published and the endpoint is the
# container's address on its Docker network, for a host that cannot reach a published port, such
# as a dev container), CONTAINER (default swath-s3check-STORE), SWATH_S3CHECK (a built swath-s3check
# to run instead of building one), SKIP (checks or groups to skip, comma-separated; none by
# default), KEEP.
set -Eeuo pipefail

stores="minio silo seaweedfs versitygw localstack-3.8 localstack-4.14 moto s3proxy garage ozone"
usage() {
  echo "usage: $0 STORE [OUT], STORE one of: $stores" >&2
  exit 3
}

[[ $# -ge 1 && $# -le 2 ]] || usage
store=$1
REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"

# Throwaway keys: the store lives on loopback for one run. Garage takes keys only in its own form.
# The receipt scrubs the key id wherever it stands alone, so it must not be a word of the run's
# prefix (swath-s3check/...): the report could not then put a new run's prefix in its curl commands.
AK=local-key SK=local-secret-key
REGION=us-east-1 BUCKET=scratch VBUCKET=scratch-versioned
versioned=1
case $store in
  minio)
    target=MinIO image=cgr.dev/chainguard/minio@sha256:869ca3178831d9f521ea02258a0f0d4fbc1e9f84302e707514e1f861b860865d
    port=9000 ;;
  # SILO, the community MinIO fork formerly pgsty/minio, RELEASE.2026-12-07T07-00-00Z.
  silo)
    target="SILO RELEASE.2026-12-07T07-00-00Z" image=pgsty/silo@sha256:03a0c8c46c8d171499b7a7765aaea4e868b1efa6c2706b792f863ceffcf3a293
    port=9000 ;;
  # 4.57, the default filer store.
  seaweedfs)
    target="SeaweedFS 4.57" image=chrislusf/seaweedfs@sha256:ac75168c58bd25cb9a01ae7e41647373c53a20894ed5696f3aa2d17f12a29e6f
    port=8333 ;;
  # 1.11.0 (e42ae7ab), the POSIX backend. A 1,024-byte key answers 400 KeyTooLongError (refused:
  # long-key-bounds is skipped), and a key holding NUL 500 (key-charset names it not judged).
  versitygw)
    target="versitygw 1.11.0" image=versity/versitygw@sha256:8319a530d08d537426e2f855bae5280709795dc73a3f0c347973ef915d6343c5
    port=7070 ;;
  # The last tag that starts without an auth token, and an earlier one; any keys are accepted.
  localstack-3.8)
    target="LocalStack 3.8" image=localstack/localstack@sha256:b279c01f4cfb8f985a482e4014cabc1e2697b9d7a6c8c8db2e40f4d9f93687c7
    port=4566 ;;
  localstack-4.14)
    target="LocalStack 4.14.0" image=localstack/localstack@sha256:3ebc37595918b8accb852f8048fef2aff047d465167edd655528065b07bc364a
    port=4566 ;;
  # 5.2.6.dev0; any keys are accepted.
  moto)
    target="moto 5.2.6.dev0" image=motoserver/moto@sha256:344e076f31ad1f5ff1ec4492f741e7d42911d1c7a1ef9b1590f56c340b968513
    port=5000 ;;
  # e3add035, the transient (in-memory) backend.
  s3proxy)
    target="s3proxy, transient backend" image=andrewgaul/s3proxy@sha256:5158d3f0ffb7412b44017819219e2b261bfad2ea2e94d845ce6306a40a30fc1b
    port=80 ;;
  # 2.1.0, SQLite metadata, one node. It does not version: no versioned bucket.
  garage)
    target="Garage 2.1.0" image=dxflrs/garage@sha256:4c9b34c113e61358466e83fd6e7d66e6d18657ede14b776eb78a93ee8da7cf6a
    port=3900 versioned=0
    AK=GK73776174682d73336368656b SK=73776174682d7333636865636b2d736563726574000000000000000000000000 ;;
  # 2.1.0: SCM, OM, one datanode and the S3 gateway in the one container, replication 1, security
  # off (any key signs). Its gateway ignores ?versioning and ?versions: no versioned bucket.
  ozone)
    target="Apache Ozone 2.1.0" image=apache/ozone@sha256:431e296dab0cd64df9d8306fcb64cbca5b7337b38cd34ab39ea3d90cd7b52e0f
    port=9878 versioned=0 ;;
  *) usage ;;
esac
PORT=${PORT:-$port}
SKIP=${SKIP:-}
CONTAINER=${CONTAINER:-swath-s3check-$store}
ADDRESS=${ADDRESS:-published}
case $ADDRESS in
  published) publish=(-p "127.0.0.1:$PORT:$port") ;;
  container) publish=() ;;
  *) echo "s3check-local: ADDRESS is published or container, not $ADDRESS" >&2; exit 3 ;;
esac
expect=$REPO_ROOT/scripts/ci/s3check-expect/$store.expect

trap 'echo "s3check-local: setting up $store failed (line $LINENO)" >&2; exit 3' ERR
mkdir -p "${2:-build/s3check}"
out=$(cd "${2:-build/s3check}" && pwd)
rm -f -- "$out/$store".{json,xml,out,journal} "$out/$store-server.log" # the previous run's, before any of this run's
work=$(mktemp -d)
# On every way out, KEEP=1 included: the store's log first, then the container.
cleanup() {
  if docker container inspect "$CONTAINER" > /dev/null 2>&1; then
    docker logs "$CONTAINER" > "$out/$store-server.log" 2>&1 || true
  fi
  if [[ ${KEEP:-} == 1 ]]; then
    echo "s3check-local: $CONTAINER left running at ${endpoint:-its address} (docker rm -f $CONTAINER)" >&2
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

# ready CMD...: wait up to 120 s for CMD to succeed.
ready() {
  for _ in $(seq 1 120); do
    "$@" > /dev/null 2>&1 && return 0
    sleep 1
  done
  "$@" > /dev/null
}

docker rm -f "$CONTAINER" > /dev/null 2>&1 || true
run=(--name "$CONTAINER" ${publish[@]+"${publish[@]}"})
case $store in
  minio | silo)
    docker run -d "${run[@]}" --tmpfs /data:rw,mode=1777 \
      -e MINIO_ROOT_USER="$AK" -e MINIO_ROOT_PASSWORD="$SK" "$image" server /data > /dev/null ;;
  seaweedfs)
    # The S3 gateway's one identity, copied in rather than mounted, so that any Docker host works.
    printf '{"identities":[{"name":"admin","credentials":[{"accessKey":"%s","secretKey":"%s"}],"actions":["Admin","Read","List","Tagging","Write"]}]}\n' \
      "$AK" "$SK" > "$work/s3.json"
    chmod 0644 "$work/s3.json"
    # The volume server's default 8 volumes run out: the first object with data grows 7 for the
    # default collection, and each bucket is a collection of its own.
    docker create "${run[@]}" --tmpfs /data "$image" \
      server -s3 -s3.config=/etc/swath-s3.json -dir=/data -volume.max=32 > /dev/null
    docker cp "$work/s3.json" "$CONTAINER:/etc/swath-s3.json"
    docker start "$CONTAINER" > /dev/null ;;
  versitygw)
    # Without --versioning-dir, PutBucketVersioning answers VersioningNotConfigured.
    docker run -d "${run[@]}" --tmpfs /data --tmpfs /versions "$image" \
      --access "$AK" --secret "$SK" --port ":$port" posix --versioning-dir /versions /data > /dev/null ;;
  localstack-*)
    docker run -d "${run[@]}" -e SERVICES=s3 "$image" > /dev/null ;;
  moto)
    docker run -d "${run[@]}" "$image" > /dev/null ;;
  s3proxy)
    docker run -d "${run[@]}" -e S3PROXY_AUTHORIZATION=aws-v2-or-v4 -e S3PROXY_IDENTITY="$AK" \
      -e S3PROXY_CREDENTIAL="$SK" -e JCLOUDS_PROVIDER=transient "$image" > /dev/null ;;
  garage)
    # Its configuration, copied in (the image has no shell), then a one-node layout and the keys.
    # It binds 0.0.0.0: binding [::] fails where the container has no IPv6.
    printf '%s\n' 'metadata_dir = "/var/lib/garage/meta"' 'data_dir = "/var/lib/garage/data"' \
      'db_engine = "sqlite"' 'replication_factor = 1' 'rpc_bind_addr = "0.0.0.0:3901"' \
      'rpc_public_addr = "127.0.0.1:3901"' "rpc_secret = \"$(openssl rand -hex 32)\"" '[s3_api]' \
      "s3_region = \"$REGION\"" "api_bind_addr = \"0.0.0.0:$port\"" 'root_domain = ".s3.garage.localhost"' > "$work/garage.toml"
    chmod 0644 "$work/garage.toml"
    docker create "${run[@]}" --tmpfs /var/lib/garage "$image" > /dev/null
    docker cp "$work/garage.toml" "$CONTAINER:/etc/garage.toml"
    docker start "$CONTAINER" > /dev/null
    garage() { docker exec "$CONTAINER" /garage "$@"; }
    ready garage status
    node=$(garage node id -q)
    garage layout assign -z dc1 -c 1G "${node%%@*}" > /dev/null
    garage layout apply --version 1 > /dev/null
    garage key import --yes -n swath-s3check "$AK" "$SK" > /dev/null
    garage key allow --create-bucket swath-s3check > /dev/null ;;
  ozone)
    # One host for the four services, so each needs a Ratis directory of its own, and one datanode
    # must be enough to leave safe mode. The image's locale is POSIX, in which the OM answers 500 to
    # a key that is not ASCII: C.utf8. No tmpfs: a datanode wants 6 GiB free before it takes a block.
    conf=()
    for kv in ozone.om.address=localhost ozone.scm.names=localhost ozone.scm.client.address=localhost \
      ozone.scm.block.client.address=localhost ozone.metadata.dirs=/data/metadata \
      ozone.scm.datanode.id.dir=/data/dn hdds.datanode.dir=/data/hdds ozone.om.ratis.storage.dir=/data/om-ratis \
      ozone.scm.ha.ratis.storage.dir=/data/scm-ratis hdds.container.ratis.datanode.storage.dir=/data/dn-ratis \
      ozone.server.default.replication=1 ozone.replication=1 ozone.scm.container.size=1GB hdds.scm.safemode.min.datanode=1 \
      hdds.scm.safemode.pipeline-availability.check=false; do
      conf+=(-e "OZONE-SITE.XML_$kv")
    done
    docker run -d "${run[@]}" -e LANG=C.utf8 "${conf[@]}" "$image" sh -c \
      'ozone scm --init && { ozone scm & } && until ozone om --init; do sleep 2; done && { ozone om & ozone datanode & } && exec ozone s3g' > /dev/null ;;
esac
host=127.0.0.1:$PORT
if [[ $ADDRESS == container ]]; then
  host=$(docker inspect -f '{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}' "$CONTAINER"):$port
fi
endpoint=http://$host

# Ready when a signed ListBuckets answers 200.
ready s3 GET / || { docker logs "$CONTAINER" 2>&1 | tail -n 50 >&2; false; }

s3 PUT "/$BUCKET" > /dev/null
if [[ $store == ozone ]]; then
  # The gateway lists buckets before the datanode can take a block: ready when an object is stored.
  ready s3 PUT "/$BUCKET/s3check-local-ready" --data-binary x
  s3 DELETE "/$BUCKET/s3check-local-ready" > /dev/null
fi
versions=()
if [[ $versioned == 1 ]]; then
  s3 PUT "/$VBUCKET" > /dev/null
  s3 PUT "/$VBUCKET?versioning" -H 'Content-Type: application/xml' --data-binary \
    '<VersioningConfiguration xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><Status>Enabled</Status></VersioningConfiguration>' > /dev/null
  s3 GET "/$VBUCKET?versioning" | grep -q '<Status>Enabled</Status>' || {
    echo "s3check-local: versioning is not on in $VBUCKET" >&2
    false
  }
  versions=(--versions-bucket "$VBUCKET")
fi
expectations=()
if [[ -f $expect ]]; then
  expectations=(--expect "$expect")
fi

check=${SWATH_S3CHECK:-}
if [[ -z $check ]]; then
  check=$work/swath-s3check
  "$REPO_ROOT/build.sh" -o "$check" ./cmd/swath-s3check
fi
trap - ERR

# Only the throwaway keys: no session token, profile, endpoint or CA bundle of the caller's reaches
# the checker. Ctrl-C reaches the checker, which cleans up; the script goes on to keep the store's
# log.
status=0
trap ':' INT TERM
env -u AWS_SESSION_TOKEN -u AWS_PROFILE -u AWS_ENDPOINT_URL -u AWS_ENDPOINT_URL_S3 -u AWS_CA_BUNDLE \
  AWS_ACCESS_KEY_ID="$AK" AWS_SECRET_ACCESS_KEY="$SK" \
  AWS_CONFIG_FILE=/dev/null AWS_SHARED_CREDENTIALS_FILE=/dev/null \
  "$check" run --endpoint "$endpoint" --region "$REGION" --bucket "$BUCKET" ${versions[@]+"${versions[@]}"} \
  --costly -v --skip "$SKIP" --target "$target" ${expectations[@]+"${expectations[@]}"} \
  --receipt "$out/$store.json" --junit "$out/$store.xml" --journal "$out/$store.journal" 2>&1 |
  tee "$out/$store.out" || status=$?
if [[ ${#expectations[@]} -gt 0 ]]; then
  echo "s3check-local: $store: swath-s3check exited $status, against $expect"
  exit "$status"
fi
if [[ $status == 1 ]]; then
  status=0
fi
echo "s3check-local: $store: swath-s3check exited with status $status; $store has no expectations file (scripts/ci/s3check-expect/$store.expect), so deviations do not fail the run"
exit "$status"
