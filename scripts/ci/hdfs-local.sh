#!/usr/bin/env bash
# Offline-HDFS test fixtures from a real, throwaway Hadoop in Docker: what the hdfs-emulator
# workflow runs. Linux with bash 4.4+, docker and jq; the Hadoop image is linux/amd64 only.
#
#   hdfs-local.sh OUTDIR [VARIANT...]
#
# VARIANT is one of plain, compressed, parallel, ec, unsupported-codec (default: all; VARIANTS
# below). For each the script starts a fresh NameNode (and 1 DataNode, 3 for ec) on a private
# Docker network, builds an adversarial namespace (hdfs-local.py build, run in the NameNode
# container), holds some files open, quiesces it (safemode enter, saveNamespace) and writes
# OUTDIR/VARIANT/:
#
#   fsimage             the newest fsimage_N of the NameNode's current/, byte for byte
#   VERSION             the storage VERSION file of that directory
#   oiv-delimited.tsv   hdfs oiv -p Delimited of that file: oracle 1
#   live-listing.jsonl  oracle 2: the live NameNode walked through WebHDFS in the same state,
#                       one JSON object per path, sorted by the path's UTF-8 bytes (fields: rec
#                       in hdfs-local.py; internal/importer/hdfsfsimage/testdata/README.md)
#   meta.json           hadoop_version, image, variant, expect ("listing" or
#                       "unsupported_codec"), settings (what the variant adds to hdfs-site.xml),
#                       wide_files, fsimage_name, open_files (path, oiv_blocks: the blocks the
#                       image holds for each file left open), cases and rejected_names (what
#                       build did and what HDFS refused)
#
# unsupported-codec is an image saved with SnappyCodec, which a decoder must refuse: only
# fsimage, VERSION and meta.json, of a namespace holding /refused.
#
# The script fails when the fixtures cannot be trusted: a namespace case ended not-possible
# (unless ALLOW_NOT_POSSIBLE, space separated, names it), the image's summary does not name the
# variant's codec (or sub-sections), an open file is not open with its blocks at the save, or
# the oracles disagree on paths, kinds, lengths, owners or groups (hdfs-local.py check).
#
# KEEP=1 leaves the last variant's containers and network running. WIDE=N sets the number of
# zero-length files in /wide (default 3000; the checked-in fixtures use 500). IMAGE overrides
# the pinned image.
#
# HDFS_LIVE_HOOK=CMD runs CMD OUTDIR/VARIANT http://127.0.0.1:PORT CONTAINER for each listing
# variant once it is written, while the NameNode is still quiesced: its HTTP port is then
# published on 127.0.0.1, so a live listing can be compared with the image. CONTAINER is the
# NameNode's, for a hook that changes the namespace once it has compared; nothing reads the
# NameNode after the hook. The script fails when CMD does.
set -Eeuo pipefail
shopt -s inherit_errexit

# apache/hadoop:3.4.3, the newest 3.4.x on Docker Hub. linux/amd64 only.
IMAGE=${IMAGE:-apache/hadoop@sha256:127774dadab40ce84df7ac668a7a8c99945688b3fe336f1388f4477ca33e1529}
WIDE=${WIDE:-3000}

# VARIANT -> "DATANODES MUST-IN-SUMMARY [hdfs-site.xml SETTING...]". The image's FileSummary
# (its tail) must name MUST ("-": no codec). compressed lists a directory in pages of 7. parallel
# writes sub-sections every 10 inodes (the real threshold is 1,000,000). The codec key is
# compression, not compress: dfs.image.compress.codec is silently ignored.
declare -A VARIANTS=(
  [plain]="1 -"
  [compressed]="1 DefaultCodec dfs.image.compress=true dfs.ls.limit=7"
  [parallel]="1 INODE_SUB dfs.image.parallel.load=true dfs.image.parallel.target.sections=6 dfs.image.parallel.inode.threshold=10 dfs.image.parallel.threads=2"
  [ec]="3 -"
  [unsupported-codec]="1 SnappyCodec dfs.image.compress=true dfs.image.compression.codec=org.apache.hadoop.io.compress.SnappyCodec"
)
ORDER=(plain compressed parallel ec unsupported-codec)

if [[ $# -lt 1 ]]; then
  echo "usage: hdfs-local.sh OUTDIR [${ORDER[*]}]" >&2
  exit 2
fi
mkdir -p "$1"
out=$(realpath -- "$1")
shift
variants=("$@")
[[ ${#variants[@]} -gt 0 ]] || variants=("${ORDER[@]}")
for v in "${variants[@]}"; do
  [[ -v VARIANTS[$v] ]] || { echo "hdfs-local: unknown variant $v" >&2; exit 2; }
done
[[ $WIDE =~ ^[0-9]+$ ]] || { echo "hdfs-local: WIDE must be a number" >&2; exit 2; }

here=$(dirname -- "$(realpath -- "${BASH_SOURCE[0]}")")
RUN=hdfs-local-$$
NET=$RUN
NN=$RUN-nn
LABEL=swath.hdfs-local=$RUN
work=$(mktemp -d)

# On every way out: say what failed and show the NameNode's log, then remove the containers and
# the network (KEEP=1 aside) and the scratch directory.
cleanup() {
  local rc=$?
  if ((rc != 0)); then
    echo "hdfs-local: failed (line ${line:-?}, variant ${variant:-?})" >&2
    docker logs --tail 40 "$NN" >&2 || true
  fi
  if [[ ${KEEP:-} == 1 ]]; then
    echo "hdfs-local: containers $RUN-* and network $NET left running (docker rm -f \$(docker ps -aq --filter label=$LABEL); docker network rm $NET)" >&2
  else
    remove_cluster
  fi
  rm -rf -- "$work"
}
trap 'line=$LINENO' ERR
trap cleanup EXIT

remove_cluster() {
  docker ps -aq --filter "label=$LABEL" | xargs -r docker rm -f > /dev/null 2>&1 || true
  docker network rm "$NET" > /dev/null 2>&1 || true
}

die() {
  echo "hdfs-local: $*" >&2
  exit 1
}

# nn CMD...: a command inside the NameNode container (as the HDFS superuser, "hadoop").
nn() { docker exec "$NN" "$@"; }

# py ARGS...: hdfs-local.py inside the NameNode container.
py() { docker exec -i -e PYTHONUTF8=1 -e "WIDE=$WIDE" -e "EC=$EC" -e "NN_HTTP=http://$NN:9870" "$NN" python3 /tmp/hdfs-local.py "$@"; }

# quiet CMD...: run CMD, showing its output only when it fails (oiv logs a lot).
quiet() {
  local log
  log=$("$@" 2>&1) || { printf '%s\n' "$log" >&2; return 1; }
}

# retry SECONDS WHAT CMD...: run CMD once a second until it succeeds; die after SECONDS.
retry() {
  local n=$1 what=$2 i
  shift 2
  for ((i = 0; i < n; i++)); do
    "$@" && return 0
    sleep 1
  done
  die "timed out waiting for $what"
}

# Symlinks are off in Hadoop 3 (FileSystem.areSymlinksEnabled() is false in the NameNode, and
# there is no setting). Byteman, which the image ships, makes the NameNode say yes, so that
# WebHDFS CREATESYMLINK works; nothing else changes.
cat > "$work/symlinks.btm" << 'EOF'
RULE enable symlinks in the NameNode
CLASS org.apache.hadoop.fs.FileSystem
METHOD areSymlinksEnabled
AT ENTRY
IF true
DO return true
ENDRULE
EOF
chmod 0644 "$work/symlinks.btm"

datanodes_up() {
  [[ -z $(docker ps -aq --filter "label=$LABEL" --filter status=exited) ]] || die "a container exited"
  [[ $(nn curl -sf "http://$NN:9870/jmx?qry=Hadoop:service=NameNode,name=FSNamesystemState" | jq -r '.beans[0].NumLiveDataNodes') == "$NDN" ]]
}

# start_cluster: a fresh NameNode and NDN DataNodes with the variant's SETTINGS; waits until usable.
start_cluster() {
  remove_cluster
  docker network create --label "$LABEL" "$NET" > /dev/null
  # common is shared by the DataNodes: their WebHDFS front end writes as an HDFS client of it.
  local kv i common=(-e "CORE-SITE.XML_fs.defaultFS=hdfs://$NN:8020") envs=() publish=()
  for kv in dfs.replication=1 dfs.blocksize=1048576 dfs.client.block.write.replace-datanode-on-failure.enable=false; do
    common+=(-e "HDFS-SITE.XML_$kv")
  done
  envs=("${common[@]}")
  for kv in dfs.namenode.fs-limits.min-block-size=1024 dfs.webhdfs.enabled=true dfs.namenode.rpc-bind-host=0.0.0.0 \
    dfs.namenode.http-bind-host=0.0.0.0 dfs.namenode.name.dir=file:///tmp/nn dfs.namenode.safemode.extension=0 "${SETTINGS[@]}"; do
    envs+=(-e "HDFS-SITE.XML_$kv")
  done
  [[ -z ${HDFS_LIVE_HOOK:-} ]] || publish=(-p 127.0.0.1::9870)
  docker create --name "$NN" --hostname "$NN" --network "$NET" --label "$LABEL" "${envs[@]}" "${publish[@]}" \
    -e ENSURE_NAMENODE_DIR=/tmp/nn -e BYTEMAN_SCRIPT=/tmp/symlinks.btm \
    "$IMAGE" hdfs namenode > /dev/null
  docker cp "$work/symlinks.btm" "$NN:/tmp/symlinks.btm"
  docker cp "$here/hdfs-local.py" "$NN:/tmp/hdfs-local.py"
  docker start "$NN" > /dev/null
  for ((i = 1; i <= NDN; i++)); do
    docker run -d --name "$RUN-dn$i" --hostname "$RUN-dn$i" --network "$NET" --label "$LABEL" \
      "${common[@]}" -e "HDFS-SITE.XML_dfs.datanode.data.dir=file:///tmp/dn" "$IMAGE" hdfs datanode > /dev/null
  done
  retry 180 "$NDN DataNode(s) to register" datanodes_up
  timeout 120 docker exec "$NN" hdfs dfsadmin -safemode wait > /dev/null
}

# The files left under construction: "created-as bytes-written blocks path-at-checkpoint". A
# client per file writes its bytes and then keeps its stream (stdin) open, so the NameNode holds
# the lease. The block count is what the NameNode must show before the namespace is saved: a
# block is allocated as the client writes, not when the file is created.
OPEN=(
  "/uc/open.log 1572864 2 /uc/open.log"
  "/uc/open-small.log 100000 1 /uc/open-small.log"
  "/uc/append-open.log 100000 1 /uc/append-open.log"
  "/snapuc/open-snap.log 100000 1 /snapuc/open-snap.log"
  "/uc/rename-src.log 100000 1 /uc/renamed-open.log"
  "/uc/dir-src/open-in-dir.log 100000 1 /uc/dir-renamed/open-in-dir.log"
)

uc_blocks() {
  [[ $(nn curl -sf "http://$NN:9870/webhdfs/v1$1?op=GET_BLOCK_LOCATIONS" | jq -r '.LocatedBlocks | select(.isUnderConstruction) | .locatedBlocks | length') == "$2" ]]
}

# open_files: open the OPEN files, rename two, and check every one is still open with its blocks.
open_files() {
  local created bytes blocks final spec
  for spec in "${OPEN[@]}"; do
    read -r created bytes blocks final <<< "$spec"
    docker exec -d "$NN" bash -c '(head -c "$1" /dev/zero; exec sleep infinity) | hdfs dfs -appendToFile - "$2" >> /tmp/open-files.log 2>&1' _ "$bytes" "$created"
  done
  for spec in "${OPEN[@]}"; do
    read -r created bytes blocks final <<< "$spec"
    retry 60 "$created to be open with $blocks block(s)" uc_blocks "$created" "$blocks"
  done
  nn hdfs dfs -mv /uc/rename-src.log /uc/renamed-open.log
  nn hdfs dfs -mv /uc/dir-src /uc/dir-renamed
  for spec in "${OPEN[@]}"; do
    read -r created bytes blocks final <<< "$spec"
    uc_blocks "$final" "$blocks" || die "$final is not open with $blocks block(s)"
  done
}

# export_variant: quiesce, save, copy out and check; write meta.json and, for a listing variant,
# the oracles.
export_variant() {
  local dest=$out/$variant cur=/tmp/nn/current img tail spec created bytes blocks final args=() open=[]
  rm -rf -- "$dest"
  mkdir -p "$dest"
  nn hdfs dfsadmin -safemode enter > /dev/null
  nn hdfs dfsadmin -saveNamespace > /dev/null
  img=$(nn bash -c "ls -1 $cur | grep -E '^fsimage_[0-9]+\$' | sort | tail -n 1")
  [[ $img == fsimage_* ]] || die "no fsimage in $cur"
  docker cp "$NN:$cur/$img" "$dest/fsimage"
  docker cp "$NN:$cur/VERSION" "$dest/VERSION"
  # The FileSummary, at the end of the image, names the codec and the sections.
  tail=$(tail -c 4096 "$dest/fsimage" | tr -c '[:print:]' ' ')
  if [[ $MUST == - ]]; then
    [[ $tail != *io.compress* ]] || die "$img is compressed"
  else
    [[ $tail == *"$MUST"* ]] || die "the summary of $img does not name $MUST"
  fi
  if [[ $variant != unsupported-codec ]]; then
    quiet nn hdfs oiv -p Delimited -i "$cur/$img" -o /tmp/oiv-delimited.tsv
    docker cp "$NN:/tmp/oiv-delimited.tsv" "$dest/oiv-delimited.tsv"
    py listing > "$dest/live-listing.jsonl"
    docker cp "$dest/live-listing.jsonl" "$NN:/tmp/live-listing.jsonl"
    for spec in "${OPEN[@]}"; do
      read -r created bytes blocks final <<< "$spec"
      args+=("$final:$blocks")
    done
    open=$(py check /tmp/oiv-delimited.tsv /tmp/live-listing.jsonl "${args[@]}")
  fi
  jq -n --arg version "$(nn hadoop version | sed -n '1s/^Hadoop //p')" --arg image "$IMAGE" --arg variant "$variant" \
    --arg expect "$([[ $variant == unsupported-codec ]] && echo unsupported_codec || echo listing)" --argjson wide "$WIDE" \
    --argjson settings "$(jq -n '[$ARGS.positional[] | capture("^(?<k>[^=]+)=(?<v>.*)") | {(.k): .v}] | add // {}' --args "${SETTINGS[@]}")" \
    --arg name "$img" --argjson open "$open" --argjson build "$BUILD_REPORT" '{
      hadoop_version: $version, image: $image, variant: $variant, expect: $expect, settings: $settings,
      wide_files: $wide, fsimage_name: $name, open_files: $open
    } + $build' > "$dest/meta.json"
  echo "hdfs-local: $variant: $img"
}

for variant in "${variants[@]}"; do
  read -r NDN MUST SETTINGS <<< "${VARIANTS[$variant]}"
  read -ra SETTINGS <<< "$SETTINGS"
  EC=$([[ $variant == ec ]] && echo 1 || echo 0)
  start_cluster
  if [[ $variant == unsupported-codec ]]; then
    nn hdfs dfs -mkdir /refused
    BUILD_REPORT={}
  else
    BUILD_REPORT=$(py build)
    bad=$(jq -r --arg allow "${ALLOW_NOT_POSSIBLE:-}" '($allow | split(" ")) as $ok | .cases | to_entries[]
      | select(.value.status != "done" and (.key | IN($ok[]) | not)) | "  \(.key): \(.value.detail)"' <<< "$BUILD_REPORT")
    [[ -z $bad ]] || die $'cases not possible:\n'"$bad"
    open_files
  fi
  export_variant
  if [[ -n ${HDFS_LIVE_HOOK:-} && $variant != unsupported-codec ]]; then
    "$HDFS_LIVE_HOOK" "$out/$variant" "http://$(docker port "$NN" 9870/tcp | head -n 1)" "$NN"
  fi
done
