#!/usr/bin/env bash
# Copyright 2026 Varve Systems Ltd
# SPDX-License-Identifier: Apache-2.0
#
# Hadoop-written fsimages at scale: a real NameNode (Hadoop 3.4.3 in Docker) boots from an image
# bench/hdfsimage wrote and saves its own, which no live cluster could build in reasonable time
# with millions of files. It doubles as a check of our writer: Hadoop's loader must accept the
# image and count what swath import reads from it.
#
#   hdfs_scale.sh IMAGE OUTDIR [VARIANT...]
#
# VARIANT is plain, compressed (dfs.image.compress=true) or parallel (dfs.image.parallel.load=true
# with the default thresholds, so the sub-sections are what production would write); default all
# three. One container, no network, no DataNodes; the NameNode is formatted once and, for each
# variant, starts from a copy of that storage directory with IMAGE as fsimage_0000000000000000000
# (the transaction ID bench/hdfsimage writes in NS_INFO) and its md5 file, beside the VERSION and
# seen_txid (0) the format wrote. The image's blocks have no DataNode, so the NameNode stays in
# safe mode, which saveNamespace needs. The script fails unless Hadoop's FilesTotal (JMX
# FSNamesystem) and its hdfs dfs -count of / equal the counts swath import reports for IMAGE and,
# after saveNamespace, for Hadoop's image. It writes OUTDIR/VARIANT/:
#
#   fsimage     the newest fsimage_N Hadoop saved, byte for byte
#   VERSION     the storage VERSION file beside it
#   meta.json   provenance and measurements: hadoop_version, image, variant, settings, heap,
#               input (path, bytes, sha256, decoded: the counts of IMAGE), startup_s
#               (from starting the NameNode to its RPC server answering), loaded_s (Hadoop's
#               "Loaded FSImage in N seconds", whole seconds), heap_used_mb (after a full GC with
#               the image loaded), hadoop (files_total, blocks_total, and dirs, files and length
#               from hdfs dfs -count, dirs without the root), save_s (hdfs dfsadmin
#               -saveNamespace, client start included), fsimage_name, fsimage_bytes,
#               fsimage_sha256, decoded (the counts of the saved image), and oiv_s
#
# The counts come from swath import --report of the image (inodes from the index; dirs without
# the root, files and length from the namespace), built from this checkout; the import's output
# is deleted.
#
# With OIV=1 the first variant also gets oiv-delimited.tsv (hdfs oiv -p Delimited of its saved
# image, timed as oiv_s), and with ORACLE=FILE (bench/hdfsimage -oracle of IMAGE) that listing must
# equal the oracle. HEAP is the NameNode's -Xmx (default 4g); the container may use HEAP plus 2 GiB.
# HADOOP_IMAGE overrides the pinned apache/hadoop:3.4.3. KEEP=1 leaves the container running. Needs
# docker, go, jq and sha256sum on the host.
set -Eeuo pipefail

HADOOP_IMAGE=${HADOOP_IMAGE:-apache/hadoop@sha256:127774dadab40ce84df7ac668a7a8c99945688b3fe336f1388f4477ca33e1529}
HEAP=${HEAP:-4g}
ALL_VARIANTS=(plain compressed parallel)
FSIMAGE0=fsimage_0000000000000000000

if [[ $# -lt 2 ]]; then
  echo "usage: hdfs_scale.sh IMAGE OUTDIR [plain|compressed|parallel ...]" >&2
  exit 2
fi
input=$(realpath "$1")
mkdir -p "$2"
out=$(realpath "$2")
shift 2
variants=("$@")
[[ ${#variants[@]} -gt 0 ]] || variants=("${ALL_VARIANTS[@]}")
for v in "${variants[@]}"; do
  [[ " ${ALL_VARIANTS[*]} " == *" $v "* ]] || { echo "hdfs_scale: unknown variant $v" >&2; exit 2; }
done
[[ $HEAP =~ ^[0-9]+g$ ]] || { echo "hdfs_scale: HEAP must be whole gigabytes, like 4g" >&2; exit 2; }

trap 'echo "hdfs_scale: failed (line $LINENO) in variant ${variant:-?}" >&2; exit 3' ERR
NN=hdfs-scale-$$
work=$(mktemp -d)
cleanup() {
  if [[ ${KEEP:-} == 1 ]]; then
    echo "hdfs_scale: container $NN left running (docker rm -f $NN)" >&2
  else
    docker rm -f "$NN" > /dev/null 2>&1 || true
  fi
  rm -rf -- "$work"
}
trap cleanup EXIT

# nn CMD...: a command inside the container, as the HDFS superuser.
nn() { docker exec "$NN" "$@"; }
now() { date +%s.%N; }
since() { awk -v a="$1" -v b="$(now)" 'BEGIN { printf "%.2f", b - a }'; }
# jmx BEAN FIELD: one attribute of a NameNode MBean.
jmx() { nn curl -sf "http://localhost:9870/jmx?qry=$1" | jq -r ".beans[0].$2"; }

(cd "$(dirname "$0")/.." && go build -o "$work/swath" ./cmd/swath)
# counts IMAGE: what swath import reads from IMAGE, as JSON.
counts() {
  rm -rf -- "$work/import"
  "$work/swath" import hdfs-fsimage "$1" -o "$work/import" --hdfs-nameservice scale --report - |
    jq -c '{inodes: .hdfs.index.inodes, dirs: .hdfs.namespace.dirs, files: .hdfs.namespace.files,
      length: .committed_object_bytes}'
  rm -rf -- "$work/import"
}
want=$(counts "$input")
input_sha=$(sha256sum "$input" | cut -d' ' -f1)

docker run -d --name "$NN" --network none --hostname nn.local --add-host nn.local:127.0.0.1 \
  --memory "$((${HEAP%g} + 2))g" \
  -e CORE-SITE.XML_fs.defaultFS=hdfs://localhost:8020 \
  -e HDFS-SITE.XML_dfs.namenode.name.dir=file:///tmp/nn \
  -e HDFS-SITE.XML_dfs.namenode.rpc-address=localhost:8020 \
  -e HDFS-SITE.XML_dfs.namenode.http-address=localhost:9870 \
  "$HADOOP_IMAGE" sleep infinity > /dev/null
nn bash -c 'until grep -qs dfs.namenode.name.dir /opt/hadoop/etc/hadoop/hdfs-site.xml; do sleep 0.2; done'
nn bash -c 'hdfs namenode -format -force -nonInteractive > /tmp/format.log 2>&1 && mv /tmp/nn /tmp/nn.formatted'
docker cp "$input" "$NN:/tmp/input.fsimage"
version=$(nn hadoop version | sed -n '1s/^Hadoop //p')

# start_namenode VARIANT SETTING...: a NameNode on a fresh copy of the formatted storage with
# the input as its image; waits until its RPC server answers and prints the seconds it took.
start_namenode() {
  local variant=$1
  shift
  nn bash -c "rm -rf /tmp/nn && cp -a /tmp/nn.formatted /tmp/nn && cd /tmp/nn/current &&
    cp /tmp/input.fsimage $FSIMAGE0 && md5sum -b $FSIMAGE0 > $FSIMAGE0.md5"
  local defs=() kv
  for kv in "$@"; do defs+=("-D$kv"); done
  local start
  start=$(now)
  docker exec -d -e "HDFS_NAMENODE_OPTS=-Xmx$HEAP" "$NN" bash -c "exec hdfs namenode ${defs[*]} > /tmp/nn-$variant.log 2>&1"
  until nn grep -q 'NameNode RPC up' "/tmp/nn-$variant.log" 2> /dev/null; do
    if ! nn pgrep -f '[p]roc_namenode' > /dev/null && nn test -s "/tmp/nn-$variant.log"; then
      nn tail -n 40 "/tmp/nn-$variant.log" >&2
      echo "hdfs_scale: the $variant NameNode exited" >&2
      return 1
    fi
    sleep 0.5
  done
  since "$start"
}

stop_namenode() {
  nn bash -c 'pkill -f "[p]roc_namenode"; while pgrep -f "[p]roc_namenode" > /dev/null; do sleep 0.5; done'
}

for variant in "${variants[@]}"; do
  case $variant in
    plain) settings=() ;;
    compressed) settings=(dfs.image.compress=true) ;;
    parallel) settings=(dfs.image.parallel.load=true) ;;
  esac
  dest=$out/$variant
  rm -rf -- "$dest"
  mkdir -p "$dest"
  log=/tmp/nn-$variant.log
  startup=$(start_namenode "$variant" "${settings[@]+"${settings[@]}"}")
  loaded=$(nn sed -n 's/.*Loaded FSImage in \([0-9]*\) seconds.*/\1/p' "$log")
  nn jcmd org.apache.hadoop.hdfs.server.namenode.NameNode GC.run > /dev/null
  heap=$(jmx java.lang:type=Memory 'HeapMemoryUsage.used / 1048576 | floor')
  files_total=$(jmx Hadoop:service=NameNode,name=FSNamesystem FilesTotal)
  blocks_total=$(jmx Hadoop:service=NameNode,name=FSNamesystem BlocksTotal)
  read -r count_dirs count_files count_length _ < <(nn hdfs dfs -count /)
  hadoop=$(jq -n --argjson ft "$files_total" --argjson bt "$blocks_total" --argjson d "$count_dirs" \
    --argjson f "$count_files" --argjson l "$count_length" \
    '{files_total: $ft, blocks_total: $bt, dirs: ($d - 1), files: $f, length: $l}')
  jq -e --argjson h "$hadoop" '$h.files_total == .inodes and
    $h.dirs == .dirs and $h.files == .files and $h.length == .length' <<< "$want" > /dev/null || {
    echo "hdfs_scale: Hadoop counts $hadoop; the image decodes to $want" >&2
    exit 1
  }

  nn hdfs dfsadmin -safemode enter > /dev/null
  start=$(now)
  nn hdfs dfsadmin -saveNamespace > /dev/null
  save=$(since "$start")
  stop_namenode
  img=$(nn bash -c "ls -1 /tmp/nn/current | grep -E '^fsimage_[0-9]+\$' | sort | tail -n 1")
  [[ $img != "$FSIMAGE0" ]] || { echo "hdfs_scale: saveNamespace wrote no image" >&2; exit 1; }
  nn bash -c "cd /tmp/nn/current && md5sum -c --quiet $img.md5"
  docker cp "$NN:/tmp/nn/current/$img" "$dest/fsimage"
  docker cp "$NN:/tmp/nn/current/VERSION" "$dest/VERSION"
  docker cp "$NN:$log" "$dest/namenode.log"
  decoded=$(counts "$dest/fsimage")
  [[ $decoded == "$want" ]] || {
    echo "hdfs_scale: Hadoop's image reads as $decoded; ours as $want" >&2
    exit 1
  }

  oiv=null
  if [[ ${OIV:-} == 1 && $variant == "${variants[0]}" ]]; then
    start=$(now)
    nn bash -c "HADOOP_CLIENT_OPTS=-Xmx$HEAP hdfs oiv -p Delimited -t /tmp/oiv-db -i /tmp/nn/current/$img -o /tmp/oiv.tsv > /dev/null 2>&1"
    oiv=$(since "$start")
    docker cp "$NN:/tmp/oiv.tsv" "$dest/oiv-delimited.tsv"
    nn rm -rf /tmp/oiv.tsv /tmp/oiv-db
    if [[ -n ${ORACLE:-} ]]; then
      # Delimited columns: Path ... BlocksCount FileSize ... Permission (d... for a directory),
      # after a header line, in no particular order.
      awk -F'\t' 'NR > 1 && $1 != "/" { p = substr($1, 2); k = "f"; if ($10 ~ /^d/) { k = "d"; p = p "/" } print k "\t" $7 "\t" p }' \
        "$dest/oiv-delimited.tsv" | LC_ALL=C sort -t$'\t' -k3,3 | cmp -s - "$ORACLE" || {
        echo "hdfs_scale: hdfs oiv's listing differs from $ORACLE" >&2
        exit 1
      }
    fi
  fi

  settings_json=$(printf '%s\n' "${settings[@]+"${settings[@]}"}" | jq -R 'select(length > 0) | split("=") | {(.[0]): .[1]}' | jq -s 'add // {}')
  jq -n --arg version "$version" --arg image "$HADOOP_IMAGE" --arg variant "$variant" --argjson settings "$settings_json" \
    --arg heap "$HEAP" --arg path "$input" --argjson bytes "$(stat -c %s "$input")" --arg sha "$input_sha" \
    --argjson want "$want" --argjson startup "$startup" --argjson loaded "${loaded:-null}" --argjson heapmb "$heap" \
    --argjson hadoop "$hadoop" --argjson save "$save" --arg name "$img" --argjson fbytes "$(stat -c %s "$dest/fsimage")" \
    --arg fsha "$(sha256sum "$dest/fsimage" | cut -d' ' -f1)" --argjson decoded "$decoded" --argjson oiv "$oiv" '{
      hadoop_version: $version, image: $image, variant: $variant, settings: $settings, heap: $heap,
      input: {path: $path, bytes: $bytes, sha256: $sha, decoded: $want},
      startup_s: $startup, loaded_s: $loaded, heap_used_mb: $heapmb, hadoop: $hadoop, save_s: $save,
      fsimage_name: $name, fsimage_bytes: $fbytes, fsimage_sha256: $fsha, decoded: $decoded, oiv_s: $oiv
    }' > "$dest/meta.json"
  jq -r '"hdfs_scale: \(.variant) inodes=\(.decoded.inodes) startup=\(.startup_s)s heap=\(.heap_used_mb)MB save=\(.save_s)s \(.fsimage_name) bytes=\(.fsimage_bytes)"' "$dest/meta.json"
done
