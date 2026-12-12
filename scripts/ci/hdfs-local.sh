#!/usr/bin/env bash
# Offline-HDFS test fixtures from a real, throwaway single-node Hadoop in Docker: what the
# hdfs-local workflow runs, and the same on a laptop.
#
#   hdfs-local.sh OUTDIR [VARIANT...]
#
# VARIANT is one of plain, compressed, parallel, ec (default: all four). For each variant the
# script starts a fresh NameNode (and 1 DataNode, 3 for ec) on a private Docker network with no
# published ports, builds an adversarial namespace through WebHDFS and the hdfs CLI inside the
# NameNode container, quiesces it (safemode enter, saveNamespace), and writes OUTDIR/VARIANT/:
#
#   fsimage             the newest fsimage_N in the NameNode's current/, byte for byte
#   VERSION             the storage VERSION file of that directory (namespaceID, clusterID,
#                       blockpoolID, cTime, layoutVersion; it does not carry the txid)
#   oiv-delimited.tsv   hdfs oiv -p Delimited of that exact file
#   oiv.xml             hdfs oiv -p XML of that exact file
#   live-listing.jsonl    the oracle: the LIVE NameNode enumerated through WebHDFS at the same
#                       quiesced state (see below)
#   meta.json           provenance and counts (see below)
#
# live-listing.jsonl is UTF-8 JSON Lines:
# one JSON object per line, no header, the root first and then every other path, sorted by the
# UTF-8 bytes of "path". A name with a tab or newline therefore cannot break a record: JSON
# escapes it (\t, \n, \u0001). Keys of every record:
#   path        absolute path, "/" for the root, no trailing slash otherwise
#   type        "FILE", "DIRECTORY" or "SYMLINK" (WebHDFS FileStatus.type)
#   length      logical length in bytes (0 for directories and symlinks)
#   mtime_ms    modification time, milliseconds since the Unix epoch (UTC, no zone involved)
#   atime_ms    access time, milliseconds since the Unix epoch
#   perm        octal permission string as WebHDFS prints it ("755", "1777", "0")
#   owner, group
#   repl        replication factor as WebHDFS reports it: 0 for directories and symlinks, 1 for
#               erasure-coded files (oiv-delimited.tsv prints 0 for those)
#   block_size  preferred block size of a file (0 for directories)
#   file_id     the inode id
#   children    number of children of a directory
#   symlink     target string, present on SYMLINK only; the walk never follows it
#   flags       present when non-empty: any of "acl", "ec", "enc", "snapshottable"
# The walk uses GETFILESTATUS for the root and LISTSTATUS for each directory it meets; the
# .snapshot directories are never entered, so snapshot-only paths cannot appear.
#
# meta.json keys: hadoop_version, image (the pinned image reference), variant, datanodes,
# settings (the extra hdfs-site.xml properties of the variant), fsimage_name (e.g.
# "fsimage_0000000000000000123"), fsimage_txid (that name's number), seen_txid, fsimage_sha256,
# fsimage_codec and fsimage_sections (the image's own FileSummary: ondisk version, layout
# version, codec, section names with offsets and lengths: the proof of compression and of
# INODE_SUB / INODE_DIR_SUB sub-sections), fsimage_mtime_ms (the file's mtime on the NameNode,
# the only wall-clock time tied to the checkpoint: stat of the file, not part of the image), fetchimage_matches (whether
# hdfs dfsadmin -fetchImage returned the same bytes), last_written_txid_before and _after (the
# NameNode's last written transaction id before and after the live walk: equal, or the walk is
# not of the saved state; it is one more than fsimage_txid, the START_LOG_SEGMENT that
# saveNamespace writes), fetch_completed_at (UTC, ISO 8601, after the copy-out), counts (files, dirs
# excluding the root, symlinks, total_length, the root being in live-listing.jsonl but not in
# these counts), open_files (the two files left under construction: bytes the client wrote,
# the length live-listing.jsonl reports, and the length and block count in oiv-delimited.tsv),
# accesstime_precision_ms, rejected_names (what HDFS refused and the message),
# and cases (one entry per special case: status done or not-possible, a detail and its paths).
#
# KEEP=1 leaves the containers and network running (printed on exit). WIDE=N sets the number of
# zero-length files in /wide (default 3000; the checked-in fixtures use 500). IMAGE overrides
# the pinned image, for trying another Hadoop. Needs docker, bash, jq and sha256sum on the
# host; everything else runs inside the Hadoop image.
set -Eeuo pipefail

# apache/hadoop:3.4.3, the newest 3.4.x on Docker Hub. linux/amd64 only.
IMAGE=${IMAGE:-apache/hadoop@sha256:127774dadab40ce84df7ac668a7a8c99945688b3fe336f1388f4477ca33e1529}
WIDE=${WIDE:-3000}
ALL_VARIANTS=(plain compressed parallel ec)

if [[ $# -lt 1 ]]; then
  echo "usage: hdfs-local.sh OUTDIR [plain|compressed|parallel|ec ...]" >&2
  exit 2
fi
mkdir -p "$1"
out=$(cd "$1" && pwd)
shift
variants=("$@")
[[ ${#variants[@]} -gt 0 ]] || variants=("${ALL_VARIANTS[@]}")
for v in "${variants[@]}"; do
  [[ " ${ALL_VARIANTS[*]} " == *" $v "* ]] || { echo "hdfs-local: unknown variant $v" >&2; exit 2; }
done
[[ $WIDE =~ ^[0-9]+$ ]] || { echo "hdfs-local: WIDE must be a number" >&2; exit 2; }

trap 'echo "hdfs-local: failed (line $LINENO) in variant ${variant:-?}" >&2; exit 3' ERR
RUN=hdfs-local-$$
NET=$RUN
NN=$RUN-nn
LABEL=swath.hdfs-local=$RUN
work=$(mktemp -d)

# On every way out: the containers and the network, KEEP=1 aside.
cleanup() {
  if [[ ${KEEP:-} == 1 ]]; then
    echo "hdfs-local: containers $RUN-* and network $NET left running (docker rm -f \$(docker ps -aq --filter label=$LABEL); docker network rm $NET)" >&2
  else
    remove_cluster
  fi
  rm -rf -- "$work"
}
trap cleanup EXIT

remove_cluster() {
  local ids
  ids=$(docker ps -aq --filter "label=$LABEL")
  if [[ -n $ids ]]; then
    # shellcheck disable=SC2086 # one id per word
    docker rm -f $ids > /dev/null 2>&1 || true
  fi
  docker network rm "$NET" > /dev/null 2>&1 || true
}

# nn CMD...: a command inside the NameNode container (as the HDFS superuser, "hadoop").
nn() { docker exec "$NN" "$@"; }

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

# start_cluster VARIANT DATANODES SETTING...: a fresh NameNode and DataNodes; waits until usable.
start_cluster() {
  local variant=$1 ndn=$2
  shift 2
  remove_cluster
  docker network create --label "$LABEL" "$NET" > /dev/null
  # Shared by the DataNodes too: their WebHDFS front end writes as an HDFS client of this config.
  local common=(
    -e "CORE-SITE.XML_fs.defaultFS=hdfs://$NN:8020"
    -e "HDFS-SITE.XML_dfs.replication=1"
    -e "HDFS-SITE.XML_dfs.blocksize=1048576"
    -e "HDFS-SITE.XML_dfs.client.block.write.replace-datanode-on-failure.enable=false"
  )
  local envs=(
    "${common[@]}"
    -e "HDFS-SITE.XML_dfs.namenode.fs-limits.min-block-size=1024"
    -e "HDFS-SITE.XML_dfs.webhdfs.enabled=true"
    -e "HDFS-SITE.XML_dfs.namenode.rpc-bind-host=0.0.0.0"
    -e "HDFS-SITE.XML_dfs.namenode.http-bind-host=0.0.0.0"
    -e "HDFS-SITE.XML_dfs.namenode.name.dir=file:///tmp/nn"
    -e "HDFS-SITE.XML_dfs.namenode.safemode.extension=0"
  )
  local kv
  for kv in "$@"; do envs+=(-e "HDFS-SITE.XML_$kv"); done
  docker create --name "$NN" --hostname "$NN" --network "$NET" --label "$LABEL" "${envs[@]}" \
    -e ENSURE_NAMENODE_DIR=/tmp/nn -e BYTEMAN_SCRIPT=/tmp/symlinks.btm \
    "$IMAGE" hdfs namenode > /dev/null
  docker cp "$work/symlinks.btm" "$NN:/tmp/symlinks.btm"
  docker start "$NN" > /dev/null
  local i live
  for ((i = 1; i <= ndn; i++)); do
    docker run -d --name "$RUN-dn$i" --hostname "$RUN-dn$i" --network "$NET" --label "$LABEL" \
      "${common[@]}" -e "HDFS-SITE.XML_dfs.datanode.data.dir=file:///tmp/dn" "$IMAGE" hdfs datanode > /dev/null
  done
  for ((i = 1; i <= 180; i++)); do
    live=$(nn bash -c "curl -sf 'http://$NN:9870/jmx?qry=Hadoop:service=NameNode,name=FSNamesystemState' | jq -r '.beans[0].NumLiveDataNodes'" 2> /dev/null || true)
    if [[ ${live:-0} =~ ^[0-9]+$ && ${live:-0} -ge $ndn ]]; then
      nn hdfs dfsadmin -safemode wait > /dev/null
      nn hdfs dfs -ls / > /dev/null
      return 0
    fi
    sleep 1
  done
  docker logs "$NN" 2>&1 | tail -n 30 >&2
  echo "hdfs-local: the $variant cluster did not come up" >&2
  return 1
}

# The namespace. Python 3 inside the NameNode container; WebHDFS for everything WebHDFS can do,
# the hdfs CLI for quotas and erasure-coding policies. Prints the case report as one JSON object.
build_namespace() {
  docker exec -i -e PYTHONUTF8=1 -e "WIDE=$WIDE" -e "EC=$1" -e "NN_HTTP=http://$NN:9870" "$NN" python3 - << 'PY'
import json, os, subprocess, sys, urllib.error, urllib.parse, urllib.request
from concurrent.futures import ThreadPoolExecutor

HTTP = os.environ["NN_HTTP"]
WIDE = int(os.environ["WIDE"])
EC = os.environ["EC"] == "1"
cases, rejected = {}, {}


class Rejected(Exception):
    pass


def call(method, path, op, user="hadoop", data=None, url=None, **params):
    if url is None:
        q = {"op": op, "user.name": user}
        q.update({k: str(v) for k, v in params.items()})
        url = "%s/webhdfs/v1%s?%s" % (HTTP, urllib.parse.quote(path, safe="/"), urllib.parse.urlencode(q))
    req = urllib.request.Request(url, data=data, method=method)
    if data is not None:
        req.add_header("Content-Type", "application/octet-stream")
    try:
        with urllib.request.urlopen(req, timeout=120) as r:
            body = r.read()
    except urllib.error.HTTPError as e:
        try:
            msg = json.loads(e.read())["RemoteException"]
            raise Rejected("%s: %s" % (msg["exception"], msg["message"]))
        except (ValueError, KeyError):
            raise Rejected("HTTP %d" % e.code)
    return json.loads(body) if body else {}


def ascii_url(u):
    # the DataNode's redirect carries the path as raw UTF-8
    return urllib.parse.quote(u, safe="%/:?&=+;,@!$'()*#[]~")


def mkdir(path, user="hadoop", perm=None):
    kw = {"permission": perm} if perm else {}
    return call("PUT", path, "MKDIRS", user, **kw)


def write(path, data=b"", user="hadoop", **params):
    """Create a file; the NameNode names a DataNode, the bytes go there."""
    loc = call("PUT", path, "CREATE", user, noredirect="true", overwrite="false", **params)["Location"]
    call("PUT", None, None, data=data, url=ascii_url(loc))


def append(path, data, user="hadoop"):
    loc = call("POST", path, "APPEND", user, noredirect="true")["Location"]
    call("POST", None, None, data=data, url=ascii_url(loc))


def blob(n, seed=0):
    return bytes((i * 7 + seed) & 255 for i in range(n))


def hdfs(*args):
    r = subprocess.run(["hdfs", *args], capture_output=True, text=True)
    if r.returncode:
        raise RuntimeError("hdfs %s: %s" % (" ".join(args), (r.stderr.strip().splitlines() or [""])[0][:300]))


def case(name, fn, paths, expect):
    try:
        detail = fn()
        cases[name] = {"status": "done", "paths": paths, "expect": expect}
        if detail:
            cases[name]["detail"] = detail
    except Exception as e:  # recorded, and reported: a missing case must be visible
        cases[name] = {"status": "not-possible", "paths": paths, "detail": "%s: %s" % (type(e).__name__, e)}


# 1. empty, deep and wide
def empty_dirs():
    mkdir("/empty")
    mkdir("/empty-parent/empty-child")
    mkdir("/empty-parent/empty-child/leaf")


def deep():
    p = "/deep" + "".join("/d%02d" % i for i in range(1, 36))
    mkdir(p)
    write(p + "/leaf.txt", b"deep leaf\n")


def wide():
    mkdir("/wide")
    with ThreadPoolExecutor(8) as ex:
        list(ex.map(lambda i: write("/wide/f%05d" % i), range(1, WIDE + 1)))


case("empty-dirs", empty_dirs, ["/empty", "/empty-parent/empty-child", "/empty-parent/empty-child/leaf"],
     "all three directories are listed, with no children")
case("deep", deep, ["/deep/d01/.../d35/leaf.txt"], "35 nested directories and a 10-byte file at the bottom")
case("wide", wide, ["/wide/f00001 ... /wide/f%05d" % WIDE], "%d zero-length files in one directory" % WIDE)

# 2. names
NAMES_FILES = [
    "a-b", "a.b", "a0", "part-001", "part.txt", "z", "Z", "_x", ".hidden", "~t", "=eq", "@at", "&amp",
    "a<b", "a>b", "a|b", "$dollar", "caret^", "hash#x", "semi;x", "q\"uote", "ap'os", "back\\slash",
    "*star", "?q", "[br]", "{cb}", "pct%41", "100%", "%2F", "plus+x", "a b+c", "sp ace", " lead", "trail ",
    "é", "é", "ÿ", "日本", "\U0001F600", "ｘ", "", "�", "\u0001ctl", "\x7fdel",
    "tab\there", "nl\nhere", "cr\rhere", "mixed\t\n\\x", "...", "..x", ".snapx", "dir-ish.d",
]


def names():
    mkdir("/names/a")
    mkdir("/names/part")
    write("/names/a/b")
    write("/names/a/x")
    write("/names/part/x")
    for n in NAMES_FILES:
        write("/names/" + n)


case("names", names, ["/names/..."],
     "every name is listed exactly as created; a and part are directories, a-b a.b a0 part-001 part.txt are files")


def rejects():
    mkdir("/rejects")
    for label, path in [
        ("colon", "/rejects/c:olon"), ("dot-component", "/rejects/dot/./y"), ("dotdot-component", "/rejects/dotdot/../y"),
        (".snapshot", "/rejects/.snapshot"), (".reserved", "/.reserved/q"), ("double-slash", "/rejects//ds"),
    ]:
        try:
            mkdir(path)
            rejected[label] = "accepted: %s" % json.dumps(path)
        except Rejected as e:
            rejected[label] = str(e)
    # a name that is not UTF-8 cannot be stored: the NameNode decodes the URL with replacement
    call("PUT", None, None, url="%s/webhdfs/v1/rejects/bad%%FF?op=MKDIRS&user.name=hadoop" % HTTP)
    rejected["invalid-utf8"] = "accepted as /rejects/bad\\ufffd (EF BF BD): the bytes FF were replaced"


rejects()


# 3. real bytes and replication
def data():
    mkdir("/data")
    write("/data/small.txt", b"hello hdfs\n")
    write("/data/empty.txt")
    write("/data/multi.bin", blob(2621440), blocksize=1048576)  # 1 MiB + 1 MiB + 512 KiB
    write("/data/exact-block.bin", blob(1048576, 5), blocksize=1048576)
    write("/data/rep1.txt", b"one\n", replication=1)
    write("/data/rep2.txt", b"two\n", replication=2)
    write("/data/rep3.txt", b"three\n", replication=3)
    write("/data/setrep.txt", b"later\n")
    call("PUT", "/data/setrep.txt", "SETREPLICATION", replication=2)
    write("/data/bs4k.bin", blob(10000, 9), blocksize=4096)  # 3 blocks of 4096, 4096, 1808


case("data", data, ["/data/small.txt", "/data/multi.bin", "/data/exact-block.bin", "/data/bs4k.bin"],
     "multi.bin is 2621440 bytes in 3 blocks, exact-block.bin 1048576, bs4k.bin 10000 in 3 blocks of 4096")
cases["replication"] = {"status": "done", "paths": ["/data/rep1.txt", "/data/rep2.txt", "/data/rep3.txt", "/data/setrep.txt"],
                        "expect": "replication 1, 2, 3 and 2 (set after creation)"}

# 8. owners, groups, modes, quotas, ACL, xattr
def perms():
    mkdir("/perm")
    for user, group, mode in [("alice", "eng", "750"), ("bob", "ops", "700"), ("carol", "eng", "775")]:
        mkdir("/perm/" + user)
        call("PUT", "/perm/" + user, "SETOWNER", owner=user, group=group)
        call("PUT", "/perm/" + user, "SETPERMISSION", permission=mode)
    write("/perm/alice/report.txt", b"alice\n", user="alice")
    call("PUT", "/perm/alice/report.txt", "SETPERMISSION", permission="640")
    write("/perm/bob/secret.txt", b"bob\n", user="bob")
    call("PUT", "/perm/bob/secret.txt", "SETPERMISSION", permission="0")
    write("/perm/carol/shared.txt", b"carol\n", user="carol")
    call("PUT", "/perm/carol/shared.txt", "SETOWNER", owner="carol", group="eng")
    call("PUT", "/perm/carol/shared.txt", "SETPERMISSION", permission="777")
    mkdir("/perm/tmp")
    call("PUT", "/perm/tmp", "SETPERMISSION", permission="1777")
    write("/perm/tmp/by-dave.txt", b"dave\n", user="dave")
    call("PUT", "/perm/tmp/by-dave.txt", "SETOWNER", owner="dave", group="users")
    write("/perm/odd-owner.txt", b"x\n")
    call("PUT", "/perm/odd-owner.txt", "SETOWNER", owner="svc.user@EXAMPLE", group="grp-with-dash")
    # setuid/setgid do not exist in HDFS: WebHDFS takes only 0-1777, the CLI only a 1 or 0 as the fourth digit
    for how, run in (("webhdfs", lambda: call("PUT", "/perm/carol", "SETPERMISSION", permission="2775")),
                     ("cli", lambda: hdfs("dfs", "-chmod", "2775", "/perm/carol"))):
        try:
            run()
            rejected["setgid-chmod-" + how] = "accepted"
        except (Rejected, RuntimeError) as e:
            rejected["setgid-chmod-" + how] = str(e)


case("permissions", perms, ["/perm/alice", "/perm/bob", "/perm/carol", "/perm/tmp", "/perm/bob/secret.txt", "/perm/carol/shared.txt"],
     "alice:eng 750, bob:ops 700, carol:eng 775 (setgid cannot be set), /perm/tmp 1777 (sticky), secret.txt mode 0, shared.txt 777, odd-owner.txt owner svc.user@EXAMPLE")


def quotas():
    mkdir("/quota/ns")
    mkdir("/quota/space")
    write("/quota/ns/f1", b"q\n")
    write("/quota/space/f2", blob(300000))
    hdfs("dfsadmin", "-setQuota", "1000", "/quota/ns")
    hdfs("dfsadmin", "-setSpaceQuota", "10g", "/quota/space")


case("quotas", quotas, ["/quota/ns", "/quota/space"], "listed as ordinary directories; quotas change neither lengths nor counts")


def acl_xattr():
    mkdir("/acl")
    write("/acl/with-acl.txt", b"acl\n")
    call("PUT", "/acl/with-acl.txt", "MODIFYACLENTRIES", aclspec="user:alice:rwx,group:eng:r--")
    call("PUT", "/acl/with-acl.txt", "SETXATTR", **{"xattr.name": "user.origin", "xattr.value": "0x68656c6c6f", "flag": "CREATE"})
    call("PUT", "/acl", "MODIFYACLENTRIES", aclspec="default:user:bob:r-x")
    call("PUT", "/acl", "SETXATTR", **{"xattr.name": "user.dirnote", "xattr.value": "\"d\"", "flag": "CREATE"})
    write("/acl/inherits.txt", b"inherited default acl\n")


case("acl-xattr", acl_xattr, ["/acl", "/acl/with-acl.txt", "/acl/inherits.txt"],
     "listed as ordinary entries; the ACL changes only the permission's group bits and the acl flag")

# times: exact milliseconds, including ones OIV Delimited cannot print
def times():
    mkdir("/times")
    for name, mt, at in [
        ("epoch-zero", 0, 0), ("one-ms", 1, 1), ("y1999-last-ms", 946684799999, 946684799999),
        ("y2000-first-ms", 946684800001, 946684800001), ("y2100", 4102444800123, 4102444800123),
        ("subminute", 1700000000123, 1700000059987), ("atime-differs", 1700000000000, 1650000000000),
    ]:
        write("/times/" + name, b"t\n")
        call("PUT", "/times/" + name, "SETTIMES", modificationtime=mt, accesstime=at)


case("times", times, ["/times/*"], "mtime/atime exactly as set, in epoch milliseconds (e.g. subminute 1700000000123 / 1700000059987)")

# 4. snapshots
def snapshots():
    mkdir("/outside")
    mkdir("/snap/dir")
    mkdir("/snap/dirold/sub")
    mkdir("/snap/gone-dir/b")
    mkdir("/snap/dir2")
    for p in ["/snap/dir/deleted.txt", "/snap/dir/kept.txt", "/snap/renamed-before.txt", "/snap/moved-out.txt",
              "/snap/dirold/c1.txt", "/snap/dirold/sub/c2.txt", "/snap/ren-del.txt", "/snap/gone-dir/a.txt",
              "/snap/gone-dir/b/c.txt", "/snap/dir/xdir-mover.txt"]:
        write(p, ("content of " + p + "\n").encode())
    write("/snap/modified.txt", blob(100, 3))
    write("/snap/untouched.txt", b"untouched\n")
    call("PUT", "/snap", "ALLOWSNAPSHOT")
    call("PUT", "/snap", "CREATESNAPSHOT", snapshotname="s1")
    call("DELETE", "/snap/dir/deleted.txt", "DELETE")  # (a)
    call("PUT", "/snap/renamed-before.txt", "RENAME", destination="/snap/renamed-after.txt")  # (b)
    call("PUT", "/snap/moved-out.txt", "RENAME", destination="/outside/moved-out.txt")  # (c)
    call("PUT", "/snap/dirold", "RENAME", destination="/snap/dirnew")  # (d)
    append("/snap/modified.txt", blob(200, 4))  # (e)
    call("PUT", "/snap/ren-del.txt", "RENAME", destination="/snap/ren-del-new.txt")  # renamed, then deleted
    call("DELETE", "/snap/ren-del-new.txt", "DELETE")
    call("DELETE", "/snap/gone-dir", "DELETE", recursive="true")  # a directory with children, deleted
    call("PUT", "/snap/dir/xdir-mover.txt", "RENAME", destination="/snap/dir2/xdir-moved.txt")  # across directories
    write("/snap/new-after-s1.txt", b"new\n")
    call("PUT", "/snap", "CREATESNAPSHOT", snapshotname="s2")  # (f)
    write("/snap/new-after-s2.txt", b"new2\n")
    call("PUT", "/snap", "CREATESNAPSHOT", snapshotname="s3")
    call("DELETE", "/snap", "DELETESNAPSHOT", snapshotname="s2")
    # a second snapshottable directory whose OLDEST snapshot goes away
    mkdir("/snap2")
    write("/snap2/only-in-s1.txt", b"1\n")
    write("/snap2/in-both.txt", b"both\n")
    call("PUT", "/snap2", "ALLOWSNAPSHOT")
    call("PUT", "/snap2", "CREATESNAPSHOT", snapshotname="s1")
    call("DELETE", "/snap2/only-in-s1.txt", "DELETE")
    write("/snap2/created-after-s1.txt", b"c\n")
    call("PUT", "/snap2", "CREATESNAPSHOT", snapshotname="s2")
    call("PUT", "/snap2/in-both.txt", "RENAME", destination="/snap2/in-both-renamed.txt")
    call("DELETE", "/snap2", "DELETESNAPSHOT", snapshotname="s1")


case("snapshots", snapshots,
     ["/snap/dir/deleted.txt", "/snap/renamed-before.txt", "/snap/moved-out.txt", "/snap/dirold", "/snap/modified.txt",
      "/snap/ren-del.txt", "/snap/gone-dir", "/snap/dir/xdir-mover.txt", "/snap2/only-in-s1.txt", "/snap2/in-both.txt"],
     "live: deleted.txt, renamed-before.txt, dirold/**, ren-del*.txt, gone-dir/**, xdir-mover.txt and only-in-s1.txt are absent; "
     "renamed-after.txt, /outside/moved-out.txt, dirnew/{c1.txt,sub/c2.txt}, dir2/xdir-moved.txt, in-both-renamed.txt exist once; "
     "modified.txt is 300 bytes")

# 5. symlinks
def symlinks():
    mkdir("/link")
    call("PUT", "/link/to-file", "CREATESYMLINK", destination="/data/small.txt", createParent="true")
    call("PUT", "/link/to-dir", "CREATESYMLINK", destination="/deep", createParent="true")
    call("PUT", "/link/dangling", "CREATESYMLINK", destination="/does/not/exist", createParent="true")
    try:
        call("PUT", "/link/relative", "CREATESYMLINK", destination="../data/small.txt", createParent="true")
        rejected["symlink-relative-target"] = "accepted"
    except Rejected as e:
        rejected["symlink-relative-target"] = str(e)  # WebHDFS wants an absolute destination


case("symlinks", symlinks, ["/link/to-file", "/link/to-dir", "/link/dangling"],
     "3 SYMLINK entries; targets are strings and are never followed (to-dir does not list /deep's children)")

# 7. erasure coding
if EC:
    def ec():
        hdfs("ec", "-enablePolicy", "-policy", "XOR-2-1-1024k")
        mkdir("/ec")
        hdfs("ec", "-setPolicy", "-path", "/ec", "-policy", "XOR-2-1-1024k")
        write("/ec/striped.bin", blob(2621440, 11), blocksize=1048576)
        write("/ec/small.bin", b"tiny\n")
        write("/ec/empty.bin")
        write("/ec/exact-stripe.bin", blob(2097152, 13), blocksize=1048576)
        mkdir("/ec/sub")
        write("/ec/sub/inherits.bin", blob(1500000, 17), blocksize=1048576)

    case("erasure-coding", ec, ["/ec/striped.bin", "/ec/small.bin", "/ec/empty.bin", "/ec/exact-stripe.bin", "/ec/sub/inherits.bin"],
         "files with ecBit; logical lengths 2621440, 5, 0, 2097152, 1500000; repl 1 in live-listing, 0 in oiv-delimited")

# 6. the open file is made by the caller (it must stay open); everything above is closed
mkdir("/uc")
write("/uc/closed.log", b"closed\n")
print(json.dumps({"cases": cases, "rejected_names": rejected}))
PY
}

# open_files: leave /uc/open.log (1.5 MiB written) and /uc/open-small.log (100000 bytes written)
# under construction: clients whose stdin stays open (FIFOs held by the shell). Waits until the
# NameNode shows the first full block of open.log and the existence of open-small.log.
open_files() {
  docker exec -d "$NN" bash -c '
    for n in open:1572864 open-small:100000; do
      f=/tmp/uc-${n%%:*}.fifo; rm -f "$f"; mkfifo "$f"
      exec {fd}<> "$f"
      hdfs dfs -appendToFile - "/uc/${n%%:*}.log" <&"$fd" > "/tmp/uc-${n%%:*}.log" 2>&1 &
      head -c "${n##*:}" /dev/zero >&"$fd"
    done
    sleep 100000'
  local i len small
  for ((i = 1; i <= 60; i++)); do
    len=$(nn curl -sf "http://$NN:9870/webhdfs/v1/uc/open.log?op=GETFILESTATUS" 2> /dev/null | jq -r '.FileStatus.length // empty' || true)
    small=$(nn curl -sf "http://$NN:9870/webhdfs/v1/uc/open-small.log?op=GETFILESTATUS" 2> /dev/null | jq -r '.FileStatus.type // empty' || true)
    if [[ -n $len && $len -ge 1048576 && $small == FILE ]]; then
      return 0
    fi
    sleep 1
  done
  nn bash -c 'cat /tmp/uc-*.log' >&2 || true
  echo "hdfs-local: the open files did not show up (open.log length ${len:-none}, open-small.log ${small:-none})" >&2
  return 1
}

# live_listing: the oracle, on stdout (see the header). Run inside the NameNode container.
live_listing() {
  docker exec -i -e PYTHONUTF8=1 -e "NN_HTTP=http://$NN:9870" "$NN" python3 - << 'PY'
import json, os, sys, urllib.parse, urllib.request
from concurrent.futures import ThreadPoolExecutor

HTTP = os.environ["NN_HTTP"]


def get(path, op):
    url = "%s/webhdfs/v1%s?op=%s&user.name=hadoop" % (HTTP, urllib.parse.quote(path, safe="/"), op)
    with urllib.request.urlopen(url, timeout=120) as r:
        return json.loads(r.read())


def rec(path, st):
    r = {
        "path": path, "type": st["type"], "length": st["length"], "mtime_ms": st["modificationTime"],
        "atime_ms": st["accessTime"], "perm": st["permission"], "owner": st["owner"], "group": st["group"],
        "repl": st["replication"], "block_size": st["blockSize"], "file_id": st["fileId"],
    }
    if st["type"] == "DIRECTORY":
        r["children"] = st.get("childrenNum", 0)
    if st["type"] == "SYMLINK":
        r["symlink"] = st.get("symlink")
    flags = [f for f, k in (("acl", "aclBit"), ("ec", "ecBit"), ("enc", "encBit"), ("snapshottable", "snapshotEnabled")) if st.get(k)]
    if flags:
        r["flags"] = flags
    return r


root = get("/", "GETFILESTATUS")["FileStatus"]
rows = [rec("/", root)]
level = ["/"]
while level:
    def ls(d):
        return d, get(d, "LISTSTATUS")["FileStatuses"]["FileStatus"]

    with ThreadPoolExecutor(8) as ex:
        results = list(ex.map(ls, level))
    level = []
    for d, entries in results:
        for st in entries:
            p = ("" if d == "/" else d) + "/" + st["pathSuffix"]
            rows.append(rec(p, st))
            if st["type"] == "DIRECTORY":  # never a symlink: a link is not followed
                level.append(p)
rows.sort(key=lambda r: r["path"].encode("utf-8"))
for r in rows:
    sys.stdout.write(json.dumps(r, ensure_ascii=False, separators=(",", ":")) + "\n")
PY
}

# image_summary FILE: the fsimage's own FileSummary (the last 4 bytes give its length; protobuf).
image_summary() {
  docker exec -i "$NN" python3 - "$1" << 'PY'
import json, struct, sys


def varint(b, i):
    n = s = 0
    while True:
        c = b[i]
        i += 1
        n |= (c & 0x7F) << s
        s += 7
        if not c & 0x80:
            return n, i


def fields(b):
    i = 0
    while i < len(b):
        key, i = varint(b, i)
        f, w = key >> 3, key & 7
        if w == 0:
            v, i = varint(b, i)
        elif w == 2:
            n, i = varint(b, i)
            v, i = b[i:i + n], i + n
        elif w == 5:
            v, i = b[i:i + 4], i + 4
        elif w == 1:
            v, i = b[i:i + 8], i + 8
        else:
            raise SystemExit("unexpected wire type %d" % w)
        yield f, v


d = open(sys.argv[1], "rb").read()
n = struct.unpack(">I", d[-4:])[0]
s = {"magic": d[:8].decode("ascii", "replace"), "ondisk_version": None, "layout_version": None, "codec": "", "sections": []}
body = d[-4 - n:-4]  # written delimited: a varint length first, which the 4-byte trailer includes
_, k = varint(body, 0)
for f, v in fields(body[k:]):
    if f == 1:
        s["ondisk_version"] = v
    elif f == 2:
        s["layout_version"] = v - (1 << 64 if v >= 1 << 63 else 1 << 32 if v >= 1 << 31 else 0)
    elif f == 3:
        s["codec"] = v.decode()
    elif f == 4:
        sec = {k: x for k, x in ((("name", "length", "offset")[ff - 1], (xx.decode() if ff == 1 else xx)) for ff, xx in fields(v))}
        s["sections"].append(sec)
print(json.dumps(s))
PY
}

# export_variant VARIANT: quiesce, copy out, build the oracles, write meta.json.
export_variant() {
  local variant=$1 dest=$out/$1
  local cur=/tmp/nn/current
  rm -rf -- "$dest"
  mkdir -p "$dest"
  nn hdfs dfsadmin -safemode enter > /dev/null
  nn hdfs dfsadmin -saveNamespace > /dev/null
  local img
  img=$(nn bash -c "ls -1 $cur | grep -E '^fsimage_[0-9]+\$' | sort | tail -n 1")
  [[ -n $img ]] || { echo "hdfs-local: no fsimage in $cur" >&2; return 1; }
  local txid_before txid_after
  txid_before=$(nn curl -sf "http://$NN:9870/jmx?qry=Hadoop:service=NameNode,name=NameNodeInfo" | jq -r '.beans[0].JournalTransactionInfo | fromjson | .LastAppliedOrWrittenTxId')
  nn bash -c "cd $cur && md5sum -c $img.md5" > /dev/null
  docker cp "$NN:$cur/$img" "$dest/fsimage"
  docker cp "$NN:$cur/VERSION" "$dest/VERSION"
  local seen
  seen=$(nn cat "$cur/seen_txid")
  local mtime_ms
  mtime_ms=$(nn stat -c %.3Y "$cur/$img" | tr -d .)
  # the same checkpoint, fetched over HTTP as a standby or a backup tool would
  nn bash -c 'rm -rf /tmp/fetched; mkdir /tmp/fetched; hdfs dfsadmin -fetchImage /tmp/fetched' > /dev/null 2>&1
  local fetched_sha local_sha
  fetched_sha=$(nn bash -c 'sha256sum /tmp/fetched/* | cut -d" " -f1' || true)
  local_sha=$(sha256sum "$dest/fsimage" | cut -d' ' -f1)
  nn hdfs oiv -p Delimited -i "$cur/$img" -o /tmp/oiv-delimited.tsv > /dev/null 2>&1
  nn hdfs oiv -p XML -i "$cur/$img" -o /tmp/oiv.xml > /dev/null 2>&1
  docker cp "$NN:/tmp/oiv-delimited.tsv" "$dest/oiv-delimited.tsv"
  docker cp "$NN:/tmp/oiv.xml" "$dest/oiv.xml"
  live_listing > "$dest/live-listing.jsonl"
  txid_after=$(nn curl -sf "http://$NN:9870/jmx?qry=Hadoop:service=NameNode,name=NameNodeInfo" | jq -r '.beans[0].JournalTransactionInfo | fromjson | .LastAppliedOrWrittenTxId')
  [[ $txid_before == "$txid_after" ]] || echo "hdfs-local: warning: txid moved during the walk ($txid_before -> $txid_after)" >&2
  # the open files as OIV Delimited prints them (their names need no quoting)
  local oiv_uc
  oiv_uc=$(awk -F'\t' '$1 ~ /^\/uc\/open/ {printf "%s{\"%s\":{\"length\":%s,\"blocks\":%s}}\n", "", $1, $7, $6}' "$dest/oiv-delimited.tsv" | jq -s 'add')
  local summary
  summary=$(image_summary "$cur/$img")
  local completed
  completed=$(date -u +%Y-%m-%dT%H:%M:%S.%3NZ)
  local version
  version=$(nn hadoop version | sed -n '1s/^Hadoop //p')
  local precision
  precision=$(nn hdfs getconf -confKey dfs.namenode.accesstime.precision)
  local settings
  settings=$(printf '%s\n' "${SETTINGS[@]+"${SETTINGS[@]}"}" | jq -R 'select(length>0) | split("=") | {(.[0]): .[1]}' | jq -s 'add // {}')
  jq -n \
    --arg version "$version" --arg image "$IMAGE" --arg variant "$variant" --argjson dns "$NDN" \
    --argjson settings "$settings" --arg name "$img" --arg seen "$seen" --arg sha "$local_sha" \
    --argjson summary "$summary" --argjson mtime "$mtime_ms" --argjson fetchmatch "$([[ $fetched_sha == "$local_sha" ]] && echo true || echo false)" \
    --arg tb "$txid_before" --arg ta "$txid_after" --arg completed "$completed" --argjson precision "$precision" \
    --argjson build "$BUILD_REPORT" --argjson wide "$WIDE" \
    --slurpfile live "$dest/live-listing.jsonl" --argjson oivuc "$oiv_uc" '
    ($live | map(select(.path != "/"))) as $l |
    {
      hadoop_version: $version, image: $image, variant: $variant, datanodes: $dns, settings: $settings,
      wide_files: $wide,
      fsimage_name: $name, fsimage_txid: ($name | ltrimstr("fsimage_") | tonumber), seen_txid: ($seen | tonumber),
      fsimage_sha256: $sha, fsimage_codec: $summary.codec, fsimage_sections: $summary,
      fsimage_mtime_ms: $mtime, fetchimage_matches: $fetchmatch,
      last_written_txid_before: ($tb | tonumber), last_written_txid_after: ($ta | tonumber),
      fetch_completed_at: $completed, accesstime_precision_ms: $precision,
      counts: {
        files: ($l | map(select(.type == "FILE")) | length),
        dirs: ($l | map(select(.type == "DIRECTORY")) | length),
        symlinks: ($l | map(select(.type == "SYMLINK")) | length),
        total_length: ($l | map(.length) | add)
      },
      open_files: [
        {path: "/uc/open.log", written_bytes: 1572864},
        {path: "/uc/open-small.log", written_bytes: 100000}
      ] | map(. + {
        live_length: ($l | map(select(.path == "/uc/open.log" or .path == "/uc/open-small.log")) | map({(.path): .length}) | add)[.path],
        oiv_length: $oivuc[.path].length, oiv_blocks: $oivuc[.path].blocks}),
      rejected_names: $build.rejected_names, cases: $build.cases
    }' > "$dest/meta.json"
  nn rm -rf /tmp/fetched /tmp/oiv-delimited.tsv /tmp/oiv.xml
  # one line per variant
  jq -r --arg v "$variant" '"hdfs-local: \($v) \(.fsimage_name) codec=\(.fsimage_codec | if . == "" then "none" else . end) sections=\(.fsimage_sections.sections | length) files=\(.counts.files) dirs=\(.counts.dirs) symlinks=\(.counts.symlinks) bytes=\(.counts.total_length) cases_not_possible=\([.cases[] | select(.status != "done")] | length)"' "$dest/meta.json"
}

for variant in "${variants[@]}"; do
  SETTINGS=()
  NDN=1
  EC=0
  case $variant in
    plain) ;;
    compressed) SETTINGS=(dfs.image.compress=true) ;;
    # 2 inodes per sub-section is far below the real threshold (1,000,000), so a few hundred
    # inodes still write INODE_SUB and INODE_DIR_SUB entries.
    parallel) SETTINGS=(dfs.image.parallel.load=true dfs.image.parallel.target.sections=6
      dfs.image.parallel.inode.threshold=10 dfs.image.parallel.threads=2) ;;
    ec) NDN=3 EC=1 ;;
  esac
  start_cluster "$variant" "$NDN" "${SETTINGS[@]+"${SETTINGS[@]}"}"
  BUILD_REPORT=$(build_namespace "$EC")
  open_files
  export_variant "$variant"
  [[ ${KEEP:-} == 1 ]] || remove_cluster
done
