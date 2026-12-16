#!/usr/bin/env python3
# Copyright 2026 Varve Systems Ltd
# SPDX-License-Identifier: Apache-2.0
"""The NameNode side of scripts/ci/hdfs-local.sh, run inside the NameNode container.

  hdfs-local.py build        build the namespace; print the case report as one JSON object
  hdfs-local.py listing      print live-listing.jsonl, the WebHDFS walk (the script's header)
  hdfs-local.py check OIV LISTING PATH:BLOCKS...
                             check the two oracles agree; print open_files for meta.json

WebHDFS for everything WebHDFS can do, the hdfs CLI for quotas, erasure-coding policies and
one path WebHDFS cannot carry. NN_HTTP is the NameNode's HTTP address; WIDE and EC configure
build.
"""
import json
import os
import subprocess
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from concurrent.futures import ThreadPoolExecutor

HTTP = os.environ.get("NN_HTTP", "")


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


def get(path, op):
    return call("GET", path, op)


# The namespace (build).

def ascii_url(u):
    # the DataNode's redirect carries the path as raw UTF-8
    return urllib.parse.quote(u, safe="%/:?&=+;,@!$'()*#[]~")


def mkdir(path, user="hadoop", perm=None):
    kw = {"permission": perm} if perm else {}
    return call("PUT", path, "MKDIRS", user, **kw)


def write(path, data=b"", user="hadoop", **params):
    """Create a file (and its parents); the NameNode names a DataNode, the bytes go there."""
    loc = call("PUT", path, "CREATE", user, noredirect="true", overwrite="false", **params)["Location"]
    call("PUT", None, None, data=data, url=ascii_url(loc))


def append(path, data, user="hadoop"):
    loc = call("POST", path, "APPEND", user, noredirect="true")["Location"]
    call("POST", None, None, data=data, url=ascii_url(loc))


def mv(src, dst):
    if not call("PUT", src, "RENAME", destination=dst)["boolean"]:
        raise RuntimeError("rename %s -> %s refused" % (src, dst))


def rm(path):
    call("DELETE", path, "DELETE", recursive="true")


def allow(path):
    call("PUT", path, "ALLOWSNAPSHOT")


def snap(path, name):
    call("PUT", path, "CREATESNAPSHOT", snapshotname=name)


def symlink(path, target):
    call("PUT", path, "CREATESYMLINK", destination=target, createParent="true")


def length_is(path, n):
    got = get(path, "GETFILESTATUS")["FileStatus"]["length"]
    if got != n:
        raise RuntimeError("%s is %d bytes, expected %d" % (path, got, n))


def blob(n, seed=0):
    return bytes((i * 7 + seed) & 255 for i in range(n))


def hdfs(*args):
    r = subprocess.run(["hdfs", *args], capture_output=True, text=True)
    if r.returncode:
        raise RuntimeError("hdfs %s: %s" % (" ".join(args), (r.stderr.strip().splitlines() or [""])[0][:300]))


cases, rejected = {}, {}


def case(name, fn):
    try:
        fn()
        cases[name] = {"status": "done"}
    except Exception as e:  # recorded; the script exits non-zero unless the case is allowed
        cases[name] = {"status": "not-possible", "detail": "%s: %s" % (type(e).__name__, e)}


def refused(label, fn):
    try:
        fn()
        rejected[label] = "accepted"
    except (Rejected, RuntimeError) as e:
        rejected[label] = str(e)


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
        list(ex.map(lambda i: write("/wide/f%05d" % i), range(1, int(os.environ["WIDE"]) + 1)))


NAMES_FILES = [
    "a-b", "a.b", "a0", "part-001", "part.txt", "z", "Z", "_x", ".hidden", "~t", "=eq", "@at", "&amp",
    "a<b", "a>b", "a|b", "$dollar", "caret^", "hash#x", "semi;x", "q\"uote", "ap'os", "back\\slash",
    "*star", "?q", "[br]", "{cb}", "pct%41", "100%", "%2F", "plus+x", "a b+c", "sp ace", " lead", "trail ",
    "\u00e9", "e\u0301", "\u00ff", "日本", "\U0001F600", "\uff58", "\ue000", "\ufffd", "\u0001ctl", "\x7fdel",
    "tab\there", "nl\nhere", "cr\rhere", "mixed\t\n\\x", "...", "..x", ".snapx", "dir-ish.d",
]
# Directories with children: the key of a child is the whole path, so a/b (0x2F after "a") must
# sort between a-b/f and a0/f, and a name's bytes decide where its whole subtree goes.
NAMES_DIRS = [
    "a", "a-b", "a.b", "a0", "é", "日本", "\U0001F600", "", "sp ace", "pct%41", "100%",
    "\u0001ctl", "tab\there", "nl\nhere",
]


def names():
    mkdir("/names/a")
    mkdir("/names/part")
    write("/names/a/b")
    write("/names/a/x")
    write("/names/part/x")
    for n in NAMES_FILES:
        write("/names/" + n)


def name_dirs():
    for n in NAMES_DIRS:
        write("/ndir/%s/f" % n)
        write("/ndir/%s/sub/g" % n)


def long_names():
    write("/long/%s/f" % ("x" * 255))  # HDFS's limit for one component, in bytes
    write("/long/%s/f" % ("é" * 80))  # 160 bytes of two-byte UTF-8
    # 31 components of 255 bytes: a path of 7946 bytes (7951 with the leaf), under the 8000-byte limit.
    # The DataNode's HTTP front end cannot take a URL that long, so the file goes through the RPC client.
    p = "/long/path" + "".join("/" + chr(97 + i % 26) * 255 for i in range(31))
    mkdir(p)
    hdfs("dfs", "-touchz", p + "/leaf")


def rejects():
    mkdir("/rejects")
    for label, path in [
        ("colon", "/rejects/c:olon"), ("dot-component", "/rejects/dot/./y"), ("dotdot-component", "/rejects/dotdot/../y"),
        (".snapshot", "/rejects/.snapshot"), (".reserved", "/.reserved/q"), ("double-slash", "/rejects//ds"),
    ]:
        refused(label, lambda: mkdir(path))
    # a name that is not UTF-8 cannot be stored: the NameNode decodes the URL with replacement
    call("PUT", None, None, url="%s/webhdfs/v1/rejects/bad%%FF?op=MKDIRS&user.name=hadoop" % HTTP)
    rejected["invalid-utf8"] = "accepted as /rejects/bad\\ufffd (EF BF BD): the bytes FF were replaced"


def data():
    mkdir("/data")
    write("/data/small.txt", b"hello hdfs\n")
    write("/data/empty.txt")
    write("/data/multi.bin", blob(2621440), blocksize=1048576)  # 1 MiB + 1 MiB + 512 KiB
    write("/data/exact-block.bin", blob(1048576, 5), blocksize=1048576)
    write("/data/bs4k.bin", blob(10000, 9), blocksize=4096)  # 3 blocks of 4096, 4096, 1808


def replication():
    write("/data/rep1.txt", b"one\n", replication=1)
    write("/data/rep2.txt", b"two\n", replication=2)
    write("/data/rep3.txt", b"three\n", replication=3)
    write("/data/setrep.txt", b"later\n")
    call("PUT", "/data/setrep.txt", "SETREPLICATION", replication=2)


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
    refused("setgid-chmod-webhdfs", lambda: call("PUT", "/perm/carol", "SETPERMISSION", permission="2775"))
    refused("setgid-chmod-cli", lambda: hdfs("dfs", "-chmod", "2775", "/perm/carol"))


def quotas():
    mkdir("/quota/ns")
    mkdir("/quota/space")
    write("/quota/ns/f1", b"q\n")
    write("/quota/space/f2", blob(300000))
    hdfs("dfsadmin", "-setQuota", "1000", "/quota/ns")
    hdfs("dfsadmin", "-setSpaceQuota", "10g", "/quota/space")


def acl_xattr():
    mkdir("/acl")
    write("/acl/with-acl.txt", b"acl\n")
    call("PUT", "/acl/with-acl.txt", "MODIFYACLENTRIES", aclspec="user:alice:rwx,group:eng:r--")
    call("PUT", "/acl/with-acl.txt", "SETXATTR", **{"xattr.name": "user.origin", "xattr.value": "0x68656c6c6f", "flag": "CREATE"})
    call("PUT", "/acl", "MODIFYACLENTRIES", aclspec="default:user:bob:r-x")
    call("PUT", "/acl", "SETXATTR", **{"xattr.name": "user.dirnote", "xattr.value": "\"d\"", "flag": "CREATE"})
    write("/acl/inherits.txt", b"inherited default acl\n")


def times():
    # exact milliseconds, including ones OIV Delimited cannot print
    mkdir("/times")
    for name, mt, at in [
        ("epoch-zero", 0, 0), ("one-ms", 1, 1), ("y1999-last-ms", 946684799999, 946684799999),
        ("y2000-first-ms", 946684800001, 946684800001), ("y2100", 4102444800123, 4102444800123),
        ("subminute", 1700000000123, 1700000059987), ("atime-differs", 1700000000000, 1650000000000),
    ]:
        write("/times/" + name, b"t\n")
        call("PUT", "/times/" + name, "SETTIMES", modificationtime=mt, accesstime=at)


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
    allow("/snap")
    snap("/snap", "s1")
    rm("/snap/dir/deleted.txt")
    mv("/snap/renamed-before.txt", "/snap/renamed-after.txt")
    mv("/snap/moved-out.txt", "/outside/moved-out.txt")
    mv("/snap/dirold", "/snap/dirnew")
    append("/snap/modified.txt", blob(200, 4))
    mv("/snap/ren-del.txt", "/snap/ren-del-new.txt")  # renamed, then deleted
    rm("/snap/ren-del-new.txt")
    rm("/snap/gone-dir")  # a directory with children
    mv("/snap/dir/xdir-mover.txt", "/snap/dir2/xdir-moved.txt")  # across directories
    write("/snap/new-after-s1.txt", b"new\n")
    snap("/snap", "s2")
    write("/snap/new-after-s2.txt", b"new2\n")
    snap("/snap", "s3")
    call("DELETE", "/snap", "DELETESNAPSHOT", snapshotname="s2")
    # a second snapshottable directory whose OLDEST snapshot goes away
    write("/snap2/only-in-s1.txt", b"1\n")
    write("/snap2/in-both.txt", b"both\n")
    allow("/snap2")
    snap("/snap2", "s1")
    rm("/snap2/only-in-s1.txt")
    write("/snap2/created-after-s1.txt", b"c\n")
    snap("/snap2", "s2")
    mv("/snap2/in-both.txt", "/snap2/in-both-renamed.txt")
    call("DELETE", "/snap2", "DELETESNAPSHOT", snapshotname="s1")


def snap_chain():
    for p in ["/sc/a", "/sc/r", "/sc/d/leaf"]:
        write(p, b"chain\n")
    allow("/sc")
    snap("/sc", "s1")
    mv("/sc/a", "/sc/b")
    mv("/sc/r", "/sc/r2")
    mv("/sc/d", "/sc/d2")
    snap("/sc", "s2")
    mv("/sc/b", "/sc/c")
    mv("/sc/r2", "/sc/r")  # back to the original name
    mv("/sc/d2", "/sc/d3")
    snap("/sc", "s3")  # s1, s2 and s3 are all kept


def snap_moves():
    for p in ["/sm/out/x.txt", "/sm/out/sub/y.txt", "/sm/cross.txt", "/sm/crossd/k.txt", "/sm/keep.txt",
              "/sm2/anchor.txt", "/src/f.txt", "/src/d/c.txt"]:
        write(p, p.encode())
    mkdir("/moved")
    allow("/sm")
    allow("/sm2")
    snap("/sm", "s1")
    snap("/sm2", "s1")
    mv("/sm/out/sub/y.txt", "/sm/out/sub/y2.txt")
    mv("/sm/out", "/moved/out")  # a non-empty directory with a renamed child, out
    mv("/src/f.txt", "/sm/in-f.txt")  # a file and a directory in from outside
    mv("/src/d", "/sm/in-d")
    mv("/sm/cross.txt", "/sm2/cross.txt")  # between two snapshottable roots
    mv("/sm/crossd", "/sm2/crossd")
    snap("/sm", "s2")
    snap("/sm2", "s2")
    mv("/sm/in-f.txt", "/sm/in-f2.txt")


def snap_type_reuse():
    write("/sr/f", b"file\n")
    write("/sr/d/child", b"child\n")
    allow("/sr")
    snap("/sr", "s1")
    rm("/sr/f")
    write("/sr/f/child", b"now a directory\n")
    rm("/sr/d")
    write("/sr/d", b"now a file\n")
    snap("/sr", "s2")


def snap_symlinks():
    mkdir("/sl")
    symlink("/sl/ln1", "/data/small.txt")
    symlink("/sl/ln2", "/deep")
    allow("/sl")
    snap("/sl", "s1")
    mv("/sl/ln1", "/sl/ln1-renamed")
    rm("/sl/ln2")
    snap("/sl", "s2")


def snap_deep():
    d = "/sdeep/a/b/c/d/e/f/snapdir"
    for p in ["/f1", "/f2", "/sub/g"]:
        write(d + p, b"deep snapshot\n")
    allow(d)
    snap(d, "s1")
    mv(d + "/f1", d + "/f1-renamed")
    rm(d + "/f2")
    write(d + "/f3", b"new\n")
    snap(d, "s2")


def symlinks():
    mkdir("/link")
    symlink("/link/to-file", "/data/small.txt")
    symlink("/link/to-dir", "/deep")
    symlink("/link/dangling", "/does/not/exist")
    # WebHDFS wants an absolute destination
    refused("symlink-relative-target", lambda: symlink("/link/relative", "../data/small.txt"))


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


def truncate_to(path, n):
    call("POST", path, "TRUNCATE", newlength=n)
    for _ in range(120):  # a mid-block truncate returns at once; the DataNode finishes it later
        if not get(path, "GET_BLOCK_LOCATIONS")["LocatedBlocks"]["isUnderConstruction"]:
            return length_is(path, n)
        time.sleep(0.5)
    raise RuntimeError("block recovery of %s did not finish in 60 s" % path)


def truncate():
    write("/tr/block-boundary.bin", blob(2621440, 21), blocksize=1048576)
    write("/tr/mid-block.bin", blob(2621440, 23), blocksize=1048576)
    write("/trs/snapshotted.bin", blob(2621440, 25), blocksize=1048576)
    allow("/trs")
    snap("/trs", "s1")
    truncate_to("/tr/block-boundary.bin", 1048576)
    truncate_to("/tr/mid-block.bin", 1500000)
    truncate_to("/trs/snapshotted.bin", 1500000)


def concat():
    write("/cc/target", blob(3000, 1), blocksize=1024)
    write("/cc/src1", blob(2048, 2), blocksize=1024)
    write("/cc/src2", blob(1500, 3), blocksize=1024)
    call("POST", "/cc/target", "CONCAT", sources="/cc/src1,/cc/src2")
    length_is("/cc/target", 6548)


def under_construction():
    # the files the script then holds open (OPEN); everything else is closed
    write("/uc/closed.log", b"closed\n")
    write("/uc/append-open.log", blob(200000, 29))  # closed now, appended to and left open
    write("/snapuc/open-snap.log", blob(100000, 31))
    allow("/snapuc")
    snap("/snapuc", "s1")  # appended to and left open after the snapshot


def build():
    for name, fn in [("empty-dirs", empty_dirs), ("deep", deep), ("wide", wide), ("names", names),
                     ("name-dirs", name_dirs), ("long-names", long_names)]:
        case(name, fn)
    rejects()
    for name, fn in [("data", data), ("replication", replication), ("permissions", perms), ("quotas", quotas),
                     ("acl-xattr", acl_xattr), ("times", times), ("snapshots", snapshots), ("snap-chain", snap_chain),
                     ("snap-moves", snap_moves), ("snap-type-reuse", snap_type_reuse), ("snap-symlinks", snap_symlinks),
                     ("snap-deep", snap_deep), ("symlinks", symlinks)]:
        case(name, fn)
    if os.environ["EC"] == "1":
        case("erasure-coding", ec)
    for name, fn in [("truncate", truncate), ("concat", concat), ("under-construction", under_construction)]:
        case(name, fn)
    print(json.dumps({"cases": cases, "rejected_names": rejected}))


# The live listing (listing).

def listing():
    # What `hdfs lsSnapshottableDir` prints. The snapshotEnabled field of a file status is also true
    # for the root, which the NameNode creates with a snapshottable feature of quota 0.
    snapshottable = {
        ("" if d["parentFullPath"] == "/" else d["parentFullPath"]) + "/" + d["dirStatus"]["pathSuffix"]
        for d in get("/", "GETSNAPSHOTTABLEDIRECTORYLIST")["SnapshottableDirectoryList"]
    }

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
        flags = [f for f, on in (("acl", st.get("aclBit")), ("ec", st.get("ecBit")), ("enc", st.get("encBit")),
                                 ("snapshottable", path in snapshottable)) if on]
        if flags:
            r["flags"] = flags
        return r

    def ls(d):
        return d, get(d, "LISTSTATUS")["FileStatuses"]["FileStatus"]

    rows = [rec("/", get("/", "GETFILESTATUS")["FileStatus"])]
    level = ["/"]
    while level:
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


# The oracles' agreement (check).

def check(oiv_path, listing_path, *open_files):
    oiv = {}
    with open(oiv_path, encoding="utf-8", newline="\n") as f:
        next(f)
        for line in f:
            # Path first, then 11 fields. A tab in a path is not quoted, so count from the right.
            *p, _, _, _, _, blocks, size, _, _, perm, owner, group = line.rstrip("\n").split("\t")
            path = "\t".join(p)
            if path.startswith('"'):  # quoted when it holds a quote, CR or newline; quotes doubled
                path = path[1:-1].replace('""', '"')
            oiv[path] = (perm[0], int(size), owner, group, int(blocks))
    live = {}
    with open(listing_path, encoding="utf-8") as f:
        for line in f:
            r = json.loads(line)
            live[r["path"].replace("\n", "%x0A")] = r  # OIV prints a newline in a path as %x0A
    bad = ["only in %s: %r" % (w, p) for w, a, b in (("oiv", oiv, live), ("live", live, oiv)) for p in sorted(a.keys() - b.keys())]
    for p in sorted(oiv.keys() & live.keys()):
        r = live[p]
        # OIV prints a symlink as an empty file: "-" for FILE and SYMLINK alike
        if oiv[p][:4] != ("d" if r["type"] == "DIRECTORY" else "-", r["length"], r["owner"], r["group"]):
            bad.append("differs %r: oiv %s" % (p, oiv[p][:4]))
    if bad:
        sys.exit("the oracles disagree (%d):\n  %s" % (len(bad), "\n  ".join(bad[:20])))
    out = []
    for arg in open_files:
        path, blocks = arg.split(":")
        if oiv[path][4] != int(blocks):
            sys.exit("%s has %d blocks in the image, expected %s" % (path, oiv[path][4], blocks))
        out.append({"path": path, "oiv_blocks": oiv[path][4]})
    print(json.dumps(out))


if __name__ == "__main__":
    {"build": build, "listing": listing, "check": check}[sys.argv[1]](*sys.argv[2:])
