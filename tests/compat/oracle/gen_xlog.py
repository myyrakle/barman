#!/usr/bin/env python
"""Generate crates/core/tests/fixtures/xlog.json from real barman.xlog.

Run: tests/compat/oracle/venv/bin/python tests/compat/oracle/gen_xlog.py

Integers are emitted as decimal strings (u64 does not fit JSON numbers
portably).  Every function case records either its result or {"error": true}.
"""
import json, itertools, os, sys

from barman import xlog

MiB = 1 << 20
SIZES = [16 * MiB, 64 * MiB, 1 << 30, 1 << 13]


def call(fn, *a):
    try:
        return {"ok": fn(*a)}
    except Exception as e:  # noqa: BLE001 - oracle records any failure
        return {"error": type(e).__name__}


def s(v):
    return None if v is None else str(v)


NAMES = [
    "000000010000000000000001",
    "000000010000000A000000FF",
    "00000001000000FF000000FF",
    "0000000100000000000000FF",
    "000000010000000A000000FF.partial",
    "000000010000000A000000FF.partial.gz",
    "000000010000000A00000028.00000028.backup",
    "000000010000000A00000028.00000028.backup.bz2",
    "000000010000000A00000028.00000028.partial",
    "00000002.history",
    "00000002.history.gz",
    "0000000A.history",
    "000000010000000A000000FF.backup",
    "000000010000000a000000ff",
    "000000010000000a000000ff.PARTIAL",
    "000000010000000A000000FF.00000028.backup",
    "00000001000000000000000",
    "0000000100000000000000011",
    "00000001.history\n",
    "000000010000000000000001\n",
    "000000010000000A000000FF.partial\n",
    "00000001.HISTORY",
    "0000000G0000000000000001",
    "backup.info",
    "base",
    "",
    ".history",
    "wals/0000000100000000/000000010000000000000001",
    "/var/lib/barman/wals/000000010000000A000000FF.partial",
    "dir.history/000000010000000000000001",
    "dir/00000002.history",
    "dir/000000010000000A00000028.00000028.backup",
    "dir/000000010000000A00000028.00000028.backup/x",
    "xx000000010000000000000001",
    "000000010000000000000001.history",
    "00000001000000000000000100000001",
]

LSNS = [
    "0/0", "0/1", "0/16000028", "0/FFFFFFFF", "1/0", "2/82000168",
    "A/FF000000", "FFFFFFFF/FFFFFFFF", "0/1000000", "0/3FFFFFF", "0/4000000",
    "1/FF000000", "a/ff000000", "0/0x10", "0/", "/1", "1", "1/2/3", "",
    "G/0", " 1/2", "1/2 ", "-1/0", "1_0/0",
]

d = {}
d["names"] = [
    {
        "input": n,
        "any": xlog.is_any_xlog_file(n),
        "history": xlog.is_history_file(n),
        "backup": xlog.is_backup_file(n),
        "partial": xlog.is_partial_file(n),
        "wal": xlog.is_wal_file(n),
        "hash_dir": call(xlog.hash_dir, n),
        "decode": call(lambda x: [s(v) for v in xlog.decode_segment_name(x)], n),
    }
    for n in NAMES
]

d["lsn"] = [
    {
        "input": l,
        "parse": call(lambda x: str(xlog.parse_lsn(x)), l),
    }
    for l in LSNS
]
NUMS = [0, 1, 0x16000028, 0xFFFFFFFF, 1 << 32, 0x282000168, (0xA << 32) | 0xFF000000, (1 << 64) - 1]
d["format"] = [{"input": str(n), "format": xlog.format_lsn(n)} for n in NUMS]

d["location"] = [
    {
        "lsn": l, "tli": tli, "size": str(sz),
        "result": call(
            lambda a, b, c: (lambda r: [r["file_name"], str(r["file_offset"])])(
                xlog.location_to_xlogfile_name_offset(a, b, c)),
            l, tli, sz),
        "diff_self": None,
    }
    for l in ["0/0", "0/16000028", "0/FFFFFFFF", "1/0", "2/82000168", "A/FF000000", "FFFFFFFF/FFFFFFFF", "0/3FFFFFF", "0/4000000", "bad"]
    for tli in (1, 2, 0xA)
    for sz in SIZES
]
d["location_from"] = [
    {
        "file_name": n, "offset": str(o), "size": str(sz),
        "result": call(xlog.location_from_xlogfile_name_offset, n, o, sz),
    }
    for n in ["000000010000000000000001", "000000010000000A000000FF", "00000002.history", "junk"]
    for o in (0, 40, 0xFFFFFF)
    for sz in SIZES[:2]
]

SEGS = [
    "000000010000000000000000", "000000010000000000000001",
    "0000000100000000000000FE", "0000000100000000000000FF",
    "000000010000000A00000000", "000000010000000A000000FF",
    "00000001000000000000003F", "00000001000000000000003E", "000000010000000000000040",
    "00000001000000000000007F", "00000002.history", "junk",
]
d["prev_next"] = [
    {
        "segment": sg, "size": str(sz),
        "prev": call(xlog.previous_segment_name, sg, sz),
        "next": call(xlog.next_segment_name, sg, sz),
    }
    for sg in SEGS for sz in SIZES[:2]
]
d["per_file"] = [
    {"size": str(sz), "per_file": str(xlog.xlog_segments_per_file(sz)),
     "mask": str(xlog.xlog_segment_mask(sz))}
    for sz in SIZES
]


def gen(begin, end, version, size, limit):
    def run():
        return list(itertools.islice(xlog.generate_segment_names(begin, end, version, size), limit))
    return call(run)


GEN = [
    ("0000000100000000000000FD", "000000010000000100000002", None, 16 * MiB),
    ("0000000100000000000000FD", "000000010000000100000002", 90200, 16 * MiB),
    ("0000000100000000000000FD", "000000010000000100000002", 90300, 16 * MiB),
    ("0000000100000000000000FD", None, None, 16 * MiB),
    ("00000001000000000000003E", "000000010000000100000001", None, 1 << 30),
    ("00000001000000000000003E", None, None, 1 << 30),
    ("000000010000000000000001", "000000010000000000000001", None, None),
    ("000000010000000000000002", "000000010000000000000001", None, None),
    ("00000001000000000007FFFE", "000000010000000100000001", None, None),
    ("00000001000000000007FFFE", "000000010000000100000001", None, 0),
    ("000000010000000000000001", "000000020000000000000001", None, None),
    ("00000002.history", None, None, None),
    ("junk", None, None, None),
]
d["generate"] = [
    {"begin": b, "end": e, "version": v, "size": s_(sz) if False else (None if sz is None else str(sz)),
     "limit": 600, "result": gen(b, e, v, sz, 600)}
    for b, e, v, sz in GEN
]

d["hash_dirs"] = [
    {"input": h, "result": call(lambda x: [str(v) for v in xlog.decode_hash_dir(x)], h)}
    for h in ["000000010000000A", "00000001000000000", "0000000100000G00", "", "0000000a0000000b", "000000010000000A\n"]
]
d["encode"] = [
    {"tli": t, "log": l, "seg": sg, "name": xlog.encode_segment_name(t, l, sg),
     "history": xlog.encode_history_file_name(t)}
    for t, l, sg in [(1, 0, 0), (0xA, 0xFF, 0x3F), (0xFFFFFFFF, 0xFFFFFFFF, 0xFFFFFFFF)]
]

ARCH = [
    ([], None), (["a"], None), ([], 1), ([], 0), ([], -1),
    (["000000010000000000000001"], 2),
    (["000000010000000000000001"], 1),
    (["000000020000000000000001", "000000030000000000000001", "00000001.history"], 2),
    (["000000020000000000000001", "00000003.history"], 3),
    (["000000020000000000000001", "junk"], 2),
    (["junk"], 2),
    (["00000001.history", "000000010000000000000001"], 2),
]
d["archive_usable"] = [
    {"wals": w, "timeline": t, "result": call(lambda a, b: (xlog.check_archive_usable(a, b), None)[1], w, t)}
    for w, t in ARCH
]
# capture exact messages too
for c in d["archive_usable"]:
    try:
        xlog.check_archive_usable(c["wals"], c["timeline"])
        c["message"] = None
    except Exception as e:
        c["message"] = str(e)

out = os.path.join(os.path.dirname(__file__), "..", "..", "..", "crates", "core", "tests", "fixtures", "xlog.json")
with open(out, "w") as f:
    json.dump(d, f, indent=1, sort_keys=True)
    f.write("\n")
print("wrote", os.path.normpath(out))
