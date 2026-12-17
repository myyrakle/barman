#!/usr/bin/env python
"""gzip throughput of Python's zlib as the original barman-cloud uses it:
tarfile `w|gz` (level 9) for backups and gzip level 6 for WALs.
Usage: gzip_python.py <file>"""
import io
import sys
import time
import zlib

data = open(sys.argv[1], "rb").read()
mb = len(data) / (1 << 20)
for what, level in (("tar (level 9)", 9), ("wal (level 6)", 6)):
    c = zlib.compressobj(level, zlib.DEFLATED, -zlib.MAX_WBITS, zlib.DEF_MEM_LEVEL, 0)
    out = 0
    t = time.perf_counter()
    for i in range(0, len(data), 1 << 20):
        out += len(c.compress(data[i : i + (1 << 20)]))
    out += len(c.flush())
    s = time.perf_counter() - t
    print("python zlib %-27s %s: %7.1f MB/s  ratio %.2f (zlib %s)" % ("(C)", what, mb / s, len(data) / out, zlib.ZLIB_RUNTIME_VERSION))
