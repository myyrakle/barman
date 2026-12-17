#!/usr/bin/env python
"""backup.info files for the delete tests (crates/cli/tests/delete_it.rs).

Reads a JSON list of backups on stdin, each
{"id", "status", "timeline", "begin_time", "end_time", "begin_wal",
 "end_wal", "backup_name", "tablespaces": [[name, oid, location]]}
(times ISO 8601 with offset or null), and prints {"<id>": "<backup.info>"}
written by the real barman.infofile.BackupInfo.save.
"""
import io
import json
import os
import sys
from datetime import datetime

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

import barman.output  # noqa: F401,E402 - breaks the infofile<->output import cycle
from barman.infofile import BackupInfo, Tablespace  # noqa: E402
from gen_backup_info import COMMON  # noqa: E402


def main():
    out = {}
    for b in json.load(sys.stdin):
        fields = dict(
            COMMON,
            status=b["status"],
            timeline=b["timeline"],
            begin_time=b["begin_time"] and datetime.fromisoformat(b["begin_time"]),
            end_time=b["end_time"] and datetime.fromisoformat(b["end_time"]),
            begin_wal=b["begin_wal"],
            end_wal=b["end_wal"],
            begin_xlog="0/2000028",
            end_xlog="0/2000138",
            begin_offset=40,
            end_offset=312,
            size=1000,
            backup_name=b.get("backup_name"),
            compression="gzip",
        )
        if b.get("tablespaces"):
            fields["tablespaces"] = [Tablespace(*t) for t in b["tablespaces"]]
        info = BackupInfo(b["id"], **fields)
        buf = io.BytesIO()
        info.save(file_object=buf)
        out[b["id"]] = buf.getvalue().decode("utf-8")
    json.dump(out, sys.stdout)


if __name__ == "__main__":
    main()
