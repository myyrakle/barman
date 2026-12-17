#!/usr/bin/env python
"""Generate crates/cli/tests/fixtures/catalog/<backup_id>/backup.info.

Run: tests/compat/oracle/venv/bin/python tests/compat/oracle/gen_catalog.py

A synthetic backup catalog for the list/show/resolve tests: the cases of
gen_backup_info.py plus a few more (names, compressions, keep, ambiguity).
Every file is written by the real barman.infofile.BackupInfo.save.
"""
import io
import os
import sys
from datetime import datetime, timezone

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

import barman.output  # noqa: F401,E402 - breaks the infofile<->output import cycle
from barman.infofile import BackupInfo, Tablespace  # noqa: E402
from gen_backup_info import CASES, COMMON  # noqa: E402

ROOT = os.path.join(
    os.path.dirname(os.path.abspath(__file__)),
    "../../../crates/cli/tests/fixtures/catalog",
)
UTC = timezone.utc


def done(day, **kw):
    bid = "202612%02dT000000" % day
    base = dict(
        COMMON,
        status=BackupInfo.DONE,
        timeline=1,
        begin_time=datetime(2026, 12, day, 0, 0, 0, tzinfo=UTC),
        end_time=datetime(2026, 12, day, 0, 1, 30, 250000, tzinfo=UTC),
        begin_xlog="0/%X000028" % (day + 10),
        end_xlog="0/%X000138" % (day + 10),
        begin_wal="0000000100000000000000%02X" % (day + 10),
        end_wal="0000000100000000000000%02X" % (day + 10),
        begin_offset=40,
        end_offset=312,
        size=1000 * day,
        deduplicated_size=None,
        backup_label=None,
        copy_stats={},
        compression=None,
    )
    base.update(kw)
    return bid, base


EXTRA = [
    done(1, backup_name="nightly", compression="gzip",
         copy_stats={"total_time": 90.5, "number_of_workers": 1, "analysis_time": 0.5,
                     "copy_time": 90.0, "analysis_time_per_item": {"data": 0.5}}),
    done(2, compression="zstd", cluster_size=5 * 1024 * 1024 * 1024 + 7,
         copy_stats={"total_time": 90061.5, "number_of_workers": 4, "analysis_time": 3725.25,
                     "copy_time": 1e-05 + 90061.0, "tiny": 1e-05}),
    done(3, backup_name="야간 백업 \U0001F600 \"q\"", compression=None, summarize_wal="on"),
    done(4, mode="postgres", encryption="none", compression="none", deduplicated_size=123456789,
         children_backup_ids=["20261205T000000", "20261206T000000"],
         tablespaces=[Tablespace("ts one", 16400, "/mnt/ts1")]),
    done(6, backup_name="dup", compression="gzip"),
    done(7, backup_name="dup", compression="gzip"),
    done(11, compression="bzip2", tablespaces=[Tablespace("ts lz4", 16500, "/mnt/ts2")]),
    done(8, compression="gzip", copy_stats={"copy_time": 2.5, "analysis_time": 1, "number_of_workers": 2},
         whpg_dbid=3, whpg_version=70000),
]


def main():
    cases = {bid: fields for bid, fields in CASES.values()}
    for bid, fields in EXTRA:
        assert bid not in cases, bid
        cases[bid] = fields
    for bid, fields in sorted(cases.items()):
        d = os.path.join(ROOT, bid)
        os.makedirs(d, exist_ok=True)
        info = BackupInfo(bid, **fields)
        buf = io.BytesIO()
        info.save(file_object=buf)
        with open(os.path.join(d, "backup.info"), "wb") as f:
            f.write(buf.getvalue())
        print(bid)


if __name__ == "__main__":
    main()
