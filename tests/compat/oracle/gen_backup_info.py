#!/usr/bin/env python
"""Generate crates/core/tests/fixtures/backup_info/<case>/{backup.info,show.json}.

Run: tests/compat/oracle/venv/bin/python tests/compat/oracle/gen_backup_info.py

Each case is built with the real barman.infofile.BackupInfo and saved with
BackupInfo.save.  show.json is produced the way barman-cloud-backup-show
--format json does it (CloudBackupCatalog.get_backup_info): a fresh
BackupInfo(backup_id).load(file_object=...) followed by json.dumps(to_json()).
The CLI wraps that object as {server_name: ...}; we store only the inner part.
"""
import io
import json
import os
from datetime import datetime, timedelta, timezone

import barman.output  # noqa: F401 - breaks the infofile<->output import cycle
from barman.infofile import BackupInfo, Tablespace

ROOT = os.path.join(
    os.path.dirname(os.path.abspath(__file__)),
    "../../../crates/core/tests/fixtures/backup_info",
)

UTC = timezone.utc
KST = timezone(timedelta(hours=9))

LABEL = (
    "START WAL LOCATION: 0/4000028 (file 000000010000000000000004)\n"
    "CHECKPOINT LOCATION: 0/4000060\n"
    "BACKUP METHOD: streamed\n"
    "BACKUP FROM: primary\n"
    "START TIME: 2026-12-17 18:00:01 UTC\n"
    "LABEL: Barman backup cloud \"quoted\" it's 20261217T180001\n"
    "START TIMELINE: 1\n"
)

COMMON = dict(
    version=170002,
    pgdata="/var/lib/postgresql/data/pgdata",
    server_name="cloud",
    systemid="7446000000000000001",
    mode="concurrent",
    config_file="/var/lib/postgresql/data/pgdata/postgresql.conf",
    hba_file="/var/lib/postgresql/data/pgdata/pg_hba.conf",
    ident_file="/var/lib/postgresql/data/pgdata/pg_ident.conf",
    xlog_segment_size=16777216,
    data_checksums="on",
    summarize_wal="off",
    cluster_size=31012345,
)

CASES = {
    "done_tablespaces": (
        "20261217T180001",
        dict(
            COMMON,
            status=BackupInfo.DONE,
            backup_name="nightly \"full\" backup",
            tablespaces=[
                Tablespace("tbs1", 16390, "/var/lib/pg/tbs1"),
                Tablespace("tbs 2", 16391, "/var/lib/pg/it's tbs2"),
            ],
            timeline=1,
            begin_time=datetime(2026, 12, 17, 18, 0, 1, 123456, tzinfo=UTC),
            end_time=datetime(2026, 12, 17, 18, 2, 3, 654321, tzinfo=UTC),
            begin_xlog="0/4000028",
            end_xlog="0/4000138",
            begin_wal="000000010000000000000004",
            end_wal="000000010000000000000004",
            begin_offset=40,
            end_offset=312,
            size=31234567,
            deduplicated_size=None,
            backup_label=LABEL,
            copy_stats={
                "total_time": 122.530865,
                "number_of_workers": 2,
                "analysis_time": 0,
                "analysis_time_per_item": {"data": 0},
                "copy_time_per_item": {"data": 120.12},
                "serialized_copy_time_per_item": {"data": 0.5},
                "copy_time": 120.62,
                "serialized_copy_time": 0.5,
            },
            compression="gzip",
        ),
    ),
    "failed": (
        "20261217T190000",
        dict(
            COMMON,
            status=BackupInfo.FAILED,
            begin_time=datetime(2026, 12, 17, 19, 0, 0, 1, tzinfo=UTC),
            error="failure uploading data (connection reset: 'peer' said \"no\")",
            timeline=1,
            begin_xlog="0/5000028",
            begin_wal="000000010000000000000005",
            begin_offset=40,
            backup_label=None,
        ),
    ),
    "started": (
        "20261217T200000",
        dict(status=BackupInfo.STARTED),
    ),
    "kst_times": (
        "20261205T090005",
        dict(
            COMMON,
            status=BackupInfo.DONE,
            timeline=2,
            begin_time=datetime(2026, 12, 5, 9, 0, 5, 0, tzinfo=KST),
            end_time=datetime(2026, 12, 5, 9, 7, 1, 500, tzinfo=KST),
            begin_xlog="A/28000028",
            end_xlog="A/29000100",
            begin_wal="000000020000000A00000028",
            end_wal="000000020000000A00000029",
            begin_offset=40,
            end_offset=256,
            size=1234,
            backup_label="START WAL LOCATION: A/28000028\n",
            copy_stats={},
            compression=None,
        ),
    ),
    "incremental": (
        "20261217T210000",
        dict(
            COMMON,
            status=BackupInfo.WAITING_FOR_WALS,
            timeline=1,
            begin_time=datetime(2026, 12, 17, 21, 0, 0, tzinfo=UTC),
            end_time=datetime(2026, 12, 17, 21, 0, 9, tzinfo=UTC),
            begin_wal="000000010000000000000007",
            end_wal="000000010000000000000008",
            parent_backup_id="20261217T180001",
            children_backup_ids=["20261218T000000", "20261219T000000"],
            included_files=["/etc/postgresql/extra.conf", "/var/lib/pg/inc.conf"],
            encryption=None,
            tablespaces=[],
        ),
    ),
}


def main():
    for case, (backup_id, fields) in sorted(CASES.items()):
        d = os.path.join(ROOT, case)
        os.makedirs(d, exist_ok=True)
        info = BackupInfo(backup_id, **fields)
        buf = io.BytesIO()
        info.save(file_object=buf)
        raw = buf.getvalue()
        with open(os.path.join(d, "backup.info"), "wb") as f:
            f.write(raw)
        # Same path as CloudBackupCatalog.get_backup_info + cloud_backup_show
        loaded = BackupInfo(backup_id)
        loaded.load(file_object=io.BytesIO(raw))
        with open(os.path.join(d, "show.json"), "w") as f:
            f.write(json.dumps(loaded.to_json()) + "\n")
        print(case)


if __name__ == "__main__":
    main()
