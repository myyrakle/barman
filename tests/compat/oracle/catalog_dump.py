#!/usr/bin/env python
"""Dump what the original CloudBackupCatalog sees, as JSON on stdout.

Usage: catalog_dump.py <endpoint-url> <s3-url> <server> <shortcut-or-name>...

Output keys: resolve (each argument and every backup id -> id or "ERR: msg"),
files (backup id -> oid/"data" -> {keys, compression}), wals (name -> key),
keep (backup id -> annotation or null), unreadable.
"""
import json
import sys

import barman.output  # noqa: F401 - breaks the infofile<->output import cycle
from barman.clients.cloud_backup_list import parse_arguments
from barman.cloud import CloudBackupCatalog
from barman.cloud_providers import get_cloud_interface


def main():
    endpoint, url, server = sys.argv[1:4]
    names = sys.argv[4:]
    config = parse_arguments(["--endpoint-url", endpoint, url, server])
    ci = get_cloud_interface(config)
    catalog = CloudBackupCatalog(cloud_interface=ci, server_name=server)
    backups = catalog.get_backup_list()

    resolve = {}
    for n in names + sorted(backups):
        try:
            resolve[n] = catalog.parse_backup_id(n)
        except Exception as exc:  # noqa: BLE001
            resolve[n] = "ERR: %s" % exc

    files = {}
    for bid in sorted(backups):
        out = {}
        for oid, f in catalog.get_backup_files(backups[bid], allow_missing=True).items():
            keys = ([f.path] if f.path else []) + [a.path for a in f.additional_files]
            comp = f.compression
            if not f.path and f.additional_files:
                comp = f.additional_files[0].compression
            out["data" if oid is None else str(oid)] = {"keys": keys, "compression": comp}
        files[bid] = out

    keep = {bid: catalog.get_keep_target(bid) for bid in sorted(backups)}
    print(
        json.dumps(
            {
                "resolve": resolve,
                "files": files,
                "wals": catalog.get_wal_paths(),
                "keep": keep,
                "unreadable": catalog.unreadable_backups,
            },
            sort_keys=True,
            indent=1,
        )
    )


if __name__ == "__main__":
    main()
