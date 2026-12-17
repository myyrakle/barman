# barman-cloud-rs

Rust rewrite of barman's `barman-cloud-*` commands (as used by the CloudNativePG
barman-cloud plugin sidecar). Forked from [EnterpriseDB/barman](https://github.com/EnterpriseDB/barman);
licensed GPL-3.0-or-later.

- `crates/core`: library (`barman-cloud-core`)
- `crates/cli`: single binary `barman-cloud` (`barman-cloud-cli`); dispatches on
  `argv[0]` (e.g. a `barman-cloud-backup-list` symlink) or the first argument
  (`barman-cloud backup-list ...`). Unknown command exits 3.

## Compatibility tests

Integration tests compare against the original Python barman (the "oracle")
and run only when `BARMAN_RS_IT=1`:

    make compat-up oracle-venv
    . tests/compat/env.sh
    cargo test --workspace
    make compat-down

Ports: PostgreSQL 17 on 55433, MinIO on 59000 (console 59001), bucket `test`.
