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
and run only when `BARMAN_RS_IT=1` (otherwise each prints
`SKIPPED (BARMAN_RS_IT unset): <test>` to stderr):

    make test-it        # stack + oracle venv + harness binary + all tests
    make compat-down

or step by step: `make it-image compat-up oracle-venv`, `. tests/compat/env.sh`,
`cargo test --workspace`. CI (`.github/workflows/ci.yml`) runs fmt, clippy,
unit tests and `make test-it`.

## S3 behaviour

- Timeouts: connect 10 s; read 60 s or `--read-timeout`; requests with a body
  (PutObject, UploadPart) get `read + size / 256 KiB/s` (30 s steps) since the
  SDK's read timeout includes sending the body; per-attempt cap = connect +
  read + 10 s. CompleteMultipartUpload (the store assembles up to 10000
  parts before answering) gets read = max(read, 15 min) + 50 ms per part,
  in whole minutes (24 min for 10000 parts).
- Completion reconciliation: when CompleteMultipartUpload fails (e.g. the
  attempt that committed timed out and its retry got NoSuchUpload), a HEAD
  accepts the upload iff the key's ETag equals the multipart ETag computed
  from this upload's part ETags (MD5 of the part MD5s + `-<parts>`, as S3 and
  R2 do) and its size equals the bytes written; otherwise it fails and aborts.
- Retries: standard mode, 10 attempts per request with 1-20 s exponential
  backoff (`BARMAN_RS_S3_MAX_ATTEMPTS`, 1-100). Invalid values exit 3.
- zstd backups: `BARMAN_RS_ZSTD_LEVEL` (default 3), `BARMAN_RS_ZSTD_THREADS`
  (default 4), validated before connecting.

Benchmarks: `make bench-gzip` (gzip vs Python zlib) and
`tests/bench/backup_bench.sh <rev-a> <rev-b>` (backup throughput of two revisions).

Ports: PostgreSQL 17 on 55433, MinIO on 59000 (console 59001), bucket `test`.
