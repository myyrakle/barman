#!/bin/sh
# archive_command of the integration-test cluster: ship WAL with the Rust
# wal-archive to MinIO (s3://test/it-pg, server "pg"). Fails (PostgreSQL
# retries) until the Rust binary has been built and mounted.
exec /opt/barman-rs/bin/barman-cloud barman-cloud-wal-archive --zstd \
  --endpoint-url http://minio:9000 s3://test/it-pg pg "$1"
