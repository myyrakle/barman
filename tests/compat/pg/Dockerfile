# PostgreSQL 17 + original barman 3.21 (Python oracle) for the real-backup
# integration tests (crates/cli/tests/backup_it.rs). The Rust binary is built
# for Linux by `make it-bin` and bind-mounted at /opt/barman-rs/bin, so code
# changes do not require recreating this container.
FROM postgres:17
RUN apt-get update \
 && apt-get install -y --no-install-recommends python3 python3-venv python3-psycopg2 \
 && rm -rf /var/lib/apt/lists/*
RUN python3 -m venv --system-site-packages /opt/oracle \
 && /opt/oracle/bin/pip install --no-cache-dir 'barman[cloud]==3.21.0' zstandard boto3
RUN mkdir -p /tblspc /opt/barman-rs/bin \
 && chown postgres:postgres /tblspc \
 && chmod 700 /tblspc
COPY archive-wal.sh /usr/local/bin/archive-wal.sh
