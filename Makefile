COMPAT_DIR := tests/compat

.PHONY: compat-up compat-down oracle-venv

compat-up:
	docker compose -f $(COMPAT_DIR)/docker-compose.yml up -d --wait

compat-down:
	docker compose -f $(COMPAT_DIR)/docker-compose.yml down -v

oracle-venv:
	test -d $(COMPAT_DIR)/oracle/venv || uv venv $(COMPAT_DIR)/oracle/venv
	uv pip install --python $(COMPAT_DIR)/oracle/venv/bin/python -r $(COMPAT_DIR)/oracle/requirements.txt

# Real-backup integration harness (crates/cli/tests/backup_it.rs).
IT_RUST_IMAGE ?= rust:1-bookworm

.PHONY: it-image it-bin test-it

# PostgreSQL 17 + original barman oracle image used by the compose `postgres` service.
it-image:
	docker compose -f $(COMPAT_DIR)/docker-compose.yml build postgres

# Linux build of the Rust binary, bind-mounted into the postgres container at
# /opt/barman-rs/bin. Cargo registry and target dir live in named volumes.
it-bin:
	docker run --rm -v $(CURDIR):/src:ro -v barman-rs-it-cargo:/usr/local/cargo/registry \
	  -v barman-rs-it-target:/target -v $(CURDIR)/$(COMPAT_DIR)/pg/bin:/out \
	  -e CARGO_TARGET_DIR=/target -w /src $(IT_RUST_IMAGE) \
	  sh -c 'cargo build --release --locked -p barman-cloud-cli && cp /target/release/barman-cloud /out/barman-cloud.new && mv /out/barman-cloud.new /out/barman-cloud'

# gzip throughput, Rust (flate2 zlib-rs) vs Python zlib (oracle venv). Real
# data: `make bench-gzip BENCH_GZIP_FILE=/path/to/pgdata-base.tar`.
.PHONY: bench-gzip
bench-gzip:
	BENCH_GZIP_FILE=$(BENCH_GZIP_FILE) cargo test --release -p barman-cloud-core --test bench_gzip -- --ignored --nocapture

# Everything: compose stack (MinIO + PostgreSQL harness image), oracle venv,
# Linux binary for the harness, then the whole workspace with BARMAN_RS_IT=1.
test-it: it-image compat-up oracle-venv it-bin
	. ./$(COMPAT_DIR)/env.sh && cargo test --workspace --locked
