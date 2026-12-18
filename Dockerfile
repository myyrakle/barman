# Sidecar image for CloudNativePG plugin-barman-cloud, without Python.
#
# It mirrors upstream containers/Dockerfile.sidecar (v0.16.0): the same Go
# `manager` (instance plugin) built with the same flags, the barman-cloud-*
# executables on PATH under /venv/bin, USER 26:26 and ENTRYPOINT ["/manager"].
# The Python barman-cloud is replaced by the static Rust `barman-cloud`
# multi-call binary and 8 symlinks to it.
#
#   docker buildx build --platform linux/amd64,linux/arm64 -t barman-cloud-rs-sidecar:<sha> .

ARG GO_VERSION=1.26.6
ARG PLUGIN_VERSION=v0.16.0
ARG PLUGIN_COMMIT=cd3b9faeb18466bc1195688589dc20db2b247f15

# --- Go instance plugin (upstream, unchanged) --------------------------------
FROM --platform=$BUILDPLATFORM golang:${GO_VERSION} AS gobuilder
ARG TARGETOS
ARG TARGETARCH
ARG PLUGIN_VERSION
ARG PLUGIN_COMMIT
WORKDIR /workspace
RUN git clone --depth 1 --branch ${PLUGIN_VERSION} https://github.com/cloudnative-pg/plugin-barman-cloud.git . && \
    test "$(git rev-parse HEAD)" = "${PLUGIN_COMMIT}"
ENV GOCACHE=/root/.cache/go-build
ENV GOMODCACHE=/go/pkg/mod
RUN --mount=type=cache,target=/go/pkg/mod --mount=type=cache,target=/root/.cache/go-build \
    CGO_ENABLED=0 GOOS=${TARGETOS:-linux} GOARCH=${TARGETARCH} go build -a -o manager cmd/manager/main.go

# --- Rust barman-cloud, static musl, cross-compiled with zig ------------------
FROM --platform=$BUILDPLATFORM rust:1-bookworm AS rustbuilder
ARG TARGETARCH
RUN apt-get update && apt-get install -y --no-install-recommends python3-pip && \
    pip3 install --break-system-packages --no-cache-dir ziglang==0.15.1 cargo-zigbuild==0.25.0 && \
    rustup target add x86_64-unknown-linux-musl aarch64-unknown-linux-musl
WORKDIR /src
COPY Cargo.toml Cargo.lock ./
COPY crates/ crates/
ENV CARGO_PROFILE_RELEASE_STRIP=symbols \
    CARGO_PROFILE_RELEASE_LTO=thin \
    CARGO_TARGET_DIR=/target
# Both arch builds run on $BUILDPLATFORM concurrently and share the registry
# cache, but cargo's package-cache lock lives outside the mount. Serialize the
# download/unpack so two cargos don't extract the same crate at once.
RUN --mount=type=cache,target=/usr/local/cargo/registry,sharing=locked \
    cargo fetch --locked
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/target,id=barman-rs-target-${TARGETARCH} \
    case "${TARGETARCH}" in \
      amd64) T=x86_64-unknown-linux-musl ;; \
      arm64) T=aarch64-unknown-linux-musl ;; \
      *) echo "unsupported arch ${TARGETARCH}" >&2; exit 1 ;; \
    esac && \
    cargo zigbuild --release --locked -p barman-cloud-cli --target "$T" && \
    mkdir -p /out/venv/bin && cp "/target/$T/release/barman-cloud" /out/venv/bin/barman-cloud && \
    cd /out/venv/bin && \
    for c in backup backup-list backup-show backup-delete restore wal-archive wal-restore check-wal-archive; do \
      ln -s barman-cloud "barman-cloud-$c"; \
    done

# Just the Rust binaries, for `docker buildx build --target rustbin -o type=local,dest=DIR`
# (tests/bench/backup_bench.sh). Not part of the final image.
FROM scratch AS rustbin
COPY --from=rustbuilder /out/venv /venv

# --- final ---------------------------------------------------------------------
FROM gcr.io/distroless/static-debian12:nonroot

ENV SUMMARY="CloudNativePG Barman plugin (Rust barman-cloud)" \
    DESCRIPTION="Container image that provides the barman-cloud sidecar, without Python" \
    PATH="/venv/bin:/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin"

LABEL summary="$SUMMARY" \
      description="$DESCRIPTION" \
      io.k8s.display-name="$SUMMARY" \
      io.k8s.description="$DESCRIPTION" \
      name="CloudNativePG Barman plugin sidecar (barman-cloud-rs)"

COPY --from=rustbuilder /out/venv /venv
COPY --from=gobuilder /workspace/manager /manager

USER 26:26
ENTRYPOINT ["/manager"]
