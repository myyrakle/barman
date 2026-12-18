#!/usr/bin/env bash
# Build the sidecar image for linux/amd64 + linux/arm64 and push it to Docker Hub
# as one multi-arch manifest.
#
#   docker login -u <user>          # once
#   scripts/push-image.sh           # myyrakle/barman-cloud-sidecar:v0.16.0-rs.<sha>
#   IMAGE=foo/bar TAG=x scripts/push-image.sh
#
# Env:
#   IMAGE      repository (default myyrakle/barman-cloud-sidecar)
#   TAG        tag (default <plugin version>-rs.<short git sha>)
#   PLATFORMS  default linux/amd64,linux/arm64
#   BUILDER    buildx builder name (default barman-rs-builder, created if missing)
#   ALLOW_DIRTY=1  allow uncommitted changes (the tag gets a -dirty suffix)
set -euo pipefail

REPO=$(cd "$(dirname "$0")/.." && pwd)
cd "$REPO"

IMAGE=${IMAGE:-myyrakle/barman-cloud-sidecar}
PLATFORMS=${PLATFORMS:-linux/amd64,linux/arm64}
BUILDER=${BUILDER:-barman-rs-builder}
PLUGIN_VERSION=$(sed -n 's/^ARG PLUGIN_VERSION=//p' Dockerfile)

sha=$(git rev-parse --short=8 HEAD)
if [ -n "$(git status --porcelain -- Dockerfile .dockerignore Cargo.toml Cargo.lock crates)" ]; then
  if [ "${ALLOW_DIRTY:-}" != 1 ]; then
    echo "uncommitted changes in the build context; commit them or set ALLOW_DIRTY=1" >&2
    exit 1
  fi
  sha="$sha-dirty"
fi
TAG=${TAG:-$PLUGIN_VERSION-rs.$sha}

# A multi-platform manifest can only be pushed from a docker-container builder.
if ! docker buildx inspect "$BUILDER" >/dev/null 2>&1; then
  docker buildx create --name "$BUILDER" --driver docker-container >/dev/null
fi
docker buildx inspect --bootstrap "$BUILDER" >/dev/null

echo "building $IMAGE:$TAG for $PLATFORMS" >&2
docker buildx build \
  --builder "$BUILDER" \
  --platform "$PLATFORMS" \
  --provenance=false --sbom=false \
  --tag "$IMAGE:$TAG" \
  --push \
  .

docker buildx imagetools inspect "$IMAGE:$TAG"
echo "pushed $IMAGE:$TAG" >&2
