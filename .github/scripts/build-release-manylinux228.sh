#!/usr/bin/env bash
# Build a release-dist Linux x86_64 GNU binary inside the manylinux_2_28 image
# (glibc 2.28). Intended for GitHub Actions runners that have Docker.
#
# Release CI uses this for the CLI only. The server links prebuilt librusty_v8,
# which needs glibc ≥ 2.30 (pthread_cond_clockwait / sem_clockwait), so the
# server job builds natively on ubuntu-22.04 instead.
#
# Usage:
#   build-release-manylinux228.sh cli
#   build-release-manylinux228.sh server   # not used by release.yml; may fail to link V8
set -euo pipefail

MODE="${1:-}"
if [[ "$MODE" != "cli" && "$MODE" != "server" ]]; then
  echo "Usage: $0 <cli|server>" >&2
  exit 2
fi

ROOT="$(cd "$(dirname "$0")/../.." && pwd)"
cd "$ROOT"

IMAGE_TAG="${KALAMDB_MANYLINUX228_IMAGE:-kalamdb-release-manylinux228:local}"
RUST_VERSION="${RUST_VERSION:-1.99.1}"
DOCKERFILE="${ROOT}/tools/Dockerfile.release-manylinux228"

echo "Building builder image ${IMAGE_TAG} from ${DOCKERFILE}"
docker build \
  --build-arg "RUST_VERSION=${RUST_VERSION}" \
  -t "${IMAGE_TAG}" \
  -f "${DOCKERFILE}" \
  "${ROOT}/tools"

mkdir -p "${ROOT}/.cargo-manylinux228" "${ROOT}/target-manylinux228"

CARGO_CMD="cargo build --profile release-dist --target x86_64-unknown-linux-gnu"
if [[ "$MODE" == "cli" ]]; then
  CARGO_CMD+=" --bin kalam"
else
  CARGO_CMD+=" -p kalamdb-server --no-default-features"
  CARGO_CMD+=" --features \"\${KALAMDB_SERVER_RELEASE_FEATURES}\" --bin kalamdb-server"
fi

echo "Running inside manylinux_2_28: ${CARGO_CMD}"
# Run as root inside the image (rustup lives under /root). Fix ownership after.
# The base image entrypoint is the bare name manylinux-entrypoint, found only
# on /usr/local/bin. PATH above omits that directory, so start bash directly.
docker run --rm \
  --entrypoint /bin/bash \
  -e CARGO_HOME=/cargo \
  -e CARGO_TARGET_DIR=/target \
  -e CARGO_ENCODED_RUSTFLAGS= \
  -e CARGO_INCREMENTAL=0 \
  -e SKIP_UI_BUILD="${SKIP_UI_BUILD:-}" \
  -e KALAMDB_SERVER_RELEASE_FEATURES="${KALAMDB_SERVER_RELEASE_FEATURES:-}" \
  -e LIBCLANG_PATH=/usr/lib64 \
  -e CC=/opt/rh/gcc-toolset-12/root/usr/bin/gcc \
  -e CXX=/opt/rh/gcc-toolset-12/root/usr/bin/g++ \
  -e PATH="/opt/rh/gcc-toolset-12/root/usr/bin:/root/.cargo/bin:/usr/local/cargo/bin:/usr/bin:/bin" \
  -v "${ROOT}:/build:rw" \
  -v "${ROOT}/.cargo-manylinux228:/cargo:rw" \
  -v "${ROOT}/target-manylinux228:/target:rw" \
  -w /build \
  "${IMAGE_TAG}" \
  -lc "${CARGO_CMD}"

OUT_DIR="${ROOT}/target-manylinux228/x86_64-unknown-linux-gnu/release-dist"
if [[ "$MODE" == "cli" ]]; then
  BIN_NAME="kalam"
else
  BIN_NAME="kalamdb-server"
fi
BIN="${OUT_DIR}/${BIN_NAME}"

if [[ ! -f "$BIN" ]]; then
  echo "Expected binary missing: $BIN" >&2
  exit 1
fi

HOST_OUT="${ROOT}/target/x86_64-unknown-linux-gnu/release-dist"
mkdir -p "${HOST_OUT}"
cp -f "$BIN" "${HOST_OUT}/${BIN_NAME}"
chmod +x "${HOST_OUT}/${BIN_NAME}"

# Host packaging/verify steps run as the runner user.
if command -v sudo >/dev/null 2>&1; then
  sudo chown -R "$(id -u):$(id -g)" \
    "${ROOT}/.cargo-manylinux228" \
    "${ROOT}/target-manylinux228" \
    "${HOST_OUT}/${BIN_NAME}" 2>/dev/null || true
fi

echo "Built ${HOST_OUT}/${BIN_NAME}"
