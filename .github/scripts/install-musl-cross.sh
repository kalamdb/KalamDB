#!/usr/bin/env bash
# Install a musl.cc gcc/g++ cross toolchain and put its bin directory on PATH.
# Usage: install-musl-cross.sh x86_64-linux-musl
set -euo pipefail

prefix="${1:?toolchain prefix, for example x86_64-linux-musl}"
dest="${RUNNER_TEMP:-/tmp}/musl-cross"
mkdir -p "$dest"

if [[ ! -x "$dest/${prefix}-cross/bin/${prefix}-gcc" ]]; then
  curl --proto '=https' --tlsv1.2 -fsSL "https://musl.cc/${prefix}-cross.tgz" | tar -xz -C "$dest"
fi

echo "$dest/${prefix}-cross/bin" >> "${GITHUB_PATH:?GITHUB_PATH is required}"
