#!/usr/bin/env bash
# Fail if a Linux ELF binary requires a glibc newer than the allowed maximum.
# Usage: verify-linux-glibc.sh <binary> [max_version]
# Default max_version is 2.28 (RHEL 8 / AlmaLinux 8 / manylinux_2_28).
set -euo pipefail

if [[ $# -lt 1 || $# -gt 2 ]]; then
  echo "Usage: $0 <binary> [max_glibc_version]" >&2
  exit 2
fi

BIN="$1"
MAX_VERSION="${2:-2.28}"

if [[ ! -f "$BIN" ]]; then
  echo "Binary not found: $BIN" >&2
  exit 1
fi

if ! command -v objdump >/dev/null 2>&1; then
  echo "objdump is required" >&2
  exit 1
fi

dump_out="$(mktemp)"
trap 'rm -f "$dump_out"' EXIT
set +e
objdump -T "$BIN" >"$dump_out" 2>/tmp/verify-linux-glibc-objdump.err
objdump_status=$?
set -e
if [[ "$objdump_status" -ne 0 ]]; then
  echo "objdump -T failed for $BIN (exit ${objdump_status})" >&2
  cat /tmp/verify-linux-glibc-objdump.err >&2 || true
  exit 1
fi

mapfile -t versions < <(grep -oE 'GLIBC_[0-9]+(\.[0-9]+)+' "$dump_out" | sed 's/^GLIBC_//' | sort -Vu)

if [[ ${#versions[@]} -eq 0 ]]; then
  echo "No GLIBC_* versions (likely musl/static); OK for $BIN"
  exit 0
fi

highest="${versions[-1]}"
echo "GLIBC versions for $(basename "$BIN"): ${versions[*]}"
echo "Highest required: GLIBC_${highest} (limit GLIBC_${MAX_VERSION})"

# sort -V: if MAX sorts before highest and they differ, highest is newer than MAX.
if [[ "$highest" != "$MAX_VERSION" ]] \
  && [[ "$(printf '%s\n%s\n' "$MAX_VERSION" "$highest" | sort -V | tail -1)" == "$highest" ]]; then
  echo "ERROR: $BIN requires GLIBC_${highest}, which exceeds GLIBC_${MAX_VERSION}" >&2
  objdump -T "$BIN" | grep -E "GLIBC_${highest}" | head -20 >&2 || true
  exit 1
fi

echo "OK: glibc requirement within GLIBC_${MAX_VERSION}"
