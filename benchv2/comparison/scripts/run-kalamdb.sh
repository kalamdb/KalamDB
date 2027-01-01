#!/usr/bin/env bash
# Run the KalamDB hot-only comparison benchmark.
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
# shellcheck source=resolve-kalamdb-server.sh
source "$ROOT/scripts/resolve-kalamdb-server.sh"
BIN="$KALAMDB_SERVER_BIN"
SETUP="$ROOT/setups/kalamdb"
RESULTS="$ROOT/results"
PORT="${KALAMDB_PORT:-2900}"
RPC_PORT="${KALAMDB_RPC_PORT:-$((PORT + 10))}"

mkdir -p "$RESULTS" "$SETUP/data" "$SETUP/logs"
[[ -x "$BIN" ]] || { echo "Missing $BIN — set KALAMDB_SERVER_BIN or cargo build --release -p kalamdb-server" >&2; exit 1; }

if curl -sf "http://127.0.0.1:${PORT}/health" >/dev/null 2>&1; then
  echo "Port ${PORT} already has a healthy KalamDB — refusing to clobber" >&2
  exit 1
fi

rm -rf "$SETUP/data" "$SETUP/logs"
mkdir -p "$SETUP/data" "$SETUP/logs"

cd "$SETUP"
# shellcheck source=memory-sample.sh
source "$ROOT/scripts/memory-sample.sh"
startup_begin
KALAMDB_SERVER_PORT="$PORT" \
KALAMDB_CLUSTER_API_ADDR="127.0.0.1:$PORT" \
KALAMDB_CLUSTER_RPC_ADDR="127.0.0.1:$RPC_PORT" \
    "$BIN" "$SETUP/server.toml" >"$RESULTS/kalamdb-server.log" 2>&1 &
SERVER_PID=$!
cleanup() {
  kill "$SERVER_PID" 2>/dev/null || true
  wait "$SERVER_PID" 2>/dev/null || true
}
trap cleanup EXIT

for _ in $(seq 1 400); do
  if curl -sf --max-time 1 "http://127.0.0.1:${PORT}/health" >/dev/null; then
    break
  fi
  sleep 0.05
done
HEALTH="$(curl -sf "http://127.0.0.1:${PORT}/health")"
startup_finish
startup_only_exit kalamdb
KALAM_VERSION="$(printf '%s' "$HEALTH" | python3 -c 'import json,sys; print(json.load(sys.stdin).get("version", "unknown"))')"
if [[ "${COMPARISON_WORKLOAD:-operations}" == "realtime" ]]; then
  COMPARISON_SERVER_BUILD="v$KALAM_VERSION $BIN RocksDB synchronous WAL" \
    bash "$ROOT/scripts/run-realtime.sh" --client kalamdb "http://127.0.0.1:${PORT}"
  exit 0
fi

cd "$ROOT"
cargo build --release -p comparison_kalamdb
OUT="$RESULTS/verified-kalamdb-$(date +%Y%m%d-%H%M%S).txt"
# shellcheck source=memory-sample.sh
source "$ROOT/scripts/memory-sample.sh"
memory_mark_ready "$SERVER_PID"
{
  echo "# KalamDB comparison (hot-only, tuned RocksDB/cache)"
  echo "# server_bin=${BIN}"
  echo "# flush.check_interval_seconds=0"
  echo "# table created without FLUSH_POLICY"
  echo "# rocksdb.memory_mode=compact (32MiB cache, 16MiB hot_data, 8MiB hot_index/raft, 1MiB system)"
  echo "# datafusion query_parallelism=2 max_partitions=1 batch_size=128"
  echo "# sql=parameterized; no multi-row batch (matches TB/PB one-row HTTP)"
  echo "# durability=RocksDB synchronous WAL"
  echo "# version=v${KALAM_VERSION}"
  echo "# http2_prior_knowledge=${KALAMDB_HTTP2:-0}"
  echo "# schema_response_cache=on; hot_only_pk_skip_cold=on"
  echo "# started=$(date -u +%Y-%m-%dT%H:%M:%SZ)"
  startup_header
  KALAMDB_URL="http://127.0.0.1:${PORT}" ./target/release/comparison_kalamdb
  echo "# finished=$(date -u +%Y-%m-%dT%H:%M:%SZ)"
} 2>&1 | tee "$OUT"

memory_append_result "$SERVER_PID" "$OUT"

echo "Wrote $OUT"
