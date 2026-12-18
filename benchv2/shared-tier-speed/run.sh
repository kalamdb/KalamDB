#!/usr/bin/env bash
# Grow a shared table, flush it to Parquet, and time the pgwire speed scripts.
set -euo pipefail

ROOT="$(cd "$(dirname "$0")" && pwd)"
REPO="$(cd "$ROOT/../.." && pwd)"
BACKEND="$REPO/backend"
PROFILE="${KALAM_CARGO_PROFILE:-dev}"
case "$PROFILE" in
    dev)
        TARGET_DIR="debug"
        ;;
    release)
        TARGET_DIR="release"
        ;;
    *)
        echo "KALAM_CARGO_PROFILE must be dev or release" >&2
        exit 2
        ;;
esac

SERVER_BIN="$REPO/target/${TARGET_DIR}/kalamdb-server"
RESULTS="$ROOT/results"
LOGS="$ROOT/logs"
KALAM_HTTP_PORT=2941
KALAM_PG_PORT=25446
KALAM_SETUP="$ROOT/setups/kalamdb"
KALAM_PID=""
SERVER_BUILD_PID=""

ADMIN_USER="admin"
ADMIN_PASSWORD="kalamdb123"
TARGET_ROWS="${TARGET_ROWS:-smoke}"
BATCH_SIZE="${BATCH_SIZE:-500}"
FLUSH_TIMEOUT="${FLUSH_TIMEOUT:-1800}"

usage() {
    cat <<EOF >&2
Usage: $0

Default is a smoke run: 3000 loaded rows, flush every 1000, small probe counts.
Presets set the loaded row target and flush every 100000 rows. Each checkpoint
inserts 100 rows, reads and updates those latest primary keys, then deletes them:

  TARGET_ROWS=10m|50m|100m|200m|250m|1b $0

Overrides: FLUSH_ROWS INSERTS TXN_INSERTS INDEXED_INSERTS SELECTS UPDATES
           BATCH_SIZE FLUSH_TIMEOUT KALAM_CARGO_PROFILE
EOF
    exit 2
}

if [[ $# -gt 0 ]]; then
    usage
fi

case "$TARGET_ROWS" in
    smoke)
        TARGET_ARG=3000
        FLUSH_ROWS="${FLUSH_ROWS:-1000}"
        INSERTS="${INSERTS:-50}"
        TXN_INSERTS="${TXN_INSERTS:-100}"
        INDEXED_INSERTS="${INDEXED_INSERTS:-100}"
        SELECTS="${SELECTS:-10}"
        UPDATES="${UPDATES:-20}"
        ;;
    10m|50m|100m|200m|250m|1b)
        TARGET_ARG="$TARGET_ROWS"
        FLUSH_ROWS="${FLUSH_ROWS:-100000}"
        INSERTS="${INSERTS:-100}"
        TXN_INSERTS="${TXN_INSERTS:-100}"
        INDEXED_INSERTS="${INDEXED_INSERTS:-100}"
        SELECTS="${SELECTS:-100}"
        UPDATES="${UPDATES:-100}"
        ;;
    *)
        TARGET_ARG="$TARGET_ROWS"
        FLUSH_ROWS="${FLUSH_ROWS:-100000}"
        INSERTS="${INSERTS:-100}"
        TXN_INSERTS="${TXN_INSERTS:-100}"
        INDEXED_INSERTS="${INDEXED_INSERTS:-100}"
        SELECTS="${SELECTS:-100}"
        UPDATES="${UPDATES:-100}"
        ;;
esac

cleanup() {
    local status=$?
    if [[ -n "$KALAM_PID" ]] && kill -0 "$KALAM_PID" 2>/dev/null; then
        kill "$KALAM_PID" 2>/dev/null || true
        wait "$KALAM_PID" 2>/dev/null || true
    fi
    if [[ -n "$SERVER_BUILD_PID" ]] && kill -0 "$SERVER_BUILD_PID" 2>/dev/null; then
        kill "$SERVER_BUILD_PID" 2>/dev/null || true
    fi
    exit "$status"
}
trap cleanup EXIT

port_in_use() {
    local status=0
    lsof -nP -iTCP:"$1" -sTCP:LISTEN >/dev/null 2>&1 || status=$?
    if [[ "$status" -eq 0 ]]; then
        return 0
    fi
    if [[ "$status" -eq 1 ]]; then
        return 1
    fi
    echo "Could not inspect port $1 with lsof (exit $status)." >&2
    exit 1
}

build_client() {
    echo "Building ${PROFILE} shared-tier-speed client"
    if [[ "$PROFILE" == "release" ]]; then
        cargo build --release --bin shared-tier-speed
    else
        cargo build --bin shared-tier-speed
    fi
    CLIENT="$ROOT/target/${TARGET_DIR}/shared-tier-speed"
    [[ -x "$CLIENT" ]] || {
        echo "Build finished but $CLIENT is missing" >&2
        exit 1
    }
}

build_server() {
    echo "Building ${PROFILE} KalamDB server"
    mkdir -p "$LOGS"
    (
        cd "$BACKEND"
        if [[ "$PROFILE" == "release" ]]; then
            cargo build --release --bin kalamdb-server
        else
            cargo build --bin kalamdb-server
        fi
    ) >"$LOGS/server-build.log" 2>&1 || {
        echo "Server build failed. See $LOGS/server-build.log" >&2
        tail -n 40 "$LOGS/server-build.log" >&2 || true
        exit 1
    }
    [[ -x "$SERVER_BIN" ]] || {
        echo "Build finished but $SERVER_BIN is missing" >&2
        exit 1
    }
}

bootstrap_admin() {
    local status_body
    status_body="$(curl --silent --fail "http://127.0.0.1:${KALAM_HTTP_PORT}/v1/api/auth/status")"
    if [[ "$status_body" != *'"needs_setup":true'* ]]; then
        return
    fi
    curl --silent --fail --show-error \
        -X POST "http://127.0.0.1:${KALAM_HTTP_PORT}/v1/api/auth/setup" \
        -H 'content-type: application/json' \
        -d "{\"user\":\"${ADMIN_USER}\",\"password\":\"${ADMIN_PASSWORD}\",\"root_password\":\"${ADMIN_PASSWORD}\"}" \
        >/dev/null
}

start_kalam() {
    if ! command -v lsof >/dev/null 2>&1; then
        echo "lsof is required before the benchmark data directory can be reset." >&2
        exit 1
    fi
    if port_in_use "$KALAM_HTTP_PORT" || port_in_use "$KALAM_PG_PORT"; then
        echo "KalamDB port $KALAM_HTTP_PORT or $KALAM_PG_PORT is already in use." >&2
        exit 1
    fi
    rm -rf "$KALAM_SETUP/data" "$KALAM_SETUP/logs"
    mkdir -p "$KALAM_SETUP/data" "$KALAM_SETUP/logs" "$LOGS"
    echo "Starting one ${PROFILE} KalamDB server (pgwire 127.0.0.1:${KALAM_PG_PORT})"
    (
        cd "$KALAM_SETUP"
        unset KALAMDB_SERVER_HOST KALAMDB_SERVER_PORT KALAMDB_ENABLE_PGWIRE \
            KALAMDB_PGWIRE_HOST KALAMDB_PGWIRE_PORT KALAMDB_ROOT_PASSWORD \
            KALAMDB_DATA_DIR
        exec "$SERVER_BIN" "$KALAM_SETUP/server.toml"
    ) >"$LOGS/kalamdb-server.log" 2>&1 &
    KALAM_PID=$!

    local _
    for _ in $(seq 1 90); do
        if curl --silent --fail --output /dev/null "http://127.0.0.1:${KALAM_HTTP_PORT}/health"; then
            bootstrap_admin
            return
        fi
        if ! kill -0 "$KALAM_PID" 2>/dev/null; then
            echo "KalamDB exited before it became healthy" >&2
            tail -n 60 "$LOGS/kalamdb-server.log" >&2 || true
            exit 1
        fi
        sleep 1
    done
    echo "Timed out waiting for KalamDB health" >&2
    tail -n 60 "$LOGS/kalamdb-server.log" >&2 || true
    exit 1
}

stop_kalam() {
    if [[ -n "$KALAM_PID" ]] && kill -0 "$KALAM_PID" 2>/dev/null; then
        kill "$KALAM_PID" 2>/dev/null || true
        wait "$KALAM_PID" 2>/dev/null || true
    fi
    KALAM_PID=""
}

cd "$ROOT"
mkdir -p "$RESULTS" "$LOGS"
build_client
build_server

RUN_STAMP="$(date -u +%Y%m%dT%H%M%SZ)"
RUN_COMMIT="$(git -C "$REPO" rev-parse --short=12 HEAD 2>/dev/null || echo unknown)"
RUN_DIR="$RESULTS/runs/${RUN_STAMP}-${PROFILE}-rows${TARGET_ARG}-flush${FLUSH_ROWS}"
mkdir -p "$RUN_DIR"
cat >"$RUN_DIR/metadata.txt" <<EOF
timestamp_utc=$(date -u +%Y-%m-%dT%H:%M:%SZ)
commit=$(git -C "$REPO" rev-parse HEAD 2>/dev/null || echo unknown)
profile=${PROFILE}
target_rows=${TARGET_ARG}
flush_rows=${FLUSH_ROWS}
inserts=${INSERTS}
txn_inserts=${TXN_INSERTS}
indexed_inserts=${INDEXED_INSERTS}
selects=${SELECTS}
updates=${UPDATES}
batch_size=${BATCH_SIZE}
flush_timeout_secs=${FLUSH_TIMEOUT}
pg_port=${KALAM_PG_PORT}
EOF
echo "Results directory $RUN_DIR"

start_kalam
set +e
"$CLIENT" run \
    --url "postgres://${ADMIN_USER}:${ADMIN_PASSWORD}@127.0.0.1:${KALAM_PG_PORT}/kalam" \
    --out "$RUN_DIR/timings.json" \
    --data-dir "$KALAM_SETUP/data" \
    --label "shared-tier-${TARGET_ARG}" \
    --target-rows "$TARGET_ARG" \
    --flush-rows "$FLUSH_ROWS" \
    --batch-size "$BATCH_SIZE" \
    --flush-timeout-secs "$FLUSH_TIMEOUT" \
    --inserts "$INSERTS" \
    --txn-inserts "$TXN_INSERTS" \
    --indexed-inserts "$INDEXED_INSERTS" \
    --selects "$SELECTS" \
    --updates "$UPDATES"
CLIENT_STATUS=$?
set -e
if [[ "$CLIENT_STATUS" -ne 0 ]]; then
    echo "Benchmark failed. See $LOGS/kalamdb-server.log" >&2
    tail -n 80 "$LOGS/kalamdb-server.log" >&2 || true
    exit "$CLIENT_STATUS"
fi
stop_kalam
echo "Preserved any previous files under $RESULTS. This run is only in $RUN_DIR"
trap - EXIT
