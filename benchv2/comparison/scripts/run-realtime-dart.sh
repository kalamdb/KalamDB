#!/usr/bin/env bash
# Exercise native SQL and acknowledged subscriptions, including TLS negotiation.
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
source "$ROOT/scripts/resolve-kalamdb-server.sh"
driver="${DART_BENCH_BIN:?build the release host with scripts/build-realtime-dart.sh first}"
lib="${DART_BENCH_LIB:-$ROOT/../../link/sdks/dart/link/macos/Libs}"
[[ -x "$driver" && "$driver" == /*.app/Contents/MacOS/realtime_dart ]] || {
  echo "DART_BENCH_BIN must point to the built release executable" >&2
  exit 2
}
lib="$(cd "$lib" && pwd)"
KALAMDB_SERVER_BIN="$(cd "$(dirname "$KALAMDB_SERVER_BIN")" && pwd)/$(basename "$KALAMDB_SERVER_BIN")"
mode="${DART_BENCH_TLS:-auto}"
[[ "$mode" == auto || "$mode" == http1 ]] || { echo 'DART_BENCH_TLS must be auto or http1' >&2; exit 2; }
work="$(mktemp -d "${TMPDIR:-/tmp}/dart-realtime.XXXXXXXX")"
server=""
proxy=""
cleanup() {
  for pid in "${proxy:-}" "${server:-}"; do
    if [[ -n "$pid" ]]; then kill "$pid" 2>/dev/null || true; wait "$pid" 2>/dev/null || true; fi
  done
  rm -rf "$work"
}
trap cleanup EXIT
mkdir -p "$ROOT/results"
cd "$work"
cp "$ROOT/setups/kalamdb/server.toml" .
port="$(python3 -c 'import socket; s=socket.socket(); s.bind(("127.0.0.1", 0)); print(s.getsockname()[1])')"
KALAMDB_SERVER_PORT="$port" KALAMDB_CLUSTER_API_ADDR="127.0.0.1:$port" \
  KALAMDB_CLUSTER_RPC_ADDR="127.0.0.1:0" "$KALAMDB_SERVER_BIN" "$work/server.toml" > server.log 2>&1 &
server=$!
# Trust this run's CA in the benchmark process only.
openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:prime256v1 -nodes -days 1 \
  -subj '/CN=Dart benchmark CA' -addext 'basicConstraints=critical,CA:TRUE' -out ca.pem -keyout ca.key 2>openssl.log
openssl req -new -newkey ec -pkeyopt ec_paramgen_curve:prime256v1 -nodes -subj '/CN=localhost' \
  -out server.csr -keyout server.key 2>>openssl.log
printf 'subjectAltName=IP:127.0.0.1\nextendedKeyUsage=serverAuth\n' > extensions
openssl x509 -req -in server.csr -CA ca.pem -CAkey ca.key -CAcreateserial -days 1 -extfile extensions \
  -out server.pem 2>>openssl.log
for _ in {1..400}; do
  if curl -sf --max-time 1 "http://127.0.0.1:$port/health" >/dev/null; then break; fi
  sleep .05
done
kill -0 "$server"
curl -sf --max-time 1 "http://127.0.0.1:$port/health" >/dev/null
node "$ROOT/realtime/dart/tls.mjs" "$port" "$mode" &
proxy=$!
for _ in {1..100}; do [[ -s port ]] && break; sleep .05; done
[[ -s port ]]
export BENCH_TLS_PORT="$(cat port)"
if [[ "$mode" == http1 ]]; then export BENCH_EXPECT_HTTP=1.1; else export BENCH_EXPECT_HTTP="${BENCH_EXPECT_HTTP:-2}"; fi
# Keep the macOS sandbox. Only the public CA and selected library enter the
# disposable host bundle. The private key stays with the local TLS terminator.
bundle="$work/driver.app"
cp -R "${driver%/Contents/MacOS/realtime_dart}" "$bundle"
cp ca.pem "$bundle/Contents/Resources/"
cp "$lib/libkalam_link_dart.dylib" "$bundle/Contents/Frameworks/"
codesign --force --sign - "$bundle/Contents/Frameworks/libkalam_link_dart.dylib"
codesign --force --sign - --preserve-metadata=entitlements "$bundle" >/dev/null
export SSL_CERT_FILE="$bundle/Contents/Resources/ca.pem"
export FRB_DART_LOAD_EXTERNAL_LIBRARY_NATIVE_LIB_DIR="$bundle/Contents/Frameworks/"
out="$ROOT/results/realtime-kalamdb-dart-$(date +%Y%m%d-%H%M%S)-$$.txt"
{
  echo "# started=$(date -u +%Y-%m-%dT%H:%M:%SZ)"
  echo "# server_build=$(shasum -a 256 "$KALAMDB_SERVER_BIN" | cut -c1-12) sdk=$(shasum -a 256 "$lib/libkalam_link_dart.dylib" | cut -c1-12) tls=$mode dart_aot=$(shasum -a 256 "$bundle/Contents/Frameworks/App.framework/App" | cut -c1-12)"
  "$bundle/Contents/MacOS/realtime_dart"
  echo "# finished=$(date -u +%Y-%m-%dT%H:%M:%SZ)"
} | tee "$out"
node "$ROOT/realtime/compare.mjs" "$out"
echo "Wrote $out"
