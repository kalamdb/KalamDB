#!/usr/bin/env bash
# Run a fresh Postgres Changes fixture, independent of any existing Supabase project.
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
mkdir -p "$ROOT/results"
project="kalamdb-realtime-$(openssl rand -hex 6)"
compose() {
  docker compose -p "$project" -f "$ROOT/setups/supabase/compose.yaml" "$@"
}

export BENCH_DB_PASSWORD BENCH_JWT_SECRET BENCH_ENC_KEY BENCH_SECRET_BASE
BENCH_DB_PASSWORD="$(openssl rand -hex 24)"
BENCH_JWT_SECRET="$(openssl rand -hex 32)"
BENCH_ENC_KEY="$(openssl rand -hex 8)"
BENCH_SECRET_BASE="$(openssl rand -hex 64)"
export BENCH_ANON_TOKEN
BENCH_ANON_TOKEN="$(node --input-type=module -e '
  import { createHmac } from "node:crypto";
  const encode = value => Buffer.from(JSON.stringify(value)).toString("base64url");
  const header = encode({alg: "HS256", typ: "JWT"});
  const claims = encode({role: "anon", exp: Math.floor(Date.now()/1000) + 43200});
  const input = header + "." + claims;
  console.log(input + "." + createHmac("sha256", process.env.BENCH_JWT_SECRET).update(input).digest("base64url"));
')"

cleanup() {
  if [[ $? != 0 ]]; then
    compose logs --tail 60 > "$ROOT/results/supabase-server.log" 2>&1 || true
  fi
  compose down -v --timeout 3
}
trap cleanup EXIT
compose up -d
rest="http://$(compose port rest 3000)"
export BENCH_REALTIME_URL
BENCH_REALTIME_URL="http://$(compose port realtime 4000)"
# The image also serves HTTP 200 during tenant seeding, then exits that VM.
# Wait for the pinned entrypoint to start the permanent server before probing.
for _ in $(seq 1 120); do
  if compose logs --no-color --no-log-prefix realtime | grep -x 'Starting Realtime' >/dev/null &&
    curl -fs --max-time 2 -o /dev/null "$rest/message" &&
    curl -fs --max-time 2 -o /dev/null -H "Authorization: Bearer $BENCH_ANON_TOKEN" \
      "$BENCH_REALTIME_URL/api/tenants/127/health"; then
    COMPARISON_SERVER_BUILD="$(compose config --images | sort | paste -sd ' ' -)" \
      bash "$ROOT/scripts/run-realtime.sh" --client supabase "$rest"
    exit 0
  fi
  sleep 0.5
done
echo "Supabase did not become ready. See results/supabase-server.log" >&2
exit 1
