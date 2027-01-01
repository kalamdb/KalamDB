#!/usr/bin/env bash
# Start each selected database on a fresh fixture and measure native subscriptions.
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"

mkdir -p "$ROOT/results"
if [[ "${1:-}" == "--client" ]]; then
  [[ $# == 3 ]] || exit 2
  system="$2"
  base="$3"
  out="$ROOT/results/realtime-${system}-${REALTIME_RUN_ID:-$(date +%Y%m%d-%H%M%S)}.txt"
  {
    echo "# started=$(date -u +%Y-%m-%dT%H:%M:%SZ)"
    echo "# server_build=${COMPARISON_SERVER_BUILD:-unrecorded}"
    if [[ "$system" == spacetimedb ]]; then
      COMPARISON_WORKLOAD=realtime SPACETIMEDB_URL="$base" "$ROOT/target/release/comparison_spacetimedb"
    else
      node "$ROOT/realtime/run.mjs" "$system" "$base"
    fi
    echo "# finished=$(date -u +%Y-%m-%dT%H:%M:%SZ)"
  } 2>&1 | tee "$out"
  echo "Wrote $out"
  exit 0
fi

if [[ $# == 0 ]]; then
  set -- kalamdb trailbase pocketbase surrealdb spacetimedb convex
elif [[ $# == 1 && "$1" == --all ]]; then
  set -- kalamdb trailbase pocketbase surrealdb spacetimedb convex supabase
fi
for system in "$@"; do
  case "$system" in
    kalamdb|trailbase|pocketbase|surrealdb|spacetimedb|convex|supabase) ;;
    *) echo "Unknown realtime system: $system" >&2; exit 2 ;;
  esac
done
batch="$(date +%Y%m%d-%H%M%S)-$$"
logs=()
failed=()
index=0
for system in "$@"; do
  index=$((index + 1))
  run_id="$batch-$index"
  if REALTIME_RUN_ID="$run_id" COMPARISON_WORKLOAD=realtime COMPARISON_STARTUP_ONLY=0 \
    bash "$ROOT/scripts/run-$system.sh"; then
    logs+=("$ROOT/results/realtime-$system-$run_id.txt")
  else
    failed+=("$system")
  fi
done
if (( ${#logs[@]} )); then
  node "$ROOT/realtime/compare.mjs" "${logs[@]}" | tee "$ROOT/results/realtime-summary-$batch.txt"
fi
if (( ${#failed[@]} )); then
  echo "Failed realtime systems: ${failed[*]}" >&2
  exit 1
fi
