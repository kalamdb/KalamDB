#!/usr/bin/env bash
# Run the same fixtures against one trusted binary at a time on a quiet host.
set -eu
server=${1:?Usage: bash matrix.sh SERVER NEW_RESULTS_DIRECTORY}
out=${2:?Supply a new output directory}
mkdir "$out"
probe="$(cd "$(dirname "$0")" && pwd)/load.mjs"
failed=0
run_trial() {
  local name=$1
  shift
  if node "$probe" "$server" --load "$@" >"$out/$name" 2>&1; then
    printf '%s: ' "$name"
    tail -1 "$out/$name"
  else
    printf 'FAILED %s\n' "$name" >&2
    tail -16 "$out/$name" >&2
    failed=1
  fi
}
run_trial churn 256 16 10 index 0 wide churn
run_trial foreign10000 64 16 30 index 10000
run_trial foreign5000 64 16 30 index 5000
run_trial foreign0 64 16 30 index 0
run_trial wide 1024 16 50 index 0 wide
run_trial burstW 1024 16 160 index 0 wide burst
run_trial narrow 1024 16 50 index 0 narrow
run_trial burstN 1024 16 160 index 0 narrow burst
for groups in 16 64; do
  for index in pk index; do
    run_trial "$groups-$index" 256 "$groups" 40 "$index"
  done
done
run_trial rooms 1024 32 100 index 0 wide rooms
run_trial slow 64 16 200 index 0 wide slow
exit "$failed"
