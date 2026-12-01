#!/usr/bin/env bash
# Run every top-level offline test, excluding integration tests that require native libraries.
set -euo pipefail
cd "$(dirname "$0")"

tests=()
for test_file in test/*_test.dart test/**/*_test.dart; do
  [[ -f "$test_file" ]] || continue
  case "$test_file" in
    # Skip e2e integration tests that require the native flutter_rust_bridge library
    test/e2e/*) continue ;;
    # Skip integration tests that require a live server
    test/integration/*) continue ;;
  esac
  tests+=("$test_file")
done

# Keep integration tests opt-in and independent of the caller's environment.
export KALAM_INTEGRATION_TEST=0
if [[ -n "${DART_SDK_SYNC_MACHINE_OUTPUT:-}" ]]; then
  mkdir -p "$(dirname "$DART_SDK_SYNC_MACHINE_OUTPUT")"
  flutter test --machine "$@" "${tests[@]}" | tee "$DART_SDK_SYNC_MACHINE_OUTPUT"
else
  flutter test "$@" "${tests[@]}"
fi
