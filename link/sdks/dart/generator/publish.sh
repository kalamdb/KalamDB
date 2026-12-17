#!/usr/bin/env bash
# publish.sh — Publish kalam_sync_generator to pub.dev
# Usage: ./publish.sh [--dry-run]
set -euo pipefail

DRY_RUN=false
for arg in "$@"; do
  case "$arg" in
    --dry-run) DRY_RUN=true ;;
  esac
done

cd "$(dirname "$0")"

echo "==> Checking git working tree..."
if [[ -n "$(git status --porcelain -- .)" ]]; then
  echo "ERROR: Uncommitted changes detected in this package directory."
  echo "Commit or stash them before publishing."
  git status --short -- .
  exit 1
fi

echo "==> Running dart pub get..."
dart pub get

echo "==> Running full package static analysis..."
dart analyze --fatal-infos .

echo "==> Running offline tests (fail release on failing tests)..."
# flutter_test/ needs a live server and stays in CI. dart test covers the generator.
dart test

if $DRY_RUN; then
  echo "==> Dry run — validating package (no upload)..."
  dart pub publish --dry-run
  echo ""
  echo "Dry run complete. Run './publish.sh' (without --dry-run) to publish."
else
  PACKAGE_NAME=$(grep '^name:' pubspec.yaml | sed 's/^name:[[:space:]]*//')
  PACKAGE_VERSION=$(grep '^version:' pubspec.yaml | sed 's/^version:[[:space:]]*//')

  echo "==> Checking if $PACKAGE_NAME $PACKAGE_VERSION is already published..."
  if curl -sf "https://pub.dev/api/packages/$PACKAGE_NAME/versions/$PACKAGE_VERSION" >/dev/null 2>&1; then
    echo "✅ Version $PACKAGE_VERSION of $PACKAGE_NAME is already published on pub.dev. Skipping."
    exit 0
  fi

  echo "==> Publishing kalam_sync_generator to pub.dev..."
  dart pub publish --force
fi
