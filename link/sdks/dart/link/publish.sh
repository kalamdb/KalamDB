#!/usr/bin/env bash
# publish.sh — Publish kalam_link to pub.dev
# Usage: ./publish.sh [--dry-run]
set -euo pipefail

DRY_RUN=false
SKIP_NATIVE_CHECK=false
for arg in "$@"; do
  case "$arg" in
    --dry-run) DRY_RUN=true ;;
    --skip-native-check) SKIP_NATIVE_CHECK=true ;;
  esac
done

cd "$(dirname "$0")"

# ── Validate that native artefacts exist for every declared platform ──────
if ! $SKIP_NATIVE_CHECK; then
  echo "==> Checking native library artefacts (file existence + git-tracked)..."
  MISSING=()
  UNTRACKED=()

  check_native() {
    local file="$1" label="$2"
    if [[ ! -f "$file" ]]; then
      MISSING+=("$label")
    elif ! git ls-files --error-unmatch "$file" >/dev/null 2>&1; then
      UNTRACKED+=("$label ($file)")
    fi
  }

  # Android (at least arm64-v8a + x86_64)
  check_native android/src/main/jniLibs/arm64-v8a/libkalam_link_dart.so "android/arm64-v8a"
  check_native android/src/main/jniLibs/x86_64/libkalam_link_dart.so    "android/x86_64"
  # iOS
  check_native ios/Frameworks/kalam_link_dart.xcframework/Info.plist "ios/metadata"
  check_native ios/Frameworks/kalam_link_dart.xcframework/ios-arm64/libkalam_link_dart.a "ios/device"
  check_native ios/Frameworks/kalam_link_dart.xcframework/ios-arm64-simulator/libkalam_link_dart.a "ios/simulator"
  # Web WASM
  check_native web/pkg/kalam_link_dart_bg.wasm                           "web/wasm"

  if [[ ${#MISSING[@]} -gt 0 ]]; then
    echo ""
    echo "ERROR: Missing pre-built native libraries for: ${MISSING[*]}"
    echo "Run './build.sh' to prepare the SDK for this host, or './build.sh all' for a full release rebuild."
    echo "Or pass --skip-native-check to bypass this validation."
    exit 1
  fi

  if [[ ${#UNTRACKED[@]} -gt 0 ]]; then
    echo ""
    echo "ERROR: Native libraries exist on disk but are NOT committed to git."
    echo "dart pub publish only packages git-tracked files. Run:"
    echo ""
    for entry in "${UNTRACKED[@]}"; do echo "  git add <file> # $entry"; done
    echo "  git commit -m 'chore(dart): pre-built native libs'"
    echo ""
    echo "Or pass --skip-native-check to bypass this validation."
    exit 1
  fi

  echo "    All native artefacts present and git-tracked."
fi

echo "==> Checking git working tree..."
if [[ -n "$(git status --porcelain -- .)" ]]; then
  echo "ERROR: Uncommitted changes detected in this package directory."
  echo "Commit or stash them before publishing."
  git status --short -- .
  exit 1
fi

echo "==> Running flutter pub get..."
flutter pub get

echo "==> Running full package static analysis..."
dart analyze --fatal-infos .

echo "==> Running offline tests (fail release on failing tests)..."
bash ./test-offline.sh

if $DRY_RUN; then
  echo "==> Dry run — validating package (no upload)..."
  flutter pub publish --dry-run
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
  
  echo "==> Publishing kalam_link to pub.dev..."
  flutter pub publish --force
fi
