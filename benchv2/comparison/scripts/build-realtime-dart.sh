#!/usr/bin/env bash
# Generate a disposable macOS Flutter release host. No app or user data needed.
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
SDK="$(cd "$ROOT/../../link/sdks/dart/link" && pwd)"
dir="${1:?pass a fresh build directory}"
[[ ! -e "$dir" ]] || { echo "Build directory already exists" >&2; exit 2; }
flutter create --empty --project-name realtime_dart --no-pub --platforms macos "$dir" >&2
cd "$dir"
cat >pubspec.yaml <<EOF
name: realtime_dart
environment:
  sdk: ">=3.13.0 <4.0.0"
dependencies:
  flutter:
    sdk: flutter
  kalam_link:
    path: "$SDK"
EOF
cp "$ROOT/realtime/dart/main.dart" lib/main.dart
/usr/libexec/PlistBuddy -c 'Add :com.apple.security.network.client bool true' macos/Runner/Release.entitlements
flutter pub get >&2
flutter build macos --release --no-pub >&2
echo "$PWD/build/macos/Build/Products/Release/realtime_dart.app/Contents/MacOS/realtime_dart"
