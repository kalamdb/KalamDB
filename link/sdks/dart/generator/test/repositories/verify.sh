#!/usr/bin/env bash
# Build a real temporary consuming app. The optional server always uses a fresh home.
set -euo pipefail
fixture=$(cd "$(dirname "$0")" && pwd)
sdk=$(cd "$fixture/../../.." && pwd)
cli=${KALAM_CLI:-"$sdk/../../../target/debug/kalam"}
tmp=$(mktemp -d)
running=false
cleanup() {
  if "$running"; then
    HOME="$tmp/home" "$cli" down --project-dir "$tmp/server" --agent || return
  fi
  rm -rf "$tmp"
}
trap cleanup EXIT
cd "$tmp"
mkdir -p test schema
cp "$fixture/schema.sql" schema/
cp "$fixture/offline.dart.in" test/repositories_test.dart
cat >pubspec.yaml <<EOF
name: repository_probe
environment:
  sdk: ^3.11.0
dependencies:
  flutter:
    sdk: flutter
  kalam_sync:
    path: "$sdk/sync"
  drift: ^2.35.0
dev_dependencies:
  kalam_sync_generator:
    path: "$sdk/generator"
  build_runner: ^2.16.2+1
  drift_dev: ^2.35.0
  flutter_test:
    sdk: flutter
dependency_overrides:
  kalam_sync:
    path: "$sdk/sync"
  analyzer: 14.5.0
EOF
flutter pub get "$@"
mkdir -p lib/db/tables
cat >lib/db/tables/news.dart <<'DART'
import 'package:drift/drift.dart';
import 'package:kalam_sync/kalam_sync.dart';
import '../../generated/kalam.dart';
import '../database.dart';
import 'news.base.dart';

@DataClassName('NewsRow')
@KalamTable(mode: KalamTableMode.replica, instance:#posted,history:#posted)
class LocalNews extends NewsBase {
  TextColumn get searchText=>text().nullable()();
  @KalamOnReceive()
  static LocalNewsCompanion receive(News row)=>LocalNewsCompanion(searchText:Value(row.title.toLowerCase()));
}
DART
generate() {
  dart run kalam_sync_generator:kalam_drift --cli "$cli" --schema schema --namespace demo \
    --feed Catalog:id --feed News --repository Catalog:synced --editable Catalog:stock --repository Properties:synced \
    --repository Drafts:local --table-source News:lib/db/tables/news.dart
}
generate
echo '// Custom implementation' >>lib/db/tables/catalog.repository.dart
generate
grep -q 'Custom implementation' lib/db/tables/catalog.repository.dart
cp "$fixture/news_actions.dart.in" lib/db/news_actions.dart
dart run build_runner build
dart analyze lib test
flutter test --no-pub --reporter expanded test/repositories_test.dart

if [[ "${KALAM_TEST_LIVE:-0}" == 1 ]]; then
  mkdir home server
  port=${KALAM_TEST_PORT:-32951}
  HOME="$tmp/home" "$cli" init --project-dir "$tmp/server" --name krep --yes --languages dart --agent >init.log
  HOME="$tmp/home" "$cli" up --project-dir "$tmp/server" -p "$port" --agent
  running=true
  export KREP_URL="http://127.0.0.1:$port"
  KREP_USER=$(sed -n 's/^KALAM_USER=//p' server/.env | tr -d '"')
  KREP_PASS=$(sed -n 's/^KALAM_PASSWORD=//p' server/.env | tr -d '"')
  export KREP_USER KREP_PASS
  if [[ $(uname) == Darwin ]]; then
    mkdir kalam_link_dart.framework
    ln -s "$sdk/../../../target/debug/libkalam_link_dart.dylib" kalam_link_dart.framework/kalam_link_dart
  else
    export LD_LIBRARY_PATH="$sdk/../../../target/debug:${LD_LIBRARY_PATH:-}"
  fi
  cp "$fixture/live.dart.in" test/live_test.dart
  flutter test --no-pub --reporter expanded test/live_test.dart
fi
