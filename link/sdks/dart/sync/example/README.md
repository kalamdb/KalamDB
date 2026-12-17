# Offline-first chat example

Advanced demo: `kalam_sync` + generated actions + a small Dart REST engine.

**New to KalamDB?** Start with [Saved Messages](example.md). Its send procedure and durable queue come directly from `schema.sql`. This advanced example uses `kalam_sync_generator` for an external REST service. Use separate projects for the two chat schemas.

```bash
kalam init --yes --name chat --languages dart --template simple-live
# Follow example.md to replace the starter schema and screen.
kalam schema gen --languages dart
kalam dev
```

Docs: [Kalam Sync](https://kalamdb.org/docs/dart-sdk/sync).

This example shows extra pieces the starter does not:

- **conversations** — `KalamSyncMode.bidirectional` (local insert + generic DML)
- **messages** — `replicaOnly` (generated `sendMessage` / `markMsgRead`, backend owns the row)
- A REST engine that writes user/assistant/receipt rows into KalamDB

Action source: [`../../generator/example`](../../generator/example).

## Run

Need a **running** KalamDB (`kalam init` + `kalam dev`, or the [server quick start](https://kalamdb.org/docs/server/getting-started)). Use the credentials of a local development account. Set KALAMDB_USER and KALAMDB_PASSWORD in both local shells. Keep them out of source control.

The advanced example needs the full repository and a desktop transport build. For the Android/iOS starter, follow the commands above.

```bash
# 1. Generate actions (first time, or after editing annotations)
cd link/sdks/dart/generator/example
flutter pub get
dart run build_runner build --delete-conflicting-outputs

# 2. REST engine (applies kalam/schema.sql, namespace chat)
cd ../../sync/example/backend
dart pub get
KALAMDB_URL=http://localhost:2900 \
dart run bin/server.dart

# 3. Flutter app (once: flutter create . --project-name kalam_sync_example --platforms=macos)
cd ..
flutter pub get
KALAMDB_URL=http://localhost:2900 \
KALAM_CHAT_URL=http://127.0.0.1:8787 \
flutter run -d macos
```

In the app: FAB creates a conversation, send works online or after the cloud icon (offline). Offline sends stay in the outbox; reconnect flushes REST and an AI demo reply appears. Tap an assistant bubble to enqueue `markMsgRead`.

## E2E tests (contributors)

These talk to a real KalamDB, the generated action module, and the REST engine:

```bash
cd link/sdks/dart/sync
flutter pub get
KALAM_INTEGRATION_TEST=1 \
KALAMDB_URL=http://localhost:2900 \
flutter test test/e2e/chat_sync_e2e_test.dart
```

## Two smaller integrations for the updated SDK

### Shopping list

Copy [shopping_list.dart](lib/shopping_list.dart) into the mobile starter. Add this table to the project schema, regenerate and apply with `kalam dev`. Sign in on both devices as the same account.

```sql
CREATE TABLE items (id TEXT PRIMARY KEY, name TEXT NOT NULL, purchased BOOLEAN NOT NULL) WITH (TYPE='USER');
```

Use this widget below MaterialApp and KalamScope. The stream owns its subscription. Avoid starting a second manual consumer for items.

```dart
ShoppingList<Items>(
  key: ValueKey(db.identity.accountKey),
  items: db.table(KalamTables.items),
  label: (item) => item.name,
  checked: (item) => item.purchased,
  create: (id, name) => Items(id: id, name: name, purchased: false),
  toggle: (item, checked) => Items(id: item.id, name: item.name, purchased: checked),
)
```

Go offline, add coffee and check it off. Restart, reconnect and confirm both devices show the checked item. For different accounts use a shared table with appropriate server policies.

### Field reports

[Field report actions](lib/field_report.dart) show a photo upload followed by a REST submission and a local receipt. Inject your authenticated endpoints, register the returned definition and call `queueReport` with an immutable draft ID. Use the same Drift connection for `markPending`. Both endpoints must honor their idempotency keys. Keep the file available until the remote receipt is durable. An unavailable file needs user repair. A response lost after server commit may cause a repeated request.
