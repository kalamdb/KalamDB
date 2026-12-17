# kalam_sync_generator · Typed offline actions for Flutter

**Only queueing a SQL function or procedure?** [Kalam Sync](https://pub.dev/packages/kalam_sync#run-a-server-command-after-reconnect) already does that. Run `kalam schema gen --languages dart`, open with `kalamSchema.open` and use `db.queue.chat.sendMessage(...)`. For a pending row, implement [the local Dart stub](https://pub.dev/packages/kalam_sync#send-a-message-offline) and call `db.local.chat.sendMessage(...)`. Add this generator for custom Dart work such as HTTP requests, uploads or multiple steps.

Let users tap **Send summary** even when offline. Save the request on the phone, call a generated KalamDB function after reconnect and deliver the result to your service.

```dart
final receipt = await ShopActionsQueue.forDatabase(db).sendSummary(
  const SummaryArgs(purchased: false),
);
```

[Commented example](https://pub.dev/packages/kalam_sync_generator/example) · [Offline actions guide](https://kalamdb.org/docs/dart-sdk/sync-actions)

## Which generator do I need?

| You write | Run | You get |
| --- | --- | --- |
| SQL tables and functions in `schema.sql` | `kalam schema gen --languages dart` | `lib/generated/kalam.dart` with typed rows, columns, table specs, direct calls and queued commands |
| A custom operation in `lib/shop_actions.dart` | `dart run build_runner build` | `lib/shop_actions.g.dart` with a payload codec, action registration and typed queue |

For **queries, subscriptions and SQL functions**, start with [kalam_link](https://pub.dev/packages/kalam_link). For **offline inserts, patches and deletes**, use [kalam_sync](https://pub.dev/packages/kalam_sync). Both paths can use the CLI output alone. Add this package when you want to queue your own work.

## Development workflow

### 1. Generate the shopping-list API

Start with the [shopping-list schema and Flutter starter](https://kalamdb.org/docs/dart-sdk#flutter-sdk-development-workflow). Use Dart 3.11+ for this generator. Run both commands in your Flutter project.

```bash
kalam schema gen --languages dart
flutter pub add --dev kalam_sync_generator build_runner
```

The generated call `api.shop.countItems(CountItemsRequest(isPurchased: false))` counts unpurchased items on the server. Run `kalam dev` to apply the schema locally.

### 2. Describe the extra work

Create `lib/shop_actions.dart`. Store only what the app needs after a restart. This example saves a boolean and resolves the current user's credentials when the action runs.

```dart
import 'package:kalam_sync/kalam_sync.dart';
import 'generated/kalam.dart';

part 'shop_actions.g.dart';

@KalamActionPayload()
final class SummaryArgs {
  const SummaryArgs({required this.purchased});
  final bool purchased;
}

@KalamActionModule(namespace: 'shop')
final class ShopActions {
  const ShopActions(this.send);

  // Your authenticated endpoint must deduplicate by this key.
  final Future<void> Function(int count, String idempotencyKey) send;

  @KalamAction(name: 'sendSummary')
  Future<void> sendSummary(KalamActionContext context, SummaryArgs args) async {
    // Read from KalamDB when the queue runs. Save the count for retries.
    final count = await context.step<int>(
      'count',
      run: (_) async {
        final api = KalamFunctions(await context.requireClient());
        final value = await api.shop.countItems(
          CountItemsRequest(isPurchased: args.purchased),
        );
        if (value == null) throw StateError('Missing server count');
        return value;
      },
      encode: (value) => value,
      decode: (value) => value as int,
    );

    // A lost HTTP response can repeat this call with the same key.
    await send(count, context.idempotencyKey);
  }
}
```

Use an unnamed constructor with named parameters. Supported payload fields include `String`, `bool`, `int`, `double`, `DateTime`, `List<String>`, `Map<String, Object?>` and their nullable forms. Keep map contents JSON-compatible.

### 3. Inspect what build_runner writes

```bash
dart run build_runner build
```

Open `lib/shop_actions.g.dart`. Import `shop_actions.dart` in the app. The `part` declaration already includes the generated code.

| Your annotation | Generated output |
| --- | --- |
| `@KalamActionPayload()` | Codecs that round-trip `SummaryArgs` as `{"purchased": false}` |
| `@KalamActionModule(namespace: 'shop')` | `shopActionsDefinitions(module)` registers the executor and codec |
| `@KalamAction(name: 'sendSummary')` | `ShopActionsQueue.sendSummary` queues the key `shop.sendSummary` |

Here is the generated queue method, shortened to its signature.

```dart
Future<KalamActionRecord> sendSummary(
  SummaryArgs payload, {
  String? actionId,
  String? orderingKey,
  KalamOptimisticMutation? optimistic,
});
```

### 4. Register once and enqueue from a button

Import `generated/kalam.dart` and `shop_actions.dart`. Pass your authenticated `send(count, idempotencyKey)` callback into `ShopActions`. Register it every time you open the account so earlier requests can resume.

```dart
final db = await kalamSchema.open(
  url: serverUrl,
  namespace: 'shop',
  subject: userId,
  authProvider: loadAuth,
  syncTables: [KalamTables.items],
  actionDefinitions: shopActionsDefinitions(ShopActions(send)),
);

final queue = ShopActionsQueue.forDatabase(db);
final receipt = await queue.sendSummary(const SummaryArgs(purchased: false));
```

The receipt means the phone saved the request. Watch `db.outbox.watchPending()` and `db.outbox.watchFailed()` for delivery progress. A custom action runs independently of ordinary table edits unless you coordinate them. The count comes from the server when the count step runs.

### 5. Make retries safe

- Supply the same `actionId` for a retry of the same request. Use a fresh ID for a new tap. An omitted ID is generated for you.
- Give dependent actions the same `orderingKey`. A failed or delayed action holds later requests in that group.
- `context.step` reuses a saved result. If delivery fails, the next attempt sends the saved count. The service must deduplicate by key in case the first response was lost.
- After editing annotations, rerun `build_runner`. Keep keys and stored payloads compatible with already queued work. After SQL edits, rerun `kalam schema gen`. Run `flutter analyze` after either change.

[Retry or discard failed actions](https://pub.dev/packages/kalam_sync#recover-a-failed-write) · [Generated chat actions](https://github.com/kalamdb/KalamDB/tree/main/link/sdks/dart/generator/example) · [Full Flutter chat app](https://github.com/kalamdb/KalamDB/tree/main/link/sdks/dart/sync/example)
