# Queue a shopping summary offline

**Only queueing a SQL function or procedure?** [Kalam Sync](https://pub.dev/packages/kalam_sync#run-a-server-command-after-reconnect) already does that. Run `kalam schema gen --languages dart`, open with `kalamSchema.open` and use `db.queue.chat.sendMessage(...)`. Add this generator for custom Dart work such as HTTP requests, uploads or multiple steps.

A user taps **Send summary** on a train. When the phone reconnects, the app calls the generated `shop.countItems` function and sends the result to your service. The outbox stores the request across restarts.

Start with the [shopping-list schema](https://kalamdb.org/docs/dart-sdk#flutter-sdk-development-workflow) in the `shop` project. You need Dart 3.11+ and an authenticated callback that sends a count and an idempotency key to your backend.

```bash
# Generate Items, CountItemsRequest and KalamFunctions from schema.sql.
kalam schema gen --languages dart
flutter pub add --dev kalam_sync_generator build_runner
```

## Write lib/shop_actions.dart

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

## Generate the queue

```bash
dart run build_runner build
```

Open `lib/shop_actions.g.dart`. It contains the payload codec, `shopActionsDefinitions` and `ShopActionsQueue.sendSummary`. Import the source file, which already includes the generated part.

## Wire the action into your app

```dart
import 'package:kalam_sync/kalam_sync.dart';
import 'generated/kalam.dart';
import 'shop_actions.dart';

Future<Kalam> openShop(
  String url,
  String userId,
  AuthProvider auth,
  Future<void> Function(int, String) send,
) {
  // Register on every open so saved actions can run after a restart.
  return kalamSchema.open(
    url: url,
    namespace: 'shop',
    subject: userId,
    authProvider: auth,
    syncTables: [KalamTables.items],
    actionDefinitions: shopActionsDefinitions(ShopActions(send)),
  );
}

Future<KalamActionRecord> requestSummary(Kalam db) {
  // Call from a button. This returns a local receipt, even offline.
  return ShopActionsQueue.forDatabase(db).sendSummary(
    const SummaryArgs(purchased: false),
  );
}
```

The count reflects server state when the first successful count step runs. Pending edits in another queue may still be local. If you need a count of what the user saw at tap time, save that count in the payload instead.

To try it without an email service during development, pass `(count, key) async => debugPrint('Count: $count')` from Flutter. This prints the count only. A real endpoint must accept repeated requests for the same key without sending a second email.

[How the function is generated](https://pub.dev/packages/kalam_link) · [Outbox and retries](https://pub.dev/packages/kalam_sync#recover-a-failed-write) · [Multi-step chat example](https://github.com/kalamdb/KalamDB/tree/main/link/sdks/dart/generator/example)
