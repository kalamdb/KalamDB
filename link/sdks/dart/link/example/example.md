# One typed query for a list that updates live

Use the [shopping-list schema](https://kalamdb.org/docs/dart-sdk#flutter-sdk-development-workflow) with the `shop` namespace. Run `kalam schema gen --languages dart` and apply the schema with `kalam dev`. The generated file imports `kalam_sync`, which exports `KalamClient` from `kalam_link`.

Save this as `lib/shop_queries.dart` alongside `lib/generated/kalam.dart`.

```dart
import 'package:kalam_sync/kalam_sync.dart';
import 'generated/kalam.dart';

class ShopQueries {
  ShopQueries(KalamClient client)
      : toBuy = KalamTables.items.bind(client).query()
            .filter(ItemsColumns.purchased.eq(false)),
        api = KalamFunctions(client);

  // Dart checks the boolean filter and the Items row type.
  final KalamTableQuery<Items> toBuy;
  final KalamFunctions api;

  // Fetch once for a refresh button.
  Future<List<Items>> refresh() => toBuy.get();

  // Or give this stream to StreamBuilder for a live screen.
  Stream<List<Items>> watch() => toBuy.live();

  // The CLI turned count_items(is_purchased BOOLEAN) into this typed call.
  Future<int?> count() => api.shop.countItems(
    const CountItemsRequest(isPurchased: false),
  );
}
```

## Use it from Flutter

In the [shopping-list app](https://kalamdb.org/docs/dart-sdk#flutter-sdk-development-workflow), `db` is the open `Kalam` session. Reuse its default Link client. For a standalone client, see [connect to KalamDB](https://pub.dev/packages/kalam_link#connect-to-kalamdb).

```dart
// The session owns this client and closes it on db.dispose().
final client = await db.client;
final shop = ShopQueries(client);

// A one-time read and a SQL function call both need a connection.
final items = await shop.refresh();
final remaining = await shop.count();

// For the screen, create the stream once outside build().
final updates = shop.watch();
```

With two unpurchased items, `items` contains two `Items` and `remaining` is 2. Listen to `updates` and add coffee from another device on the same account. The list updates, while the earlier count stays 2 until you call `count()` again.

Use [kalam_sync](https://pub.dev/packages/kalam_sync) for cached reads and optimistic edits. Use [kalam_sync_generator](https://pub.dev/packages/kalam_sync_generator/example) to send the count later through the outbox.
