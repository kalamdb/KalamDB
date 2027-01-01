# kalam_link · Typed queries, live rows and SQL functions for Flutter

Start with a SQL table and function. Generate Dart once and use the same types for a one-time read, a realtime subscription and a server call.

```dart
final items = KalamTables.items.bind(client);
final toBuy = items.query().filter(ItemsColumns.purchased.eq(false));

final List<Items> now = await toBuy.get();
final Stream<List<Items>> changes = toBuy.live();
final remaining = await KalamFunctions(client).shop.countItems(
  const CountItemsRequest(isPurchased: false),
);
```

[Commented example](https://pub.dev/packages/kalam_link/example) · [Flutter setup](https://kalamdb.org/docs/dart-sdk/setup) · [Server quick start](https://kalamdb.org/docs/server/getting-started)

| Start here if you need | Package |
| --- | --- |
| An authenticated connection, SQL or live queries | **kalam_link** |
| Generated table bindings, offline reads and queued writes | [kalam_sync](https://pub.dev/packages/kalam_sync) includes Link |
| A custom operation that survives a restart | [kalam_sync_generator](https://pub.dev/packages/kalam_sync_generator) |

## Development workflow

### 1. Choose your setup

**Only need SQL?** Run `flutter pub add kalam_link`, import `package:kalam_link/kalam_link.dart` and follow [connection setup](#connect-to-kalamdb) and [parameterized SQL](#run-sql-directly).

**Want the generated API above?** Use the [Kalam CLI](https://kalamdb.org/docs/cli/init) and Flutter for Android or iOS. The generated Dart file imports `kalam_sync` for its table specs, even when you only call the server. Binding a spec to `client` uses Link directly without opening SQLite.

```bash
mkdir shop && cd shop
kalam init --yes --name shop --languages dart --template simple-live
flutter pub add kalam_sync:^0.9.3
```

For an existing Kalam project, keep your `kalam.toml`. These examples assume the `shop` namespace.

### 2. Define the table and function together

Put this in `schema.sql`. In the starter, append it to keep the sample Users screen working, or replace that screen with the [shopping-list widget](https://kalamdb.org/docs/dart-sdk/sync#shopping-list-screen).

```sql
CREATE TABLE items (
  id TEXT PRIMARY KEY,
  name TEXT NOT NULL,
  purchased BOOLEAN NOT NULL
) WITH (TYPE='USER');

CREATE FUNCTION shop.count_items(is_purchased BOOLEAN)
RETURNS BIGINT
LANGUAGE SQL
AS $$ SELECT COUNT(*) FROM shop.items WHERE purchased = is_purchased $$;
```

### 3. Generate the API and apply the schema

```bash
kalam schema gen --languages dart
kalam dev
```

The first command reads your SQL and writes `lib/generated/kalam.dart`. The second starts the development environment and watches for edits. Review the migration and approve it when prompted. The server needs the matching function before you can invoke it.

| From SQL | In the generated file |
| --- | --- |
| `items` | `Items` with `String id`, `String name` and `bool purchased` |
| `id TEXT PRIMARY KEY` | `KalamTables.items` with row codec and key metadata |
| `purchased BOOLEAN NOT NULL` | `ItemsColumns.purchased` of type `KalamColumn<bool>` |
| `shop.count_items(is_purchased BOOLEAN)` | `CountItemsRequest(isPurchased: ...)` and `api.shop.countItems(...)` |

The CLI generates a request class and a result type. This excerpt omits the JSON codec.

```dart
final class CountItemsRequest {
  const CountItemsRequest({this.isPurchased});
  final bool? isPurchased;
}

typedef CountItemsResult = int?;
// ShopFunctions exposes Future<CountItemsResult> countItems(CountItemsRequest input).
```

Need to send a command offline? The same CLI generates `kalamSchema.open`, `db.queue` and editable `db.local` handlers for application routines. [Save a message and its API request together](https://pub.dev/packages/kalam_sync#send-a-message-offline). Use direct calls for results you need immediately.

After changing SQL, regenerate and check affected call sites with `flutter analyze`. In CI, `kalam schema gen --languages dart --check` detects stale generated code without rewriting it.

## Connect to KalamDB

Reuse a client for the session. Native SQL and function requests negotiate HTTP/2 over HTTPS and use HTTP/1.1 when the server does not select HTTP/2. Plain HTTP uses HTTP/1.1. For a separate native Dio client you can import `package:kalam_link/http.dart` and set `dio.httpClientAdapter = KalamHttpAdapter()` before the first request.

Live feeds share a WebSocket opened with an HTTP/1.1 upgrade. An insert can carry multiple rows in the same binary or JSON message. Iterate over `event.rows` and acknowledge the delivery only after applying the entire batch.

For the generated path, add these imports to `lib/main.dart`. Sync re-exports Link.

```dart
import 'package:kalam_sync/kalam_sync.dart';
import 'generated/kalam.dart';
```

Call `WidgetsFlutterBinding.ensureInitialized()` and `await KalamClient.init()` at startup. Render the app before doing network I/O. Connect after sign-in and reuse the client across screens.

```dart
Future<KalamClient> connect(String url, Future<String> Function() jwt) {
  return KalamClient.connect(
    url: url,
    authProvider: () async => Auth.jwt(await jwt()),
  );
}
```

If you already opened a default `Kalam` session, get its client with `await db.client`. The session owns that client. For a standalone connection, cancel listeners and `await client.dispose()` on logout.

## Read once or keep listening

```dart
final toBuy = KalamTables.items.bind(client).query()
    .filter(ItemsColumns.purchased.eq(false));

// Read a page from the server.
final firstPage = await toBuy.limit(20).get();

// For a live screen, listen to this stream instead of polling.
final updates = toBuy.live();
```

Pass `updates` to a `StreamBuilder<List<Items>>`. Each emission is the current list. Use `client.liveEvents()` for individual insert, update and delete events. A single primary key lets the SDK match updates to rows.

Dart rejects `ItemsColumns.purchased.eq('false')` because the column expects a boolean. Nullable columns support `eq(null)` and `neq(null)`. Dynamic filters can use `.where((c) => c.col('name').eq(value))`.

A live query sends the filter to the server. It sorts and limits the matching rows locally. Narrow the filter to bound memory. For a persistent list and optimistic edits use [`db.table(KalamTables.items).watchLive()`](https://pub.dev/packages/kalam_sync).

## Call your SQL function

```dart
final api = KalamFunctions(client);
final int? remaining = await api.shop.countItems(
  const CountItemsRequest(isPurchased: false),
);
```

Two unpurchased rows give `2`. The count stays fixed until the next call. A direct call needs connectivity. [Queue a summary for later](https://pub.dev/packages/kalam_sync_generator/example) if it must survive a restart.

The CLI generates the following method inside `ShopFunctions`. The request codec maps `isPurchased` to `is_purchased`. Link uses the existing authentication to invoke the function.

```dart
// Generated in lib/generated/kalam.dart. You only write the call above.
Future<CountItemsResult> countItems(CountItemsRequest input) async {
  final result = await _client.invokeRoutine(
    schema: 'shop',
    name: 'count_items',
    epoch: kalamContractEpoch,
    arguments: input.toJson(),
  );
  return _asIntOrNull(result);
}
```

## Run SQL directly

With Link alone, use bound parameters for values. Check the response before reading the rows.

```dart
final result = await client.query(
  r'SELECT id, name FROM shop.items WHERE purchased = $1',
  params: [false],
);
if (!result.success) throw StateError('Could not load items');
final names = result.rows.map((row) => row['name']?.asString());
```

## Authentication and platforms

- Supply a fresh JWT from your auth provider. `Auth.basic(user, password)` exchanges credentials for a JWT. Use `refreshAuth()` when credentials rotate.
- With a configured OIDC issuer, call `await client.exchangeOidcToken(idToken)`. See [Authentication](https://kalamdb.org/docs/dart-sdk/auth) and [Keycloak](https://kalamdb.org/docs/server/integrations/keycloak).
- On iOS, Flutter can use Swift Package Manager or CocoaPods. Both use the bundled arm64 library for iPhone and Apple Silicon simulators. If Xcode has cached the old package layout after an upgrade, run `flutter clean` and `flutter pub get`.
- Android and iOS are the supported Flutter plugin platforms. `KalamClient.isSupportedPlatform` reports support. `KalamClient.init(timeout: ...)` can be retried after a failed load.
- Hybrid X25519MLKEM768 depends on the packaged native TLS provider and the server or reverse proxy.

## More examples

The [protocol demos](https://github.com/kalamdb/KalamDB/tree/main/link/sdks/dart/link/example) create sample tables on a running development server. Set `KALAMDB_URL`, `KALAMDB_USER` and `KALAMDB_PASSWORD` locally before running them.

```bash
dart run example/simple-events/main.dart
dart run example/chat-app/main.dart
```

[Source](https://github.com/kalamdb/KalamDB/tree/main/link/sdks/dart/link) · [Report an issue](https://github.com/kalamdb/KalamDB/issues) · [Apache-2.0 license](https://github.com/kalamdb/KalamDB/blob/main/link/sdks/dart/link/LICENSE)

## SDK checks and release troubleshooting

Run `bash test-offline.sh` for all offline regression and packaging checks.
`test.sh` runs these checks plus server integration tests; `publish.sh` blocks
publication if an offline check fails. Packaging checks cover declared platform
folders, Android arm64-v8a/x86_64 libraries (including their ELF architecture),
and the iOS archive size.

Android and iOS are the supported Flutter plugin platforms. Do not infer desktop
or web support from the presence of bridge build artifacts.

If a just-published version is missing from your local hosted cache, try
`flutter pub cache add kalam_link --version <published-version>`, then
`flutter pub get`. Confirm the release exists and your version constraint allows it.
