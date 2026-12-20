# kalam_sync_generator · Typed offline actions for Flutter

**Only queueing a SQL function or procedure?** [Kalam Sync](https://pub.dev/packages/kalam_sync#run-a-server-command-after-reconnect) already does that. Run `kalam schema gen --languages dart`, open with `kalamSchema.open` and use `db.queue.chat.sendMessage(...)`. For a pending row, implement [the local Dart stub](https://pub.dev/packages/kalam_sync#send-a-message-offline) and call `db.local.chat.sendMessage(...)`. Add this generator for custom Dart work such as HTTP requests, uploads or multiple steps.

Let users tap **Send summary** even when offline. Save the request on the phone, call a generated KalamDB function after reconnect and deliver the result to your service.

```dart
final receipt = await ShopActionsQueue.forDatabase(db).sendSummary(
  const SummaryArgs(purchased: false),
);
```

[Commented example](https://pub.dev/packages/kalam_sync_generator/example) · [Offline actions guide](https://kalamdb.org/docs/dart-sdk/sync-actions)

## Drift repositories in 0.9.9

Use the matching generator and runtime with a Dart-capable Kalam CLI. The example under [test/repositories](test/repositories) includes a shared catalog, private properties, a read-only news feed and device-only drafts.

```sh
dart run kalam_sync_generator:kalam_drift --schema schema --namespace demo \
  --repository Catalog:synced --editable Catalog:stock \
  --repository Properties:synced --repository Drafts:local \
  --repository News:replica:posted
dart run build_runner build
```

Open a separate Drift database for each account, server and authorization scope. Bind that database to a Kalam session and open the generated repositories once after admission. The group attaches only its declared feeds. Leave those tables out of the generic cached-table list to avoid duplicate subscriptions.

```dart
final repos = await KalamRepositories.open(session);
await repos.localCatalog.update('pen', stock: const Value(6));
await repos.localProperties.upsert(const Properties(id: 'theme', value: 'dark'));
await repos.localDrafts.put(const Drafts(id: 'draft', body: 'Later'));
final news = repos.localNews.watchRows();
```

| Mode | API and storage |
| --- | --- |
| local | Typed local put, delete and reads. No feed or DML. Include device-only SQL declarations as a separate generator input and exclude them from server deployment. |
| replica | Inbound projection and reads. The optional instance column invalidates local state on key reuse. Route outgoing commands through an authorized action. |
| synced | Inbound projection, immediate SQLite changes and ordered parameterized DML. With an editable list only the named patch arguments are generated. Without a list the API also permits full insert, upsert and delete. |

Override `canWrite(before, after)` on an editable synced repository for row-specific preconditions. Enforce access in the server as well. For simultaneous edits, DML sets absolute values. Use a transactional server command for an atomic decrement, purchase or reservation. An ordinary INSERT can fail on replay after a lost reply. Use an idempotent command for effects that cannot be repeated.

Each generated repository needs a String or int primary key and a complete CLI model. Composite table mappings still use `--key` and a custom repository. Store dates as text in Drift when exact timestamps identify an occurrence. Keep local fields nullable, defaulted or supplied by the editable load hook. An authoritative replacement marks rows, replays the staged snapshot and removes missing rows in one transaction. A confirmed refresh updates the server fields. Inspect `watchWithSyncState()` for outstanding DML, including failed intent.

Use `--no-repository-stubs` to supply your own repository subclass and register its `consumer()` on an existing guarded session. The consumer and its callbacks must use the checkpoint database. Only open feeds within the current authorization scope. Raw Drift and ingestion methods are trusted infrastructure.

Use `KalamDriftQuery` with a stable unique indexed cursor to list older cached rows, watch a live window and apply a transactional action across all cached pages. A window starts with `refresh()`. Close it when the screen is disposed. Bulk actions use bounded reads in one transaction. Interruption before commit leaves no partial local changes. They do not claim to cover unseen remote history.

Run `bash test/repositories/verify.sh --offline` with cached packages. Set `KALAM_TEST_LIVE=1` to start a disposable local server, test two ordinary users and stop it. The live fixture expects debug Kalam CLI, server and Dart bridge builds in the repository target directory. Set `KALAM_CLI` to select another CLI.


## Editable table policies

The SQL schema supplies column types and the primary key. Run the generator once to create editable subclasses. Put the policy on the subclass, then regenerate without a duplicate `--repository` or `--editable` for that model. Use literal enum values and symbols for the policy. The generator reads them before Drift builds the database.

```dart
@KalamTable(mode: KalamTableMode.replica, instance: #posted,
  history: #posted, days: 7)
@DataClassName('NewsRow')
@TableIndex(name: 'news_time', columns: {#kalamTime, #id})
class LocalNews extends NewsBase {
  TextColumn get searchText => text().nullable()();

  @KalamOnReceive()
  static LocalNewsCompanion receive(News row) =>
      LocalNewsCompanion(searchText: Value(row.title.toLowerCase()));
}
```

Omit the hook for normal mapping. A receive hook returns a companion containing only computed device fields. Omitted device fields survive updates. A change to the optional instance field resets local state. Use `mode: KalamTableMode.local` for offline-only tables or `mode: KalamTableMode.synced, writable: [#stock]` for an update-only catalog.

```dart
final news = repos.localNews;
final window = news.timeline().watch(
  pageSize: 20, history: () => news.history(session),
);
final subscription = window.changes.listen(render, onError: showError);
await window.refresh();  // cache first
await window.loadMore(); // on scroll or explicit request
// When the screen closes
await subscription.cancel();
await window.close();
```

The generated group calls `recentConsumer()` for a timed replica. The seven-day lower bound is fixed when the repository first opens its recent range. Use an immutable creation time. The generated microsecond value and primary key form a stable ordering, while `version` tracks server updates. The initial subscription and its replacement cover the recent range only. Older rows are queried on demand and persisted in Drift. The query skips empty periods and rechecks only its returned interval, including missing rows. Expanding the archive never moves the live checkpoint. It is a cache, with no automatic eviction or continuous subscription for older rows. Clear it on authorization changes. For a custom screen, keep a history handle, call `loadOlder(limit: 20)`, and optionally pass its `position` to `history(session, before: position)` in the same account and range.

Use `changedSince(version)` for current visible local rows. For all retained remote events use `final feed = news.events(session)` and save `await feed.checkpoint()` before the edits. This opens an independent last-row subscription to establish replay coverage. An empty table can return null. `feed.changesSince(checkpoint)` is a bounded stream of wire changes including partial updates and deletes. It requires the same account, subscription and history identity. Treat a missing end marker or expired history as incomplete. Use `feed.watchChanges()` to follow the full table, including its initial snapshot. These calls are independent of recent paging.

For typed joins use Drift's `innerJoin` and `readTable` on the generated accessors. Join only rows visible to the current account. This example assumes a matching ID in the two local tables.

```dart
final catalog = repos.localCatalog;
final results = await news.query().join([
  innerJoin(catalog.table, catalog.table.id.equalsExp(news.table.id)),
]).get();
for (final result in results) {
  final article = result.readTable(news.table);
  final product = result.readTable(catalog.table);
  // Use the two typed rows.
}
```

## Offline row actions

Declare the API call and local behavior together on the editable repository. Give the library a builder part directive and a typed payload with `@KalamActionPayload()`. For existing API models supply a codec getter instead. The reference should identify one occurrence, including the creation time if the server can reuse an ID.

For a boolean acknowledgement, declare `optimisticFlags: [#isRead]` and `instance: #createdAt` on the replica. The generated helper updates the visible flag and can undo a rejection. Queries see the optimistic value. The server value is available on `row.remoteRow`.

```dart
@KalamAction(name: 'inbox.read', mode: KalamActionMode.localThenRemote)
KalamRowCommand<NoticeRow, NoticeRef, InboxApi> get _markRead =>
    KalamRowCommand(
      row: setIsRead(
        resolve: (ref) => resolveInstance(ref.id, ref.createdAt),
        remoteWhen: (row) => row.requiresReceipt,
      ),
      remote: (api, context, ref) =>
          api.read(ref, idempotencyKey: context.idempotencyKey),
    );
```

Run `dart run build_runner build`. Install each repository once per session, before starting any worker. The generator collects every command in the repository. Keep the same database connection for the repository and session. Bind one typed API per repository and provide the active account check. For a manually managed feed, pass `outbox: () => currentSession?.outbox` to the repository instead of calling `connect`.

```dart
final inbox = NoticesRepository(database);
final schema = kalamSchema.withActions([
  ...inbox.actionDefinitions(inboxApi, check: owner.check),
  ...accountActionsDefinitions(AccountActions(accountApi)),
]);
final session = await schema.open(
  url: url, subject: owner.id, authProvider: auth, database: database,
);
await inbox.connect(session);
await inbox.markRead(ref);
await inbox.markRead.many(selectedRefs);
final status = inbox.markRead.watchStatus(ref);
```

For a custom operation use `row: action(resolve: resolve, local: saveCopy, undo: removeCopy)`. The generated helper orders work by table and row. `when` limits new requests, `remoteWhen` routes selected rows to local-only handling and `confirmed` skips already confirmed work. A missing or replaced row suppresses delivery. Use a standalone request when delivery must survive deletion of the source. Use a private `KalamRowAction<Row, Ref>` getter for localOnly. Immediate remoteOnly operations use annotated methods. See [the executable row example](test/repositories/news_actions.dart.in).

## Commands without a table

In [account_actions.dart](example/lib/account_actions.dart), two ordinary annotated methods generate typed requests for the same outbox. They require no application table, module annotation or subscription. Register the class once as shown above. Omit the inbox when the app only needs standalone commands.

```dart
final queue = AccountActionsQueue.forDatabase(session);
await queue.updateProfile(const ProfileEdit(displayName: 'Maya'),
    orderingKey: 'profile');
final receipt = await queue.report(
  const Report(subject: 'item', reason: 'spam'),
  orderingKey: 'reports',
  notBefore: DateTime.now().toUtc().add(const Duration(hours: 1)),
);
```

Omit `notBefore` for the next connected flush. The SDK commits any local step immediately. It rounds a future deadline up to the next whole second and waits for an active connected session. A delayed command blocks later work on its own ordering key. Give independent work separate keys. A duplicate ID with identical input keeps its original schedule. The same command ID reaches the remote handler after restart or a lost reply, so forward it to an idempotent endpoint. Keep deployed keys, payload codecs and versions stable. Credentials and API objects stay in memory.

## Generate indexed Drift tables

To keep editable tables in feature directories, set
`--out lib/kalam/_generated --table-source News:lib/kalam/news/table.dart --no-repository-stubs`.
Repeat `--table-source` for each model. The generator checks that each source
exists and imports it into the generated repository base and table list.
It skips the default editable table stub for that model. Import the generated
base from your table. Use `--models lib/kalam/_generated/kalam.dart` if you
already generated the CLI models there.

Use a matching `kalam_sync` and `kalam_sync_generator` 0.9.9 with `drift`, `drift_dev`, `build_runner` and the Kalam CLI. Start with a SQL file or a directory of ordered declarations. For example, for a `sample.notes` table with `id`, `title` and `hits` columns, run these commands from the Flutter project.

```sh
dart run kalam_sync_generator:kalam_drift --schema kalam/schema.sql --namespace sample \
  --action sample.save:Notes:localThenRemote
dart run build_runner build
```

Repeat `--schema` to combine inputs. Each folder is traversed recursively in filename order. Supply complete table declarations as understood by the Kalam CLI. For projects that already run the CLI, omit `--schema` and use `--models lib/generated/kalam.dart`. The generator reads the Dart syntax tree. A table's primary key comes from the generated row. Use `--key Memberships:conversationId,userId` when the CLI emits a composite row without a single key. Explicit `--table Notes:LocalNotes:NotesRow` selects a subset and names the Drift table and data class. Supported fields include text, integers, doubles, booleans, DateTime, blobs and CLI enums stored by wire value. Unsupported types fail generation.

- `lib/db/tables/notes.base.dart` is regenerated. It contains the columns, primary key, a typed companion mapper, upsert and a `remoteRow` getter that excludes local fields.
- `lib/db/tables/notes.dart` is created once. Add indexes, calculated columns and load rules here. Use `--drafts Notes` to allow incomplete local rows. In this mode `remoteRow` returns null until the required fields are present.
- A new project gets an editable `lib/db/database.dart` with the sync tables and a generated table list. For an existing database, register selected editable classes in its `@DriftDatabase` list. Select a different location with `--database lib/storage.dart:MyDatabase`. Use one database per account or enforce account isolation in the app. Generating declarations does not upgrade an installed SQLite database.

```dart
@TableIndex(name: 'notes_title', columns: {#title})
@DataClassName('NotesRow')
class LocalNotes extends NotesBase {
  BoolColumn get pinned => boolean().withDefault(const Constant(false))();
  IntColumn get doubled => integer().generatedAs(hits * const Constant(2))();

}
```

Use a replica repository for automatic mapping and deletion handling. Use an optional static `@KalamOnReceive()` for local computations.

## Choose what happens on a gesture

The optional `--action namespace.method:Model:mode` creates an editable annotated module once. Implement its body and run build_runner. Registration for queued methods uses the generated definitions every time an account opens. Use the same app database as the runner. The generator checks the matching local method before emitting the call.

| Mode | Generated behavior |
| --- | --- |
| `localOnly` | Run the module method in one Drift transaction. Return its typed result. |
| `localThenRemote` | Run `saveLocal(value)` and insert a receipt atomically. After reconnect, call `save(context, value)`. Retries skip the local step. |
| `remoteOnly` | Invoke immediately and propagate the response or transport error. No disk writes by the SDK. |
| `queued` (default) | Persist a remote command. An optional optimistic callback can be supplied at the call site. |

```dart
final module = SampleSaveActions(db);
final definitions = sampleSaveActionsDefinitions(module);
// Register definitions with the session before creating the queue.
await SampleSaveActionsQueue(session.outbox).save(note,
  actionId: editId, orderingKey: note.id);
```

Use Drift insert, update, delete or multiple writes in the local method. Keep network work in the remote method. Pass a stable idempotency key to the server. For a typed HTTP client, inject it into the module and bind the request serializer with a codec getter. For a SQL routine, use the CLI's direct `KalamFunctions(await context.requireClient())` inside the executor, or use the generated SQL queue on its own. Never enqueue a second command inside a retrying executor. Generated SQL handler stubs under `lib/kalam_local` are preserved across runs.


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
  Future<void> Function()? applyOptimistic,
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

## Use an existing model with a generated client

An action can take the original API request as its payload. In the module, annotate an instance getter with the exact request type. The generated definitions use its codec. This works with generic payloads such as a typed route ID paired with a request body.

```dart
@KalamActionModule(namespace: 'profile')
final class ProfileActions {
  const ProfileActions(this.api, this.codec);
  final ProfileApi api;
  final KalamActionCodec<ProfilePatch> codec;

  @KalamActionPayload()
  KalamActionCodec<ProfilePatch> get patchCodec => codec;

  @KalamAction(name: 'save')
  Future<void> save(KalamActionContext context, ProfilePatch request) async {
    await api.saveProfile(profilePatch: request);
  }
}
```

For a Dio client using built_value, construct the codec in the app with the generated serializer registry. Keep the action ID in the request stable. Only persist data suitable for replay. Recreate the authenticated client when registering the module.

```dart
final codec = KalamActionCodec<ProfilePatch>(
  encode: (body) => {
    'body': standardSerializers.serializeWith(ProfilePatch.serializer, body),
  },
  decode: (json) => standardSerializers.deserializeWith(
    ProfilePatch.serializer, json['body'],
  )!,
);
```

For ordinary annotated classes, nested models may implement a map-returning `toJson()` and a `fromJson(Map)` constructor. Use a codec getter for generated builders, custom wire names or previous payload versions. A getter supplies one codec per exact payload type within a module.

Pass `applyOptimistic` to a generated queue method to commit application writes on the same Drift connection as enqueue. The callback runs only for a new action. Use `optimistic` instead when recording an SDK row overlay. Keep network calls in the annotated executor.

## Keep conversation columns local

See [conversation_actions.dart](example/lib/conversation_actions.dart) for the full example. Use the same stable row ID as the conversation. Code generation produces typed accessors for a separate set of device-only fields.

```dart
final drafts = conversationDraftTable(db);
await drafts.put(id, const ConversationDraft(text: 'Continue later'));
final draft = await drafts.getById(id);
final updates = drafts.watchById(id);
await conversationActivityTable(db).put(
  id, const ConversationActivity(loading: true),
);
```

The matching sync runtime stores persistent rows in SQLite under the account and table name. A table declared with `persist: false` is session memory only. Keep names stable and add nullable fields for older cached records. Call `delete(id)` or `clear()` when protected data must be purged. Remote refreshes and deletes do not own these rows.

## Queue a follow-up from a feed

A module groups operation names for registration. The sync runtime provides the SQLite outbox and checkpoints. The app chooses which operations to run for each incoming event. Declare an action with only a `KalamActionContext` parameter for a refresh that needs no inputs. For typed IDs, a payload field can use a `String toJson()` method and a `fromJson(String)` constructor.

Inside a durable consumer, use the generated event queue. The action and checkpoint share the transaction. Replaying the same account, consumer, operation, row and version uses the same action ID.

```dart
await ConversationActionsEvents(
  context,
  consumerId: table.subscriptionId,
  rowKey: conversation.id,
  version: change.seq,
).saveConversation(conversation, orderingKey: conversation.id);
```

For a user gesture, call `ConversationActionsQueue.forDatabase(db)`. Use `ConversationActionsKeys.saveConversation` to identify receipts and `ConversationActionsKeys.allKeys` to list the module's keys. Dotted action names preserve old wire keys and use the annotated Dart method name for the queue.

## Projected tables and selective subscriptions

Use `--feed UserUpdates --feed SharedMessages:conversationId` when generating from the CLI models. For a composite roster, include `--namespace chat --key Members:conversationId,userId --feed Members:conversationId`. The generated `kalam_feeds.dart` exposes two distinct APIs.

```dart
await session.sync.keepSynced(KalamFeeds.userUpdates.consumer(
  check: owner.check,
  receive: (event, change, context) => refresh.enqueue(event, change, context),
));

final handle = await session.subscribe(KalamFeeds.sharedMessages.forScope(
  conversationId,
  epoch: grantId,
  check: checkCurrentView,
  receive: (message, change, context) => messages.save(message, change.seq),
  remove: (fields, change) => messages.remove(fields['message_id'] as String),
));
// On route disposal, invalidate checkCurrentView before cancellation.
await handle.cancel();
```

Here `refresh` and `messages` are application repositories. Bind one required String or int column. The epoch should include all authorization boundaries that change what the client may see. The SDK binds the filter as a query parameter, hashes the scope into the subscription ID and checks incoming keys. Server-side read policies remain essential. Include the filter column and all keys in deletions or their old images. Provide `replace` for authoritative result snapshots and `replaced` for final reconciliation. Both callbacks run inside the checkpoint transaction. A subscriber without replacement callbacks uses change replay.

If independent sources converge on one local model, project their common columns from a primary schema using `--table-source UserMessages:lib/message/table.dart --table UserMessages:Messages:Message`.

```dart
@KalamDriftProjection(
  fields: {#messageId: #id, #createdAt: #created},
  converters: {#messageId: MessageIdConverter()},
)
class Messages extends UserMessagesBase {
  late final pending = boolean().withDefault(const Constant(false))();
}
```

Keep every primary key. Export any converter from the editable table library and use a const zero-argument constructor. Use `defaults: [#createdAt]` for a required timestamp that defaults to the local insertion time. The generator owns the base table and typed query. The application maps the source-specific body, local fields and access policy. For a one-to-one replica use `@KalamTable` to generate the full mapping and lifecycle.
