# kalam_sync · Offline-first Flutter apps with KalamDB

**Kalam (كلام) means “speech” or “talk” in Arabic.** Let’s build a message thread you can use in airplane mode. Tap **Send**, see the bubble immediately, close the app and reopen it offline. When you reconnect, Kalam Sync sends the saved request and syncs the server’s changes back to SQLite.

[Flutter example](https://pub.dev/packages/kalam_sync/example) · [Send a message offline](#send-a-message-offline) · [How sync works](#what-happens-under-the-hood) · [Recovery](#recover-a-failed-write)

| What you want | What you write |
| --- | --- |
| Query local messages with Dart types | `await messages.getById(id)` returns `Messages?`. `messages.watch()` streams `List<Messages>`. |
| Receive backend changes across screens | Open with `syncTables: [KalamTables.messages]`. Listen to the same local stream. |
| Run Dart code now and send a request later | `await send(db, 'Hi')` saves the pending bubble and queues `db.queue.chat.sendMessage(...)` together. |
| Call a function generated from SQL and get its answer now | `await api.chat.countMessages()` returns the server count when online. |

## From schema.sql to a Flutter app

### 1. Create the project

Use Flutter 3.38+, Dart 3.10+ and the [Kalam CLI](https://kalamdb.org/docs/cli/init) for Android or iOS. This guide uses the 0.9.2 Sync API and a CLI with generated queues. Older SDKs need an upgrade and regeneration.

```bash
mkdir chat && cd chat
kalam init --yes --name chat --languages dart --template simple-live
```

The starter includes `kalam.toml`, a development login and a Flutter screen. For an existing Flutter project with a Kalam configuration, add `kalam_sync` and use the configured namespace. Sync re-exports [kalam_link](https://pub.dev/packages/kalam_link).

### 2. Define a message, a send command and a count

Replace `schema.sql` with this example. A USER table gives each account a private thread like “Saved Messages” across its devices. A conversation between different people also needs server-side membership checks and delivery to authorized recipients.

```sql
CREATE TABLE messages (
  id TEXT PRIMARY KEY,
  body TEXT NOT NULL
) WITH (TYPE='USER');

CREATE PROCEDURE chat.send_message(message_id TEXT, content TEXT)
LANGUAGE SQL
AS $$
  INSERT INTO chat.messages (id, body) VALUES (message_id, content)
  ON CONFLICT (id) DO NOTHING
$$;

CREATE FUNCTION chat.count_messages()
RETURNS BIGINT LANGUAGE SQL
AS $$ SELECT COUNT(*) FROM chat.messages $$;
```

### 3. Generate the typed API

```bash
kalam schema gen --languages dart
```

The CLI reads local SQL and writes `lib/generated/kalam.dart`. You can inspect the output before connecting to a server.

| In the schema | In Dart |
| --- | --- |
| `messages` and its primary key | `Messages(id: ..., body: ...)`, `MessagesColumns.body` and `KalamTables.messages` |
| `chat.send_message(message_id, content)` | `SendMessageRequest`, `api.chat.sendMessage(request)` and `db.queue.chat.sendMessage(request)` |
| `chat.count_messages() RETURNS BIGINT` | `api.chat.countMessages()` returns `Future<int?>` |
| Application functions and procedures | `kalamSchema.open` installs their queue handlers before replay on every launch. No manual registration or `build_runner`. |

### 4. Open once after sign-in

```dart
import 'package:kalam_sync/kalam_sync.dart';
import 'generated/kalam.dart';

// Inside your sign-in handler, using your server URL and auth callback.
final db = await kalamSchema.open(
  url: serverUrl,
  namespace: 'chat',
  subject: userId, // Stable account ID, even when the token rotates.
  authProvider: loadAuth, // Your callback returns fresh credentials.
  syncTables: [KalamTables.messages],
);
final messages = db.table(KalamTables.messages);
final rows = messages.watchWithSyncState(); // Read SQLite, even offline.
```

Keep one session per account. Give `rows` to a `StreamBuilder<List<KalamSyncedRow<Messages>>>`. The starter wraps your screen in `KalamScope` for pause and resume. Create streams outside `build`. Await `db.dispose()` before switching accounts.

## Send a message offline

```dart
Future<KalamActionRecord> send(Kalam db, String text) {
  final messages = db.table(KalamTables.messages);
  final message = Messages(id: Kalam.id(), body: text);

  // One SQLite transaction saves the bubble and one outgoing request.
  return db.queue.chat.sendMessage(
    SendMessageRequest(messageId: message.id, content: message.body),
    actionId: message.id,
    optimistic: messages.optimisticInsert(message),
  );
}
```

```dart
// In the Send button handler. Clear the composer after this local save.
final receipt = await send(db, 'Hi');
```

**The Dart function runs on the phone.** `optimisticInsert` describes the local row to save. The SQL procedure runs on KalamDB when connected. The returned receipt confirms local storage. No connectivity check or flush loop is needed.

If all you need is a table insert, `await messages.insert(message)` already saves locally and queues the backend insert. Use **one path per send**. Calling both would queue two writes. Direct SQLite edits bypass this queue.

## What happens under the hood?

| When | What happens |
| --- | --- |
| Open | Kalam opens the SQLite file for this server, namespace and account. It starts syncing selected tables without waiting for the first snapshot. A new device starts empty. |
| Send offline | SQLite commits the pending row and one API request to its **outbox** in the same transaction. If either write fails, both roll back. Show a clock while `row.sync.isPending`. |
| Close and reopen offline | The same account sees the saved message and pending request. The worker runs while the session is active. If the OS stops the app, work waits for the next session or scheduled pass. |
| Reconnect | The worker calls `chat.send_message`. The subscription merges the server row by ID. The same local stream updates on both devices. `row.isSynced` confirms sync. Recipient delivery and read receipts require separate acknowledgements. |
| Lose the response | A retry may reach the server twice. `actionId` identifies the local action. We also send the ID in the payload. The primary key and `ON CONFLICT DO NOTHING` prevent a duplicate row. Deduplicate notifications separately. |
| Server rejects the send | Show `row.sync.isFailed`. The failed request stays available for repair. Use `orderingKey: conversationId` for ordered sends. A failure holds later sends on that key. |

## Query local messages and listen for backend changes

```dart
// Local point lookup, including an unsent message.
final Messages? saved = await messages.getById(receipt.id);

// Local live search. Includes pending rows and incoming changes.
final Stream<List<Messages>> matches = messages.watch().map(
  (list) => list.where((m) => m.body.contains('Hi')).toList(),
);
```

`watch()` reads SQLite. The search above filters those typed rows in Dart. `syncTables` keeps the base table current even when the screen closes. For an occasional screen, omit that table at startup and use `messages.watchLive()` while listening.

```dart
// For a large dataset, ask the backend for just one result set.
final greetings = messages.filter(MessagesColumns.body.eq('Hi'));
final live = greetings.watchLive(); // Stream<List<Messages>>
```

Equal filters share a subscription. Distinct filters have separate caches and checkpoints. Filter membership updates on server delivery. For instant offline feedback, use the local stream above. `greetings.watchPage(compare: ..., limit: 50)` limits displayed rows.

## Run a server command after reconnect

Use `db.queue.chat.sendMessage(request)` by itself if you want to wait for the backend before showing the row. Add `optimistic:` as in [Send a message offline](#send-a-message-offline) for an instant pending bubble. Queued calls discard return values. Only queue work that is safe to repeat.

When you need the answer immediately, make a direct call from a separate handler.

```dart
final api = KalamFunctions(await db.client);
final int? count = await api.chat.countMessages(); // Online only.
```

Use [kalam_sync_generator](https://pub.dev/packages/kalam_sync_generator) for custom Dart steps such as uploading an attachment before calling a separate HTTP API. Its generated `ChatActionsQueue.forDatabase(db)` shares this outbox. Supply your custom module through `actionDefinitions` when opening the session. The CLI handles SQL routines automatically.

## Try it on two devices

1. Follow the [commented Flutter example](https://pub.dev/packages/kalam_sync/example) to replace the Users screen and change `syncTables` to `[KalamTables.messages]`.
2. Run `kalam dev` to apply the schema and launch Flutter. Review the migration if prompted. Use the development password from `.env` locally. Use a regular account and refreshable token in production.
3. Sign in on both devices with the same account. Disconnect the first, send “Hi” and restart it offline. Look for one pending message.
4. Reconnect. Both devices should show one copy. Tap the cloud to check the count on KalamDB.

Regenerate after changing SQL. Run `kalam schema gen --languages dart --check` and `flutter analyze` in CI. Keep deployed signatures compatible until old clients have drained their queues. Unknown or incompatible requests appear in `db.outbox.watchFailed()`.

## Other table writes

Use `messages.patch(before, after)` for changed columns, `messages.update(after)` for a full row and `messages.deleteById(id)` to delete. They save locally and queue the backend write. `insertAll` is one local transaction with separate remote requests. `upsert` needs server permission for `ON CONFLICT`. For backend-owned `replicaOnly` tables, queue a procedure or a custom action.

## Recover a failed write

```dart
final pending = db.outbox.watchPending();
final failed = db.outbox.watchFailed();
// After correcting the cause, retry just this failed action.
final retried = await db.outbox.retry(receipt.id);
```

Retry returns false unless the current account owns the failed action. A delayed retry or failure blocks later actions with the same nonempty ordering key. Use `retryAllFailed(where: canSafelyRepeat)` only for repaired, idempotent operations. Avoid logging payloads.

To abandon a failure, call `discard(id, rollback: restoreLocalRow)`. Restore or invalidate the optimistic row in the same Drift transaction. A local discard cannot undo a remote commit. A lost response can cause a repeated request, so use idempotent endpoints.

## Clear a stale result

For a table in `syncTables`, dispose the session and reopen without that table before clearing its cache. Cancel listeners before `await greetings.clearCache()` or `await messages.clearCache()`. Reattach for a fresh result. Clearing an SDK-owned cache resets its checkpoint and preserves the outbox and pending overlays. This is not a logout wipe. App-owned Drift projections need their own scoped reset.

## Advanced sync and recovery

Use the table methods above for a live screen. The following sections cover custom storage, background work and event processing.

[Offline actions](https://kalamdb.org/docs/dart-sdk/sync-actions) · [Chat with a REST backend](https://github.com/kalamdb/KalamDB/tree/main/link/sdks/dart/sync/example) · [Action module](https://github.com/kalamdb/KalamDB/tree/main/link/sdks/dart/generator/example)

### Foreground reconnect

Keep one session per account and use `KalamScope` or call `pause()` and `resume()` yourself. On Android and iOS, the default transport listens for network changes while foregrounded with active consumers or pending writes. It waits for a route, ignores duplicate interface reports, refreshes credentials and reopens subscriptions from acknowledged progress. A failed resume can be retried.

A network interface alone cannot confirm internet access. A detected socket drop triggers one immediate retry, then backoff from 200 ms to two seconds. Silent outages rely on heartbeats. Configure ping frequency with `kalamSchema.open(keepaliveInterval: ...)`. Pausing, disposing or removing the last consumer with no pending actions stops the watcher.

### Current-result sync

Choose the recovery model that matches your data.

| You need | How the SDK recovers |
| --- | --- |
| The current message thread | On a server supporting `sync`, a table binding stages pages in SQLite and publishes the complete result with its receipt. An empty replacement removes stale rows. A foreground gap or interruption triggers a fresh sync. |
| Every individual change | An event consumer resumes from its durable checkpoint. If the required history has expired, handle `CURSOR_EXPIRED` explicitly. A current snapshot cannot reconstruct missing events. |

All bindings and live queries on one `KalamClient` share an authenticated WebSocket. Cancelling one leaves the others active. Include the primary key and give each result its own cache and stable consumer ID scoped to the account, query, parameters and permissions. Keep sensitive cached content hidden while refreshing access.

For custom Drift storage, supply a scoped `clearLocal`. The fallback deletes individual rows. Custom projectors can implement `onReplace` and an idempotent `apply` in the same database. Use `KalamEventConsumer.consume` when every change matters.

### Durable consumer actions

The SDK validates row versions, reads the checkpoint, then commits unapplied changes and the next checkpoint together. It acknowledges the delivery after the SQLite commit. A failed batch rolls back. Replayed changes after a lost acknowledgement are skipped using the saved checkpoint.

Write through the same Drift connection. Network calls and notifications cannot roll back with SQLite. Register a `refresh-message` action and enqueue it as shown below. The SDK derives a stable ID from the account, action key, consumer, row key and version.

```dart
await context.enqueueForEvent(
  actionKey: 'refresh-message',
  consumerId: 'message-updates',
  rowKey: change.row['id'] as String,
  version: change.seq,
  payload: {'messageId': change.row['id']},
);
```

### Durable retries and checkpoint initialization

Reusing an action ID with the same account, action key, version, kind, payload, ordering key and target row returns the existing action. Optimistic work runs once. A different request with that ID throws `StateError`. JSON object key order is ignored. Serialized strings compare exactly. Remote effects still need idempotency.

`seedCheckpointIfAbsent` is transactional. Only the first seed wins. `subscriptionId` names the checkpoint and `tableId` supplies the table in `KalamTableSpec.liveSql`. Delete events need the row key. Keep consumer IDs unique because checkpoints alone do not identify every query and version domain.

### Background catch-up

For a bounded pass after a push notification, use the same identity, database and consumers as the foreground.

```dart
final result = await kalamSchema.catchUp(
  url: serverUrl,
  subject: userId,
  namespace: 'chat',
  authProvider: loadAuth,
  database: database,
  consumers: consumers,
  mode: KalamCatchUpMode.replay,
  rowLimit: 100,
  timeout: const Duration(seconds: 30),
  flushOutbox: false, // Leave queued writes for the foreground.
);
```

- **Results** publish only when complete. If the per-consumer budget runs out, `hasMore` is true. Retry with a larger budget or a foreground subscription.
- **Event replay** needs retained insert, update and delete history. A restart or log eviction can expire the cursor. Preserve unsent writes and reconcile the authorized data, including absent rows. Retrying the expired cursor cannot recover missing history.
- **Snapshot mode** scans current rows, filters against the checkpoint and stops after the final initial batch. It can miss deletions and intermediate changes. An initial snapshot marker or a quiet socket does not prove replay is complete.
- **Scheduling** belongs to the app. Check `timedOut`, `hasMore` and `appliedByConsumer`. Coalesce work per account and retry incomplete passes even without another push. In-flight transactions can finish after the deadline. A second `Future.timeout` cannot cancel them and can race cleanup.
- **Ownership** stays with the caller for an injected transport or database. To reuse the session, pass `transport: db.transport` and choose consumer IDs that are not active. A standalone pass closes its own transport.

### Shutdown and replay load

Await `db.dispose()` before clearing application data. It drains consumer callbacks and action executions before closing owned storage. Up to eight independent ordering keys can run concurrently. Queued work persists. Dispose a standalone `KalamActionRunner` before closing its store.

See the [interruption review](https://github.com/kalamdb/KalamDB/blob/main/link/sdks/dart/sync/SYNC_RELIABILITY_REVIEW.md) for partial snapshot recovery, replay pagination, checkpoint limits and device memory considerations.
