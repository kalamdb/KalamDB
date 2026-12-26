# Advanced sync and recovery

Start with the [Saved Messages walkthrough](../README.md). This guide covers custom storage, background work and event processing.

[Offline actions](https://kalamdb.org/docs/dart-sdk/sync-actions) · [Chat with a REST backend](https://github.com/kalamdb/KalamDB/tree/main/link/sdks/dart/sync/example) · [Action module](https://github.com/kalamdb/KalamDB/tree/main/link/sdks/dart/generator/example)

## Other table writes

Use `messages.patch(before, after)` for changed columns, `messages.update(after)` for a full row and `messages.deleteById(id)` to delete. They save locally and queue the backend write. `insertAll` is one local transaction with separate remote requests. `upsert` needs server permission for `ON CONFLICT`. For backend-owned `replicaOnly` tables, queue a procedure or a custom action.

## Clear a stale result

For a table in `syncTables`, dispose the session and reopen without that table before clearing its cache. Cancel listeners before calling `clearCache()` on a filtered query or table. Reattach for a fresh result. Clearing an SDK-owned cache resets its checkpoint and preserves the outbox and pending overlays. Handle logout and sensitive data removal separately. App-owned Drift projections need their own scoped reset.

## Foreground reconnect

Keep one session per account and use `KalamScope` or call `pause()` and `resume()` yourself. On Android and iOS, the default transport listens for network changes while foregrounded with active consumers or pending writes. It waits for a route, ignores duplicate interface reports, refreshes credentials and reopens subscriptions from acknowledged progress. A failed resume can be retried.

A network interface alone cannot confirm internet access. A detected socket drop triggers one immediate retry, then backoff from 200 ms to two seconds. Silent outages rely on heartbeats. Configure ping frequency with `kalamSchema.open(keepaliveInterval: ...)`. Pausing, disposing or removing the last consumer with no pending actions stops the watcher.

## Current-result sync

Choose the recovery model that matches your data.

| You need | How the SDK recovers |
| --- | --- |
| The current message thread | On a server supporting `sync`, a table binding stages pages in SQLite and publishes the complete result with its receipt. An empty replacement removes stale rows. A foreground gap or interruption triggers a fresh sync. |
| Every individual change | An event consumer resumes from its durable checkpoint. If the required history has expired, handle `CURSOR_EXPIRED` explicitly. A current snapshot cannot reconstruct missing events. |

All bindings and live queries on one `KalamClient` share an authenticated WebSocket. Cancelling one leaves the others active. Include the primary key and give each result its own cache and stable consumer ID scoped to the account, query, parameters and permissions. Keep sensitive cached content hidden while refreshing access.

For custom Drift storage, supply a scoped `clearLocal`. The fallback deletes individual rows. Custom projectors can implement `onReplace` and an idempotent `apply` in the same database. Use `KalamEventConsumer.consume` when every change matters.

## Durable consumer actions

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

## Durable retries and checkpoint initialization

Reusing an action ID with the same account, action key, version, kind, payload, ordering key and target row returns the existing action. Optimistic work runs once. A different request with that ID throws `StateError`. JSON object key order is ignored. Serialized strings compare exactly. Remote effects still need idempotency.

`seedCheckpointIfAbsent` is transactional. Only the first seed wins. `subscriptionId` names the checkpoint and `tableId` supplies the table in `KalamTableSpec.liveSql`. Delete events need the row key. Keep consumer IDs unique because checkpoints alone do not identify every query and version domain.

## Background catch-up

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
- **Automatic mode** chooses a snapshot for an event consumer with no saved checkpoint. A resumed consumer still requires the replay barrier. Consumers run in the supplied order. Use this only when a current snapshot is a valid initial state. The default remains replay.
- **Ownership** stays with the caller for an injected transport or database. A standalone pass closes its own transport.

### Reuse an active session

Forward a silent hint to the foreground owner if one exists. Live subscriptions already receive their changes. For an inactive projection, use the existing session and its registered actions.

```dart
final result = await db.sync.pull(
  consumers: inactiveConsumers,
  mode: KalamCatchUpMode.automatic,
  timeout: const Duration(seconds: 4),
);
```

One pull can run per session. The coordinator rejects IDs used by live consumers or cache resets, and reserves the requested IDs until their last projection finishes. Await `db.sync.cancelPull()` before giving a newly visible view priority. Pause and disposal also interrupt network waits and drain writes started by a bounded pull. After pause, await `db.sync.drainProjections()` before handing the database to a second engine. A live projector can outlast the transport idle deadline. Check `remainingConsumerIds` before treating a pull as complete.

### Reuse a headless worker

Use `kalamSchema.withBatch` when later pulls depend on rows from an earlier pull. It borrows the app database and owns one transport and one runner until the callback finishes. It installs no live listeners. Await each operation inside the callback and pass the remaining time from a single wake budget to each pull.

```dart
await kalamSchema.withBatch(
  identity: identity,
  database: database,
  authProvider: loadAuth,
  work: (batch) async {
    final result = await batch.pull(
      consumers: accountConsumers,
      mode: KalamCatchUpMode.automatic,
      timeout: remaining(),
    );
    if (result.hasMore) return;
    final feeds = await authorizedConsumers(await batch.client);
    final budget = remaining();
    if (budget > Duration.zero && feeds.isNotEmpty) {
      await batch.pull(consumers: feeds, timeout: budget);
    }
  },
);
```

Only the designated outbox owner should call `batch.actions.flush()`. The app must coordinate ownership across engines and accounts. A timeout waiting for another engine does not transfer ownership.

## Shutdown and replay load

Await `db.dispose()` before clearing application data. It drains consumer callbacks and action executions before closing owned storage. Up to eight independent ordering keys can run concurrently. Queued work persists. Dispose a standalone `KalamActionRunner` before closing its store.

See the [interruption review](https://github.com/kalamdb/KalamDB/blob/main/link/sdks/dart/sync/SYNC_RELIABILITY_REVIEW.md) for partial snapshot recovery, replay pagination, checkpoint limits and device memory considerations.
