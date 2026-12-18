# kalam_sync — Offline-first Flutter database and realtime synchronization

Build **offline-first Flutter apps** with a local SQLite/Drift database that stays usable without a network connection. [`kalam_sync`](https://pub.dev/packages/kalam_sync) synchronizes local rows with [KalamDB](https://kalamdb.org) live SQL subscriptions and queues writes for retry.

**What you get**

- **Offline reads:** reactive streams over rows already cached locally.
- **Optimistic writes:** update local rows immediately and enqueue database operations atomically.
- **Durable outbox:** persist pending writes across restarts and retry after reconnection.
- **Realtime updates:** consume live SQL changes and keep durable resume checkpoints.
- **Typed tables:** use schema-generated Dart row models and table specifications.
- **Account isolation:** local data is partitioned by server, namespace, and signed-in subject.

Use [`kalam_link`](https://pub.dev/packages/kalam_link) alone for connected SQL queries and WebSocket subscriptions without offline persistence. **`kalam_sync` already depends on `kalam_link`.**

**Requirements:** a KalamDB server for initial synchronization and remote writes; cached data remains readable when disconnected. The underlying `kalam_link` package currently declares Android and iOS. Automatic operating-system background syncing is not guaranteed; use explicit `Kalam.catchUp()` for scheduled/headless catch-up when your app supplies the required execution context.

→ **[Docs](https://kalamdb.org/docs/dart-sdk/sync)** · [Offline actions](https://kalamdb.org/docs/dart-sdk/sync-actions) · [kalam_link](https://pub.dev/packages/kalam_link) · [GitHub](https://github.com/kalamdb/KalamDB)

## Install

```bash
kalam init --yes --languages dart --template simple-live
kalam schema gen --languages dart
kalam dev
```

Or add the package to an existing app:

```bash
flutter pub add kalam_sync
```

## Get started

The starter commands above create a project with a schema and generated Dart
models. For an existing app, add a Kalam project and schema first, run schema
generation, and import its generated `lib/generated/kalam.dart` file. The
examples below use a generated `app.todos` table; replace its name and fields
with your own schema.

Open an account-scoped cache. The WebSocket stays lazy until a consumer or queued action needs it.

```dart
import 'package:flutter/material.dart';
import 'package:kalam_sync/kalam_sync.dart';

Future<void> main() async {
  WidgetsFlutterBinding.ensureInitialized();

  final kalam = await Kalam.open(
    url: 'http://localhost:2900',
    subject: 'root', // replace with the authenticated account ID
    authProvider: () async => Auth.basic('root', 'kalamdb123'),
  );

  runApp(KalamScope(kalam: kalam, child: const App()));
}
```

`subject` must be the stable authenticated user ID, not the token or a shared
device ID. Cached rows and queued actions are keyed by server URL, namespace,
and subject; do not reuse a cache across users. Use real user credentials in
production; the root credentials here are only an example for a local
development server. On Android emulators, `localhost` refers to the emulator.
On a physical phone, `localhost` refers to the device, so use an address
reachable by the device.

## Sync a table

`kalam schema gen --languages dart` writes row codecs and `KalamTables.*`. Bind that spec, subscribe the SQL the screen needs, and write locally:

```dart
final todos = kalam.table(KalamTables.todos);

final todoSync = await kalam.subscribe(todos.consumer());

await todos.insert(
  Todos(id: Kalam.id(), title: 'Ship it', completed: false),
  actionId: Kalam.id(),
);
```

`insert` / `update` / `delete` change the local row and enqueue DML in the same SQLite transaction. `watch()` keeps working offline.

```dart
StreamBuilder<List<KalamSyncedRow<Todos>>>(
  stream: todos.watchWithSyncState(),
  builder: (context, snapshot) {
    final rows = snapshot.data ?? const [];
    return ListView(
      children: [
        for (final row in rows)
          ListTile(
            title: Text(row.value.title),
            trailing: Icon(row.isSynced ? Icons.cloud_done : Icons.cloud_upload),
          ),
      ],
    );
  },
)
```

Keep the subscription handle for as long as the screen or service needs live
updates, then call `await todoSync.cancel()`. Call `await kalam.dispose()` when
the account session ends. `KalamScope` manages app pause/resume but does not
dispose the session. For a filtered remote subscription, pass `sql` and `params`
to `consumer`; a local `watch()` reads the cached projection.

## Custom actions

For backend-authoritative tables (`replicaOnly`), generate a durable queue with `kalam_sync_generator` instead of calling `insert` directly:

```dart
await actions.sendMessage(
  SendMessageArgs(
    messageId: message.id,
    conversationId: conversationId,
    text: message.text,
    createdAt: message.createdAt,
    author: message.author,
  ),
  orderingKey: conversationId,
  optimistic: messages.optimisticInsert(message),
);
```

Walkthrough: [Offline actions](https://kalamdb.org/docs/dart-sdk/sync-actions).

## Links

- Docs: [https://kalamdb.org/docs/dart-sdk/sync](https://kalamdb.org/docs/dart-sdk/sync)
- Chat example: [`example/`](example)
- License: Apache-2.0

## Shutdown and replay load

Always await `Kalam.dispose()` before clearing application projection data. It
drains active consumer callbacks and action executions before closing SQLite.
The outbox runs at most eight independent ordering keys concurrently; queued
work remains durable when a session is disposed. Standalone action runners must
likewise await `KalamActionRunner.dispose()` before closing their store.

## Durable consumer actions

Inside `KalamEventConsumer.consume`, use `context.enqueueForEvent` for work
caused by a row change. Provide the stable consumer ID, row primary key, and
`change.seq`; the SDK derives an account-scoped action ID and deduplicates an
identical replay. Existing explicitly named actions remain untouched. A replay
with a genuinely different request still raises a conflict.

```dart
await context.enqueueForEvent(
  actionKey: 'refresh-conversation',
  consumerId: 'user-updates',
  rowKey: change.row['id'] as String,
  version: change.seq,
  payload: {'targetId': change.row['target_id']},
);
```

## Durable retries and checkpoint initialization

An action ID identifies one request across the shared store. Re-enqueuing it with
the same account, action key, version, kind, payload JSON, ordering key, and target
row returns the existing action without repeating optimistic work. Reusing it for
a different request throws `StateError`. Keep the serialized payload stable on
retry; the store compares the persisted JSON text. This is local deduplication,
not a promise of exactly-once remote execution.

`seedCheckpointIfAbsent` checks and inserts inside one transaction. Concurrent
seeds produce one winner; an existing checkpoint is never advanced by seeding.
`subscriptionId` names the checkpoint, while `tableId` supplies the quoted table
in `KalamTableSpec.liveSql`. Delete decoding rejects an event missing its key.
Generated specs also support `spec.bind(client)` for remote typed queries using
the same decoder and key metadata.

## Generated typed remote queries

After `kalam schema gen --languages dart`, reuse the generated table codecs and
primary key directly:

```dart
final inventory = KalamTables.inventory.bind(client);
final query = inventory.query()
    .filter(InventoryColumns.sku.eq('sku-1'))
    .limit(20);
final rows = await query.get();
final updates = query.live();
```

`InventoryColumns.sku` is `KalamColumn<String>`, so passing a number fails Dart
analysis. Existing `.where((c) => c.col('sku').eq(value))` remains available for
dynamic queries. `eq(null)` and `neq(null)` produce `IS NULL` and `IS NOT NULL`
when the column type permits null. Values use bound parameters.

`orderBy` on a remote live query sorts the matching rows locally before applying
`limit`. The limit controls the displayed rows, not retained memory. Use a narrow
filter for large datasets. Scalar string ordering is local and does not promise
server collation equivalence. Use `kalam_sync` for durable local projections and
offline actions; `bind(client)` uses remote transport and does not add persistence.

Generated Dart table specs require one declared primary key. Keyless tables still
get row codecs, but no sync spec or guessed key. Composite primary keys are rejected
by schema compilation to match current server support. Array codecs preserve null
arrays and encode/decode each supported scalar, enum, composite, and timestamp
element; null array elements are not represented by the current contract.
## Background catch-up

Use `Kalam.catchUp` for a bounded background pass, such as an FCM wake. Pass
the same account identity, database and consumers used by the foreground:

```dart
final result = await Kalam.catchUp(
  url: serverUrl,
  subject: userId,
  namespace: 'public',
  authProvider: loadAuth,
  database: database,
  consumers: consumers,
  mode: KalamCatchUpMode.replay,
  rowLimit: 100,
  timeout: const Duration(seconds: 30),
  flushOutbox: false,
);
```

Use replay mode for consumers that need inserts, updates, and deletes. A
`from` cursor now requires complete retained event history; the server returns
`CURSOR_EXPIRED` if that history is unavailable instead of substituting a
current-state scan. Both live sync and catch-up preserve the durable checkpoint
and surface this error. They do not silently discard the cursor and resnapshot.

Snapshot mode is an explicitly selected current-state scan. It filters rows
against the local checkpoint and stops after the final initial batch, including
an empty batch. It may scan older rows, cannot recover deletions or intermediate
events, and is not an automatic repair for a gap in replay history.

The server can still deliver replay after the initial snapshot marker. Replay
mode therefore remains bounded by the deadline or row limit and may return
`timedOut`; silence and the snapshot marker do not prove replay completion.
Consumers run in order. A transport created internally or by `transportFactory`
is disposed after the pass. An explicitly supplied transport or database remains
owned by its caller. Setup failures also release internally owned resources.
Check `timedOut`, `hasMore`, and `appliedByConsumer`: a timeout, early stream
closure, or row limit means the pass may be incomplete and another catch-up is
needed. Schedule a retry even if no subsequent push arrives. The shared native
Rust client requests the next non-empty snapshot page only after explicit
consumer acknowledgement (after SQLite commit for `kalam_sync`); empty pages
continue automatically. The existing resumed replay stream is not a paginated
snapshot and does not yet expose a definitive end-of-replay marker. A row limit
is applied per consumer, not across the entire pass. `flushOutbox: false`
leaves queued actions for a later foreground session.
At the deadline, an in-flight consumer finishes its database transaction before
the pass returns, so cleanup can take longer than the configured timeout.

Avoid wrapping the pass in another timeout with the same deadline: Dart's
`Future.timeout` does not cancel the underlying sync and can race cleanup.

### One durable apply path

Live subscriptions and background passes use the same internal batch applier:

1. Validate the delivered row versions and checkpoint.
2. Read the saved checkpoint inside the database transaction.
3. Apply only uncommitted changes and save the new checkpoint in that transaction.
4. Acknowledge the committed delivery while the subscription remains active.

Projectors must write through the same Drift database connection as the sync
store. Writes through a separate database, network requests, and displayed
notifications cannot be rolled back with that transaction. Use the durable
outbox for external effects and make the eventual effect idempotent.

If a projector throws halfway through a batch, rows and checkpoint roll back
together. If the socket disconnects after commit but before acknowledgment,
replayed rows are skipped using the saved checkpoint. Catch-up closes a completed
or budget-limited pass without acknowledging another page merely to fetch and
discard it. Empty snapshot markers cannot advance the durable replay cursor.

### Scheduling and recovery boundaries

While a native WebSocket session is active, the shared Rust client owns
reconnection and resumes from acknowledged progress. When a bounded pass ends
or Android stops the process, the application must schedule another invocation
(for example, with WorkManager). Coalesce notification bursts into one job per
account, retain a pending-work indication, and retry incomplete passes even if
no later push arrives. A push is a wake-up hint, not the durable change log.

`CURSOR_EXPIRED` needs reconciliation rather than unlimited retries of the same
cursor. Automatic reconciliation is not implemented by this change. A partial
initial snapshot can also require recovery: a scalar row version does not carry
the original snapshot boundary needed to recover every intervening deletion.
Rebuilding a state projection must preserve unsent actions and publish the new
projection only after its snapshot and subsequent changes are consistent.
Event consumers cannot reconstruct discarded historical events from a snapshot.

Other limits that must be resolved before claiming uninterrupted recovery:

- The server replay log is process-local and bounded; server restart, scope
  eviction, or replay overflow can require reconciliation.
- Resumed replay still needs server pagination and a definitive completion
  barrier. Snapshot `batchSize` does not paginate retained replay events.
- Durable checkpoints currently omit the version domain and query fingerprint.
  Do not reuse a consumer ID for a different query, table, or parameter set.
- Native client queues are bounded by event count and wire frames have size
  limits. These are not a measured mobile memory budget; total decoded bytes
  and multiple subscriptions still need explicit budgeting and device tests.
- The WASM connection actor is separate from the native Rust path changed here.

See [the interruption review](SYNC_RELIABILITY_REVIEW.md) for the failure matrix,
required recovery protocol, and verification limits.

## Foreground reconnect

Keep a single account session for the inbox and open thread. Give each consumer
a stable ID scoped to the account, query and grant. Use `KalamScope` for lifecycle
management or await `pause()` and `resume()` in the owning lifecycle handler.

On Android and iOS the standard `KalamLinkTransport` session listens to
`connectivity_plus` while foregrounded with active consumers or pending actions.
Flutter forwards the initial state and OS events through
`KalamClient.notifyNetworkChange`. Shared Rust Link replaces the stale socket
and HTTP pool, resolves auth and reopens the existing subscriptions from
acknowledged progress. Dart commits to SQLite before acknowledging a delivery.
Keep one client across a handoff. No app reconnect loop is needed.

Duplicate or reordered interface reports do not trigger another reconnect.
While the OS reports no interfaces, sync waits for a route. Pausing, removing
the last consumer with no pending actions, or disposing the session removes
the listener. Headless catch-up remains bounded and independent.

An interface report does not prove internet access. A detected socket drop gets
one immediate native retry, then backoff from 200 ms to two seconds. When packets
stop without a route event or socket close, heartbeat detection still applies.
`Kalam.open(keepaliveInterval: ...)` configures ping frequency. The watcher
does not shorten that interval or poll for network access.

A failed foreground resume can be retried. An empty final replay marker can
advance a filtered feed after earlier changes commit. An expired cursor still
requires explicit reconciliation of the authorized replica, including absent rows.

## Current-result sync

With a server supporting `sync`, `kalam.subscribe(binding.consumer())` and `Kalam.catchUp` use the same result protocol. All bindings and live queries using the same `KalamClient` share one authenticated WebSocket. Dart uses binary frames throughout when the server advertises support. It can also register with JSON text on servers that accept it on the same binary connection. Cancelling a binding leaves the other subscriptions active. Include the primary key in the query. Each binding must own its cached result. The default store stages pages in SQLite and commits the complete result with its receipt. An empty replacement clears stale rows. Live changes keep the last completed receipt. A gap or network interruption triggers a fresh sync in the foreground.

Pass `transport: kalam.transport` to `Kalam.catchUp` to reuse an open session for the same account. Choose consumer IDs that are not already active. A standalone background call creates a transport for the whole pass and closes it on completion.

Use a scoped `clearLocal` when binding custom Drift storage. The fallback enumerates local rows for individual deletion. Custom projectors opt in by supplying `onReplace` to clear the projection and an idempotent `apply` in the same database. Keep side effects on `KalamEventConsumer.consume` for event replay.

A background pass that cannot finish a projection within its row budget returns `hasMore` without publishing partial data. Retry with a larger budget or a foreground subscription. Keep sensitive cached content hidden while refreshing permissions.
