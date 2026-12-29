# Kalam Sync · Offline-first chat for Flutter

## Application-owned Drift repositories

See [editable table policies](../generator/README.md#editable-table-policies) for typed joins, device-only fields, offline row actions, recent subscriptions, older pages and explicit change replay.

Version 0.9.3 pairs with [kalam_sync_generator](../generator/README.md#drift-repositories-in-093) to generate local, replica and synced repositories. A single Drift database stores the projection and the SDK outbox. Use the generated repository group once per admitted session, or register individual consumers when the app decides which feeds are authorized.

For mixed row shapes, see [projected tables and selective subscriptions](../generator/README.md#projected-tables-and-selective-subscriptions). Use `session.sync.keepSynced` for personal feeds. Keep the handle returned by `session.subscribe` for view-scoped feeds and cancel it on exit. Validate authorization before attaching each scope and fence stale callbacks during an account or view change.

Use `@KalamAction(name: 'read', mode: KalamActionMode.localThenRemote)` for a typed local method named `readLocal` and remote method named `read`. Use `@KalamAction.local` for a transaction, `@KalamAction.remote` for an immediate online call, and `@KalamAction` for durable remote delivery. Check the active account before and after awaited work. Use the same database connection for writes and receipts. Never perform HTTP in the local step.


**Tap Send without a signal.** Close the app, reopen it offline and your message is still there. When you reconnect, `kalam_sync` sends it to KalamDB and updates the same bubble.

One `schema.sql` generates a type-safe API for both sides of your chat app.

- **Flutter frontend** — query SQLite on iOS and Android, watch messages and queue sends with Dart.
- **KalamDB backend** — run TypeScript functions, save messages and stream changes to connected devices.
- **Optional Firebase Authentication** — [keep your sign-in flow](#use-firebase-authentication) and use the same Dart calls.

[Flutter Messenger](#flutter-messenger-on-iphone-and-android) · [Run the starter](#run-saved-messages) · [Send from Flutter](#send-a-message-offline) · [Show status and presence](#message-status-and-presence) · [Write the backend](#typescript-backend) · [Full example](https://pub.dev/packages/kalam_sync/example)

## Flutter Messenger on iPhone and Android

[Open the two-user Flutter Messenger example](https://github.com/kalamdb/KalamDB/tree/main/examples/flutter-messenger). Maya sends “I’ll wait by the bakery” offline. Her iPhone keeps the bubble marked **Scheduled** through a restart. When both phones reconnect, Sam sees the message on Android.

| iPhone · Offline restart | Android · Reconnected | iPhone · Live typing |
| --- | --- | --- |
| [![Maya’s iPhone shows a scheduled message after restarting offline.](https://raw.githubusercontent.com/kalamdb/KalamDB/main/link/sdks/dart/sync/doc/flutter-messenger/iphone-offline.png)](https://github.com/kalamdb/KalamDB/tree/main/examples/flutter-messenger) | [![Sam’s Android phone shows the same message after reconnecting.](https://raw.githubusercontent.com/kalamdb/KalamDB/main/link/sdks/dart/sync/doc/flutter-messenger/android-online.png)](https://github.com/kalamdb/KalamDB/tree/main/examples/flutter-messenger) | [![Maya sees Sam’s live typing indicator on her iPhone.](https://raw.githubusercontent.com/kalamdb/KalamDB/main/link/sdks/dart/sync/doc/flutter-messenger/typing.png)](https://github.com/kalamdb/KalamDB/tree/main/examples/flutter-messenger) |

From a KalamDB checkout on a Mac with an iPhone simulator and Android emulator, run

```bash
cd examples/flutter-messenger
./run.sh
```

Tap **Sign in** on each phone. The launcher sets up two demo accounts and a local KalamDB server. The [Flutter screen](https://github.com/kalamdb/KalamDB/blob/main/examples/flutter-messenger/lib/chat.dart) watches SQLite and queues sends. One [kalam/schema.sql](https://github.com/kalamdb/KalamDB/blob/main/examples/flutter-messenger/kalam/schema.sql) defines the shared messages table, server procedures, permissions and users. Typing and presence use a short-lived STREAM table so an old “Typing…” event never waits in the outbox.

## Run Saved Messages

For a smaller example, try a private thread on one phone. This CLI starter generates a Flutter app and TypeScript handlers in a new project.

Start an Android emulator or iPhone simulator. You’ll need Flutter 3.38+ with Dart 3.10+, Node.js 22+ with npm, and a [Kalam CLI](https://kalamdb.org/docs/cli/init) that lists `saved-messages` in `kalam init --list-templates`.

```bash
mkdir chat && cd chat
kalam init --yes --name chat --languages dart,typescript
kalam dev
```

`kalam init` creates the Flutter app, schema and TypeScript handlers. `kalam dev` starts KalamDB, applies the schema, activates the functions and launches Flutter. Approve the migration if prompted. Enter `KALAM_PASSWORD` from the project’s private `.env` on the local demo screen. Keep this development account out of shipped apps.

### Try an offline restart

1. Tap the cloud. A new account has **0** saved messages.
2. To simulate an outage on a laptop, stop `kalam dev` with Ctrl+C. Run `kalam up`, then `flutter run`. This keeps Flutter running independently of the server.
3. In a second terminal in `chat/`, run `kalam down`. Send “First offline note”. Quit the app and run `flutter run` again. Sign in with the same account. The message is still **Pending**.
4. Run `kalam up`. Wait for **Synced**, then tap the cloud. The count is **1**. Run `kalam -c "SELECT id, body FROM chat.messages"` to see the saved row.

See the starter on an **iPhone simulator** · [After restarting offline](https://raw.githubusercontent.com/kalamdb/KalamDB/main/link/sdks/dart/sync/doc/saved-messages-offline.png) · [After reconnecting](https://raw.githubusercontent.com/kalamdb/KalamDB/main/link/sdks/dart/sync/doc/saved-messages-online.png)

To try realtime sync, open the app on a second device connected to the same server and sign in as the same user. Send a note from either device and watch it appear on the other.

## Open once, then work locally

Open one session per signed-in account. The generated `kalamSchema` registers the queued functions, including after a cold restart. `syncTables` tells the session which tables to keep current.

```dart
import 'package:kalam_sync/kalam_sync.dart';
import 'generated/kalam.dart'; // Created by kalam init.

Future<Kalam> openChat(String url, String userId, AuthProvider loadAuth) {
  return kalamSchema.open(
    url: url,
    namespace: 'chat',
    subject: userId, // Stable across token refreshes and app restarts.
    authProvider: loadAuth,
    syncTables: [KalamTables.messages],
  );
}
```

```dart
// Once after sign-in, outside the widget's build method.
final db = await openChat(serverUrl, userId, loadAuth);
final messages = db.table(KalamTables.messages);

// Read SQLite immediately. Both local sends and server changes appear here.
final rows = messages.watchWithSyncState();
```

Pass `rows` to a `StreamBuilder<List<KalamSyncedRow<Messages>>>`. Each item has `row.value.body` for the bubble and `row.sync.phase` for its status. The starter wraps the screen in `KalamScope` for pause and resume. Await `db.dispose()` before switching accounts.

## Send a message offline

This is the whole send operation in `lib/main.dart`. The same code works online and offline.

```dart
Future<KalamActionRecord> send(Kalam db, String text) {
  final id = Kalam.id(); // One ID per message, reused on every retry.
  return db.local.chat.sendMessage(
    SendMessageRequest(messageId: id, content: text),
    actionId: id,
  );
}
```

```dart
final receipt = await send(db, 'I’ll wait by the bakery.');
// The message and request are now on disk. Clear the composer.
```

`db.local` runs [your Dart handler](#the-local-dart-handler) and saves the pending bubble and the request in **one SQLite transaction**. The **outbox** is the durable queue of requests waiting for the backend. Closing the app pauses the work. Reopening the same account resumes it. You don’t need a connectivity check, a second insert or a retry loop.

## Message status and presence

![Illustrated chat with Maya. A message saved offline moves from Scheduled to Sending to Sent. Maya comes online and replies.](https://raw.githubusercontent.com/kalamdb/KalamDB/main/link/sdks/dart/sync/doc/chat.gif)

The starter groups unfinished sends under **Pending**. For the animation’s more detailed labels, use `Text(messageStatus(row.sync.phase))` under each bubble. Two messages on the same phone can be in different phases.

```dart
String messageStatus(KalamRowSyncPhase phase) => switch (phase) {
  KalamRowSyncPhase.pending => 'Scheduled', // Queued locally, including retries.
  KalamRowSyncPhase.sending => 'Sending',
  KalamRowSyncPhase.awaitingServerEcho => 'Confirming',
  KalamRowSyncPhase.synced => 'Sent', // KalamDB confirmed the row.
  KalamRowSyncPhase.failed => 'Failed', // Offer a retry.
  KalamRowSyncPhase.pendingDelete => 'Removing',
};
```

**Scheduled** means waiting for the next send attempt. **Sent** means saved on KalamDB. Delivery to another phone and read receipts need their own acknowledgements.

**Your connection.** The badge on the right follows the app’s connection to KalamDB. Wi-Fi alone can’t tell you if the server is reachable.

```dart
// Listen with a StreamBuilder<String> in the chat header.
final myConnection = db.transport.connectionStates.map((state) {
  return state == KalamTransportConnection.connected
      ? 'You’re online'
      : 'You’re offline';
});
```

**Maya’s presence.** The label under her name needs a separate, authorized presence feed. Report **Online** when any of her sessions is active, **Offline** when the server confirms none are active, and **Presence unknown** if you lose that feed.

```dart
// Pass null until you have fresh presence data or when the feed disconnects.
String presenceLabel(bool? hasActiveSession) => switch (hasActiveSession) {
  true => 'Online',
  false => 'Offline',
  null => 'Presence unknown',
};
```

For two-person chat, enforce membership on the server. Keep heartbeats out of the durable message queue. [See a Firebase presence example](#optional-peer-presence-with-firebase).

## Option 1. Generate Dart and TypeScript from one schema

### Declare the API in schema.sql

Open the starter’s `schema.sql`. `TYPE='USER'` gives each account private Saved Messages across its devices. The procedure writes a message. The function returns the current server count.

```sql
CREATE TABLE messages (
  id TEXT PRIMARY KEY,
  body TEXT NOT NULL
) WITH (TYPE='USER');

CREATE PROCEDURE chat.send_message(
  message_id TEXT NOT NULL,
  content TEXT NOT NULL
);

CREATE FUNCTION chat.count_messages() RETURNS BIGINT;
```

### Inspect both generated APIs

The declarations have no SQL bodies. The CLI generates typed calls and editable handler files. Regenerate after changing `schema.sql` with

```bash
kalam schema gen --languages dart,typescript
```

| Where to look | What you get |
| --- | --- |
| `lib/generated/kalam.dart` | `Messages`, `KalamTables.messages`, `SendMessageRequest` and typed local, queued and direct calls. |
| `lib/kalam_local/chat/` | Editable Dart handlers. Implement only those you call via `db.local`. |
| `src/generated/` and `functions/src/generated/` | TypeScript client, handler types and server registry. |
| `functions/src/chat/` | Editable TypeScript implementations of send and count. |

SQL `message_id` becomes Dart `messageId` and stays `message_id` in TypeScript. The count is a TypeScript `bigint` and a Dart `int?`.

### The local Dart handler

The starter implements `applyLocal` in `lib/kalam_local/chat/send_message.dart`. It describes the row to show while the phone is offline.

```dart
import 'package:kalam_sync/kalam_sync.dart';

import '../../generated/kalam.dart';

KalamOptimisticMutation applyLocal(
  KalamLocalContext local,
  SendMessageRequest input,
) {
  if (input.content.trim().isEmpty) {
    throw ArgumentError('A message cannot be empty');
  }
  // Describe the pending bubble. The generated caller queues the API request.
  return local.messages.insert(
    Messages(id: input.messageId, body: input.content),
  );
}
```

`local.messages.insert` **describes** a change to SQLite. It does not issue a second backend insert. You can also return `local.messages.delete(key)` for a command that removes a row. A handler builds one row change synchronously. Keep it free of network calls and other side effects. The backend must still validate the request.

### TypeScript backend

The starter implements both handlers. For new declarations, replace the generated `.unimplemented()` placeholders before calling them.

**`functions/src/chat/send_message.ts`**

The phone supplies a stable ID. If a response gets lost, the retry uses the same ID. The primary key and `ON CONFLICT` keep one copy.

```ts
import { procedure } from "../generated/contracts";

export const sendMessage = procedure.chat.sendMessage(async (ctx, input) => {
  if (!input.content.trim()) throw new Error("A message cannot be empty");

  // A retry uses the same message ID, even if the first reply was lost.
  await ctx.db.execute(
    "INSERT INTO chat.messages (id, body) VALUES ($1, $2) ON CONFLICT (id) DO NOTHING",
    [input.message_id, input.content],
  );
});
```

**`functions/src/chat/count_messages.ts`**

The cloud button calls this handler to read the current server count.

```ts
import { procedure } from "../generated/contracts";

export const countMessages = procedure.chat.countMessages(async (ctx) => {
  // Count only messages saved on the server for this account.
  const rows = await ctx.db.queryView<{ total: bigint }>(
    "SELECT COUNT(*) AS total FROM chat.messages",
  );
  return BigInt(rows.at(0)!.total);
});
```

The CLI keeps your implementations on regeneration. Commit them alongside the generated files. After editing a signature, update the handlers and run these checks.

```bash
kalam schema gen --languages dart,typescript --check
flutter analyze lib
npm run check
kalam functions build
```

## Option 2. Use inline SQL for the backend

Prefer to keep these two operations entirely in `schema.sql`? Keep the `messages` table and replace **only the two bodyless declarations** with the definitions below. Pick one backend implementation per routine.

```sql
CREATE PROCEDURE chat.send_message(message_id TEXT NOT NULL, content TEXT NOT NULL)
LANGUAGE SQL
AS $$
  INSERT INTO chat.messages (id, body) VALUES (message_id, content)
  ON CONFLICT (id) DO NOTHING
$$;

CREATE FUNCTION chat.count_messages()
RETURNS BIGINT LANGUAGE SQL
AS $$ SELECT COUNT(*) FROM chat.messages $$;
```

For a fresh project with this backend, run `kalam init --yes --name chat --languages dart --template simple-live`. Save the table and the inline definitions in `schema.sql`, then run `kalam schema gen --languages dart`. Skip the TypeScript setup and handlers. Keep the same Dart `applyLocal`, `db.local.chat.sendMessage` and `api.chat.countMessages()` calls. Run `kalam dev` to apply the schema.

The SQL example deduplicates by primary key. Its `NOT NULL` constraint still permits blank text. The TypeScript handler above also rejects blank messages on the server.

## Query local messages and listen for backend changes

```dart
// Local point lookup, including an unsent message.
final Messages? saved = await messages.getById(receipt.id);

// Local live search. Includes pending rows and incoming changes.
final Stream<List<Messages>> matches = messages.watch().map(
  (list) => list.where((m) => m.body.contains('bakery')).toList(),
);
```

`watch()` reads SQLite. The search above filters those typed rows in Dart. `syncTables` keeps the base table current even when the screen closes. For an occasional screen, omit that table at startup and use `messages.watchLive()` while listening.

```dart
// For a large dataset, ask the backend for just one result set.
final notes = messages.filter(MessagesColumns.body.eq('I’ll wait by the bakery.'));
final live = notes.watchLive(); // Stream<List<Messages>>
```

Equal filters share a subscription. Distinct filters have separate caches and checkpoints. Filter membership updates on server delivery. For instant offline feedback, use the local stream above. `notes.watchPage(compare: ..., limit: 50)` limits displayed rows.

## Choose how to write

Use **one path per tap**. Only queue operations that are safe to repeat.

| Choose this when | Call | What the app sees |
| --- | --- | --- |
| A table insert is enough | `messages.insert(message)` | A pending row now. The outbox sends an insert. |
| A server command owns the write and you want instant feedback | `db.local.chat.sendMessage(request)` | Your Dart handler builds the pending row. The outbox sends the command. |
| The UI should wait for server changes | `db.queue.chat.sendMessage(request)` | A local receipt now. The row appears when it syncs back. |
| You need the server’s answer now | `api.chat.countMessages()` | A direct result. Requires connectivity. |

If the local handler throws, nothing is saved or queued. For a one-off pending row, `db.queue` also accepts `optimistic: messages.optimisticInsert(message)`. Both queued paths return a local receipt and discard the remote result.

### Get an answer from the server

```dart
// The cloud button calls the generated function immediately. Requires a connection.
final api = KalamFunctions(await db.client);
final int? count = await api.chat.countMessages();
```

Use [kalam_sync_generator](https://pub.dev/packages/kalam_sync_generator) for custom Dart steps such as uploading an attachment before calling a separate HTTP API. Its generated `ChatActionsQueue.forDatabase(db)` shares this outbox. Supply your custom module through `actionDefinitions` when opening the session. The CLI handles SQL routines automatically.

## What happens under the hood?

| Event | What happens |
| --- | --- |
| Open | SQLite opens immediately for this server, namespace and account. The first sync runs in the background. A new phone starts empty. |
| Send | SQLite commits the row and request together or rolls both back. The queue survives process restarts. |
| Reconnect | The worker calls `chat.send_message`. A subscription merges the server row by ID. The same stream updates on both devices. |
| Lost response | A retry can reach the backend twice. Reuse the original message ID. Deduplicate any additional side effects such as notifications separately. |
| Rejected send | Show `row.sync.isFailed` and [offer a retry](#recover-a-failed-write). If you set `orderingKey: conversationId`, a failure holds later sends on that key. |

Keep deployed signatures compatible until older clients have drained their queues. Inspect failures with `db.outbox.watchFailed()`.

## Use Firebase Authentication

The starter runs without Firebase. If your users already sign in with Firebase, they can keep their accounts. Change only how the app authenticates to KalamDB.

### 1. Connect Firebase to Flutter

Enable a sign-in method in Firebase Authentication. Follow [FlutterFire setup](https://firebase.google.com/docs/flutter/setup) for the Firebase CLI and FlutterFire CLI, then run these commands in the app directory.

```bash
flutter pub add firebase_core firebase_auth
flutterfire configure
```

Initialize Firebase before your app uses sign-in. FlutterFire generates `firebase_options.dart`.

```dart
import 'package:firebase_core/firebase_core.dart';
import 'package:flutter/widgets.dart';
import 'firebase_options.dart';

Future<void> initializeFirebase() async {
  WidgetsFlutterBinding.ensureInitialized();
  await Firebase.initializeApp(options: DefaultFirebaseOptions.currentPlatform);
}
```

### 2. Trust your Firebase project on KalamDB

Merge these settings into the server’s `server.toml`. Replace every occurrence of `YOUR_PROJECT_ID` with the **same Firebase project ID** you selected in FlutterFire. Preserve other trusted issuers you still use. Restart the server.

```toml
[auth]
jwt_trusted_issuers = "kalamdb,https://securetoken.google.com/YOUR_PROJECT_ID"

[auth.oidc]
enabled = true
display_name = "Firebase"
issuer = "https://securetoken.google.com/YOUR_PROJECT_ID"
client_id = "YOUR_PROJECT_ID"
auto_provision = true
default_role = "user"
```

The issuer identifies your project and `client_id` sets the expected token audience. This example lets authenticated project users join as ordinary users. For an invite-only app, disable automatic provisioning and grant access explicitly. Use TLS in production. See [KalamDB’s Firebase guide](https://kalamdb.org/docs/server/integrations/firebase) and [Firebase ID token verification](https://firebase.google.com/docs/auth/admin/verify-id-tokens).

### 3. Open Sync after sign-in

Call `await initializeFirebase()` before `runApp`. Replace the demo password screen with your sign-in flow. When `FirebaseAuth.instance.authStateChanges()` supplies a user, call this helper. Put it alongside [openChat](#open-once-then-work-locally) with the imports at the top of the file.

```dart
// Both packages export AuthProvider. Only import the Firebase types we use.
import 'package:firebase_auth/firebase_auth.dart' show FirebaseAuth, User;
import 'package:kalam_sync/kalam_sync.dart';

Future<Kalam> openFirebaseChat(String url, User user) {
  // Scope SQLite and the outbox to this account.
  return openChat(url, user.uid, () async {
    // Ask Firebase for a valid ID token whenever Sync connects.
    final current = FirebaseAuth.instance.currentUser;
    if (current == null || current.uid != user.uid) {
      throw StateError('Account changed');
    }
    final token = await current.getIdToken();
    if (token == null || token.isEmpty) throw StateError('Sign in again');
    return Auth.jwt(token);
  });
}
```

[Firebase refreshes expired tokens](https://pub.dev/documentation/firebase_auth/latest/firebase_auth/User/getIdToken.html). Keep tokens out of message payloads. Dispose the previous session on sign-out or account change. The TypeScript handlers still run on KalamDB with the authenticated caller’s identity. Leave user IDs and database roles out of `SendMessageRequest`.

**Check the account boundary.** Send a note as one Firebase user, then sign in as a different user. The second user should see their own thread. Return to the first account to see the original note.

### Optional peer presence with Firebase

Firebase Authentication handles identity. For the **Online** dot in the animation you also need live session data. If you already have a presence service, use it. Otherwise, one option is [Firebase Realtime Database presence](https://firebase.google.com/docs/database/flutter/offline-capabilities#sample-presence-app). Messages stay in KalamDB.

Enable Realtime Database, add `firebase_database` with `flutter pub add firebase_database` and rerun `flutterfire configure`. Set [database rules](https://firebase.google.com/docs/database/security) so only the owner can write their sessions and only authorized contacts can read them.

```dart
import 'package:firebase_database/firebase_database.dart';

// Call on each new .info/connected == true for the signed-in account.
Future<DatabaseReference> announceSession(String uid) async {
  final session = FirebaseDatabase.instance.ref('presence/$uid').push();
  await session.onDisconnect().remove(); // Register cleanup first.
  await session.set(true); // A second phone gets a different key.
  return session;
}

// Listen only while authorized to see this person's presence.
Stream<bool> watchPeer(String uid) => FirebaseDatabase.instance
    .ref('presence/$uid')
    .onValue
    .map((event) => event.snapshot.exists);
```

Listen to `FirebaseDatabase.instance.ref('.info/connected').onValue` for **your** Firebase connection. Feed fresh `watchPeer` values to `presenceLabel`. Pass `null` while disconnected, on permission errors or when only cached data is available. On sign-out, cancel the listeners and remove your session before changing users.

## Recover a failed write

```dart
final pending = db.outbox.watchPending();
final failed = db.outbox.watchFailed();
// After correcting the cause, retry just this failed action.
final retried = await db.outbox.retry(receipt.id);
```

Retry returns false unless the current account owns the failed action. A delayed retry or failure blocks later actions with the same nonempty ordering key. Use `retryAllFailed(where: canSafelyRepeat)` only for repaired, idempotent operations. Avoid logging payloads.

To abandon a failure, call `discard(id, rollback: restoreLocalRow)`. Restore or invalidate the optimistic row in the same Drift transaction. A local discard cannot undo a remote commit. A lost response can cause a repeated request, so use idempotent endpoints.

## Advanced sync and recovery

- [Full Flutter app and TypeScript handlers](https://pub.dev/packages/kalam_sync/example)
- [Advanced sync and recovery](https://github.com/kalamdb/KalamDB/blob/main/link/sdks/dart/sync/doc/advanced-sync.md) covers reconnects, checkpoints, background catch-up and shutdown.
- [Kalam Link](https://pub.dev/packages/kalam_link) provides the underlying client for direct queries and subscriptions.
- [Kalam Sync Generator](https://pub.dev/packages/kalam_sync_generator) adds custom Dart actions, including uploads and REST requests.

*Kalam (كلام) means “speech” or “talk” in Arabic.*

## Combine repository commands and standalone requests

Use [one declaration per row operation](../generator/README.md#offline-row-actions). The generated repository binds all its commands to an account's API in one call. Ordinary annotated methods can also submit profile edits or reports without a local application table. Both use the same durable outbox.

```dart
final schema = kalamSchema.withActions([
  ...inbox.actionDefinitions(inboxApi, check: owner.check),
  ...accountActionsDefinitions(AccountActions(accountApi)),
]);
```

Open this schema with the repository's database. Compose the same handlers before any cold start or background flush. The registry rejects duplicate keys and mismatched row databases. A command-only app can start with `KalamSchema(accountActionsDefinitions(AccountActions(api)))`. See [the profile and report example](../generator/example/lib/account_actions.dart).

Set `notBefore` on a generated queue call, a row action or `session.enqueue` to delay its first remote attempt. The local transaction runs immediately. The timestamp rounds up to a whole second in SQLite. The normal worker requires a connected session and observes the deadline after reconnect, pause or restart. It cannot wake a terminated app. A manual `outbox.flush()` attempts due work directly. A scheduled head holds its FIFO ordering key. Use other keys for independent work. Retrying an existing ID with the same input preserves its original schedule. Forward `context.idempotencyKey` for server-side deduplication after a lost response.

## Device-only fields

With the matching `kalam_sync_generator`, declare a local companion to a server row.

```dart
@KalamLocalTable(name: 'chat.drafts')
final class Draft {
  const Draft({required this.text});
  final String text;
}
```

Run `dart run build_runner build` with a part directive in the source library. Use `draftTable(db).put(conversationId, Draft(text: text))` and `draftTable(db).watchById(conversationId)`. The generated binding uses a separate account-scoped key in SQLite. It sends no DML, creates no subscription and leaves server codecs unchanged. Remove drafts explicitly on access revocation. For a loading indicator use a separate class with `@KalamLocalTable(name: 'chat.activity', persist: false)`. That data disappears on session disposal. Use outbox or row sync state to show actual delivery progress.

[Existing model and local table example](https://github.com/kalamdb/KalamDB/blob/main/link/sdks/dart/generator/example/lib/conversation_actions.dart)

## Indexed local tables and action phases

Use the matching 0.9.3 generator's `kalam_drift` command for schema-backed Drift tables with indexed local fields and editable load hooks. See the [generator guide](../generator/README.md#generate-indexed-drift-tables). For a device-only draft without an indexed query, use `@KalamLocalTable`.

`KalamActionMode.localOnly` runs the handler in a Drift transaction. `localThenRemote` saves its local step with a durable receipt. `remoteOnly` executes immediately. The default `queued` mode retains the outbox behavior. Use the same Drift connection for all local effects.

### Sequential replay and recovery

Use one policy for the foreground session and any bounded background pass.

```dart
final schema = kalamSchema.withActions(definitions, outboxPolicy: KalamOutboxPolicy(
  sequential: true,
  retryOnReconnect: true,
  // Optional example for an application using Dio.
  classifyError: (error) {
    if (error is! DioException || error.type != DioExceptionType.badResponse) {
      return null;
    }
    final status = error.response?.statusCode;
    return status == null ? null : KalamActionFailure.http(status);
  },
  recoverFailed: (row) => row.actionKey == 'example.save' &&
      row.lastError == 'Legacy transport outage',
));
```

Sequential mode executes one action at a time in account queue order across ordering keys. A delayed ordered head holds later ordered writes. Permanent failure blocks dependent writes on that key. Independent actions remain eligible during backoff. Omit the policy to retain parallel delivery across keys.

Use `classifyError` to map exceptions from your HTTP client once for the whole outbox. `KalamActionFailure.http` saves only the status and rejects most 4xx responses immediately. A 401, 408, 425, 429 or 5xx uses the action's normal retry budget. Pass `retryable: true` for an explicitly temporary conflict. Return `null` to retain the default behavior for an unrecognized error. Explicit permanent and transient action exceptions take precedence. Keep endpoint fallback, authorization and token refresh in your application.

The coordinator processes disconnects while an executor is waiting. An in-flight action can finish and persist its receipt. The worker checks connectivity before claiming the next action. Use `KalamSyncState.errorSource` to distinguish connection, subscription, batch delivery and outbox failures. A change to `pendingActions` can repeat an existing feed error. Inspect `failedActions` separately for rejected queue entries.

On startup and reconnection, scheduled retries can run immediately. A queued first attempt still respects `notBefore`. Only explicitly opted-in failed rows get a fresh attempt budget. Recovery preserves the original ID, payload, position and completed steps. Use this predicate for known replay-safe failures from older builds. Throw `KalamTransientActionException` for new temporary outages.

For an aggregate follow-up, pass `onBatch` to a typed feed. It runs once per nonempty committed batch after projection and before the checkpoint commits, including multi-page replacements. Enqueue durable work there and keep network calls in action handlers.

### Independent actions and network outages

### Merge offline changes before delivery

Use `KalamCoalescing<T>` on a generated queue method or `session.enqueue` to combine pending changes. For example, for a patch with a server version, a wire action ID and a map of changed fields, use the following option.

```dart
coalescing: KalamCoalescing<ProfilePatch>(
  key: patch.expectedVersion,
  merge: (queued, incoming) => queued.copyWith(
    fields: {...queued.fields, ...incoming.fields},
  ),
),
```

The target key is scoped by account, operation, schema version and ordering key. Include the resource and any authorization scope in those keys. The first receipt keeps its ID and queue position. Preserve its wire ID in the merge. Only submit fields changed in the editor. The runner writes the merged payload and calls `applyOptimistic` in one transaction. Use unscheduled custom actions without automatic local steps or optimistic row tracking.

For a message, assign a unique action ID per send and pass `coalescing: const KalamCoalescing.editable()`. To edit a draft, enqueue the same operation, ordering key and ID with `coalescing: KalamCoalescing.revise((queued, edit) => queued.copyWith(text: edit.text))`. Revision fails if the original is missing or already claimed. After a claim the payload is frozen, including through restarts and retries. Use a separate versioned edit action for a delivered message. Older actions queued without these options stay immutable.

Use `session.outbox.cancelPending(actionKey: key, actionId: draftId, orderingKey: chat, applyLocal: removeDraft)` to discard an editable send atomically with the local draft. For a merged patch, pass its `coalescingKey` instead of `actionId`. Cancellation returns false if the action is missing or already claimed. Wrap cancellation and a replacement command in `outbox.runLocal` to commit both together.

Actions sharing an ordering key run in order by default. A failed send holds later sends with the same key. For idempotent work that can arrive in any order, such as a monotonic read receipt, use `@KalamAction(name: 'reportRead', independent: true)` or set `independent: true` on its definition. The key remains available to the UI. Even existing receipts of this type can run concurrently and cannot hold a send.

Throw `KalamTransientActionException` with a safe diagnostic for temporary network loss on replay-safe actions. The SDK persists scheduled retries with capped backoff until recovery. Ordinary errors retain the configured attempt limit. Permanent rejections remain visible for resolution. Use `outbox.watchPending()` and `outbox.watchFailed()` to distinguish pending work from failures.
