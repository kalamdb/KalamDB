# Saved Messages on two phones

**Kalam (كلام) means “speech” or “talk” in Arabic.** Build Saved Messages for two phones with one `schema.sql`. Declare `send_message` and `count_messages` once. The CLI gives you typed Dart calls, an editable local handler and matching TypeScript server handlers.

Tap **Send** offline. Flutter shows a pending message immediately. After reconnect, the server saves it and both phones see the same message.

## Try a two-user conversation

[Flutter Messenger](https://github.com/kalamdb/KalamDB/tree/main/examples/flutter-messenger) uses separate KalamDB accounts for Maya on iPhone and Sam on Android. The screenshots show a queued message, its arrival on the other phone and a live typing indicator.

| iPhone · Offline restart | Android · Reconnected | iPhone · Live typing |
| --- | --- | --- |
| [![Maya’s iPhone shows a scheduled message after restarting offline.](https://raw.githubusercontent.com/kalamdb/KalamDB/main/link/sdks/dart/sync/doc/flutter-messenger/iphone-offline.png)](https://github.com/kalamdb/KalamDB/tree/main/examples/flutter-messenger) | [![Sam’s Android phone shows the same message after reconnecting.](https://raw.githubusercontent.com/kalamdb/KalamDB/main/link/sdks/dart/sync/doc/flutter-messenger/android-online.png)](https://github.com/kalamdb/KalamDB/tree/main/examples/flutter-messenger) | [![Maya sees Sam’s live typing indicator on her iPhone.](https://raw.githubusercontent.com/kalamdb/KalamDB/main/link/sdks/dart/sync/doc/flutter-messenger/typing.png)](https://github.com/kalamdb/KalamDB/tree/main/examples/flutter-messenger) |

Run `./run.sh` from `examples/flutter-messenger` in the KalamDB checkout. For the single-account Saved Messages starter, follow the steps below.

## Option 1. Generate Dart and TypeScript from one schema

### 1. Run the Saved Messages starter

Install Flutter 3.38+ with Dart 3.10+, Node.js 22+ with npm and a [Kalam CLI](https://kalamdb.org/docs/cli/init) that lists `saved-messages` in `kalam init --list-templates`. Start one Android emulator or iOS simulator. In a new directory run

```bash
mkdir chat && cd chat
kalam init --yes --name chat --languages dart,typescript
kalam dev
```

Selecting both targets creates the complete Flutter app and TypeScript backend. The CLI installs dependencies, generates both APIs and sets `app = "flutter run"`. Approve the initial migration if prompted. Enter `KALAM_PASSWORD` from the project’s private `.env` on the development login screen.

**Try it now.** Tap the cloud for a count of zero. Go offline, send “Hi” and look for **Pending**. Reconnect and wait for **Synced**. The cloud should now show one message.

The rest of this guide walks through the files already in the project. You can also select `--template saved-messages` explicitly. With both languages, `simple-live` opens the same example. A different project name changes the namespace and generated method paths.

### 2. Declare the API in schema.sql

Open `schema.sql` to see the shared contract. A USER table gives each account a private thread across its devices. The procedure saves a message. The function counts saved messages. A conversation between different users also needs membership checks and recipient delivery.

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

These declarations have no bodies. Their names, arguments and return types form the shared contract. You’ll implement the phone’s behavior in Dart and the server’s behavior in TypeScript.

### 3. Inspect both generated APIs

Init already generated these files. After changing `schema.sql`, regenerate with

```bash
kalam schema gen --languages dart,typescript
```

| File | What the CLI gives you | What you do |
| --- | --- | --- |
| `lib/generated/kalam.dart` | `Messages`, `KalamTables.messages`, `SendMessageRequest`, `kalamSchema` and typed direct, queued and local calls | Import it in Flutter. |
| `lib/kalam_local/chat/send_message.dart` | A working `applyLocal` handler | Customize the pending message. |
| `lib/kalam_local/chat/count_messages.dart` | A local stub for the count | Leave it untouched. The cloud button calls the server directly. |
| `src/generated/schema.ts` and `src/generated/kalam.ts` | TypeScript request and result types and a client | Let the CLI regenerate them. |
| `functions/src/generated/` | Typed handler builders and the server registry | Let the CLI regenerate them. |
| `functions/src/chat/send_message.ts` and `functions/src/chat/count_messages.ts` | Two implemented server handlers | Edit server behavior here. |

The CLI maps SQL `message_id` to Dart `messageId`. The TypeScript input keeps `message_id`. The count is a TypeScript `bigint` on the server and a Dart `int?` in Flutter.

### 4. TypeScript backend

The starter implements both handlers. For new declarations the CLI creates editable placeholders. Replace `.unimplemented()` in those new files before calling them.

**`functions/src/chat/send_message.ts`**

The phone supplies a stable ID. If the server saved the message but the reply was lost, the same ID makes a retry safe.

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

To check your changes independently of `kalam dev`, run

```bash
npm run check
kalam functions build
```

The first command type-checks both implementations. The second bundles the handlers for KalamDB. Leaving `.unimplemented()` in a server file excludes that handler from the active registry. During development, `kalam dev` applies the schema and activates the handlers.

### 5. The local Dart handler

The starter includes this implementation in `lib/kalam_local/chat/send_message.dart`. It prepares one pending bubble. Validation errors prevent both writes.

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

Commit the Dart and TypeScript handlers. Regeneration preserves your implementations. Leave `count_messages.dart` alone because this screen calls the server for the count directly.

### 6. Listen locally and send offline

Here is the complete `lib/main.dart` from the starter. The login opens the local database. The screen listens to SQLite and uses the generated local send and direct count methods.

```dart
import 'dart:async';
import 'dart:io';

import 'package:flutter/foundation.dart';
// Keep compatibility with Flutter 3.38 through the Material package transition.
// ignore: deprecated_member_use
import 'package:flutter/material.dart';
import 'package:kalam_sync/kalam_sync.dart';

import 'generated/kalam.dart';

void main() => runApp(const MaterialApp(home: Starter()));

class Starter extends StatefulWidget {
  const Starter({super.key});

  @override
  State<Starter> createState() => _StarterState();
}

class _StarterState extends State<Starter> {
  Kalam? session;
  bool opening = false;

  Future<void> open(String password) async {
    if (!kDebugMode || opening || password.isEmpty) return;
    setState(() => opening = true);
    try {
      const override = String.fromEnvironment('KALAM_URL');
      final base = Uri.parse('http://localhost:2900');
      final url = override.isNotEmpty
          ? override
          : Platform.isAndroid && ['localhost', '127.0.0.1'].contains(base.host)
              ? base.replace(host: '10.0.2.2').toString()
              : base.toString();
      const user = String.fromEnvironment('KALAM_USER', defaultValue: 'root');
      final db = await kalamSchema.open(
        syncTables: [KalamTables.messages],
        url: url,
        namespace: 'chat',
        subject: user,
        authProvider: () async => Auth.basic(user, password),
      );
      if (!mounted) {
        await db.dispose();
        return;
      }
      setState(() => session = db);
    } catch (error, stack) {
      debugPrintStack(label: 'Startup failed (${error.runtimeType})', stackTrace: stack);
      if (mounted) {
        ScaffoldMessenger.of(context).showSnackBar(
          const SnackBar(content: Text('Could not start Sync. Check the Flutter log and run kalam doctor.')),
        );
      }
    } finally {
      if (mounted) setState(() => opening = false);
    }
  }

  @override
  void dispose() {
    unawaited(session?.dispose());
    super.dispose();
  }

  @override
  Widget build(BuildContext context) {
    final db = session;
    if (db != null) return KalamScope(kalam: db, child: Chat(db));
    return Scaffold(
      appBar: AppBar(title: const Text('chat · Local demo')),
      body: Padding(
        padding: const EdgeInsets.all(24),
        child: kDebugMode
            ? TextField(
                enabled: !opening,
                obscureText: true,
                autocorrect: false,
                enableSuggestions: false,
                decoration: const InputDecoration(
                  labelText: 'Development password',
                  helperText: 'Enter KALAM_PASSWORD from .env and press Done.',
                ),
                onSubmitted: open,
              )
            : const Text('Configure app authentication before release.'),
      ),
    );
  }
}

Future<KalamActionRecord> send(Kalam db, String text) {
  final id = Kalam.id();
  // One tap, one pending row and one durable backend request.
  return db.local.chat.sendMessage(
    SendMessageRequest(messageId: id, content: text),
    actionId: id,
  );
}

class Chat extends StatefulWidget {
  const Chat(this.db, {super.key});
  final Kalam db;

  @override
  State<Chat> createState() => _ChatState();
}

class _ChatState extends State<Chat> {
  // This stream reads SQLite. Incoming changes update it too.
  late final rows = widget.db.table(KalamTables.messages).watchWithSyncState();
  final composer = TextEditingController();
  bool saving = false;

  @override
  void dispose() {
    composer.dispose();
    super.dispose();
  }

  void notice(String text) {
    if (mounted) {
      ScaffoldMessenger.of(context).showSnackBar(SnackBar(content: Text(text)));
    }
  }

  Future<void> submit() async {
    final text = composer.text.trim();
    if (saving || text.isEmpty) return;
    setState(() => saving = true);
    try {
      // This waits only for the local transaction, even in airplane mode.
      await send(widget.db, text);
      if (mounted) composer.clear();
    } catch (_) {
      notice('Could not save. Your draft is still here.');
    } finally {
      if (mounted) setState(() => saving = false);
    }
  }

  Future<void> countOnServer() async {
    try {
      // A direct function needs a connection. Sending messages does not.
      final api = KalamFunctions(await widget.db.client);
      final count = await api.chat.countMessages();
      notice('Saved on the server: $count');
    } catch (_) {
      notice('Server unavailable. You can still send messages.');
    }
  }

  @override
  Widget build(BuildContext context) => Scaffold(
    appBar: AppBar(
      title: const Text('Saved Messages'),
      actions: [
        IconButton(
          icon: const Icon(Icons.cloud),
          tooltip: 'Count on server',
          onPressed: countOnServer,
        ),
      ],
    ),
    body: Column(
      children: [
        Expanded(
          child: StreamBuilder<List<KalamSyncedRow<Messages>>>(
            stream: rows,
            builder: (context, snapshot) {
              if (snapshot.hasError) return const Text('Could not read messages.');
              final list = snapshot.data ?? [];
              return ListView.builder(
                itemCount: list.length,
                itemBuilder: (context, index) {
                  final row = list[index];
                  return ListTile(
                    title: Text(row.value.body),
                    // A synced message is stored on the server.
                    subtitle: Text(row.sync.isFailed
                        ? 'Failed'
                        : row.isSynced ? 'Synced' : 'Pending'),
                  );
                },
              );
            },
          ),
        ),
        SafeArea(
          child: Row(
            children: [
              Expanded(child: TextField(
                controller: composer,
                enabled: !saving,
                decoration: const InputDecoration(hintText: 'Message yourself'),
              )),
              IconButton(
                icon: const Icon(Icons.send),
                onPressed: saving ? null : submit,
              ),
            ],
          ),
        ),
      ],
    ),
  );
}
```

### 7. Test offline, restart and reconnect

Run `kalam dev` with an emulator or simulator connected. It applies the schema, activates the TypeScript handlers and launches Flutter. Review the migration and approve it if prompted. Use the development password from `.env`. Sign in to the same account on both devices.

1. On an empty thread, tap the cloud. The generated `countMessages()` call returns **0**.
2. Disconnect one phone and send “Hi”. Expect one **Pending** message. Close and reopen offline. The phone reads the same message from SQLite.
3. Reconnect. The outbox calls `chat.send_message`. Expect one **Synced** message on both devices and a server count of **1**.

The local handler runs on the phone. Reconnect replays the backend request without running the local handler again. Avoid also calling `messages.insert` for the same tap. For simple writes or commands without a local change, [choose another write path](https://pub.dev/packages/kalam_sync#choose-how-to-write).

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

[Under the hood](https://pub.dev/packages/kalam_sync#what-happens-under-the-hood) · [Retry a failed send](https://pub.dev/packages/kalam_sync#recover-a-failed-write) · [Typed queries](https://pub.dev/packages/kalam_link) · [Custom HTTP actions](https://pub.dev/packages/kalam_sync_generator) · [Full chat app](https://github.com/kalamdb/KalamDB/tree/main/link/sdks/dart/sync/example)
