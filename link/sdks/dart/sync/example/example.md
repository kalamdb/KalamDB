# Saved Messages on two phones

Send yourself a message in airplane mode. See it on your other device when you reconnect. **Kalam (كلام)** means “speech” or “talk” in Arabic.

## 1. Generate the API

Start with Flutter 3.38+, the [Kalam CLI](https://kalamdb.org/docs/cli/init) and the matching Sync 0.9.2 API. The starter provides the local login, SQLite and `KalamScope`.

```bash
mkdir chat && cd chat
kalam init --yes --name chat --languages dart --template simple-live
```

Replace `schema.sql`. This USER table is private to the signed-in account. The server procedure accepts the message ID created on the phone so repeating a send is safe.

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

```bash
kalam schema gen --languages dart
```

Open `lib/generated/kalam.dart`. One schema generated the row type, table binding, typed requests, direct functions and durable queue. The generated `kalamSchema.open` registers the queue on every launch.

## 2. Listen locally and send offline

In `lib/main.dart` keep the starter imports, login and `KalamScope`. Inside `kalamSchema.open` replace `KalamTables.users` with `KalamTables.messages`. Change `UsersApp(kalam: db)` to `Chat(db)`. Replace everything from `class UsersApp` onwards with the following.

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

## 3. Test offline, restart and reconnect

Run `kalam dev` with an emulator or simulator connected. Review the migration and approve it if prompted. Use the development password from `.env`. Sign in to the same account on both devices.

1. On an empty thread, tap the cloud. The generated `countMessages()` call returns **0**.
2. Disconnect one phone and send “Hi”. Expect one **Pending** message. Close and reopen offline. The phone reads the same message from SQLite.
3. Reconnect. The outbox calls `chat.send_message`. Expect one **Synced** message on both devices and a server count of **1**.

`optimisticInsert` saves a local row alongside the request. Calling `insert` too would queue a second write. For a simple table insert without server logic, use `insert` alone. The Dart handler runs locally and the SQL runs on KalamDB.

[Under the hood](https://pub.dev/packages/kalam_sync#what-happens-under-the-hood) · [Retry a failed send](https://pub.dev/packages/kalam_sync#recover-a-failed-write) · [Typed queries](https://pub.dev/packages/kalam_link) · [Custom HTTP actions](https://pub.dev/packages/kalam_sync_generator) · [Full chat app](https://github.com/kalamdb/KalamDB/tree/main/link/sdks/dart/sync/example)
