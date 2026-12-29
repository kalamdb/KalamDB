# Kalam Chat

Two Flutter clients, one local KalamDB server. Maya uses the iPhone and Sam uses Android. Both can write offline. Once the server is reachable and the apps are running, each phone receives the other's messages.

| Typing on Sam’s phone | Maya after an offline restart | Sam after reconnecting |
| --- | --- | --- |
| ![Maya sees Sam typing](screenshots/typing.png) | ![Scheduled message](screenshots/iphone-offline.png) | ![Synced thread](screenshots/android-online.png) |

## Run both phones

From this repository on an Apple Silicon Mac with Flutter, Xcode, an iPhone simulator and an Android emulator (API 28+), run

```bash
cd examples/flutter-messenger
./run.sh
```

The launcher uses the local Kalam CLI, starts KalamDB on localhost port 2900, installs the two accounts, tables, policies and inline procedures, regenerates the Dart bindings in `lib/generated/`, then launches both apps. It uses the Dart SDKs in this checkout. Allow the first native builds to finish. To launch just one platform use `./run.sh ios` or `./run.sh android`. Use `./run.sh server` for only the backend.

Sign in once while online. The buttons fill in the two ordinary KalamDB accounts. Tap **Sign in** on each phone. The app remembers the demo username so it can reopen offline. The arrow in the header signs out.

| Device | User | Demo password |
| --- | --- | --- |
| iPhone | maya | MayaDemo2026! |
| Android | sam | SamDemo2026! |

These credentials are intentionally public for this isolated loopback demo. Do not expose the demo server or use these accounts for private data. A production app needs real session management, protected local storage and TLS. The app has no root credentials and requires no Firebase or separate API service.

## Try it

1. Type on Android. The iPhone shows **Typing…** until you send or stop typing.
2. Run `../../target/debug/kalam down` here. Send a message from each phone. Each shows its own **Scheduled** bubble.
3. Quit both apps and reopen them from the simulators while the server is down. The pending bubbles remain.
4. Run `./run.sh server`. Both phones should show both messages. **Sent** means saved on KalamDB. It does not mean read by the recipient.
5. Check the rows with `../../target/debug/kalam -c "SELECT id, sender, recipient, body FROM chat.messages ORDER BY sent_ms"`. Stop the demo with `../../target/debug/kalam down`.

## How it works

- [kalam/schema.sql](kalam/schema.sql) defines the shared messages table, the per-user signals stream and two procedures executed inside KalamDB. The same file creates both local demo users, grants procedure access and limits reads to the sender and recipient. The backend checks the authenticated sender and chooses the other demo user.
- [chat.dart](lib/chat.dart) watches SQLite and calls `db.local.chat.sendMessage`. [The local handler](lib/kalam_local/chat/send_message.dart) adds the bubble in the same transaction as the outgoing request. Retries reuse the message ID. The server ignores duplicate primary keys.
- Typing and presence use `KalamFunctions.chat.signal` directly. The procedure writes to the peer’s STREAM partition. Signals expire after 20 seconds. The UI clears typing after 3.5 seconds and treats a peer as offline after 15 seconds without a heartbeat. Keep the two clocks synchronized.
- [main.dart](lib/main.dart) selects localhost on iPhone Simulator and 10.0.2.2 on Android Emulator. A physical device requires a reachable server and a build with `--dart-define=KALAM_URL=https://your-host`.
- For manual builds, generate bindings before running Flutter with `../../target/debug/kalam schema gen --languages dart`. Apply table migrations separately. The launcher refreshes procedures and creates missing tables. Each `-- @once` section creates one policy or demo account and preserves existing ones on restart.
