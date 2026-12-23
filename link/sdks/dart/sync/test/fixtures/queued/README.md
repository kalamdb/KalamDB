# Generated queue tests

This is the Saved Messages schema from the [package example](../../../example/example.md). The CLI writes `kalam.dart`. The editable `kalam_local/chat/send_message.dart` implements the local mutation. The count stub intentionally remains unimplemented to test the failure path. From this directory, run `kalam schema gen --languages dart --check` to detect stale generated code. To regenerate, omit `--check`.

From the `sync` package directory, `flutter test test/reliability/schema_queue_test.dart` exercises SQLite, restart, shared subscriptions and the custom action generator without a server.

For live coverage, use a fresh local `chat` project with this `schema.sql` and `kalam dev`. Set `KALAMDB_URL`, `KALAMDB_USER` and `KALAMDB_PASSWORD` in the test shell for that disposable server. From `sync` run

```bash
KALAM_INTEGRATION_TEST=1 KALAM_QUEUE_TEST=1 flutter test test/e2e/queued_functions_test.dart
```

The live tests reopen file-backed SQLite, simulate a failed network request on launch, then restore access to the server. They repeat a send with a new outbox ID, verify one backend row, check live edits and clean up the generated message IDs.
