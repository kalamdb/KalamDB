# Kalam Chat demo

Run ./run.sh for both simulators. The two demonstration passwords are public. Never store real credentials in this app.

Read kalam/schema.sql and lib/generated/kalam.dart before editing models. The namespace is chat.
Use `kalam doctor --json`, then `kalam schema gen --languages dart` and `flutter analyze lib`.
Leave lib/generated/ machine-owned. Preserve editable lib/kalam_local/ handlers. Preserve existing target platforms and state management.
Never read or print .env or server credentials. The demo verifies two ordinary users against KalamDB.
Replace demo auth with a stable application user ID and a refreshing JWT before release.
Use kalamSchema.open(syncTables: [...]) and watch local rows. The CLI registers SQL commands.
Use db.queue for retry-safe commands, or db.local when a pending row should appear immediately.
Implement applyLocal in lib/kalam_local/<namespace>/<routine>.dart and return one local
change. Never also enqueue or insert through the table API for the same tap.
Use kalam_sync_generator only for custom Dart workflows such as HTTP or uploads.
Keep one session per account. Cancel handles and await disposal before clearing projections.
Use one durable consumer per ID. Keep HTTP outside projection transactions.
Forward stable action IDs to idempotent backends. Never replay failed work as a new ID.
Check pending, failed and synced states, including after a disconnected process restart.
See https://kalamdb.org/docs/dart-sdk/sync and https://kalamdb.org/docs/dart-sdk/sync-actions.
