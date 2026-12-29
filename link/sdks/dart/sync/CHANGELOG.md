## 0.9.3

- Align the package with the 0.9.3 server and SDK cohort. This release includes the 0.9.4 through 0.9.9 sync, action, and Drift work.

## 0.9.9

- Add optional account-wide sequential replay, reconnect recovery and a transactional onBatch hook for aggregate actions.

- Add typed startup and scoped consumers with parameter binding, composite keys, guarded callbacks and per-grant checkpoints.

## 0.9.8

- Bind typed row commands to a session API, compose standalone actions with KalamSchema.withActions and support durable notBefore delivery across reconnects and restarts.

## 0.9.7

- Add row actions with transactional rejection handling, keyset history windows, scoped replay and typed timeline queries.

## 0.9.6

- Add typed Drift feeds, transactional snapshot completion, live keyset windows, bounded bulk reads and action constructors.

## 0.9.5

- Add local-only, transactional local-then-remote and immediate remote actions. Keep queued delivery as the default. Apply the registered local step only when inserting a new receipt.

## 0.9.4

- Add account-scoped local tables for SQLite fields and session-only flags. Use the matching generator to create typed bindings.
- Recheck ordering keys released during an asynchronous claim so a flush can drain the next action without another wake.

## 0.9.2+2

- The updated CLI generates editable local Dart handlers for `db.local`. Return one pending row change and the Sync outbox saves it with the backend request. Regeneration preserves existing handlers.

## 0.9.2

- Generate `kalamSchema.open`, `kalamSchema.catchUp` and `db.queue` with the matching CLI. Attach an optional optimistic row to a durable function request in one SQLite transaction.
- Retry transient startup connection failures even with only pending commands and no table subscriptions.
- Keep selected tables synced for the whole session with `Kalam.open(syncTables: [...])`. Read from SQLite with `watch()` even when disconnected.
- Use `db.client` for online operations and `db.enqueue` with `KalamActionDefinition.function` for repeatable server commands that must survive a restart.

## 0.9.1

- Requires kalam_link 0.9.1 or later in the 0.9 series for result sync and connectivity notifications. Publish the matching transport first.
- Add listener-managed live streams, isolated filtered result caches, local pages and generated action IDs.
- Add changed-column patches, cached lookup and atomic local batch enqueue.
- Inspect pending and failed requests with the account outbox. Retry preserves named steps. Discard requires explicit rollback for the current optimistic row.
- **Ordering change** — a failed action with a nonempty ordering key blocks later work on that key. Surface recovery controls before upgrading. Missing action definitions fail visibly.

## 0.9.0

- Add account-scoped durable consumer event IDs and compare replayed JSON payloads independent of object key order.
- Restore the standard Apache 2.0 license text.
- Clarified the offline-first Flutter database, realtime synchronization, and durable action queue in the package description.
- Added discoverability topics and guidance about account-scoped local caching.

## 0.8.0

- Align package version with `kalam_link` 0.8.0.
- Local-first Flutter runtime with a Drift cache, durable checkpoints, row sync
  state, bidirectional tables, backend-authoritative replicas, custom actions,
  retries, lifecycle handling, and the shared `kalam_link` transport.

## 0.6.0-rc.0

- Local-first Flutter runtime with a Drift cache, durable checkpoints, row sync
  state, bidirectional tables, backend-authoritative replicas, custom actions,
  retries, lifecycle handling, and the shared `kalam_link` transport.
