# WebSocket resume / replay reliability matrix

Dedicated suite: `link/sdks/dart/sync/test/reliability/`.

This folder is the durable-sync interruption category. Nearby layers still own
their own fixtures; this matrix maps every case we care about to a concrete
test so protocol changes cannot land without a named regression.

## Layers

| Layer | Where | What it proves |
| --- | --- | --- |
| Dart durable apply | `test/reliability/`, `test/sync/`, `test/store/` | Checkpoint/ACK atomicity with FakeTransport |
| Dart bridge stream | `link/sdks/dart/link/test/subscription_stream_test.dart` | Pause/cancel/ACK wait behavior |
| Rust native socket | `link/link-common` shared + reconnect tests | Loopback WS pagination, full queues, expiry |
| Server replay log | `backend/crates/kalamdb-live` | Coverage gates, no silent latest-state fallback |
| Live server e2e | `link/sdks/dart/link/test/e2e/reconnect/` | Real process reconnect/resume |

## Case coverage

| Case | Required behavior | Status | Primary tests |
| --- | --- | --- | --- |
| Disconnect after committed page | Resume from durable cursor, never from uncommitted max | Covered | `reliability/disconnect_reconnect_test.dart`, Rust `socket_pagination_waits_for_commit_and_replays_unacknowledged_page`, e2e `resume_test.dart` |
| Disconnect mid-apply | Commit or roll back atomically; reconnect from committed progress | Covered | `disconnect during apply…`, `flapping connection during an in-flight apply…` |
| Lost ACK after commit | Keep rows; next subscribe uses committed cursor | Covered | coordinator `acknowledgement loss…`, batch applier `lost ACK…` |
| Duplicate / late redelivery | Idempotent apply; cursor never regresses | Covered | `never_miss_events_test.dart` duplicate redelivery, batch applier late duplicate |
| Events while offline | After reconnect, request from last commit and apply the gap | Covered | `events published while offline…` |
| Repeated reconnect cycles | Cursor advances only on durable commits across many flaps | Covered | `repeated disconnect/reconnect cycles…`, e2e chaos reconnect |
| Delayed network restore | Stay offline until link returns; then resume from commit | Covered | `reconnect after a delayed network restore…` |
| Slow first page / high latency | Do not ACK or advance before durable apply | Covered | `slow_connection_test.dart`, Rust delayed first page in pagination test |
| Slow local consumer | Bound pull / delay ACK; do not block forever without progress rules | Covered | `slow local apply…`, bridge pause tests |
| Subscribe delayed + disconnect before first page | Cursor stays empty; reconnect starts fresh | Covered | `subscribe delay plus disconnect…` |
| Multi-consumer reconnect | Each subscription resumes its own cursor | Covered | `two consumers reconnect independently…`, e2e multi-subscription resume |
| Expired replay history | Preserve cursor; surface recovery-required error | Covered | coordinator `expired cursor…`, Rust `explicit_cursor_expiry…`, live `partial_snapshot_cursor…` |
| Full delivery queue | Interrupt/recover; do not silently drop | Covered | Rust `full_delivery_buffer…`, `full_queue_expiry…` |
| Snapshot interrupted | Not success; resume from committed progress | Covered | subscription manager `stream_end_with_buffered_snapshot…`, catch-up timeout tests |
| Server restart | Client recovers and continues | Covered (e2e) | `e2e/reconnect/server_restart_test.dart` |
| Keepalive drop | Disconnect surfaces; reconnect resumes | Covered (e2e) | `e2e/keepalive/keepalive_test.dart` |
| Explicit ACK gating | Next page only after durable consumer ACK | Covered | e2e `explicit_ack_test.dart`, Rust pagination + manager ACK tests |
| Process kill / power loss | OS relaunch from SQLite | Partial | SQLite reopen tests exist; **no Android kill / WorkManager test** |
| Packet reordering across pages | Preserve order or reject | Partial | Ordered batch serialization covered; **no adversarial reorder e2e** |
| Multi-device same subscription id | Route by full live identity | Partial | Server `replay_handle_lookup…`; **no two-device e2e** |
| Very large backlog exceeding buffer | Fail closed, require recovery | Partial | Overflow/gap errors; **no measured mobile byte-budget e2e** |

## How to run

```bash
cd link/sdks/dart/sync
flutter test test/reliability/
```

CI job `Dart sync interruption regressions` runs this folder plus the related
sync/store/transport regressions.

## Adding a case

1. Add a row to the matrix above (`Covered` / `Partial` / `Missing`).
2. Put the regression in `test/reliability/` when it is about disconnect,
   reconnect, slow links, or never-miss replay.
3. Keep live-server proofs under `link/sdks/dart/link/test/e2e/reconnect/`.
4. Keep loopback socket proofs in `link-common` next to the protocol code.
