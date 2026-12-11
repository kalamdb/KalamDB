# WebSocket resume / replay reliability matrix

Protocol ownership is **Rust `link-common`**. Dart stays a thin Drift/coordinator
adapter and must not FakeTransport-bypass native gaps other SDKs share.

## Layers

| Layer | Where | What it proves |
| --- | --- | --- |
| Rust shared WS protocol | `link/link-common/src/connection/shared/reliability_tests.rs` (+ sibling shared/reconnect tests) | Loopback resume cursors, unacked redelivery, multi-sub, delayed restore |
| Dart durable glue | `test/reliability/adapter_checkpoint_test.dart`, `test/sync/`, `test/store/` | Drift checkpoint ↔ subscribe `from`; apply atomicity |
| Dart bridge stream | `link/sdks/dart/link/test/subscription_stream_test.dart` | Pause/cancel/ACK wait behavior |
| Server replay log | `backend/crates/kalamdb-live` | Coverage gates, no silent latest-state fallback |
| Live server e2e | `link/sdks/dart/link/test/e2e/reconnect/` | Real process reconnect/resume |

## Case coverage

| Case | Required behavior | Status | Primary owner |
| --- | --- | --- | --- |
| Disconnect after committed page | Resume from durable cursor, never from uncommitted max | Covered | Rust `socket_pagination_waits_for_commit…`, `repeated_reconnect_cycles…` |
| Disconnect mid-apply | Commit or roll back atomically; reconnect from committed progress | Covered | Dart batch applier / coordinator apply tests |
| Lost ACK after commit | Keep rows; next subscribe uses committed cursor | Covered | Dart coordinator + batch applier |
| Duplicate / late redelivery | Idempotent apply; cursor never regresses | Covered | Dart batch applier; Rust unacked redelivery |
| Events while offline | After reconnect, request from last commit and apply the gap | Covered | Rust `delayed_reconnect_replays_gap…` |
| Repeated reconnect cycles | Cursor advances only on durable commits across many flaps | Covered | Rust `repeated_reconnect_cycles…` |
| Delayed network restore | Stay offline until link returns; then resume from commit | Covered | Rust `delayed_reconnect_replays_gap…` |
| Slow first page / high latency | Do not ACK or advance before durable apply | Covered | Rust delayed first page in pagination + `disconnect_before_first_delivery…` |
| Slow local consumer | Bound pull / delay ACK; do not block forever without progress rules | Covered | Dart bridge pause tests; Rust pagination waits for commit |
| Subscribe delayed + disconnect before first page | Cursor stays empty; reconnect starts fresh | Covered | Rust `disconnect_before_first_delivery…` |
| Multi-consumer reconnect | Each subscription resumes its own cursor | Covered | Rust `independent_subscriptions_reconnect…` |
| Expired replay history | Preserve cursor; surface recovery-required error | Covered | Dart coordinator expired cursor; Rust `explicit_cursor_expiry…` |
| Full delivery queue | Interrupt/recover; do not silently drop | Covered | Rust `full_delivery_buffer…`, `full_queue_expiry…` |
| Snapshot interrupted | Not success; resume from committed progress | Covered | subscription manager + catch-up timeout tests |
| Server restart | Client recovers and continues | Covered (e2e) | `e2e/reconnect/server_restart_test.dart` |
| Keepalive drop | Disconnect surfaces; reconnect resumes | Covered (e2e) | `e2e/keepalive/keepalive_test.dart` |
| Explicit ACK gating | Next page only after durable consumer ACK | Covered | Rust pagination + manager ACK tests |
| Dart checkpoint wiring | Store checkpoint becomes transport `from` | Covered | `adapter_checkpoint_test.dart` |
| Process kill / power loss | OS relaunch from SQLite | Partial | SQLite reopen tests; **no Android kill / WorkManager test** |
| Packet reordering across pages | Preserve order or reject | Partial | Ordered batch serialization; **no adversarial reorder e2e** |
| Multi-device same subscription id | Route by full live identity | Partial | Server replay handle lookup; **no two-device e2e** |
| Very large backlog exceeding buffer | Fail closed, require recovery | Partial | Overflow/gap errors; **no measured mobile byte-budget e2e** |

## How to run

```bash
# Shared protocol (required for SDK changes)
cd link && cargo nextest run -p link-common --features tokio-runtime -- reliability

# Dart adapter glue only
cd link/sdks/dart/sync && flutter test test/reliability/
```

CI job `Sync reliability` runs both the Rust reliability filter and the Dart
adapter/store regressions.

## Adding a case

1. Prefer a loopback fixture under `link-common` `reliability_tests.rs` when the
   behavior is wire/protocol/resume.
2. Add Dart coverage only for Drift/coordinator adapter contracts.
3. Keep live-server proofs under `link/sdks/dart/link/test/e2e/reconnect/`.
4. Update this matrix (`Covered` / `Partial` / `Missing`).
