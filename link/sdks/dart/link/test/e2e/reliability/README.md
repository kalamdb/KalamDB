# Live-server reliability e2e

These scenarios need a running KalamDB.

Shared WebSocket resume/replay protocol regressions live in Rust:
`link/link-common/src/connection/shared/reliability_tests.rs`.

Dart adapter glue (Drift checkpoint ↔ subscribe `from`) lives in
`link/sdks/dart/sync/test/reliability/` — not a FakeTransport stand-in for the
native protocol.

## Existing live reconnect coverage

| File | Focus |
| --- | --- |
| `../reconnect/reconnect_test.dart` | Connect/disconnect cycles, multi-sub resume, chaos flaps |
| `../reconnect/resume_test.dart` | Checkpoint resume, double disconnect |
| `../reconnect/explicit_ack_test.dart` | Explicit ACK before resume advance |
| `../reconnect/app_lifecycle_test.dart` | Pause/resume cleanup |
| `../keepalive/keepalive_test.dart` | Idle ping / pong timeout disconnect |
| `../reconnect/server_restart_test.dart` | Recover after server restart |

See `link/sdks/dart/sync/test/reliability/MATRIX.md` for the full cross-layer
matrix and remaining gaps (process kill, multi-device, huge backlog).
