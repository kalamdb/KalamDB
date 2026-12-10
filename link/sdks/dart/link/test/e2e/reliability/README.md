# Live-server reliability e2e

These scenarios need a running KalamDB. The durable FakeTransport suite lives in
`link/sdks/dart/sync/test/reliability/` and is the place for protocol regressions
that do not need a live process.

## Existing live reconnect coverage

| File | Focus |
| --- | --- |
| `../reconnect/reconnect_test.dart` | Connect/disconnect cycles, multi-sub resume, chaos flaps |
| `../reconnect/resume_test.dart` | Checkpoint resume, double disconnect |
| `../reconnect/explicit_ack_test.dart` | Explicit ACK before resume advance |
| `../reconnect/app_lifecycle_test.dart` | Pause/resume cleanup |
| `../reconnect/server_restart_test.dart` | Recover after server restart |
| `../keepalive/keepalive_test.dart` | Idle ping / pong timeout disconnect |

See `link/sdks/dart/sync/test/reliability/MATRIX.md` for the full cross-layer
matrix and remaining gaps (process kill, multi-device, huge backlog).
