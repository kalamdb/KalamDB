# Backend comparison benchmarks

This suite compares local deployments on the same machine. It has two workloads: single-row API operations and realtime delivery. The results describe the tested versions, configurations, and client paths.

## Single-row API operations

Every system receives the same logical messages (`id`, `owner`, `room`, `data`) at up to 16 concurrent operations. Drivers use each system's native record identifier. Each write inserts one message.

| Phase | Operations | What is reported |
|---|---:|---|
| Throughput inserts | 100,000 | Wall time |
| Timed inserts | 10,000 | Wall time and per-operation p50, p75, p90, p95 |
| First-pass point reads | 10,000 | One read per timed-insert ID, wall time and latency percentiles |
| Repeated-key point reads | 990,000 | Repeated reads of the same 10,000 IDs, wall time and latency percentiles |
| Throughput verification | 100,000 | Read back every throughput insert after the timed reads |

Timers include full response consumption, decoding, and validation. Each driver checks the operation's application-level result and every returned row's key, owner, room, and data. When a create returns an acknowledgment or an assigned ID, the readback verifies the stored row. Every worker error fails the workload. Use only logs that end the workload with `verified=true`.

The first pass uses previously unread IDs from the timed inserts. Fresh writes can still be in memory, and each server keeps its normal caches. The repeated-key pass lets features such as Convex's default query-result cache contribute. Treat these as separate measurements and label each explicitly.

| Track | Operation path | Durability before successful write acknowledgment |
|---|---|---|
| KalamDB SQL | Parameterized HTTP SQL | RocksDB synchronous WAL |
| KalamDB Functions | HTTP functions with JSON by default | Same KalamDB configuration |
| TrailBase v0.38.0 | HTTP Record API | SQLite WAL with `synchronous=FULL` in the pinned source build |
| PocketBase v0.40.6 | HTTP Collection API | SQLite WAL with `synchronous=FULL` in the pinned source build |
| SurrealDB v4.0.2 | HTTP record API, `POST` and `GET /key/message/{id}` | RocksDB `sync=every` |
| SpacetimeDB v2.19.0 | Rust SDK, one request per persistent WebSocket, insert reducer and primary-key read procedure | On-disk commit log with confirmed reads explicitly enabled |
| Convex precompiled-2026-12-27-afddf6d source | HTTP mutation and `db.get` query, default query-result caching | SQLite rollback journal with `synchronous=EXTRA` in the pinned source build |

The durability target is a local disk sync before a successful write response. The engines can group syncs internally. KalamDB uses its hot RocksDB path with an explicit 32 MiB block cache, `memory_mode = "compact"`, and Parquet flushing disabled. SpacetimeDB's table uses the version's default in-memory residency policy with disk-backed durability.

The fixture performs no room-membership checks. TrailBase and PocketBase use signed-in users and retain their native owner and room relation fields. KalamDB and SurrealDB reuse a privileged bearer token. Convex uses public functions and SpacetimeDB uses anonymous SDK identities. Transport, serialization, schema validation, and auth overhead remain part of the end-to-end measurements.

## Realtime delivery

[Dart latency follow-up](results/2026-12-30-dart-latency.md) · [Dart SDK over TLS](results/2026-12-30-dart-realtime.md) · [Release builds and optimization results](results/2026-12-30-realtime-release.md) · [Release measurements](results/2026-12-30-realtime-release.csv) · [Earlier mixed-profile run](results/2026-12-30-realtime.md)

Each server starts with a fresh fixture. The client seeds one room with 20 messages, opens 16 independent subscriptions, and verifies each subscriber's complete initial history. A separate writer then sends 100 more messages, spaced 50 ms apart. Each message must reach every subscriber with the expected contents and key.

The `realtime-v2` report shows p50 and p95 in milliseconds. Server startup, writer setup, shared login/token acquisition and seeding finish before subscriptions start. Timers use the client process's monotonic clock.

| Metric | Start | End |
|---|---|---|
| Connect | Start opening one subscriber | WebSocket open, SSE response headers, or SpacetimeDB SDK connection handshake |
| History ready | Same subscriber start | Complete initial history available locally, including any per-socket authentication, registration and history fetch |
| Write ack | Writer invokes an insert | Client receives and checks its acknowledgment |
| Delivered | Same insert invocation | Subscriber receives a normalized live row or the first snapshot containing it |
| Cached | Same insert invocation | Row stored in that subscriber's in-memory map, or confirmed by primary-key lookup in SpacetimeDB's SDK cache |
| After connect | Subscriber connection opens | That subscriber's history is ready |
| Write start span | First live write invocation | Last live write invocation |
| First delivery | First live write invocation | First observed live row on any subscriber |
| Fanout span | First subscriber to observe a given row | Last subscriber to observe that row |

Use history ready to compare when subscriptions become usable. Transport open alone can precede authorization and registration. The cache measurement includes delivery. It describes client-visible state, without measuring server cache hits or persistent offline storage. Each subscriber retains the key and full logical message. The runner checks every final cached row against the fixture. A Convex replacement snapshot can contain earlier rows or several new rows. Only the first appearance of each new row counts as a delivery.

By default 100 inserts produce **1,600 expected live deliveries** and **1,920 final cached rows** across 16 subscribers, including 320 history rows. The runner reports missing and duplicate events and fails verification on either. It allows 15 seconds after the last write for delivery and checks for duplicates for another 250 ms. Delivery can precede the writer's acknowledgment.

The timing breakdown includes transport, client scheduling, decoding and validation. Fanout span can include time spent dispatching multiple callbacks on the same client event loop. The raw KalamDB results also measure socket open to `auth_success`, then to `subscription_ack`, then to the complete initial batch. The server prepares the history before acknowledging the subscription. `change_frames` counts actual live JSON frames across subscribers. Each frame can contain several rows, and every row must still pass validation.

The second table times the first live send through the last unique delivery or cache observation, excluding the drain window. Rates divide the corresponding live count by that elapsed time. They count subscriber copies per second. The default paced workload includes the send intervals. Set `REALTIME_INTERVAL_MS=0` to issue all inserts without waiting for acknowledgments and measure a burst. These are observed end-to-end rates for a finite workload.

| System | Native subscription path and how initial history is loaded |
|---|---|
| KalamDB | SQL WebSocket subscription with native initial batches and insert notifications. Each HTTP SQL request inserts one message. The default writer uses HTTP/1.1. Set `KALAMDB_HTTP2=1` for a persistent multiplexed HTTP/2 session. |
| TrailBase | Record API SSE subscription and a Record API list after registration. The writer uses the Record API. |
| PocketBase | Realtime SSE collection subscription and a Collection API list after registration. The writer uses the Collection API. |
| SurrealDB | WebSocket `LIVE SELECT`, followed by a history query on that WebSocket before writes start. The writer uses the HTTP record API. |
| SpacetimeDB | Rust SDK subscription and local cache, with inserts observed through SDK callbacks. The writer calls the reducer on a separate SDK connection. |
| Convex | Official Convex client, indexed reactive room query over WebSocket, and a separate WebSocket mutation client. |
| Supabase | Self-hosted [Realtime Postgres Changes](https://supabase.com/docs/guides/realtime/protocol) over WebSocket. The client waits for the change feed to become active before reading history via PostgREST. Inserts use PostgREST. |

KalamDB SQL and Functions share one subscription path. Supabase is an additional realtime-only track. This workload covers initial history and live inserts in one room. It excludes updates, deletes, reconnect and replay.

### Native Dart SDK over TLS

Run this separate track on macOS with Flutter, Xcode, OpenSSL 3 or later, Node.js 22.15 or later and a matching release server. It uses the packaged macOS Rust library and a Flutter release executable. The driver opens 16 independent authenticated WebSockets, subscribes with `liveEventsWithAck` and inserts 100 parameterized rows through a separate `KalamClient` after seeding 20 rows. It checks every row, acknowledges each delivery after applying it to an in-memory map and checks for late duplicates for 250 ms. Connect includes SDK initialization for the individual client and socket authentication. History includes connect. The reported cache time excludes any Drift or SQLite transaction.

From `benchv2/comparison` build the host once, then run fresh fixtures.

```bash
work="$(mktemp -d)"
export DART_BENCH_BIN="$(bash scripts/build-realtime-dart.sh "$work/host")"
bash scripts/run-realtime-dart.sh
REALTIME_INTERVAL_MS=0 bash scripts/run-realtime-dart.sh
DART_BENCH_TLS=http1 REALTIME_INTERVAL_MS=0 bash scripts/run-realtime-dart.sh
```

The runner creates an ephemeral TLS certificate for loopback and trusts it only in the benchmark process. It signs a fresh copy of the sandboxed host with the selected native library. The Node TLS proxy counts connections and multiplexed SQL streams and forwards both HTTP versions to the same HTTP/2 upstream. The WebSocket uses an HTTP/1.1 upgrade and the native binary protocol. This track includes TLS, SDK decoding, cross-language calls and acknowledgments. Compare runs within this track separately from the direct Node JSON client.

Set `KALAMDB_SERVER_BIN` to a saved server and `DART_BENCH_LIB` to a directory containing a compatible `libkalam_link_dart.dylib` to compare revisions. Use `BENCH_EXPECT_HTTP=1.1` for a legacy HTTP/1.1 SDK on the dual-protocol fixture. The default checks that the SDK negotiated HTTP/2 and reused one SQL connection. The `http1` fixture requires successful fallback. Logs follow the `realtime-v2` format and include fingerprints for the server, native library and compiled Dart application.

Use `BENCH_EXPECT_PROBES=0` with a matching client and server to assert that the WebSocket upgrade advertises replay support. With an older server that lacks the header, use `BENCH_EXPECT_PROBES=16`. The proxy counts discovery requests and connections separately from SQL. When Dart code changes, rebuild the release host for each revision as well as the native library.

The proxy measures TCP accept to upgrade request, upgrade to the first server bytes, upgrade to the first client data, and first client data to the next reply. These intervals overlap. At 50 ms spacing it also measures SQL arrival to the first server bytes on one and then all subscriber sockets. Those samples require a complete set of non-overlapping writes. Only the Dart client decodes events and verifies row delivery. Compare repeated, interleaved runs on the same host with compilation stopped.

For a connection-only comparison, set `BENCH_CONNECT_BARRIER=1`. This waits for all 16 authenticated connections before starting any subscriptions. The full workload is still verified. History includes the artificial wait, so use the default workload to compare history and delivery.

## Running the suite

Use an isolated local machine. The runners bind to loopback and reset their benchmark data directories. Keep the benchmark ports free (2900, 4000, 8090, 8000, 3000, 3210). Use the same host and versions for every track.

- The SQLite source build helper pins the upstream commits, applies the durability changes, and writes binary and source stamps under `bin/`. It needs Git, Python 3, and each upstream build toolchain. TrailBase uses Rust 1.98.1, Node 22, pnpm 12, Protobuf and a C/C++ toolchain. PocketBase uses Go 1.27.2. Convex uses its pinned nightly Rust toolchain, WebAssembly target, Node 24.22.3, npm 11.11.0, and Just. [TrailBase release build](https://github.com/trailbaseio/trailbase/blob/v0.38.0/.github/workflows/release.yml) · [PocketBase Go module](https://github.com/pocketbase/pocketbase/blob/v0.40.6/go.mod) · [Convex build instructions](https://github.com/convex/convex-backend/blob/afddf6dcacc4417949e89b9611e6e92bc6ee3f07/BUILD.md)
- The seven-system runner uses Node.js 22.15 or newer for all systems except SpacetimeDB. SpacetimeDB uses the pinned Rust SDK in the release profile for realtime and generates bindings during setup. Install the Rust WebAssembly target required by the SpacetimeDB CLI. For KalamDB, use a release build from this checkout or set `KALAMDB_SERVER_BIN` to a compatible build.
- Supabase requires Docker Compose v2 or later. The runner creates a disposable project with pinned Supabase PostgreSQL, Realtime and PostgREST images, temporary credentials, and random loopback API ports. It removes the project and volumes on exit. It uses the anonymous role, no gateway, and no row-level policies. Include the container and WAL polling overhead when interpreting results.
- `KALAMDB_FUNCTION_CODEC=kalam-packed` exercises the native binary codec. `KALAMDB_HTTP2=1` exercises HTTP/2 for KalamDB. Record either override with the results.

```bash
cd benchv2/comparison
bash scripts/build-durable-sqlite.sh
bash scripts/download-binaries.sh

bash scripts/run-all.sh
bash scripts/run-realtime.sh          # Six native tracks
bash scripts/run-realtime.sh --all    # Include the local Supabase stack
```

Run selected systems with the same workload settings.

```bash
COMPARISON_ORDER="surrealdb convex spacetimedb kalamdb" bash scripts/run-all.sh
REALTIME_SUBSCRIBERS=64 bash scripts/run-realtime.sh convex spacetimedb surrealdb
REALTIME_INTERVAL_MS=0 bash scripts/run-realtime.sh --all
KALAMDB_HTTP2=1 REALTIME_INTERVAL_MS=0 bash scripts/run-realtime.sh kalamdb
bash scripts/run-realtime.sh kalamdb supabase
```

Realtime also accepts `REALTIME_HISTORY`, `REALTIME_MESSAGES`, and `REALTIME_INTERVAL_MS`. History may be empty. Send at least one live message, with at most 500 history and live messages combined. Use 1–128 subscribers and an interval of 0–60,000 ms. Keep the same settings across systems. `COMPARISON_ORDER` controls the operation runner's order. The realtime wrapper runs systems in argument order.

Operation logs are written as `results/verified-*.txt`. The realtime wrapper prints comparison tables and saves `results/realtime-summary-<batch>.txt` next to the individual `results/realtime-<system>-<batch>-<index>.txt` logs. It continues past a failed system and exits unsuccessfully if any system failed. Only verified runs appear in the tables. To compare saved client logs, pass them to `node realtime/compare.mjs` as arguments. It rejects mismatched settings or incomplete runs. Repeat on the same host with rotated order and share the raw successful logs alongside any published summary. Startup probes finish before database-specific fixture initialization and are useful for local diagnostics. Report their definitions when citing them.

## Historical results

Dated reports under `results/` record earlier harnesses. Those runs used different durability and validation settings. This methodology requires fresh measurements. The [PostgreSQL comparison](../kalam-vs-pg) is a separate workload.

The original operation workload was adapted from [TrailBase's benchmark harness](https://github.com/trailbaseio/trailbase-benchmark).
