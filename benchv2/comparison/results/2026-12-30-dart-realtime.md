# Flutter release benchmark with the native KalamDB Dart SDK

**The updated client and server cached 79,539 live subscriber copies per second in bursts, up from 29,372 (2.71×).** Paced delivery p95 rose from 2.110 to 3.427 ms. Each of the 24 runs delivered and cached all 1,600 expected live copies with no misses or duplicates. That gives 38,400 verified live deliveries across the comparison.

## Burst results

| Native SDK and server | SQL transport | SQL connections | Peak concurrent writes | Insert events | Delivery p95 (ms) | Cache window (ms) | Cached/s |
|---|---|---:|---:|---:|---:|---:|---:|
| Original SDK and server | HTTP/1.1 | 37 | 35 | 1,600 | 52.645 | 54.473 | 29,372 |
| Updated SDK, original server | HTTP/2 | 1 | 100 | 1,600 | 39.528 | 40.999 | 39,025 |
| Both updated, forced fallback | HTTP/1.1 | 39 | 38 | 581 | 31.561 | 32.680 | 48,960 |
| Both updated, automatic negotiation | HTTP/2 | 1 | 100 | 514 | 18.209 | 20.116 | 79,539 |

The updated writer used one negotiated TLS connection for all 122 SQL requests in every HTTP/2 run. With the two updated binaries held constant, multiplexing increased median burst throughput by 62% over the HTTP/1.1 control. The 16 subscribers remained on independent WebSockets.

The updated server reduced the median count of binary insert events observed by the SDK by 68% on HTTP/2. The clients still checked and applied every row. A burst finished earlier, although the first delivery took 3.792 ms compared with 2.151 ms in the original build. Per-row median time between first and last subscriber observation rose from 2.328 to 5.642 ms. The three updated HTTP/2 burst runs ranged from 72,602 to 102,538 cached copies/s.

## Paced results

One message every 50 ms. All latency values are in milliseconds.

| Native SDK and server | SQL transport | Connect p50 | History p50 | Write ack p50 | Delivery p50 | Delivery p95 | Cache p95 |
|---|---|---:|---:|---:|---:|---:|---:|
| Original SDK and server | HTTP/1.1 | 5.900 | 13.161 | 1.604 | 1.388 | 2.110 | 2.110 |
| Updated SDK, original server | HTTP/2 | 6.680 | 15.089 | 1.652 | 1.396 | 2.651 | 2.651 |
| Both updated, forced fallback | HTTP/1.1 | 6.183 | 14.825 | 1.727 | 1.431 | 2.608 | 2.609 |
| Both updated, automatic negotiation | HTTP/2 | 6.878 | 17.697 | 1.941 | 1.678 | 3.427 | 3.428 |

All paced runs reused one SQL connection, peaked at one in-flight request and saw 1,600 individual insert events. There was no concurrent SQL or queued insert work to combine. The updated builds showed slower connection, history and delivery times in these runs. Switching only the edge protocol on the updated pair gave a lower p95 with HTTP/1.1. The runs include proxy and client scheduling, and the small sample cannot attribute the difference to a single server function.

## Method

Each run started a fresh KalamDB fixture with synchronous WAL on the same Apple M5 Pro host. The release Flutter executable loaded the macOS native library from the local `kalam_link` package. It used a single SQL writer, seeded 20 rows, opened 16 authenticated clients, and waited for all their initial snapshots. It then issued 100 individually acknowledged, parameterized inserts. There were no write retries. Every subscriber checked every key and payload, stored the row in its own map and acknowledged the delivery. After 250 ms for late duplicates the driver checked all 1,920 cached rows. This measures client-visible in-memory state. It excludes SQLite and Drift persistence.

The [driver](../realtime/dart/main.dart) calls `KalamClient.connect`, `query` and `liveEventsWithAck`. Both versions use the native Domain protocol over a WebSocket upgraded with HTTP/1.1. The new server combines only consecutive single-row inserts already queued for the same subscription registration. It adds no timer, observes a 64 KiB batching ceiling and keeps updates, deletes, replay and other subscriptions separate.

A loopback [TLS proxy](../realtime/dart/tls.mjs) records the HTTP version, distinct SQL connections and peak in-flight SQL requests. Both frontends forward to the same HTTP/2 upstream. The HTTP/1.1 control advertises only HTTP/1.1. The other fixtures accept HTTP/2 and HTTP/1.1. Only the temporary benchmark process trusts the generated certificate authority. The 122 SQL requests include two schema statements, 20 seeds and 100 measured writes.

All times are milliseconds. Each cell is the median of three run-level measurements. Connect includes authenticating the WebSocket with an existing token. History starts at the same instant and ends when the snapshot is usable. Write acknowledgment, delivery and cache times start at the individual insert invocation. The burst window starts at the first invocation and ends when the last copy reaches its subscriber cache. Rates count subscriber copies and describe a short batch. The server and SDK were built from a working checkout with concurrent changes. These are end-to-end build comparisons. The fallback control holds both updated binaries constant.

The first 18 runs rotated baseline and updated paced runs and all four burst configurations. Six further paced controls alternated the updated SDK against the original server and the updated server with HTTP/1.1. The host was shared and the OS file cache was uncontrolled. The earlier [Node JSON results](2026-12-30-realtime-release.md) used different transports, callback costs and acknowledgment behavior. Use the Dart baseline for comparisons here.

See [how to reproduce](../README.md#native-dart-sdk-over-tls) and the [per-run CSV](2026-12-30-dart-realtime.csv) for build fingerprints, negotiated protocols and all latency measurements.
