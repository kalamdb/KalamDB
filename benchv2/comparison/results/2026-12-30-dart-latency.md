# Dart realtime latency and burst follow-up

**History reached the client 43% sooner. Paced delivery p95 fell 13%. Burst throughput held steady.** The normal 16-client connect measurement regressed by 9%. A separate diagnostic that prevented history loading during connection setup improved by 8%.

These results use the actual native Dart SDK in a macOS Flutter release app. All **114 runs** delivered and cached all **182,400 live subscriber copies**, with zero misses or duplicates. All times below are milliseconds. The 16 authenticated clients used independent WebSockets.

## Paced writes

One new row every 50 ms. History starts at the same instant as connect and ends when all 20 initial rows have been validated and cached for that subscriber. After connect starts at successful authentication. Each column has its own median.

| Build | Runs | Connect p50 | History p50 | After connect p50 | Write ack p50 | Delivery p50 | Delivery p95 | Cache p95 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Previous pair | 8 | 6.293 | 14.354 | 7.992 | 3.194 | 2.635 | 3.843 | 3.849 |
| New SDK, previous server | 3 | 7.620 | 19.010 | 10.155 | 1.514 | 1.237 | 2.176 | 2.176 |
| Previous SDK, new server | 3 | 6.436 | 14.606 | 8.199 | 2.594 | 2.170 | 3.668 | 3.669 |
| New pair | 8 | 6.865 | 8.142 | 1.431 | 2.838 | 2.263 | 3.345 | 3.346 |
| New pair, HTTP/1.1 only | 3 | 6.644 | 8.341 | 1.697 | 1.409 | 1.177 | 1.681 | 1.682 |

## Bursts

Each burst starts 100 individual parameterized inserts without a delay. The cache window ends when all 16 subscribers have applied the last change. Cached/s counts subscriber copies over that short interval. Peak SQL counts simultaneous requests.

| Build | Runs | SQL connections | Peak SQL | Insert events | Delivery p95 | Cache window | Cached/s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Previous pair | 32 | 1 | 100 | 364 | 14.974 | 15.669 | 102,109 |
| New SDK, previous server | 3 | 1 | 100 | 507 | 14.983 | 16.287 | 98,238 |
| Previous SDK, new server | 3 | 1 | 100 | 416 | 15.819 | 16.808 | 95,193 |
| New pair | 32 | 1 | 100 | 432.5 | 14.342 | 15.596 | 102,592 |
| New pair, HTTP/1.1 only | 3 | 37 | 36 | 360 | 27.334 | 28.918 | 55,329 |

The new pair posted higher cached throughput in 20 of 32 matched bursts. The median moved from 102,109 to 102,592 copies/s (+0.5%). Ranges overlapped substantially, from 63,623 to 136,066 before and 70,787 to 153,861 after. This is consistent with preserved burst performance. Delivery p95 fell from 14.97 to 14.34 ms. The median number of insert events increased, so individual batches were typically smaller.

Every HTTP/2 run reused one SQL connection for all 122 SQL requests, including setup. The HTTP/1.1 fallback delivered all rows and had a lower paced p95 in three runs, but used a median of 37 SQL connections during bursts and achieved only 55,329 cached copies/s. The SDK continues to prefer HTTP/2 over TLS when available.

## Where the time went

### Initial history

The old SQL counter missed 16 extra HTTPS connections. Each subscriber requested `/v1/api/capabilities` before it could register an acknowledged query. This check lasted beyond the socket handshake. The old builds were already doing it, so it explains avoidable startup cost and sensitivity to TLS and scheduling, not the entire historical regression.

The new pair used **zero discovery connections**. Either old component brought back all 16, as expected. The median delay from the upgrade request to the first client WebSocket data fell from 7.94 to 1.95 ms. Client-observed time after connect fell from 7.99 to 1.43 ms. The query and 20-row snapshot still ran for each subscriber. The whole history was ready sooner in all eight paced pairs.

| Build | Runs | Probe connections | Accept to upgrade p50 | Upgrade to first server bytes p50 | Upgrade to first client data p50 | Client data to reply p50 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Previous pair | 8 | 16 | 1.401 | 0.997 | 7.943 | 0.863 |
| New SDK, previous server | 3 | 16 | 1.367 | 1.550 | 10.174 | 1.031 |
| Previous SDK, new server | 3 | 16 | 1.722 | 1.176 | 8.109 | 0.744 |
| New pair | 8 | 0 | 1.442 | 1.266 | 1.954 | 0.744 |
| New pair, HTTP/1.1 only | 3 | 0 | 1.436 | 1.213 | 1.783 | 0.801 |

### Connection time

An authenticated connect ends before that client's replay discovery. In the normal workload the fastest clients can already be registering and receiving snapshots while others are still connecting. The previous pair won seven of eight paced connect comparisons. The new pair took 0.57 ms longer at p50, even though it reached usable history 6.21 ms earlier.

To isolate the native connection path, a diagnostic uses the same updated Dart application on both sides, swaps the server and native library together and starts no subscriptions until all 16 clients have connected. Under those conditions the new pair reduced median connection time by 8%. The normal and diagnostic measurements differ in scheduling and the baseline Dart app. They do not isolate the cost of one Dart call. The new native pair won seven of eight isolated runs. That improvement did not carry over to the normal workload.

| Build | Runs | Connect p50 | Connect p95 | Accept to upgrade p50 | Upgrade to server bytes p50 |
| --- | ---: | ---: | ---: | ---: | ---: |
| Previous native pair | 8 | 6.258 | 7.358 | 1.821 | 1.094 |
| New native pair | 8 | 5.757 | 6.808 | 1.124 | 0.889 |

### Paced delivery

At one insert every 50 ms there was one in-flight SQL request at a time. Both builds delivered 1,600 separate insert events. No insert waited for a batching timer, and there were no concurrent writes for HTTP/2 to multiplex. Each subscriber still had to wake, decode, deliver and acknowledge its own change.

The following measurements start at the TLS proxy when a SQL request arrives. They include proxy scheduling, upstream work and the synchronous write. First and all sockets track the first data arriving from the server on one socket and then on every socket during that interval. Fanout is the client-observed gap between the first and last subscriber seeing each change. They are timing observations, not decoded event acknowledgments. The client-side row checks are independent.

| Build | Runs | SQL to first socket p50 | SQL to first socket p95 | SQL to all sockets p95 | SQL to response headers p50 | Fanout p50 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Previous pair | 8 | 1.089 | 1.472 | 2.430 | 1.775 | 0.746 |
| New SDK, previous server | 3 | 0.552 | 1.007 | 1.503 | 0.895 | 0.398 |
| Previous SDK, new server | 3 | 0.827 | 1.522 | 2.206 | 1.317 | 0.641 |
| New pair | 8 | 0.961 | 1.473 | 2.466 | 1.663 | 0.657 |
| New pair, HTTP/1.1 only | 3 | 0.531 | 0.744 | 1.147 | 0.890 | 0.430 |

The p95 time to first socket bytes barely changed, while end-to-end delivery p95 fell in seven of eight pairs. The host and proxy varied between runs. Even the unchanged previous pair gave different numbers from the earlier three-run report. These observations do not establish HTTP/2 or any one server function as the sole cause of slower paced delivery.

## How to read the comparison

The [release Flutter driver](../realtime/dart/main.dart) uses the actual native `kalam_link` SDK on macOS. One client sends parameterized SQL, seeds 20 rows and holds a warm pool. Sixteen other clients start together using an existing JWT. Each authenticates an independent WebSocket, subscribes with `liveEventsWithAck`, checks its snapshot, then validates, stores and acknowledges each delivered change. The timer for a live row starts immediately before the writer calls `query`. The cache is a Dart map per subscriber. SQLite, Drift, new sign-in and wide-area network costs are outside this workload.

Each run used a fresh loopback database with synchronous WAL and no SQL retries. After 100 individual inserts and a 250 ms drain the driver validated 1,600 live copies and 1,920 total rows. Every run checked the negotiated protocol, request count and number of WebSockets. The [TLS proxy](../realtime/dart/tls.mjs) uses the same HTTP/2 upstream in both protocol modes. The fallback listener offers HTTP/1.1 only. WebSockets always use an HTTP/1.1 upgrade and the binary Domain codec.

The previous pair is the automatic HTTP/2 build in the [previous report](2026-12-30-dart-realtime.md). The before and after runs use their respective compiled Dart apps and native libraries. The crossover runs change one side at a time. Both release servers use mimalloc. The new build disabled incremental compilation. The checkout included other work, so these are comparisons between binaries. The CSV includes the first 12 SHA-256 digits of the server, native library and compiled Flutter app.

The primary comparison alternates which build runs first across eight paired rounds. Each includes paced, burst and isolated connection runs. Three rounds also rotate the two crossover builds and the HTTP/1.1 control in paced and burst mode. Because burst rates varied widely, the comparison then added 24 balanced burst pairs. All 98 normal and 16 diagnostic runs started after compilation finished. The host was shared, with additional CPU and disk activity outside the benchmark. Earlier exploratory runs are excluded. Each table shows medians of per-run measurements. Each run uses the driver's sorted samples at indices `floor(n × 0.50)` and `floor(n × 0.95)`. Independent percentiles and overlapping proxy intervals cannot be added or subtracted to reconstruct a request trace.

### Implementation and compatibility

* The [server upgrade](../../../backend/crates/kalamdb-api/src/ws/handler.rs) advertises `KalamDB-Replay-Pages: 1`. [Native Link](../../../link/link-common/src/connection/shared/reconnect.rs) uses that signal after authentication and any socket identity check. A fresh socket checks its own upgrade. When the hint is missing, discovery and the existing verified-session rules still apply. No changes to replay cursors, authorization or WAL policy were required.
* The [binary encoder](../../../backend/crates/kalamdb-serialization/src/ws_domain.rs) writes the header and cached row bytes into one frame and fills the final length in place. It still combines only already queued, adjacent inserts for one registration and keeps the existing byte limit. No aggregation timer was added.
* The client reduces the WebSocket read window from 128 KiB to 16 KiB to limit zero-filling on each poll. The window does not cap frame size. [Dart decoding](../../../link/sdks/dart/link/lib/src/decode_rows.dart) builds the typed row directly from the decoded object. The subscription pump skips waits when there is no pause or checkpoint to commit.
* The [native package build](../../../link/sdks/dart/link/build.sh) uses speed optimization while retaining distribution stripping and LTO where applicable. The universal macOS library grew from 7.47 to 12.19 MiB. The Android arm64 library grew from about 4.6 to 6.3 MiB. These are library sizes, not installed app sizes. The web profile is unchanged. The macOS results do not establish Android or iOS latency.

In separate loopback checks using Masky's Flutter dependencies, the SDK received a 100,000-character snapshot and live value intact. A simulated network change stripped the upgrade hint on the second of three connections. Only that connection probed HTTP on the new server. Against the previous server, all three connections probed HTTP. Both sequences delivered changes 1, 2 and 3 in order. Two other feeds shared one socket and preserved update, delete and insert order.

[Run instructions](../README.md#native-dart-sdk-over-tls) · [Per-run measurements](2026-12-30-dart-latency.csv)
