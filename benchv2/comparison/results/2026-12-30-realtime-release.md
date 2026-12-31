# Live subscriptions with release builds, 2026-12-30

The [first comparison](2026-12-30-realtime.md) used the development profile for SpacetimeDB’s Rust client. The runner now builds and invokes the release client. This comparison used an optimized SpacetimeDB module and two local release builds of KalamDB 0.9.3. The original 25.151 ms history result came from the installed KalamDB 0.9.2 server.

We verified **86,400 live deliveries in 54 runs** including the KalamDB controls. All 16 subscribers received and cached all 100 inserts in every run. There were no missing or duplicate messages. The tables show medians of three runs per configuration. All time columns are in milliseconds.

## Findings

- **First subscription.** PocketBase and TrailBase both connected and loaded history faster than the modified KalamDB build in the rotated rounds. KalamDB spent most of its time between sending the subscription and receiving its acknowledgment. That step includes preparing the snapshot. After acknowledgment the median time to finish the initial batch was just 0.035 ms.
- **Paced inserts.** KalamDB delivered a typical row in 0.875 ms. TrailBase was close at 0.884 ms and faster at p95 by 0.221 ms. PocketBase was slower than KalamDB at both percentiles. Connect measures different transport milestones for SSE and WebSockets.
- **Bursts.** SpacetimeDB’s persistent Rust SDK cached 169,202 subscriber copies/s. KalamDB’s default Node fetch writer reached 69,371. Reusing one HTTP/2 session for the SQL writer raised KalamDB to 192,107 with the same WebSocket subscribers. Both systems still performed 100 separate writes. The rate includes dispatching writes, database work, delivery and client processing.

## Paced delivery

| System | Connect p50 | Connect p95 | History p50 | History p95 | Ack p50 | Delivery p50 | Delivery p95 | Cache p95 |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| KalamDB | 6.405 | 7.067 | 57.483 | 59.703 | 1.088 | 0.875 | 1.395 | 1.395 |
| PocketBase | 4.960 | 6.505 | 14.352 | 15.600 | 1.636 | 1.335 | 3.277 | 3.278 |
| TrailBase | 5.737 | 7.548 | 10.347 | 11.899 | 1.148 | 0.884 | 1.174 | 1.174 |
| SpacetimeDB | 12.893 | 16.905 | 19.771 | 19.894 | 4.008 | 3.988 | 6.559 | 6.562 |
| SurrealDB | 6.355 | 8.494 | 61.097 | 148.716 | 5.575 | 5.552 | 7.806 | 7.806 |
| Convex | 3.890 | 4.428 | 10.588 | 12.055 | 2.688 | 5.719 | 7.731 | 7.738 |
| Supabase | 7.570 | 8.877 | 2,377.472 | 2,918.900 | 2.663 | 268.158 | 490.665 | 490.668 |

## Burst delivery

| System | Issue span | First delivery | Fanout span p50 | Delivery p95 | Cache window | Delivered/s | Cached/s |
|---|---:|---:|---:|---:|---:|---:|---:|
| KalamDB | 3.871 | 12.811 | 3.658 | 15.813 | 23.064 | 69,372 | 69,371 |
| PocketBase | 3.008 | 9.694 | 3.367 | 62.990 | 65.497 | 24,429 | 24,429 |
| TrailBase | 4.772 | 8.307 | 5.563 | 31.705 | 36.447 | 43,900 | 43,900 |
| SpacetimeDB | 0.165 | 7.743 | 1.122 | 9.248 | 9.456 | 169,203 | 169,202 |
| SurrealDB | 4.727 | 15.461 | 5.120 | 26.366 | 27.772 | 57,611 | 57,611 |
| Convex | 1.882 | 5.200 | 2.111 | 227.746 | 237.268 | 6,744 | 6,743 |
| Supabase | 4.619 | 199.643 | 3.898 | 205.558 | 207.917 | 7,695 | 7,695 |
| KalamDB HTTP/2 | 1.577 | 2.979 | 4.290 | 7.000 | 8.329 | 192,109 | 192,107 |

## KalamDB before and after

| Paced | Connect p50 | Auth after open p50 | Subscribe to ack p50 | Ack to history p50 | History ready p50 | Delivery p95 |
|---|---:|---:|---:|---:|---:|---:|
| Before | 3.890 | 0.016 | 2.569 | 0.031 | 6.472 | 0.867 |
| After | 6.405 | 0.029 | 50.197 | 0.035 | 57.483 | 1.395 |

| Burst | Issue span | First delivery | Fanout span p50 | Frames | Cache window | Cached/s | Min cached/s | Max cached/s |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| Before HTTP/1.1 | 3.301 | 10.519 | 5.921 | 1,600 | 19.938 | 80,248 | 64,042 | 84,169 |
| After HTTP/1.1 | 3.871 | 12.811 | 3.658 | 709 | 23.064 | 69,371 | 55,954 | 86,194 |
| Before HTTP/2 | 1.750 | 2.943 | 4.698 | 1,600 | 9.260 | 172,786 | 111,350 | 204,405 |
| After HTTP/2 | 1.577 | 2.979 | 4.290 | 639 | 8.329 | 192,107 | 140,876 | 196,400 |

### Where the time went

The two builds shared the same checkout apart from the subscription changes. On the original path the server ran an authorized `MAX(_version)` query to establish the snapshot boundary, then ran a second query to read the page. For short USER and SHARED histories the server now reads newest rows first, derives the boundary from the newest visible row and returns the page in chronological order. If the bounded read cannot establish that the history fits, pagination still reads the ascending page through that boundary. The probe can materialize up to 128 recent rows for a paginated history. Larger histories could cost more than the old aggregate, and the boundary checks below establish correctness rather than speed at that size.

The fresh-process paced history medians **regressed from 6.472 to 57.483 ms**. Individual before runs measured 80.603, 6.154 and 6.472 ms. After runs measured 44.496, 71.463 and 57.483 ms. The baseline generally ran alongside other baseline commands while the modified build was interleaved with other databases. The host was shared, and executable and filesystem caches were uncontrolled. The phase measurements isolate the delay to initial registration, but do not identify the exact source of first-use stalls.

For a [separate reconnect check](2026-12-30-realtime-reconnects.csv), each of six fresh servers handled ten successive groups of 16 new subscribers reading the same 20 rows. We closed each group and waited 50 ms before opening the next group. These were fresh snapshots with no resume token. Excluding the first group per process leaves 27 groups per build. The median registration time fell from **1.273 to 0.989 ms** and history ready fell from **3.791 to 3.115 ms**. Connection time also changed, from 2.453 to 2.051 ms. Only the registration change directly measures the stage containing the query optimization.

The default Node fetch client used **102 distinct HTTP/1.1 sockets for 122 SQL requests** in all six diagnostics, counted using the Undici `sendHeaders` event. The requests included two schema statements, 20 seeds and 100 live inserts. The SpacetimeDB writer used an established WebSocket. This difference helps explain why SpacetimeDB could issue the burst so quickly. Multiplexing the same SQL requests over a persistent HTTP/2 session reduced the modified build’s first delivery from 12.811 to 2.979 ms. Even the baseline reached 172,786 copies/s with HTTP/2.

The server also merges consecutive queued single-row JSON inserts for the same subscription into an existing multi-row change frame, without a timer. The default writer’s median frame count fell from 1,600 to 709. Median fanout time fell from 5.921 to 3.658 ms. The default end-to-end rate **fell** from 80,248 to 69,371 in the rotated sample. HTTP/2 improved from 172,786 to 192,107, with overlapping ranges. The writer change accounts for most of the burst gain. Neither a consistent server-only speedup nor a sustained advantage over SpacetimeDB has been established.

### Rechecking the installed version

The [installed-version diagnostic](2026-12-30-realtime-installed.csv) alternated 0.9.2 and the modified 0.9.3 build three times with fresh fixtures, the default HTTP writer and no pre-read. The 0.9.2 runs reproduced a slow initial load similar to the earlier 25.151 ms. The measured phases below are per-run medians. On the first 0.9.2 run, the interval from subscription request to acknowledgment alone took 22.829 ms. That interval includes authorization, query preparation, reading the data and client scheduling. The earlier run did not record each phase.

| Build and round | Connect | Open to auth | Subscribe to ack | Ack to history | History ready |
|---|---:|---:|---:|---:|---:|
| Installed 0.9.2, 1 | 4.258 | 0.023 | 22.829 | 0.025 | 27.113 |
| Modified 0.9.3, 1 | 3.672 | 0.018 | 1.815 | 0.029 | 5.562 |
| Installed 0.9.2, 2 | 3.493 | 0.019 | 2.591 | 0.029 | 6.100 |
| Modified 0.9.3, 2 | 3.796 | 0.019 | 1.718 | 0.039 | 5.720 |
| Installed 0.9.2, 3 | 3.579 | 0.022 | 2.449 | 0.034 | 6.132 |
| Modified 0.9.3, 3 | 3.545 | 0.015 | 1.211 | 0.030 | 5.100 |

### Paired release builds

A separate [20-run diagnostic](2026-12-30-realtime-pairs.csv) used five pairs per writer, reversing build order every other round. Immediately before each fresh start we read the executable into the OS file cache with `cat "$KALAMDB_SERVER_BIN" >/dev/null`. We did not run an extra query or subscription. This change and running only KalamDB reduced startup variation. The host did not provide usable page fault counts, so these results cannot establish how much of the delay was file I/O. They remain separate from the seven-system comparison.

| Build and writer | Connect p50 | Subscribe to ack p50 | History ready p50 | Frames | First delivery | Cache window | Cached/s |
|---|---:|---:|---:|---:|---:|---:|---:|
| Before HTTP/1.1 | 3.743 | 2.554 | 6.211 | 1,600 | 10.386 | 19.089 | 83,816 |
| After HTTP/1.1 | 3.930 | 1.828 | 6.039 | 739 | 11.220 | 18.152 | 88,145 |
| Before HTTP/2 | 4.405 | 2.508 | 7.064 | 1,600 | 2.903 | 9.870 | 162,108 |
| After HTTP/2 | 4.122 | 2.388 | 6.437 | 572 | 2.432 | 7.289 | 219,510 |

HTTP/2 throughput improved in all five pairs. HTTP/1.1 improved in three of five pairs. A first connection remains sensitive to process and host state. Neither the paired nor reconnect diagnostic replaces the fresh, rotated comparison.

## What was measured

The host was an Apple M5 Pro with 24 GiB of RAM running arm64 macOS 27.3.1. Each fixture started fresh on loopback. One writer seeded 20 messages in a room before 16 independent subscriber connections started. After all histories were ready, the writer issued 100 individually acknowledged inserts, either 50 ms apart or with no deliberate delay. No writes were combined at the database API. The verification window included a further 250 ms for duplicate notifications.

Latency cells are milliseconds. Each cell is the median of the three per-run measurements at that setting, with the order of systems rotated. Percentiles are taken within each run before computing the median. Differences between columns of percentiles do not measure a processing stage. The detailed columns in the [CSV](2026-12-30-realtime-release.csv) time those stages directly.

- **Connect** measures the subscriber's WebSocket open, SSE headers or SpacetimeDB SDK handshake. These events differ across protocols. **History** measures from the same start to having the initial rows locally. Shared login and server startup are excluded.
- **Ack** starts at each write invocation. **Delivery** and **Cache** start at that same invocation and end at client observation and local cache availability respectively. Delivery can precede the writer's acknowledgment. The benchmark re-reads every cached row for verification.
- **Issue span** measures the first through last write invocation. **First delivery** measures the first write invocation to the first received row. **Fanout span** measures the time from the first to the last subscriber observing the same row, including network and client scheduling. It also captures the cost of the Node client dispatching callbacks on one event loop.
- **Cache window** measures from the first write invocation until the final copy is cached. Rates count subscriber copies per second over the observed batch. With 100 messages and 16 subscribers there are 1,600 copies. These rates describe a short burst and cannot establish sustained throughput.

## Builds and controls

Both KalamDB servers reported version 0.9.3 at commit `1aea9bb1d`. The baseline included the pre-existing local checkout changes. Both were built using `cargo build --locked --release -p kalamdb-server --features mimalloc`. The same storage configuration, synchronous WAL, auth, SQL, one write per message and subscription projections were used. The default HTTP/1.1 path uses Node fetch. The separate HTTP/2 path uses one Node HTTP/2 session opened during setup, with an independent stream per SQL request. The HTTP/2 comparison includes the client implementation change.

The SpacetimeDB 2.19.0 driver and module used optimized builds, confirmed reads, and persistent SDK WebSockets. TrailBase 0.38.0, PocketBase 0.40.6, SurrealDB 4.0.2, and Convex backend `afddf6d` with SDK 1.52.0 used the [comparison fixtures](../README.md#realtime-delivery). The JavaScript clients used Node 26.14.0. Supabase Realtime 2.190.20, Supabase PostgreSQL 17.6.1.136 and PostgREST 14.18 ran in Docker. The other servers ran directly on macOS. These client paths, transports and deployment differences are part of the measurements.

| Local binary | SHA-256 |
|---|---|
| KalamDB before | `a71a1c930c5817784c477084fb37d41679273b85813617550a0daad79235761c` |
| KalamDB after | `9ea76388bced9ef6201741f5f8abf49e5c2f010ea1ef9f0495b93f0799442fcc` |

## Reproduce

From `benchv2/comparison`, follow the [fixture setup](../README.md#running-the-suite). Save a copy of the baseline server before rebuilding. Repeat the KalamDB commands with `KALAMDB_SERVER_BIN` pointing at the baseline copy and rotate the system order between rounds.

```bash
export KALAMDB_SERVER_BIN="$PWD/../../target/release/kalamdb-server"
bash scripts/run-realtime.sh --all
REALTIME_INTERVAL_MS=0 bash scripts/run-realtime.sh --all
KALAMDB_HTTP2=1 REALTIME_INTERVAL_MS=0 bash scripts/run-realtime.sh kalamdb
```

Separate checks on the optimized server covered 0, 1, 99, 100, 101 and 235 initial rows with a page size of 100. Each of the three subscribers received the full expected history and the 24 following inserts. The checks verified all 432 live copies across the six cases. These checks are excluded from the timed comparison.
