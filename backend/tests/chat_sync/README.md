# Shared chat subscription regression suite

Run from the KalamDB root on an isolated development machine. Use a trusted binary, Node with built-in WebSocket support (tested on 26.14), and enough open files for the client and server. Each command starts fresh loopback servers with random local credentials and temporary data. Do not supply a production URL. The optional cold restart check uses a matching native bridge, Flutter and previously resolved SDK dependencies. The library name below is for macOS.

```sh
cargo build --locked -p kalamdb-server --bin kalamdb-server
server=target/debug/kalamdb-server
tests=backend/tests/chat_sync
node "$tests/check.mjs" "$server"
node "$tests/check.mjs" "$server" --large-list
node "$tests/check.mjs" "$server" --eviction
node "$tests/progress.mjs" "$server" --progress
cargo build --locked -p kalam-link-dart
node "$tests/check.mjs" "$server" link/sdks/dart/sync target/debug/libkalam_link_dart.dylib
bash "$tests/matrix.sh" "$server" "$(mktemp -d)/runs"
```

For comparisons, save the baseline binary before rebuilding. Use the same matrix script for each binary in sequence with separate new output directories. The script preserves failed trials, continues to the next case and returns a failing exit code if any trial failed.

## Membership progress

The progress fixture configures `[security.sync_only]` with `masky = ["shared_conversation_users"]`. Ordinary subscribers must use storage SYNC for this table. The test checks two concurrent sessions, peer and outsider visibility, duplicate progress, withdrawal of read status, historical SUBSCRIBE rejection and real removal followed by a new grant. A valid prior SYNC token must return current membership without historical row images. Use the same configuration on every serving node before issuing user sessions.

## Contracts

- A user has one summary subscription and one open message thread. Both are protected by membership RLS. After an unrelated grant, both must still receive updates on the original socket. An affected principal must reauthorize on a delivery gap. Applications need a personal access feed for grants, idle rooms and prompt purge after revocation.
- The large list has 502 visible rows across eight pages. Check both ends and exclude the unrelated room.
- Wire replay must preserve the query domain and ordered insert, edit and delete through completion. The Flutter test uses two separate processes, the native transport, a persistent Drift database and a projection of the final rows. The eviction test fills the shared replay budget with unrelated messages and checks that an expired cursor requires a fresh authorized snapshot. The fixture explicitly requests this replacement.
- Ordinary membership admits old messages. For restricted history the alternate fixture uses immutable access periods for messages and previews. The publisher must rotate periods and maintain grants. Editing an old message cannot make it current.
- The fixture configures `[security.server_write_only]` with `masky = ["test_user", "test_stream"]` and checks ordinary SQL HTTP writes to listed and unlisted tables. Configure the actual protected tables on every node and qualify other enabled write paths separately.

## December 15 development measurements

Before was `4aed62330`. After was `403a58f98` with the additional ordinal membership and snapshot-filter changes in this checkout. Same machine (Mac17,9, 15 logical CPUs, 24 GiB), dev binaries, three server workers, fresh stores, local user JWTs and loopback SQL HTTP and WebSockets. The load fixture lowers bcrypt cost to 4 and raises per-IP and query limits. Server logging and storage settings use the fixture defaults. No TLS, Firebase, cluster or application backend. These short single-host samples include client scheduling. [Recorded samples](measurements.jsonl) include controls and failed runs.

### Delivery

1,024 users, 2,048 subscriptions, 16 common rooms. Four users also belong to a small room. Four have the target room open, the remainder have another room open. Each case warms up with four writes. Serial cases measure 50 edits and bursts measure 160 inserts in groups of eight. Latency runs from issuing SQL to the last expected WebSocket receipt. The driver checks room, revision, feed, recipient identity, duplicates and a five-second deadline. CPU is approximate total server process time for the batch. RSS is a process sample in MiB, including caches.

| Target | p95 ms before → after | CPU ms before → after | RSS MiB before → after |
| --- | ---: | ---: | ---: |
| Message edit, 1,024 members | 8.35 → 2.80 | 440 → 130 | 244 → 235 |
| Message burst, 1,024 members | 21.02 → 2.54 | 530 → 90 | 243 → 232 |
| Summary broadcast to 1,024, wide trial | 13.31 → 11.19 | 1,220 → 1,090 | 244 → 237 |
| Message edit, four members | 2.35 → 3.70 | 120 → 140 | 254 → 230 |
| Message burst, four members | 2.16 → 2.70 | 100 → 90 | 239 → 237 |

**Small-room repeats.** Across three runs, the four-member edit p95s were 2.35, 3.06 and 2.91 ms before and 3.70, 2.88 and 2.97 ms after. The median of the three runs rose from 2.91 to 2.97 ms. The first slowdown was smaller or absent when repeated. Burst timings have one run per version.

**Roster change.** After a grant for someone else, the original server delivered the next summary to 0/256 with all sockets open. The patched server delivered to 256/256 with zero socket errors.

**Simultaneous rooms.** All 1,024 users belonged to 32 common rooms, with 32 active readers per room. Following one warm-up per room, 100 waves each wrote to all rooms, eight concurrent inserts at a time. The patched run verified 3,200 measured writes and 102,400 expected receipts, p50 2.58 ms, p95 3.50 ms, p99 4.70 ms, 3,340 ms server CPU and RSS 253 → 260 MiB. The original trial failed when only 29/32 received one write within five seconds. A repeat of the original build timed out at 27/32 in another room. A failed trial has no valid latency percentile. The second patched run delivered all 102,400 expected receipts again at p95 3.09 ms and p99 3.60 ms with RSS 258 → 263 MiB.

### Startup

Attach measures both initial feeds after authentication at concurrency eight. Values refer to the last cohort. RSS was sampled after the final delivery trial. The extra scalar index begins with `user_id` on the roster. Every case retains its composite primary key.

| Users | Common rooms | Hidden summaries | Extra index | Attach p95 ms before → after | RSS MiB before → after |
| ---: | ---: | ---: | :---: | ---: | ---: |
| 64 | 16 | 0 | Yes | 23.20 → 29.27 | 159 → 155 |
| 64 | 16 | 5,000 | Yes | 85.67 → 23.18 | 262 → 177 |
| 64 | 16 | 10,000 | Yes | 151.35 → 26.36 | 353 → 192 |
| 256 | 16 | 0 | No | 68.36 → 72.36 | 261 → 274 |
| 256 | 16 | 0 | Yes | 23.18 → 23.30 | 186 → 185 |
| 256 | 64 | 0 | No | 256.17 → 282.67 | 442 → 442 |
| 256 | 64 | 0 | Yes | 28.05 → 31.77 | 209 → 212 |

The hot summary lookup requires a compatible single primary key and at most 128 authorized values. Missing or incompatible versions can force the regular scan. Keep the scalar roster index. Measure the costs of its upkeep under churn. Some small fixtures became slower. Recheck these cases, cold files, reconnect waves, slow consumers, sustained memory use and multi-node revocations on packaged builds before a production rollout.

## Flutter reconnect and durable catch-up

The reconnect test uses the real Dart coordinator, native bridge and a file-backed Drift database. A TCP relay drops the connection and holds the next connection until writes to visible and hidden chats have committed. Both socket drops and interface changes reuse the same client. A route change retires the stale connection pool. SQLite enforces unique deliveries. The driver checks both cursor domains, expected room identities, revisions and row count after each round. A filtered-only replay must advance both checkpoints without inserting a row. The outage case refuses the first new TCP connection, which can be the HTTP capability request or the WebSocket.

```sh
probe=backend/tests/chat_sync/check.mjs
sdk=link/sdks/dart/sync
bridge=target/debug/libkalam_link_dart.dylib
server=target/debug/kalamdb-server
node "$probe" "$server" --reconnect "$sdk" "$bridge"
TEST_HANDOFF=1 TEST_LARGE_LIST=1 node "$probe" "$server" --reconnect "$sdk" "$bridge"
TEST_SILENT_LOSS=1 node "$probe" "$server" --reconnect "$sdk" "$bridge"
```

On December 15 the same patched development server and load limits were used with the original `403a58f98` SDK and with the working-tree SDK. The baseline covers ten drops and ten foreground cycles. The final suite repeats those timed cases three times and adds independent filtered replay and refused-connection checks. Drop timing includes local control traffic, six server writes, reconnect and verification of committed SQLite data. Resume timing starts after offline writes, just before calling `resume()`. The large inbox adds four writes per round and uses 64-row pages. [Raw timings](reconnect.json) are in microseconds.

| Scenario | Median ms | p95 ms |
| --- | ---: | ---: |
| Original socket drop, 10 samples | 217.70 | 221.40 |
| Patched socket drop, 30 samples | 21.23 | 23.88 |
| Original foreground resume, 10 samples | 8.91 | 10.10 |
| Patched foreground resume, 30 samples | 8.28 | 9.42 |
| Patched 502-chat socket drop, 10 samples | 30.30 | 34.42 |
| Patched 502-chat resume, 10 samples | 11.05 | 12.92 |

## Wi-Fi and mobile handoff

`TEST_HANDOFF=1` discards all packets on existing TCP tunnels and injects the
new route twice, without calling pause or resume. The clock starts when the
new route is delivered after offline writes. It stops after both feeds have
committed and SQLite checks pass. Six switches must retain the original native client and subscription
handles. `TEST_SILENT_LOSS=1` also exercises a stall with no route notification.

With shared Rust Link, one 502-summary run recovered in 10.8–13.0 ms
across six simulated switches (median 12.5 ms). The same run recorded a
14.5-second heartbeat fallback for a silent stall without an OS event.
A second run with six switches and no silent stall recovered in 10.4–11.6 ms.
Native loopback tests also switch paths during capability discovery,
resume from acknowledged progress with a 30-second retry delay configured,
and start a disconnected socket slot offline.

A separate ARM64 Android 36 emulator ran the real connectivity plugin with
a local debug app, one account, two summaries and one open thread. The app
used `Kalam.open` and a SQLite projection. The test relay discarded traffic on
the old sockets and published to two visible rooms and one hidden room before
each switch. The emulator connected through ADB reverse, so the test exercised
OS callbacks and stale connections without depending on a carrier.

| Transition | OS command to verified rows | Plugin event to verified rows |
| --- | ---: | ---: |
| Wi-Fi to mobile | 448 ms, 262 ms | 21 ms, 33 ms |
| Mobile to Wi-Fi | 4,239 ms, 4,280 ms, 4,354 ms | 23 ms, 68 ms, 31 ms |
| Offline to mobile | 154 ms | 25 ms |

The emulator took several seconds to associate with Wi-Fi. The SDK makes
its first attempt as soon as the OS reports the changed route. Five seconds
with both virtual radios off produced zero new TCP connections to the relay.
No physical power measurement was taken. Repeat on physical Android and iOS
devices with production authentication, background transitions and real radios.
[Handoff measurements](handoff.json) record both clocks separately.
