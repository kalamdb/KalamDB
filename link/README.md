# KalamDB SDK Workspace

Shared Rust transport crates and SDK packages for KalamDB clients.

This directory contains:

- the shared Rust implementation crate `link-common`
- the published native Rust SDK crate `kalam-client` (`link/sdks/rust`)
- the browser WebAssembly wrapper crate `kalam-link-wasm` (`@kalamdb/client`)
- the consumer-only WebAssembly wrapper crate `kalam-consumer-wasm`
- the publishable TypeScript CLI wrapper package in [sdks/typescript/cli](sdks/typescript/cli/README.md) as `@kalamdb/cli`
- the publishable TypeScript app-facing package in [sdks/typescript/client](sdks/typescript/client/README.md) as `@kalamdb/client`
- the publishable TypeScript worker package in [sdks/typescript/consumer](sdks/typescript/consumer/README.md) as `@kalamdb/consumer`
- the publishable Dart/Flutter transport in [sdks/dart/link](sdks/dart/link/README.md) as `kalam_link`
- the local-first Flutter runtime in [sdks/dart/sync](sdks/dart/sync/README.md) as `kalam_sync`
- the action generator in [sdks/dart/generator](sdks/dart/generator/README.md) as `kalam_sync_generator`

## Canonical SDK Docs

Use the package-specific READMEs as the source of truth for public APIs:

- TypeScript / JavaScript app client: [sdks/typescript/client/README.md](sdks/typescript/client/README.md)
- TypeScript / JavaScript worker client: [sdks/typescript/consumer/README.md](sdks/typescript/consumer/README.md)
- TypeScript / JavaScript CLI wrapper: [sdks/typescript/cli/README.md](sdks/typescript/cli/README.md)
- Dart / Flutter transport: [sdks/dart/link/README.md](sdks/dart/link/README.md)
- Dart / Flutter local-first sync: [sdks/dart/sync/README.md](sdks/dart/sync/README.md)
- Dart action generation: [sdks/dart/generator/README.md](sdks/dart/generator/README.md)

Older constructor-based examples, manual `connect()` walkthroughs, and raw WASM `KalamClient(...)` snippets are not accurate for the current SDKs.

## Current SDK Shape

### TypeScript / JavaScript

- Use `@kalamdb/client` for `createClient({ url, authProvider, ... })`, SQL, auth flows, realtime subscriptions, live rows, and file helpers
- Use `@kalamdb/consumer` for topic workers: `consumer()`, `consumeBatch()`, `ack()`, and `runConsumer()`; `runAgent()` remains as a deprecated compatibility alias
- Use `@kalamdb/cli` when you want npm-based distribution of the native `kalam` binary without relying on the curl installer
- `authProvider` is required and can return `Auth.basic(...)` or `Auth.jwt(...)`
- `Auth.basic(...)` is a login bootstrap only: the SDK exchanges those credentials on `POST /v1/api/auth/login` and uses JWT auth for subsequent protected traffic
- WebSocket connection management is automatic; with `wsLazyConnect: true` the client connects on the first realtime call

### Dart / Flutter

- Call `KalamClient.init()` once before first use
- Create clients with `KalamClient.connect(url: ..., authProvider: ...)`
- Auth flows use `authProvider`, `login(...)`, `refreshToken(...)`, and `refreshAuth(...)`
- The SDK exposes low-level events via `liveEvents(...)` and materialized row helpers via `live(...)` / `liveTable(...)`
- Topic worker APIs are intentionally not part of the Dart SDK yet

## Live INNER JOIN subscriptions

Use `client.live(sql)` on Rust, Python and Dart, or `client.live(sql, callback)` on TypeScript. The server and SDK must both support `client_join_v1`. Link uses the same Rust JOIN implementation for native clients and WebAssembly.

```sql
SELECT c.title, m.body, u.display_name
FROM chat.conversations c
INNER JOIN chat.messages m ON c.id = m.conversation_id
INNER JOIN chat.users u ON m.sender_id = u.id
WHERE c.id = 42
```

- Join 2–8 distinct, schema-qualified USER or SHARED tables. Each requires a single-column primary key. Connect each new source with one equality using matching INT, BIGINT or TEXT columns and a primary key on at least one side. Filter one join key by a literal. Qualify the projected columns and give them unique output names.
- Each source has its own authorization checks and subscription slot. Client-side evaluation transfers authorized source rows and hidden keys, which may include rows with no matching output. Allow one temporary slot per simultaneous lookup replacement. Link fetches newly referenced keys and patches only affected results.
- Keep each dependent filter within 1,024 keys and 64 KiB of encoded keys. The row limit is 10,000 per source and 10,000 for the joined result. Link budgets 16 MiB of encoded data for all source rows and buffered changes together, and another 16 MiB for the result. Exceeding a limit returns an error. Reducing the page size only changes how rows arrive.
- Use the default materialization options. You can specify a page size. Custom resume cursors, per-row keys, row limits, raw events and sync receipts do not apply to a joined view. After a delivery gap or reconnect, Link refreshes all sources and publishes a replacement, which may be empty. Updates across tables can arrive independently.
- The normal API sends complete snapshots. Rust also offers `next_join_delta()` with subscription-local row IDs. Clear the old view on `reset`, remove `removed` IDs, then apply `upserts`.
- Close or cancel the public handle to release the entire group. See the [cross-SDK test](tests/join/README.md) for a restart and cancellation example.

## Current SQL results over WebSocket

Include the primary key in the SELECT list. Each client multiplexes `sync` and `subscribe` on one authenticated WebSocket. Both use `subscription_ack`, `initial_data_batch`, `next_batch` and live `change` frames. Cancelling a query affects only its subscription ID.

A sync returns the current authorized result. Updates arrive as full upserts (`change_type: "insert"`) because a write can replace a row while its initial page is still pending. Use `subscribe` for individual mutations and update deltas. After a gap, reopen a sync with the last committed receipt. Dart Sync handles this automatically in the foreground.

The upgrade response advertises binary sync with `KalamDB-Sync: domain`. Native clients use the negotiated domain codec for the entire stream when advertised. With a server that supports text sync on a domain connection, a missing header selects JSON text for registration and acknowledgement. Pages and changes keep their negotiated encoding.

| SDK | Open a result stream | Get the completed receipt |
| --- | --- | --- |
| Rust | `client.sync("orders", sql, 500, saved).await?` | Use `stream.next_frame().await?` for typed cells or `stream.next().await?` for JSON. Clone `stream.checkpoint()` once ready. Close with `stream.close().await?`. |
| Python | `await client.sync(sql, subscription_id="orders", batch_size=500, checkpoint=saved)` | Use `async for`, save the ready frame's `event["checkpoint"]` and close with `await stream.close()` in `finally`. |
| TypeScript | `client.sync(sql, { subscriptionId: "orders", batchSize: 500, checkpoint: saved, signal })` | Use `for await` and save `event.checkpoint` on the ready batch. Abort the signal to stop a pending read. |
| Dart Link | `client.sync(sql, subscriptionId: 'orders', batchSize: 500, checkpoint: saved)` | Use `await for`. Each initial page has a mode. Persist `page.checkpoint?.toJson()` only on ready. Restore it with `SyncCheckpoint.fromJson`. |

Stage from empty for `replace` and from the saved result for `merge`. Upsert by primary key and compare decimal `_version` values as integers. On ready, commit the result and checkpoint together, even when the result is empty. Retain the completed receipt during live changes. After disconnect or a gap, discard incomplete pages and reopen with the last committed receipt. Hide stale results while reconfirming permissions. Never reuse a local result across accounts or queries.

Dart Sync uses this automatically for `kalam.table(spec).consumer()` with the built-in transport, including `Kalam.catchUp`. For application-owned Drift tables supply a scoped `clearLocal` callback to avoid reading the collection during replacement. Custom projectors opt in with `onReplace` and an idempotent `apply` in the same database. `KalamEventConsumer.consume` keeps event replay. When the background row budget is too small, `hasMore` is true and the incomplete result is discarded. Increase the budget or use a foreground subscription.

## Repository Layout

```text
link/
|-- link-common/          # shared Rust implementation
|-- kalam-link-wasm/      # wasm-pack entry for @kalamdb/client
|-- kalam-consumer-wasm/  # wasm-bindgen wrapper for @kalamdb/consumer
|-- kalam-link-dart/      # FRB bridge for kalam_link (Flutter)
`-- sdks/
    |-- rust/             # kalam-client (native Rust SDK, crates.io)
    |-- typescript/
    |   |-- cli/          # npm package: @kalamdb/cli
    |   |-- client/       # npm package: @kalamdb/client
    |   `-- consumer/     # npm package: @kalamdb/consumer
    `-- dart/             # pub package: kalam_link
```

## Build Notes

Package-specific build, test, and publish instructions live with each SDK:

- TypeScript / JavaScript app client: [sdks/typescript/client/README.md](sdks/typescript/client/README.md)
- TypeScript / JavaScript worker client: [sdks/typescript/consumer/README.md](sdks/typescript/consumer/README.md)
- TypeScript / JavaScript CLI wrapper: [sdks/typescript/cli/README.md](sdks/typescript/cli/README.md)
- Dart / Flutter transport: [sdks/dart/link/README.md](sdks/dart/link/README.md)
- Dart / Flutter sync: [sdks/dart/sync/README.md](sdks/dart/sync/README.md)

If you change the shared Rust implementation in `link-common` or the `kalam-link-wasm` entry crate, validate the affected SDK package afterward.

## License

Licensed under the Apache License, Version 2.0 (`Apache-2.0`). See [../LICENSE.txt](../LICENSE.txt) and [../NOTICE](../NOTICE).

## Contributing

See the main KalamDB repository for contribution guidelines.
