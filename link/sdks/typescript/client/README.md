# @kalamdb/client

Official TypeScript / JavaScript SDK for [KalamDB](https://kalamdb.org) — SQL, realtime rows, and strong tenant isolation in one client.

KalamDB is built for apps where every user or tenant owns a private data space. The same SQL can run for every signed-in customer, while USER tables ensure each query only touches that caller's data. On the frontend, the default realtime API is now `live()`: you get the current materialized row set, not a stream of low-level diff frames that your UI has to reconcile.

→ **[kalamdb.org](https://kalamdb.org)** · [Docs](https://kalamdb.org/docs/sdk/typescript) · [GitHub](https://github.com/kalamdb/KalamDB)

`@kalamdb/client` provides:

- SQL execution over HTTP
- materialized live query rows over WebSocket with `live()` and `liveTable()`
- low-level realtime events with `liveEvents()` when you need raw frames
- per-user and per-tenant isolation with USER tables
- FILE upload/download helpers

Runtime targets:

- Node.js `>= 18`
- modern browsers

### Post-quantum TLS

Hybrid post-quantum TLS (X25519MLKEM768) depends on the **runtime TLS stack**, not this package. Official Node.js builds that bundle **OpenSSL 3.5+** offer/prefer it by default with `ecdhCurve: 'auto'`: **Node.js 24.5.0+** and **Node.js 22.20.0+** ([Node.js 24.5.0](https://nodejs.org/en/blog/release/v24.5.0), [Node.js 22.20.0](https://nodejs.org/en/blog/release/v22.20.0)). Distro builds that link a system OpenSSL older than 3.5 do not. Hybrid negotiation also requires peer support and may fall back to a classical group. Chrome 131+ and desktop Firefox 135+ offer the hybrid group through browser-bundled TLS (BoringSSL / NSS), not the OS TLS stack; Firefox on Android enables it from **145+**; Safari uses the operating system's TLS stack.

For React apps, install `@kalamdb/react` on top of this package. It wraps the same `live()` controller with `KalamProvider`, `LiveQuery`, `LiveQueries`, `useLiveQuery`, `useLiveQueries`, and assistant-friendly derived selection helpers.

## Installation

```bash
npm i @kalamdb/client
```

The browser build loads the packaged KalamDB WASM automatically. Most apps do not need to pass a custom `wasmUrl`.

## Why `live()` First

Most UIs do not want `subscription_ack`, `initial_data_batch`, `change`, and `error` frames. They want the latest rows.

`live()` gives you exactly that:

- the current row set already reconciled for insert, update, and delete
- one callback shape for initial load and future changes
- shared behavior with the Rust and Dart clients
- simpler React, Vue, Svelte, and plain browser code

Use `lastRows` when you want an initial rewind from the
server. Use `limit` when you want the client to keep the materialized live row
set bounded over time.

The knobs apply at different layers:

- `batchSize` chunks the initial snapshot from the server
- `lastRows` chooses how much history to rewind first
- `limit` caps the materialized live row set the client keeps afterward

Use `liveEvents()` only when you need the raw event protocol.

React users can delegate this row materialization to `@kalamdb/react`:

```tsx
import { LiveQuery } from '@kalamdb/react';

<LiveQuery query="SELECT * FROM support.inbox WHERE room = 'main' ORDER BY created_at ASC">
  {({ rows, state }) => (
    <section>{state.loading ? 'Loading' : rows.length}</section>
  )}
</LiveQuery>
```

If your query does not expose an `id` column, pass column names through
`getKey` so row reconciliation still stays inside the shared Rust core:

```ts
const stop = await client.live(
  "SELECT room_id, message_id, body FROM support.messages WHERE room_id = 'main'",
  (rows) => {
    console.log(rows.length);
  },
  {
    getKey: ['room_id', 'message_id'],
  },
);
```

## Quick Start

Start with a USER table. The SQL stays simple, and KalamDB scopes the data per authenticated user.

```sql
CREATE SCHEMA IF NOT EXISTS support;

CREATE TABLE support.inbox (
  id         BIGINT PRIMARY KEY DEFAULT SNOWFLAKE_ID(),
  room       TEXT NOT NULL DEFAULT 'main',
  role       TEXT NOT NULL,
  body       TEXT NOT NULL,
  created_at TIMESTAMP NOT NULL DEFAULT NOW()
) WITH (TYPE = 'USER');
```

```ts
import { Auth, createClient } from '@kalamdb/client';

const client = createClient({
  url: 'http://localhost:2900',
  namespace: 'support',
  authProvider: async () => Auth.basic('alice', 'Secret123!'),
});

function renderInbox(rows) {
  console.log(
    rows.map((row) => ({
      id: row.id.asString(),
      role: row.role.asString(),
      body: row.body.asString(),
    })),
  );
}

const inboxSql = `
  SELECT id, room, role, body, created_at
  FROM support.inbox
  WHERE room = 'main'
`;

const stop = await client.live(
  inboxSql,
  (rows) => {
    // `support.inbox` is a USER table.
    // Every signed-in user can run the same SQL text, but KalamDB only returns
    // that caller's rows. No app-side WHERE user_id = ? filter is required.
    renderInbox(rows);
  },
  {
    limit: 200,
    lastRows: 200,
    onError: (event) => {
      console.error(event.code, event.message);
    },
  },
);

await client.query(
  'INSERT INTO support.inbox (room, role, body) VALUES ($1, $2, $3)',
  ['main', 'user', 'Need help with billing'],
);

// Later:
await stop();
await client.disconnect();
```

## Resume From a Specific `VersionId`

When you want offline resume or a durable checkpoint, persist the last `VersionId` you applied and feed it back into `from`.

```ts
import { Auth, VersionId, createClient } from '@kalamdb/client';

const client = createClient({
  url: 'http://localhost:2900',
  namespace: 'support',
  authProvider: async () => Auth.jwt(await getFreshToken()),
});

function renderInbox(rows) {
  console.log(rows.length);
}

const inboxSql = `
  SELECT id, room, role, body, created_at
  FROM support.inbox
  WHERE room = 'main'
`;

// Start from a specific known sequence ID.
// Replace '42' with a previously persisted checkpoint string when resuming.
const startFrom = VersionId.from('42');
let latestCheckpoint;

const stop = await client.live(
  inboxSql,
  (rows) => {
    renderInbox(rows);

  },
  {
    limit: 200,
    lastRows: 200,
    ...(startFrom ? { from: startFrom } : {}),
    onCheckpoint: ({ lastVersionId }) => {
      // Persist the last fully applied server sequence so the next session can
      // continue from that exact point.
      latestCheckpoint = lastVersionId.toString();
    },
  },
);

console.log('latest checkpoint', latestCheckpoint);
```

This pattern is useful for chat threads, activity feeds, audit logs, and any UI that wants fast reconnect without replaying everything from zero.

## Preserve Tenant Boundaries in Worker Writes

Background services should keep the same user isolation guarantees as the browser. Direct USER-table and STREAM-table access stays scoped to the authenticated account; `executeAsUser()` switches subject only when KalamDB authorizes the actor role for the target user's role.

```ts
await client.executeAsUser(
  'INSERT INTO support.inbox (room, role, body) VALUES ($1, $2, $3)',
  'alice',
  ['main', 'assistant', 'Your billing issue is being reviewed'],
);
```

That keeps the write inside Alice's USER-table or STREAM-table partition through an explicit, audited delegation boundary instead of leaking service-side writes into the wrong tenant scope.

## Lower-Level Realtime API

If you need raw protocol frames, use `liveEvents()`.

```ts
import { ChangeType, MessageType } from '@kalamdb/client';

const stop = await client.liveEvents(
  "SELECT * FROM support.inbox WHERE room = 'main'",
  (event) => {
    // Use this path when you need raw subscription protocol events.
    if (event.type !== MessageType.Change) {
      return;
    }

    if (event.change_type === ChangeType.Insert) {
      console.log('new rows', event.rows);
    }
  },
  { batchSize: 200, lastRows: 200 },
);
```

Use this API for protocol tooling, debugging, or custom reconciliation. For app UI state, prefer `live()`.

## Topics and Workers

Topic workers now live in the separate `@kalamdb/consumer` package so app-only installs keep the main SDK lean.

Install the worker package only when you need topic consumption or the worker runtime:

```bash
npm i @kalamdb/client @kalamdb/consumer
```

Use `@kalamdb/client` for app-facing SQL, live rows, subscriptions, auth, and files. Use `@kalamdb/consumer` for `consumeBatch()`, `ack()`, `consumer()`, and `runConsumer()`.

## Files

`queryWithFiles()` sends multipart uploads directly to KalamDB while keeping the same auth flow as the rest of the SDK.

```ts
await client.queryWithFiles(
  'INSERT INTO support.attachments (id, file_data) VALUES ($1, FILE("upload"))',
  { upload: selectedFile },
  ['att_1'],
  (progress) => {
    console.log(progress.file_name, progress.percent);
  },
);
```

## Authentication

`authProvider` is the canonical way to configure the client.

```ts
import { Auth, createClient, type AuthProvider } from '@kalamdb/client';

const authProvider: AuthProvider = async () => {
  const token = await myApp.getOrRefreshJwt();
  return Auth.jwt(token);
};

const client = createClient({
  url: 'http://localhost:2900',
  authProvider,
});
```

The SDK handles:

- WASM initialization
- Basic-auth-to-JWT exchange
- default namespace forwarding for `/v1/api/sql` plus unqualified live/file contexts
- lazy or eager WebSocket connection
- reconnect controls and `VersionId` tracking

## Tested Examples

The npm README examples are backed by SDK tests:

- `tests/readme-examples.test.mjs` covers `live()`, resume-from-`VersionId`, `executeAsUser()`, and `queryWithFiles()`.
- `tests/single-socket-subscriptions.test.mjs` covers shared-socket subscriptions and materialized live rows.

## API Pointers

- `query()`, `queryOne()`, `queryAll()`, `queryRows()` for SQL reads
- `insert()`, `update()`, `delete()` for convenience DML
- `live()` and `liveTable()` for materialized realtime rows
- `liveEvents()` for low-level subscription frames
- `getSubscriptions()` for active subscriptions and typed `lastVersionId` checkpoints

Full docs: [kalamdb.org/docs/sdk/typescript](https://kalamdb.org/docs/sdk/typescript)
- Issues: [github.com/kalamdb/KalamDB/issues](https://github.com/kalamdb/KalamDB/issues)

---

> Browser and Node.js support is powered by a Rust core compiled to WebAssembly (WASM). See [DEV.md](DEV.md) for build and contribution details.

## License

Licensed under the Apache License, Version 2.0 (`Apache-2.0`). See the packaged `LICENSE.txt` and `NOTICE` files.
