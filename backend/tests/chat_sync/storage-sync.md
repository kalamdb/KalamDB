# Live SQL result sync

Use the authenticated WebSocket command below to keep one local result per user and query. It works for USER and SHARED tables. Include the primary key in the projection. Existing event replay through `subscribe` and topic consumers keep their own contracts.

```json
{
  "type": "sync",
  "subscription": {
    "id": "messages",
    "sql": "SELECT * FROM masky.shared_messages WHERE conversation_id = 'group1'",
    "options": { "batch_size": 1000 }
  }
}
```

The JSON example and binary sync command use the same subscription handler. The server advertises binary sync with `KalamDB-Sync: domain` on the WebSocket upgrade. A JSON registration on a domain connection receives a text acknowledgement for compatibility. Initial pages, continuations and live changes always follow the negotiated codec.

The subscription acknowledgement includes a fresh `sync_token`, a `sync_mode` and the usual batch control. Stage the result until the final ready data batch arrives.

- For `replace`, start empty. Discard the old result atomically on completion, including when the new result is empty. Hide stale data while refreshing permissions.
- For `merge`, start with the saved result and apply each row by primary key, keeping the greatest numeric `_version`. Use decimal strings and a lossless integer comparison.
- When `has_more` is true, send `next_batch` with the subscription ID and the exact `last_seq_id`. Discard incomplete staging on failure. A delivery gap requires a new sync.
- Commit the completed rows together with the token, domain and final cursor. Resume by setting top-level `sync_token`, `subscription.options.from` and, when present, `subscription.options.version_domain`. Keep the completed checkpoint while consuming subsequent live changes. Reapplying an upsert must be idempotent.

Each page reads the authorized SQL result above the previous version and through a fixed upper version, ordered ascending with one lookahead row. The server captures the upper version from hot storage and the Parquet manifest. It scans hot keys in bounded ranges, continuing past ranges with no visible rows. Only a delivered row can advance the client cursor. The total result can exceed the event log and the per-scan hot row limit. A change after the boundary is queued for live delivery. The existing live queue is bounded and can report a gap. Sync returns current rows and cannot reconstruct every intermediate change or content removed by retention.

The node tracks up to 1,024 checkpoints with a shared budget of 4 MiB for their SQL text. New checkpoints evict the oldest when either limit is reached. A restart, eviction, different identity or query, untrusted cursor, observed delete, visibility-changing update or stale RLS binding forces replacement. A schema or visibility change during paging aborts the load. No new historical event cache or tombstone retention is required.

## Checks

```sh
node --test backend/tests/chat_sync/sync-state.test.mjs
node backend/tests/chat_sync/check.mjs /path/to/kalamdb-server --storage-sync
```

The first command checks the reference client using synthetic pages. The second starts an isolated loopback server. It checks USER isolation, empty resumes and offline mutations. On SHARED tables it checks cursor and query mismatches, missing domains, hidden rows, Parquet edits, deletes, predicate exits and membership changes. It then verifies 100,000 offline inserts in 100 pages, restarts on the same storage and checks a full replacement and live handoff.

## Concurrent subscriptions

Run the shared-room diagnostic twice against a development binary. Each invocation creates an isolated database with 1,024 sockets and two subscriptions per socket. It checks recipient identity and duplicate delivery, and prints server resident memory, CPU time and delivery latency.

```sh
node backend/tests/chat_sync/load.mjs /path/to/kalamdb-server --load 1024 16 50 index 0 wide rooms
KALAMDB_LOAD_SYNC=1 node backend/tests/chat_sync/load.mjs /path/to/kalamdb-server --load 1024 16 50 index 0 wide rooms
```

Run the default command against the base revision too for a before-and-after comparison. RSS includes other server activity, allocator capacity, SQL execution and connections. This shared-room run does not measure the USER routing index.
