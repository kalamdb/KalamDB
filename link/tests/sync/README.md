# SDK result sync check

Use a development server built from this checkout, an installed Flutter SDK, Node with WebSocket support, and the Python SDK's virtual environment with maturin installed. Install the SDK dependencies first. Run from the repo root on macOS.

```sh
cargo build -p kalamdb-server -p kalam-link-dart
(cd link/sdks/python && source .venv/bin/activate && maturin develop --skip-install)
(cd link/sdks/typescript/client && npm run build)
node link/tests/sync/verify.mjs target/debug/kalamdb-server --storage-sync
```

Set `KALAM_SYNC_ROWS=10001` for a longer run. The default is 1,001 rows in 100-row pages. The RSS diagnostic covers the Flutter test process, including the runtime and SQLite. Peak RSS is the process lifetime high-water mark.

The TypeScript build regenerates the WASM client. Set `KALAM_LINK_TEST_LIBRARY` to the absolute path of a packaged macOS library to test it in place of the debug build. The harness starts an isolated loopback server and removes its temporary data on exit. It uses the public TypeScript and Python clients, a Rust nextest integration test, and the Dart Link and Dart Sync clients with a file-backed SQLite replica. For each SDK, the test queries `system.live` and verifies two syncs and one live query have distinct subscription IDs on one connection. It cancels a paged sync and checks that the other streams keep receiving changes. The Rust test writes between pages, verifies that the ready page precedes the queued live change and checks the actual text and binary acknowledgement formats. The TypeScript test compares insert, update and delete versions across both streams. The Dart test checks sharing again after server restart. It covers USER and SHARED queries, pagination, empty merges, live writes, interrupted replacements, projector rollback, empty deletes, server restart, and membership revocation.
