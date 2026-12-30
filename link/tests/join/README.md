# Live INNER JOIN SDK verification

Use a development server binary and matching local SDK builds. The test starts a disposable loopback server with synthetic users, runs the same paged USER and SHARED query in each SDK, compares each snapshot with SQL, restarts the server, and checks route cleanup before closing the clients.

```sh
node link/tests/join/verify.mjs target/debug/kalamdb-server --join
KALAM_JOIN_SDKS=browser node link/tests/join/verify.mjs target/debug/kalamdb-server --join
```

The default run uses TypeScript in Node, Python and Dart together. The Chromium run uses Playwright from the TypeScript client. The fixture sets the per-user limit to 12 for the three concurrent SDKs, with three sources and one possible temporary route each. Run Chromium separately. Use `KALAM_JOIN_SDKS=python,dart` or another subset for focused debugging.

- Node needs the TypeScript client distribution and its matching WebAssembly module. Override the distribution directory with `KALAM_JOIN_TS_DIST`. Set `KALAM_JOIN_CHROMIUM` for a local Chromium executable.
- Python uses `link/sdks/python/.venv/bin/python`. Install the local extension there or put a freshly built package on `PYTHONPATH`.
- Dart uses Flutter with the existing dependency cache. Set `KALAM_LINK_TEST_LIBRARY` to an absolute path to the local Flutter Rust bridge library. It defaults to `target/debug/libkalam_link_dart.dylib` on macOS.

The Rust integration tests exercise the public Rust API, cursor rejection, cancellation during recovery, duplicate IDs and idle disconnects.

```sh
cargo nextest run -p kalamdb-server --features e2e-tests --test e2e --test-threads 1 -E 'test(/test_testserver::subscription::test_(live_inner_join|join_lifecycle)::/)'
```
