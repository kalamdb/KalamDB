# KalamDB Python Client

[Website](https://kalamdb.org) · [Python docs](https://kalamdb.org/docs/python-sdk) · [Live queries](https://kalamdb.org/docs/python-sdk/subscriptions) · [Python example](https://github.com/kalamdb/KalamDB/tree/main/examples/simple-python)

KalamDB is a SQL database with realtime subscriptions.
The official Python SDK lets an `asyncio` application query data and receive
changes over a live connection. For example, a chat service can load the last
20 messages and keep the conversation up to date as people post or edit messages.

The client is in **beta**. It connects to a running KalamDB server.

- **Starting from scratch?** [Create a live task list](#start-a-python-project) with the Kalam CLI.
- **Already running KalamDB?** [Install the client](#install) and [check your connection](#connect-to-an-existing-database).
- **Building an application?** Explore [typed models](#schema-first-tables), [parameterized queries](#queries), [file uploads](#file-uploads), [live subscriptions](#live-subscriptions) and [topic consumers](#topic-consumers-pubsub).

## Install

In a virtual environment with CPython 3.9 or newer, run

```sh
python -m pip install kalamdb
```

PyPI provides prebuilt wheels for macOS on Apple Silicon, Windows x86-64
and Linux x86-64 with glibc 2.28 or newer. If pip selects the source
distribution, building the native extension requires Rust 1.99.1 or newer.

## Connect to an existing database

Set `KALAM_USER` and `KALAM_PASSWORD` to your application account credentials.
Set `KALAM_URL` if your server uses a different address. Save this as
`hello.py` and run `python hello.py`. It prints `1` without creating any tables.

```python
import asyncio
import os

from kalamdb import Auth, KalamClient


async def main():
    url = os.getenv("KALAM_URL", "http://localhost:2900")
    auth = Auth.basic(os.environ["KALAM_USER"], os.environ["KALAM_PASSWORD"])
    async with KalamClient(url, auth) as client:
        rows = await client.query_rows("SELECT 1 AS answer")
        print(rows[0]["answer"])


asyncio.run(main())
```

The `async with` block closes the connection when the query finishes.

## Start a Python project

Check that `kalam init --list-templates` includes a Python row for `simple-live`.
Use CPython 3.9 or newer. From a macOS or Linux shell, run

```sh
mkdir my-tasks && cd my-tasks
kalam init --yes --languages python
python3 -m venv .venv
. .venv/bin/activate
python -m pip install -r requirements.txt
kalam dev
```

On Windows, create the environment with `py -m venv .venv` and activate it in
PowerShell with `.venv\Scripts\Activate.ps1`. The generated
`requirements.txt` pins the [Python SDK on PyPI](https://pypi.org/project/kalamdb/).

When prompted, review the new table and choose **Apply changes**.
The CLI applies `schema.sql`, generates `generated/kalam.py` and starts
`main.py`. Look for `Read back: Try KalamDB, done=True`. The live query
shows a new task, its completion and its removal. The app keeps watching
until Ctrl+C. Reactivate the environment before running `kalam dev` in a
new terminal.

To test SDK changes from an unpublished checkout, install with
`python -m pip install /path/to/KalamDB/link/sdks/python` in the same environment
in place of the requirements command. See the generated README for live SQL
examples and the [standalone notes example](../../../examples/simple-python)
for enums and server defaults.

## Schema-first tables

Define your tables in `schema.sql`. The CLI reads the schema and generates
Python bindings that use the SDK at runtime. The server enforces table options
such as TTL, compression and eviction.

The starter already configures generation. In an existing project, set the
schema path in `kalam.toml` to match your SQL file.

```toml
[schema]
mode = "sql"
path = "schema.sql"
languages = ["python"]

[schema.targets.python]
output = "generated/kalam.py"
```

```bash
kalam schema gen --languages python
```

You get a row dataclass, a typed columns class, and a table declaration per
table:

```python
from kalamdb import KalamClient, Auth
from generated.kalam import profiles, Profiles

async def main():
    async with KalamClient("http://localhost:2900", Auth.basic("admin", "pw")) as client:
        sql, params = profiles.insert_sql({"email": "a@b.c"})
        await client.query(sql, params)

        sql, params = profiles.select_sql("email = $1", ["a@b.c"])
        rows = await client.query_rows(sql, params)
        profile: Profiles = profiles.decode(rows[0])
        print(profile.email, profile.created_at)   # typed attributes
```

Every builder is pure — it returns the SQL string and its parameters, so you can
log them, adapt them, or drop to `client.query` for anything the builders do not
cover. The runtime pieces (`Column`, `Table`, `KTable`) live in
`kalamdb.schema`.

### Typed writes

`insert_sql` and `update_sql` take generated `TypedDict`s (`ProfilesInsert`,
`ProfilesUpdate`), so a type checker sees the same column types the row class
carries — not just on the row, but on the write:

```python
profiles.insert_sql({"email": 42})
#                    ^ error: Incompatible types (expression has type "int",
#                      TypedDict item "email" has type "str")
```

A key is required when the column is `NOT NULL` with no server default, and
optional otherwise. Values are encoded on the way out, so an enum member, a
`datetime`, a `date` or a `time` can be passed as declared.

### Server-side routines

Routines declared in `schema.sql` get a typed client, grouped by schema, the
same way the TypeScript and Dart SDKs expose them:

```python
from generated.kalam import KalamFunctions, ChatCreateMessageInput

functions = KalamFunctions(client)
message_id = await functions.chat.create_message(
    ChatCreateMessageInput(author="manik", body="hi")
)
```

Each method runs the `CALL` or `SELECT` statement the contract declares and
decodes the result through the same codecs the row classes use.

### Limitation: array, object and binary parameters

The SQL API binds scalar parameters only. An array, a mapping or a `bytes`
value cannot be sent as `$1` yet — the server answers
`Parameter $N invalid: Array parameters not yet supported`.

The SDK refuses the bind before the statement is sent, so the failure names the
column rather than a placeholder position:

```python
from kalamdb.schema import UnsupportedParameterError

try:
    notes.insert_sql({"author": "manik", "body": "hi", "tags": ["a", "b"]})
except UnsupportedParameterError as error:
    print(error)   # app.notes.tags: the server does not accept array ...
```

Reading these columns works normally: `TEXT[]` decodes to
`Optional[List[str]]`, `BYTES` to `Optional[bytes]`. Until array binding lands
on the server, write such a column with a literal in your own SQL, or leave it
out of the write.

## Watch a task list

Leave the [starter](#start-a-python-project) running in `my-tasks`. In a
second terminal, activate the same virtual environment and set `KALAM_URL`,
`KALAM_USER` and `KALAM_PASSWORD` for the same server and account. Each user
has a separate task list. Keep the local credentials in `.env` private.

Save this as `watch.py` beside `main.py` and run `python watch.py`.
The generated `tasks` binding decodes each row into a Python object.

```python
import asyncio
import os

from kalamdb import Auth, KalamClient
from generated.kalam import tasks


async def main():
    url = os.getenv("KALAM_URL", "http://localhost:2900")
    auth = Auth.basic(os.environ["KALAM_USER"], os.environ["KALAM_PASSWORD"])
    async with KalamClient(url, auth) as client:
        async with await client.live_table(tasks.table_id, last_rows=20, limit=20) as live:
            async for rows in live:
                print([tasks.decode(row).title for row in rows])


asyncio.run(main())
```

The first list may be empty. Follow the SQL exercise in the generated
README to add and remove a task from another terminal. Each update prints
the current list of titles. Press Ctrl+C to stop watching.

## Authentication

```python
# Basic auth (username/password) — auto-exchanges for JWT on connect
client = KalamClient(url, Auth.basic("admin", "password"))

# JWT token (if you already have one)
client = KalamClient(url, Auth.jwt("eyJhbG..."))
```

## Queries

```python
# Full query response (schema + rows + metadata)
response = await client.query("SELECT id, name FROM app.users")

# Just the rows as a list of dicts
rows = await client.query_rows("SELECT id, name FROM app.users")

# Parameterized queries (recommended for user input)
rows = await client.query_rows(
    "SELECT * FROM app.users WHERE id = $1 AND active = $2",
    [user_id, True],
)

# Insert via convenience method (auto-builds SQL)
await client.insert("app.messages", {
    "role": "user",
    "content": "hello"
})

# Delete by ID
await client.delete("app.messages", 12345)
```

## File Uploads

KalamDB tables can have `FILE` columns. Reference uploaded files in SQL with `FILE("placeholder")`:

```python
with open("avatar.png", "rb") as f:
    data = f.read()

await client.query_with_files(
    "INSERT INTO app.users (name, avatar) VALUES ($1, FILE('avatar'))",
    {"avatar": ("avatar.png", data, "image/png")},
    ["alice"],
)
```

The `files` dict maps each placeholder to a tuple of `(filename, bytes)` or `(filename, bytes, mime_type)`.

## Error Handling

The SDK raises typed exceptions you can catch individually:

```python
from kalamdb import (
    KalamError,            # base class — catches everything
    KalamConnectionError,  # network, websocket, timeout
    KalamAuthError,        # bad credentials, expired token
    KalamServerError,      # server returned an error response
    KalamConfigError,      # invalid client configuration
)

try:
    rows = await client.query_rows("SELECT * FROM nonexistent")
except KalamServerError as e:
    print("server rejected query:", e)
except KalamAuthError:
    print("login failed — check credentials")
except KalamConnectionError:
    print("network unreachable")
```

## Topic Consumers (Pub/Sub)

For Kafka-style topic consumption, use `client.consume()`. Tracks per-group offsets so each consumer group reads independently.

```python
async with await client.consume(
    topic="blog.posts",
    group_id="summarizer-v1",
    start="earliest",  # or "latest"
) as consumer:
    while True:
        records = await consumer.poll()
        if not records:
            await asyncio.sleep(0.5)
            continue

        for record in records:
            try:
                print("got record:", record["offset"], record["payload"])
                await consumer.mark_processed(record)
            except Exception as e:
                print("failed:", e)
                # Don't mark — it'll be redelivered on the next poll.
                break

        await consumer.commit()  # ack all marked records
```

`mark_processed()` is separate from `poll()` so a mid-batch failure doesn't silently advance the offset past unhandled records. For typical AI agent use, prefer `run_agent` below which handles this for you.

### High-level Agent Helper

For most AI agent use cases, use `run_agent` instead — it handles the polling loop, retries with exponential backoff, and commits automatically.

```python
from kalamdb import KalamClient, Auth, run_agent

async with KalamClient(url, Auth.basic("admin", "pass")) as client:
    async def summarize(record):
        summary = await llm.summarize(record["payload"])
        await save_summary(record["message_id"], summary)

    async def on_failed(record, error):
        print("permanent failure:", record["offset"], error)

    await run_agent(
        client=client,
        topic="blog.posts",
        group_id="summarizer-v1",
        on_record=summarize,
        on_failed=on_failed,
        start="earliest",
        max_attempts=3,
        initial_backoff_ms=250,
        max_backoff_ms=2000,
        ack_on_failed=True,  # commit even on permanent failure (so it doesn't replay)
    )
```

Stop the loop with an `asyncio.Event`:

```python
stop = asyncio.Event()
asyncio.create_task(server.serve())  # something else
# later:
stop.set()
```

## Live Subscriptions

```python
events = await client.live_events(
    "SELECT * FROM chat.messages WHERE thread_id = 1",
    last_rows=50,
    on_checkpoint=lambda checkpoint: save_resume_token(checkpoint["last_version_id"]),
)

async for event in events:
    kind = event.get("type")
    if kind == "subscription_ack":
        print("opened, total rows:", event["total_rows"])
    elif kind == "initial_data_batch":
        for row in event["rows"]:
            print("initial:", row)
    elif kind == "change":
        print(event["change_type"], event.get("rows"))
    elif kind == "error":
        print("error:", event["message"])
        break

await events.close()
```

For UI-facing row lists, use materialized rows so the SDK applies inserts,
updates, deletes, and checkpoints for you:

```python
live_rows = await client.live(
    "SELECT id, body FROM chat.messages WHERE thread_id = 1",
    last_rows=20,
    limit=20,
    key_columns=["id"],
    on_checkpoint=lambda checkpoint: save_resume_token(checkpoint["last_version_id"]),
)

async for rows in live_rows:
    render(rows)

tasks = await client.live_table("app.tasks", last_rows=20, key_columns=["id"])
```

For a live INNER JOIN, pass the SQL to `await client.live(sql)` with default options or a batch size. Each result replaces the previous view. A reconnect refreshes all joined sources. Close the stream with `await live_rows.close()` to cancel the group. See the [shared JOIN contract](../../README.md#live-inner-join-subscriptions).

### Network changes

When your host reports a new network, call the synchronous
`client.notify_network_change(["wifi"])` or `client.notify_network_change(["mobile"])`.
The first online report sets a baseline. Pass `[]` while offline and `None` if
the observer becomes unavailable. Rust ignores duplicate reports and recovers
active live subscriptions from their acknowledged progress. The return value
indicates a published transition. Recovery completes asynchronously.

## Building from source

Requirements:
- Rust 1.99.1+ for this checkout
- Python 3.9+
- [maturin](https://github.com/PyO3/maturin)

```bash
cd link/sdks/python
python -m venv .venv
source .venv/bin/activate  # on Windows: .venv\Scripts\activate
pip install maturin
maturin develop
```

## Running the tests

Tests expect a KalamDB server running at `http://localhost:8088`. Start one with Docker:

```bash
docker compose -f ../../../docker/run/single/docker-compose.yml up -d
```

Then run the tests:

```bash
pip install -e ".[dev]"
pytest
```

`tests/test_schema.py` and `tests/test_codecs.py` need no server;
`tests/test_schema_live.py` round-trips the generated-table runtime, including
the `DATE`/`TIME`/`BYTES`/`TIMESTAMP` wire shapes, against a real one.

The full set of gates CI runs — generated bindings regenerated and typed,
`schema gen --check` on the checked-in example, `mypy --strict`, and the
fresh-server smoke test — is one script:

```bash
cargo build -p kalam-cli --bin kalam
PYTHON_BIN=.venv/bin/python ../../../scripts/test-python-sdk-release.sh
```

Configure the test server via environment variables:

```bash
KALAMDB_TEST_URL=http://localhost:8088 \
KALAMDB_TEST_USER=admin \
KALAMDB_TEST_PASSWORD=yourpass \
  pytest
```

## Architecture

The SDK wraps the existing `kalam-client` Rust crate via [PyO3](https://pyo3.rs) (Python's standard FFI bridge to Rust). The [prebuilt wheels](https://pypi.org/project/kalamdb/#files) include the compiled Rust core.

```
Python code  →  kalamdb (PyO3)  →  kalam-client (Rust)  →  network
```

This mirrors the architecture of the Dart SDK (also FFI) and differs from the TypeScript SDK (WASM, required by browsers).

## License

Licensed under the Apache License, Version 2.0 (`Apache-2.0`). See [LICENSE](LICENSE) and [NOTICE](NOTICE).
