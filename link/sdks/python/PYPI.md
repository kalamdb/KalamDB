# KalamDB Python Client

[Website](https://kalamdb.org) · [Python docs](https://kalamdb.org/docs/python-sdk) · [Live queries](https://kalamdb.org/docs/python-sdk/subscriptions) · [Python example](https://github.com/kalamdb/KalamDB/tree/main/examples/simple-python)

KalamDB is a SQL database with realtime subscriptions.
The official Python SDK lets an `asyncio` application query data and receive
changes over a live connection. For example, a chat service can load the last
20 messages and keep the conversation up to date as people post or edit messages.

The client is in **beta**. It connects to a running KalamDB server.

## Install

In a virtual environment with CPython 3.9 or newer, run

```sh
python -m pip install kalamdb
```

PyPI provides prebuilt wheels for macOS on Apple Silicon, Windows x86-64
and Linux x86-64 with glibc 2.28 or newer. If pip selects the source
distribution, building the native extension requires Rust 1.99.1 or newer.

## Run your first query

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

## Build a live task list

If `kalam init --list-templates` lists Python for `simple-live`, you can
start from an empty directory. On macOS or Linux, run

```sh
mkdir my-tasks && cd my-tasks
kalam init --yes --languages python
python3 -m venv .venv
. .venv/bin/activate
python -m pip install -r requirements.txt
kalam dev
```

Choose **Apply changes** to create the tasks table. The CLI generates
`generated/kalam.py` from `schema.sql` and runs `main.py`. Watch the app
create a task, mark it done and remove it. The subscription stays open so
you can try the SQL commands in the generated README. Press Ctrl+C to stop.

If your CLI only lists TypeScript and Dart, you can still use the Python
client directly with a running server.

## What you can build

- **Realtime views.** Use [live queries](https://kalamdb.org/docs/python-sdk/subscriptions) to keep a list current as rows change.
- **Typed services.** Generate Python models from SQL and bind query parameters. The [notes example](https://github.com/kalamdb/KalamDB/tree/main/examples/simple-python) shows how to create, publish and delete a note.
- **Background workers.** Consume topic messages and acknowledge each one after processing it.

See the [Python SDK guide](https://kalamdb.org/docs/python-sdk) or [report an issue](https://github.com/kalamdb/KalamDB/issues).
