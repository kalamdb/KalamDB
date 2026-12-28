# KalamDB Python SDK

An asyncio client for [KalamDB](https://kalamdb.org). Run parameterized SQL,
watch live query results, consume topics and work with typed models generated
from your SQL schema. This SDK is in beta.

## Install

```sh
python -m pip install kalamdb
```

Use CPython 3.9 or later. If pip selects a source distribution, building the
native extension requires Rust 1.99.1 or later.

## Run a query

Start a KalamDB server and set `KALAM_USER` and `KALAM_PASSWORD` for your
application account. Set `KALAM_URL` if your server uses a different address.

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

See the [Python SDK guide](https://kalamdb.org/docs/python-sdk) for installation,
[typed tables](https://kalamdb.org/docs/python-sdk/schema) and
[live queries](https://kalamdb.org/docs/python-sdk/subscriptions).
