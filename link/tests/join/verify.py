"""Driven by verify.mjs against the same local server as TypeScript and Dart."""
import asyncio
import json
import os
from pathlib import Path

from kalamdb import Auth, KalamClient


async def main():
    scratch = Path(os.environ["KALAM_JOIN_SCRATCH"])
    client = KalamClient(os.environ["KALAM_JOIN_URL"], Auth.jwt(os.environ["KALAM_JOIN_TOKEN"]))
    try:
        stream = await client.live(os.environ["KALAM_JOIN_SQL"], batch_size=1)
        step = 0
        while not (scratch / "cancel").exists():
            task = asyncio.ensure_future(anext(stream, None))
            while not task.done() and not (scratch / "cancel").exists():
                await asyncio.sleep(0.02)
            if not task.done():
                await asyncio.wait_for(stream.close(), 2)
                assert await task is None
                break
            rows = await task
            assert rows is not None, 'JOIN stream ended early'
            snapshot = sorted([r["body"], r["label"]] for r in rows)
            temp = scratch / f"python-{step}.tmp"
            temp.write_text(json.dumps(snapshot))
            temp.replace(scratch / f"python-{step}")
            step += 1
        await stream.close()
        (scratch / "python-closed").touch()
        while not (scratch / "done").exists():
            await asyncio.sleep(0.02)
    finally:
        await client.disconnect()


if __name__ == "__main__":
    asyncio.run(asyncio.wait_for(main(), 65))
