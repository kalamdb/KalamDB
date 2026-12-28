"""Run with link/tests/sync/verify.mjs against an isolated server."""
import asyncio
import os
from pathlib import Path

from kalamdb import Auth, KalamClient


async def verify():
    client = KalamClient(os.environ["KALAM_SYNC_URL"], Auth.jwt(os.environ["KALAM_SYNC_TOKEN"]))
    for query in ("SELECT * FROM masky.notes", "SELECT * FROM masky.shared_messages WHERE message_id IN ('a','b')"):
        checkpoint = None
        for mode in ("replace", "merge"):
            stream = await client.sync(query, batch_size=1, checkpoint=checkpoint)
            rows = []
            try:
                async for event in stream:
                    if event["type"] == "subscription_ack":
                        assert event["sync_mode"] == mode
                        continue
                    assert len(event["rows"]) <= 1
                    rows.extend(event["rows"])
                    assert ("checkpoint" in event) != event["batch_control"]["has_more"]
                    if "checkpoint" in event:
                        cursor = checkpoint["from"] if checkpoint else rows[-1]["_version"]
                        checkpoint = event["checkpoint"]
                        assert checkpoint["from"] == cursor
                        break
                assert sorted(row["body"] for row in rows) == (["one", "two"] if mode == "replace" else [])
            finally:
                await stream.close()
    paged = await client.sync("SELECT * FROM masky.paged", batch_size=100)
    count = 0
    try:
        async for page in paged:
            if page["type"] == "initial_data_batch":
                count += len(page["rows"])
                if "checkpoint" in page:
                    break
        assert count == int(os.getenv("KALAM_SYNC_ROWS", "1001"))
    finally:
        await paged.close()
    ordinary = await client.live_events("SELECT * FROM masky.notes")
    other = await client.sync("SELECT * FROM masky.notes", subscription_id="other", batch_size=1)
    assert (await other.next())["sync_mode"] == "replace"
    assert (await other.next())["batch_control"]["has_more"]
    live = await client.sync("SELECT * FROM masky.notes")
    try:
        assert (await live.next())["sync_mode"] == "replace"
        assert (await live.next())["checkpoint"]
        scratch = Path(os.environ["KALAM_SYNC_SCRATCH"])
        (scratch / "Python").touch()
        while not (scratch / "Python-checked").exists():
            await asyncio.sleep(0.02)
        await other.close()
        await client.query("INSERT INTO masky.notes (message_id,body) VALUES ('py','live')")
        assert (await live.next())["rows"][0]["body"] == "live"
        await client.query("DELETE FROM masky.notes WHERE message_id='py'")
        assert (await live.next())["old_values"][0]["message_id"] == "py"
    finally:
        await live.close()
        await ordinary.close()
    await client.disconnect()
    print("PASS Python and Rust USER and SHARED sync")


if __name__ == "__main__":
    asyncio.run(asyncio.wait_for(verify(), 20))
