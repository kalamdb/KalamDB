"""Network observation is host-driven and works before the first connection."""

import asyncio

import pytest

from kalamdb import Auth, KalamClient


def test_network_hints_use_shared_rust_policy():
    client = KalamClient("http://127.0.0.1:1", Auth.jwt("fixture"))
    assert not client.notify_network_change(["wifi", "vpn"])
    assert not client.notify_network_change(["vpn", "wifi", "wifi"])
    assert client.notify_network_change(["mobile"])
    assert client.notify_network_change([])
    assert not client.notify_network_change([])
    assert client.notify_network_change(None)
    assert not client.notify_network_change(["wifi"])


@pytest.mark.asyncio
async def test_offline_subscribe_and_handoffs_keep_one_stream(client, temp_namespace):
    table = f"{temp_namespace}.handoff"
    await client.query(f"CREATE TABLE {table} (id BIGINT PRIMARY KEY)")
    assert client.notify_network_change([])
    opening = client.live_events(f"SELECT * FROM {table}")
    await asyncio.sleep(0.1)
    assert not opening.done()
    assert client.notify_network_change(["wifi"])
    stream = await asyncio.wait_for(opening, 5)

    async def next_ack():
        while True:
            event = await stream.next()
            if event["type"] == "subscription_ack":
                return event["subscription_id"]
            assert event["type"] == "initial_data_batch"

    original = await asyncio.wait_for(next_ack(), 5)
    for route in ("mobile", "wifi"):
        assert client.notify_network_change([route])
        assert await asyncio.wait_for(next_ack(), 5) == original
