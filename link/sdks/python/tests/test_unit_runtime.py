"""Offline unit tests for native bindings validation and run_agent lifecycle."""

import asyncio
import time
from typing import Any, Dict, List

import pytest

from kalamdb import (
    Auth,
    Consumer,
    KalamClient,
    KalamConfigError,
    SyncEvents,
    run_agent,
)


def test_client_rejects_invalid_timeout_and_pool_options():
    for bad in (-1.0, 0.0, float("nan"), float("inf"), float("-inf"), 1e300):
        with pytest.raises(KalamConfigError, match="timeout_seconds"):
            KalamClient(
                "http://127.0.0.1:8080",
                Auth.basic("u", "p"),
                options={"timeout_seconds": bad},
            )

    with pytest.raises(OverflowError):
        KalamClient(
            "http://127.0.0.1:8080",
            Auth.basic("u", "p"),
            options={"http_pool_max_idle_per_host": -1},
        )

    # Valid options construct cleanly without panicking.
    client = KalamClient(
        "http://127.0.0.1:8080",
        Auth.basic("u", "p"),
        options={"timeout_seconds": 5.0, "http_pool_max_idle_per_host": 32},
    )
    assert "KalamClient" in repr(client)


@pytest.mark.asyncio
async def test_insert_rejects_empty_data_dict():
    client = KalamClient("http://127.0.0.1:8080", Auth.basic("u", "p"))
    with pytest.raises(KalamConfigError, match="at least one column"):
        await client.insert("app.items", {})


@pytest.mark.asyncio
async def test_consume_validates_kwargs():
    client = KalamClient("http://127.0.0.1:8080", Auth.basic("u", "p"))
    with pytest.raises(KalamConfigError, match="max_records"):
        await client.consume("app.events", "g1", max_records=0)


def test_native_async_protocols_exposed():
    assert hasattr(SyncEvents, "__aenter__")
    assert hasattr(SyncEvents, "__aexit__")
    assert hasattr(Consumer, "__aiter__")
    assert hasattr(Consumer, "__anext__")
    assert hasattr(Consumer, "position")


@pytest.mark.asyncio
async def test_run_agent_validates_parameters():
    class _StubClient:
        pass

    async def _noop(_record: Dict[str, Any]) -> None:
        return None

    with pytest.raises(ValueError, match="max_attempts"):
        await run_agent(
            client=_StubClient(),  # type: ignore[arg-type]
            topic="app.events",
            group_id="g1",
            on_record=_noop,
            max_attempts=0,
        )

    with pytest.raises(ValueError, match="non-negative"):
        await run_agent(
            client=_StubClient(),  # type: ignore[arg-type]
            topic="app.events",
            group_id="g1",
            on_record=_noop,
            poll_idle_sleep_ms=-10,
        )

    with pytest.raises(ValueError, match="multiplier"):
        await run_agent(
            client=_StubClient(),  # type: ignore[arg-type]
            topic="app.events",
            group_id="g1",
            on_record=_noop,
            multiplier=0.5,
        )


@pytest.mark.asyncio
async def test_run_agent_wakes_promptly_on_stop_signal_and_does_not_ack_interrupted_record():
    class _FakeConsumer:
        def __init__(self, batches: List[List[Dict[str, Any]]]) -> None:
            self._batches = list(batches)
            self.closed = False
            self.acked: List[Dict[str, Any]] = []
            self.commits = 0

        async def __aenter__(self) -> "_FakeConsumer":
            return self

        async def __aexit__(self, _exc_type: Any, _exc_val: Any, _exc_tb: Any) -> bool:
            await self.close()
            return False

        async def poll(self) -> List[Dict[str, Any]]:
            if self._batches:
                return self._batches.pop(0)
            return []

        async def mark_processed(self, record: Dict[str, Any]) -> None:
            self.acked.append(record)

        async def commit(self) -> None:
            self.commits += 1

        async def close(self) -> None:
            self.closed = True

    class _FakeClient:
        def __init__(self, consumer: _FakeConsumer) -> None:
            self._consumer = consumer
            self.consume_kwargs: Dict[str, Any] = {}

        async def consume(
            self,
            topic: str,
            group_id: str,
            *,
            start: str = "latest",
            partition_id: Any = None,
            max_records: Any = None,
        ) -> _FakeConsumer:
            self.consume_kwargs = {
                "topic": topic,
                "group_id": group_id,
                "start": start,
                "partition_id": partition_id,
                "max_records": max_records,
            }
            return self._consumer

    # 1. Idle poll wait wakes immediately on stop_signal.set() instead of waiting 30s.
    stop = asyncio.Event()
    idle_consumer = _FakeConsumer([])
    idle_client = _FakeClient(idle_consumer)

    async def _noop(_record: Dict[str, Any]) -> None:
        return None

    async def _stop_soon(ev: asyncio.Event) -> None:
        await asyncio.sleep(0.05)
        ev.set()

    start_time = time.monotonic()
    stopper = asyncio.create_task(_stop_soon(stop))
    await run_agent(
        client=idle_client,  # type: ignore[arg-type]
        topic="app.events",
        group_id="g1",
        on_record=_noop,
        poll_idle_sleep_ms=30_000,
        stop_signal=stop,
        partition_id=2,
        max_records=50,
    )
    await stopper
    assert time.monotonic() - start_time < 1.0
    assert idle_consumer.closed is True
    assert idle_client.consume_kwargs["partition_id"] == 2
    assert idle_client.consume_kwargs["max_records"] == 50

    # 2. Retry backoff wakes immediately on stop_signal.set() and does NOT ack
    #    the interrupted record even with ack_on_failed=True.
    stop2 = asyncio.Event()
    retry_consumer = _FakeConsumer([[{"offset": 1, "partition_id": 0, "payload": "x"}]])
    retry_client = _FakeClient(retry_consumer)

    async def _failing_handler(_record: Dict[str, Any]) -> None:
        raise RuntimeError("boom")

    start_time = time.monotonic()
    stopper2 = asyncio.create_task(_stop_soon(stop2))
    await run_agent(
        client=retry_client,  # type: ignore[arg-type]
        topic="app.events",
        group_id="g1",
        on_record=_failing_handler,
        max_attempts=5,
        initial_backoff_ms=30_000,
        max_backoff_ms=60_000,
        ack_on_failed=True,
        stop_signal=stop2,
    )
    await stopper2
    assert time.monotonic() - start_time < 1.0
    assert retry_consumer.closed is True
    assert retry_consumer.acked == []
    assert retry_consumer.commits == 0


@pytest.mark.asyncio
async def test_run_agent_retries_unacked_failure_before_polling_again():
    stop = asyncio.Event()
    first = {"offset": 0, "partition_id": 0}
    second = {"offset": 1, "partition_id": 0}
    third = {"offset": 2, "partition_id": 0}
    polls = 0
    acked: List[int] = []
    commits = 0

    class _FakeConsumer:
        async def __aenter__(self) -> "_FakeConsumer":
            return self

        async def __aexit__(self, *_exc: Any) -> None:
            return None

        async def poll(self) -> List[Dict[str, Any]]:
            nonlocal polls
            polls += 1
            return [first, second, third] if polls == 1 else []

        async def mark_processed(self, record: Dict[str, Any]) -> None:
            acked.append(record["offset"])

        async def commit(self) -> None:
            nonlocal commits
            commits += 1

    class _FakeClient:
        async def consume(self, **_kwargs: Any) -> _FakeConsumer:
            return _FakeConsumer()

    seen: List[int] = []

    async def _handler(record: Dict[str, Any]) -> None:
        seen.append(record["offset"])
        if record["offset"] == 1 and seen.count(1) == 1:
            raise RuntimeError("transient")
        if record["offset"] == 2:
            stop.set()

    await asyncio.wait_for(
        run_agent(
            client=_FakeClient(),  # type: ignore[arg-type]
            topic="app.events",
            group_id="g1",
            on_record=_handler,
            max_attempts=1,
            initial_backoff_ms=1,
            max_backoff_ms=1,
            poll_idle_sleep_ms=1,
            ack_on_failed=False,
            stop_signal=stop,
        ),
        timeout=5,
    )

    assert seen == [0, 1, 1, 2]
    assert acked == [0, 1, 2]
    assert polls == 1
    assert commits == 2
