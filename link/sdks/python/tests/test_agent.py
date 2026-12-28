"""Tests for the run_agent helper — retry + backoff logic."""

import asyncio
import pytest

from kalamdb.agent import _process_one, run_agent


@pytest.mark.asyncio
async def test_process_one_succeeds_on_first_try():
    calls = 0

    async def handler(record):
        nonlocal calls
        calls += 1

    ok = await _process_one(
        {"offset": 1},
        on_record=handler,
        on_failed=None,
        max_attempts=3,
        initial_backoff_ms=10,
        max_backoff_ms=50,
        multiplier=2.0,
    )
    assert ok is True
    assert calls == 1


@pytest.mark.asyncio
async def test_process_one_retries_on_failure():
    attempts = 0

    async def flaky(record):
        nonlocal attempts
        attempts += 1
        if attempts < 3:
            raise RuntimeError("transient")

    ok = await _process_one(
        {"offset": 1},
        on_record=flaky,
        on_failed=None,
        max_attempts=5,
        initial_backoff_ms=1,
        max_backoff_ms=10,
        multiplier=2.0,
    )
    assert ok is True
    assert attempts == 3


@pytest.mark.asyncio
async def test_process_one_gives_up_and_calls_on_failed():
    failed_calls = []

    async def always_fail(record):
        raise RuntimeError("permanent")

    async def on_failed(record, error):
        failed_calls.append((record, error))

    ok = await _process_one(
        {"offset": 42},
        on_record=always_fail,
        on_failed=on_failed,
        max_attempts=2,
        initial_backoff_ms=1,
        max_backoff_ms=10,
        multiplier=2.0,
    )
    assert ok is False
    assert len(failed_calls) == 1
    assert failed_calls[0][0]["offset"] == 42
    assert isinstance(failed_calls[0][1], RuntimeError)


class _FakeConsumer:
    """Mirrors the real consumer: cumulative commits, position moves on poll."""

    def __init__(self, batches):
        self.batches = list(batches)
        self.highest = None
        self.commits = []

    async def __aenter__(self):
        return self

    async def __aexit__(self, *_exc):
        return None

    async def poll(self):
        return [{"offset": o} for o in self.batches.pop(0)] if self.batches else []

    async def mark_processed(self, record):
        self.highest = max(self.highest or 0, record["offset"])

    async def commit(self):
        self.commits.append(self.highest)


class _FakeClient:
    def __init__(self, consumer):
        self.consumer = consumer

    async def consume(self, **_kwargs):
        return self.consumer


async def _run(consumer, on_record, stop, **kwargs):
    await asyncio.wait_for(
        run_agent(
            client=_FakeClient(consumer),
            topic="t",
            group_id="g",
            on_record=on_record,
            max_attempts=1,
            max_backoff_ms=1,
            poll_idle_sleep_ms=1,
            stop_signal=stop,
            **kwargs,
        ),
        5,
    )


@pytest.mark.asyncio
async def test_run_agent_never_commits_past_unacked_failure():
    consumer = _FakeConsumer([[0, 1, 2], [3, 4, 5]])
    stop = asyncio.Event()
    failures = 0

    async def handler(record):
        nonlocal failures
        if record["offset"] == 1:
            failures += 1
            if failures == 3:
                stop.set()
            raise RuntimeError("permanent")

    await _run(consumer, handler, stop, ack_on_failed=False)
    assert consumer.commits == [0]


@pytest.mark.asyncio
async def test_run_agent_resumes_in_order_after_held_record_recovers():
    consumer = _FakeConsumer([[0, 1, 2], [3]])
    stop = asyncio.Event()
    done = []
    failed_once = False

    async def handler(record):
        nonlocal failed_once
        if record["offset"] == 1 and not failed_once:
            failed_once = True
            raise RuntimeError("transient")
        done.append(record["offset"])
        if record["offset"] == 3:
            stop.set()

    await _run(consumer, handler, stop, ack_on_failed=False)
    assert done == [0, 1, 2, 3]
    assert consumer.commits == [0, 2, 3]
