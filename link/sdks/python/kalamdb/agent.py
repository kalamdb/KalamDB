"""High-level agent runner for Kafka-style topic consumption.

Handles the polling loop, retries, backoff, and commits so your callback only
has to process each record.
"""

from __future__ import annotations

import asyncio
import logging
import math
from typing import Any, Awaitable, Callable, Optional

from ._native import KalamClient

_log = logging.getLogger("kalamdb.agent")


async def _sleep_or_stop(seconds: float, stop_signal: Optional[asyncio.Event]) -> bool:
    """Sleep for up to ``seconds``, waking immediately if ``stop_signal`` is set.

    Returns ``True`` when the stop signal fired.
    """
    if stop_signal is None:
        if seconds > 0:
            await asyncio.sleep(seconds)
        return False
    if stop_signal.is_set():
        return True
    if seconds <= 0:
        return stop_signal.is_set()
    try:
        await asyncio.wait_for(stop_signal.wait(), timeout=seconds)
        return True
    except asyncio.TimeoutError:
        return stop_signal.is_set()


async def run_agent(
    *,
    client: KalamClient,
    topic: str,
    group_id: str,
    on_record: Callable[[dict[str, Any]], Awaitable[None]],
    on_failed: Optional[Callable[[dict[str, Any], Exception], Awaitable[None]]] = None,
    start: str = "latest",
    partition_id: Optional[int] = None,
    max_records: Optional[int] = None,
    max_attempts: int = 3,
    initial_backoff_ms: int = 250,
    max_backoff_ms: int = 2000,
    multiplier: float = 2.0,
    poll_idle_sleep_ms: int = 500,
    ack_on_failed: bool = True,
    stop_signal: Optional[asyncio.Event] = None,
) -> None:
    """Run an agent loop that consumes a topic and processes each record.

    Args:
        client: Connected KalamClient.
        topic: Topic to consume from.
        group_id: Consumer group id (tracks per-group offsets).
        on_record: Async callback for each record. Raise to trigger retry.
        on_failed: Optional callback invoked when a record exhausts retries.
        start: Where to start reading: "earliest" or "latest" (default "latest").
        partition_id: Optional partition index (default 0).
        max_records: Optional maximum records fetched per poll batch.
        max_attempts: Max attempts per record before giving up (default 3, must be >= 1).
        initial_backoff_ms: Initial retry delay in ms (default 250).
        max_backoff_ms: Maximum retry delay in ms (default 2000).
        multiplier: Backoff multiplier per retry (default 2.0, must be >= 1.0).
        poll_idle_sleep_ms: Sleep when no records are available (default 500).
        ack_on_failed: If True, commit offset even on permanent failure.
            If False, the failed record is never committed. Commits are
            cumulative, so the loop holds it and the rest of its batch, and
            retries them before polling for newer records. `on_failed` runs
            each time the record exhausts `max_attempts`.
        stop_signal: Optional asyncio.Event — loop exits promptly when set.

    Example:
        async def handle(record):
            summary = await llm.summarize(record["payload"])
            await save_summary(record["message_id"], summary)

        await run_agent(
            client=client,
            topic="blog.posts",
            group_id="summarizer-v1",
            on_record=handle,
            start="earliest",
        )
    """
    if max_attempts < 1:
        raise ValueError(f"max_attempts must be >= 1, got {max_attempts}")
    if initial_backoff_ms < 0 or max_backoff_ms < 0 or poll_idle_sleep_ms < 0:
        raise ValueError("backoff and poll sleep durations must be non-negative")
    if not math.isfinite(multiplier) or multiplier < 1.0:
        raise ValueError(f"multiplier must be a finite number >= 1.0, got {multiplier}")

    idle_sleep_s = poll_idle_sleep_ms / 1000.0
    retry_delay_ms = max(initial_backoff_ms, poll_idle_sleep_ms)
    retry_delay_cap_ms = max(max_backoff_ms, retry_delay_ms)

    async with await client.consume(
        topic=topic,
        group_id=group_id,
        start=start,
        partition_id=partition_id,
        max_records=max_records,
    ) as consumer:
        consecutive_poll_errors = 0
        poll_error_delay_ms = retry_delay_ms
        pending: list[dict[str, Any]] = []
        while True:
            if stop_signal is not None and stop_signal.is_set():
                _log.info("run_agent stopping (signal)")
                return

            if pending:
                records, pending = pending, []
            else:
                try:
                    records = await consumer.poll()
                except Exception as e:
                    consecutive_poll_errors += 1
                    _log.error("poll failed (attempt %d): %s", consecutive_poll_errors, e)
                    if await _sleep_or_stop(poll_error_delay_ms / 1000.0, stop_signal):
                        _log.info("run_agent stopping (signal)")
                        return
                    poll_error_delay_ms = min(
                        int(poll_error_delay_ms * multiplier), retry_delay_cap_ms
                    )
                    continue
                consecutive_poll_errors = 0
                poll_error_delay_ms = retry_delay_ms

            if not records:
                if await _sleep_or_stop(idle_sleep_s, stop_signal):
                    _log.info("run_agent stopping (signal)")
                    return
                continue

            any_marked = False
            for index, record in enumerate(records):
                if stop_signal is not None and stop_signal.is_set():
                    break
                success = await _process_one(
                    record,
                    on_record=on_record,
                    on_failed=on_failed,
                    max_attempts=max_attempts,
                    initial_backoff_ms=initial_backoff_ms,
                    max_backoff_ms=max_backoff_ms,
                    multiplier=multiplier,
                    stop_signal=stop_signal,
                )
                if not success and stop_signal is not None and stop_signal.is_set():
                    # Shutdown interrupted retries — do not ack this record so
                    # it can be redelivered on restart.
                    break
                if success or ack_on_failed:
                    await consumer.mark_processed(record)
                    any_marked = True
                else:
                    # Committing any later offset would also ack this record,
                    # so hold it and everything after it.
                    pending = records[index:]
                    break

            if any_marked:
                try:
                    await consumer.commit()
                except Exception as e:
                    _log.error("commit failed: %s", e)

            if pending and await _sleep_or_stop(max_backoff_ms / 1000.0, stop_signal):
                _log.info("run_agent stopping (signal)")
                return


async def _process_one(
    record: dict[str, Any],
    *,
    on_record: Callable[[dict[str, Any]], Awaitable[None]],
    on_failed: Optional[Callable[[dict[str, Any], Exception], Awaitable[None]]],
    max_attempts: int,
    initial_backoff_ms: int,
    max_backoff_ms: int,
    multiplier: float,
    stop_signal: Optional[asyncio.Event] = None,
) -> bool:
    """Process a single record with retry. Returns True if eventually ok."""
    backoff_ms = initial_backoff_ms
    last_error: Optional[Exception] = None

    for attempt in range(1, max_attempts + 1):
        try:
            await on_record(record)
            return True
        except Exception as e:
            last_error = e
            _log.warning(
                "record offset=%s attempt %d/%d failed: %s",
                record.get("offset"),
                attempt,
                max_attempts,
                e,
            )
            if attempt < max_attempts:
                if await _sleep_or_stop(backoff_ms / 1000.0, stop_signal):
                    return False
                backoff_ms = min(int(backoff_ms * multiplier), max_backoff_ms)

    if on_failed is not None and last_error is not None:
        try:
            await on_failed(record, last_error)
        except Exception as e:
            _log.error("on_failed callback raised: %s", e)

    return False
