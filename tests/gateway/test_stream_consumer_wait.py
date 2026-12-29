"""The turn's stream-consumer task must outwait the session load that precedes the consumer.

A capped wait (the old 200 x 0.05 s budget) expires while the agent is still loading a long
session, so the consumer is created with no drain task and every reply lands as one unstreamed
final message.
"""

import asyncio
from types import SimpleNamespace

import pytest

from gateway.run_turn_runner import run_turn_stream_consumer


@pytest.mark.asyncio
async def test_consumer_created_after_many_polls_still_runs(monkeypatch):
    holder = [None]
    ran = asyncio.Event()
    polls = 0
    real_sleep = asyncio.sleep

    async def counting_sleep(_delay):
        nonlocal polls
        polls += 1
        await real_sleep(0)

    monkeypatch.setattr("gateway.run_turn_runner.asyncio.sleep", counting_sleep)

    async def consume():
        ran.set()

    task = asyncio.create_task(run_turn_stream_consumer(holder, "late-consumer"))
    try:
        for _ in range(5000):
            await real_sleep(0)
            if polls > 220:
                break
        assert polls > 200, "the waiter stopped polling before the old 10 s cap"
        assert not task.done(), "the stream waiter gave up before the consumer was created"
        holder[0] = SimpleNamespace(run=consume)
        await asyncio.wait_for(task, timeout=5)
        assert ran.is_set()
    finally:
        if not task.done():
            task.cancel()


@pytest.mark.asyncio
async def test_waiter_is_cancellable_when_no_consumer_arrives(monkeypatch):
    real_sleep = asyncio.sleep

    async def counting_sleep(_delay):
        await real_sleep(0)

    monkeypatch.setattr("gateway.run_turn_runner.asyncio.sleep", counting_sleep)
    task = asyncio.create_task(run_turn_stream_consumer([None], "no-consumer"))
    for _ in range(50):
        await real_sleep(0)
    assert not task.done()
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
