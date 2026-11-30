"""Unit tests for TokenBucket."""

import asyncio
import time

import pytest

from lanfiledrop.ratelimit import TokenBucket
from helpers import run


def test_throughput_within_10_percent_of_cap_over_2_seconds():
    rate = 1_000_000  # bytes/s

    async def go():
        bucket = TokenBucket(rate)
        sent = 0
        start = time.monotonic()
        while time.monotonic() - start < 2.0:
            await bucket.acquire(16_384)
            sent += 16_384
        return sent / (time.monotonic() - start)

    measured = run(go())
    assert measured == pytest.approx(rate, rel=0.10)


def test_cap_is_shared_across_concurrent_senders():
    rate = 800_000

    async def go():
        bucket = TokenBucket(rate)
        sent = [0, 0, 0, 0]
        start = time.monotonic()

        async def sender(k):
            while time.monotonic() - start < 1.0:
                await bucket.acquire(8_192)
                sent[k] += 8_192

        await asyncio.gather(*(sender(k) for k in range(4)))
        return sent, time.monotonic() - start

    sent, elapsed = run(go())
    assert sum(sent) / elapsed == pytest.approx(rate, rel=0.10)   # total obeys the cap
    assert min(sent) > 0.8 * max(sent)                           # and is split fairly


def test_request_larger_than_burst_waits_proportionally():
    async def go():
        bucket = TokenBucket(100_000, burst=1_000)
        start = time.monotonic()
        await bucket.acquire(21_000)  # 20,000 over the burst -> about 0.2 s
        return time.monotonic() - start

    assert run(go()) == pytest.approx(0.2, abs=0.08)


def test_idle_time_does_not_accumulate_beyond_burst():
    now = [0.0]

    async def go():
        bucket = TokenBucket(1000, burst=100, clock=lambda: now[0])
        now[0] = 3600.0          # an hour of idleness
        bucket._refill()
        assert bucket._tokens == 100

    run(go())


def test_rejects_non_positive_rate():
    with pytest.raises(ValueError):
        TokenBucket(0)
