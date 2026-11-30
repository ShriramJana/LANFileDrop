"""Shared helpers for the test suite."""

from __future__ import annotations

import asyncio
import os


def run(coro, timeout: float = 30.0):
    """Run a coroutine to completion on a fresh event loop.

    The tests use plain ``asyncio.run`` instead of a pytest plugin so the
    suite needs no dependency beyond pytest itself. The timeout turns a
    deadlocked test into a failure instead of a hung test run.
    """
    return asyncio.run(asyncio.wait_for(coro, timeout))


def make_file(path, size: int, seed: int = 1) -> bytes:
    """Write ``size`` deterministic pseudo-random bytes to ``path`` and return them.

    Random content matters: with repetitive data many chunks would share a
    hash, and a test could pass even if chunks were written at wrong offsets.
    """
    import random

    data = random.Random(seed).randbytes(size)
    with open(os.fspath(path), "wb") as fh:
        fh.write(data)
    return data
