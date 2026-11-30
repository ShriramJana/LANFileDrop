"""TokenBucket: an upload rate cap shared by all of a peer's connections.

Why this exists: on a single machine or a Docker bridge network the "links"
between peers are effectively infinitely fast, so one seeder can saturate a
downloader on its own and adding more seeders shows no benefit. Capping each
peer's upload rate (``--upload-limit 10MB``) recreates the situation the
project is about, where each source has a limited uplink and the only way to
download faster is to pull from several sources at once.

Algorithm (token bucket):

* Tokens are bytes of permission to send. They accrue continuously at
  ``rate`` bytes per second, up to a ceiling of ``burst``.
* Sending ``n`` bytes costs ``n`` tokens. If the bucket goes negative the
  sender sleeps exactly long enough for the deficit to refill.

The long-run throughput is therefore ``rate``, and at most ``burst`` extra
bytes can ever be sent ahead of schedule.
"""

from __future__ import annotations

import asyncio
import time
from typing import Callable


class TokenBucket:
    """Asynchronous token bucket.

    One instance is shared by every connection of a ``TransferServer``, so
    the cap applies to the peer's *total* upload rate, like a real uplink,
    and not to each connection separately.

    Invariants:
        * ``_tokens <= burst`` always.
        * Waiters are served strictly in arrival order (the lock is FIFO),
          so concurrent connections share the rate fairly.

    Concurrency: safe for any number of coroutines on one event loop.
    """

    def __init__(self, rate: float, burst: float | None = None, clock: Callable[[], float] = time.monotonic):
        """
        Args:
            rate: Sustained limit in bytes per second (must be positive).
            burst: Bucket capacity in bytes. Defaults to 50 ms worth of
                traffic: small enough that measured throughput stays within
                a few percent of ``rate`` even over a short transfer.
            clock: Monotonic time source; injectable for tests.
        """
        if rate <= 0:
            raise ValueError("rate must be positive")
        self.rate = float(rate)
        self.burst = float(burst) if burst is not None else self.rate * 0.05
        self._clock = clock
        self._tokens = self.burst
        self._last = clock()
        self._lock = asyncio.Lock()

    def _refill(self) -> None:
        """Credit the tokens earned since the last call, capped at ``burst``."""
        now = self._clock()
        self._tokens = min(self.burst, self._tokens + (now - self._last) * self.rate)
        self._last = now

    async def acquire(self, n: int) -> None:
        """Wait until ``n`` bytes may be sent.

        The tokens are taken immediately and the caller then sleeps off any
        deficit *while still holding the lock*. Holding the lock is what
        makes the limit global: a second connection cannot start spending
        until the first one's debt has been repaid by the passage of time.

        ``n`` may exceed ``burst``; the call simply waits proportionally
        longer. Callers nevertheless send in small slices so that several
        connections interleave smoothly instead of taking turns in
        chunk-sized bursts.
        """
        async with self._lock:
            self._refill()
            self._tokens -= n
            if self._tokens < 0:
                await asyncio.sleep(-self._tokens / self.rate)
