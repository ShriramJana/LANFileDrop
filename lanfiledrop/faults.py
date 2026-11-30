"""Fault injection: make a peer misbehave on purpose.

The integrity and robustness features of the downloader can only be
demonstrated if something actually goes wrong, and real LANs fail too rarely
to rely on in a four-minute presentation. These switches make a serving peer
fail in a controlled, repeatable way:

* ``--corrupt-rate P``  flip one byte in a fraction ``P`` of served chunks.
  The receiver must detect each one by its SHA-256 and re-fetch the chunk
  from a different peer.
* ``--die-after N``     exit abruptly after serving ``N`` chunks. The
  receiver must notice the dead connection and reassign that peer's
  in-flight chunks.

Everything here is used only by ``TransferServer`` and only when the flags
are given; a normal peer carries an inert ``FaultInjector``.
"""

from __future__ import annotations

import os
import random
from typing import Callable


def _hard_exit() -> None:
    """Terminate the process immediately, without any cleanup."""
    # os._exit skips all cleanup (no socket shutdown, no atexit handlers), so
    # remote peers observe exactly what they would if the machine lost power
    # or the process was SIGKILLed. sys.exit would close connections politely
    # and make the failure unrealistically easy to detect.
    os._exit(1)


class FaultInjector:
    """Decides when a serving peer corrupts a chunk or dies.

    Invariant: with the default arguments every method is a no-op, so
    production code paths pay nothing for the existence of this class.

    Not thread-safe; called from the event loop only.
    """

    def __init__(
        self,
        corrupt_rate: float = 0.0,
        die_after: int | None = None,
        rng: random.Random | None = None,
        die: Callable[[], None] = _hard_exit,
    ):
        """
        Args:
            corrupt_rate: Probability in [0, 1] that a served chunk is corrupted.
            die_after: Die once this many chunks have been served; None = never.
            rng: Random source; tests pass a seeded one for repeatability.
            die: What "dying" means. The default kills the process; the
                in-process integration tests substitute a function that
                aborts just that peer's sockets.
        """
        if not 0.0 <= corrupt_rate <= 1.0:
            raise ValueError("corrupt_rate must be between 0 and 1")
        if die_after is not None and die_after < 0:
            raise ValueError("die_after must be non-negative")
        self.corrupt_rate = corrupt_rate
        self.die_after = die_after
        self.corrupted = 0
        self.served = 0
        self._rng = rng or random.Random()
        self._die = die

    def maybe_corrupt(self, data: bytes) -> bytes:
        """Return ``data``, or a copy with one byte inverted.

        A single flipped byte is the hardest corruption to notice by any
        means other than a hash: the length is unchanged and the chunk looks
        plausible.
        """
        if not data or self._rng.random() >= self.corrupt_rate:
            return data
        self.corrupted += 1
        damaged = bytearray(data)
        damaged[self._rng.randrange(len(damaged))] ^= 0xFF
        return bytes(damaged)

    def chunk_served(self) -> None:
        """Count one served chunk and die if the configured limit is reached."""
        self.served += 1
        if self.die_after is not None and self.served >= self.die_after:
            self._die()
