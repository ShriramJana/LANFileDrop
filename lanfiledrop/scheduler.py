"""DownloadScheduler: decides which chunk to request from which peer.

This module is the core algorithm of the project. It contains no I/O at all:
it is a state machine that is *told* what happened (a chunk arrived, a hash
failed, a peer died, time passed) and *asked* what to do next. ``download.py``
performs the actual network and disk operations and reports back here.
Keeping the policy free of sockets and clocks is what makes every rule below
unit-testable in microseconds with a fake clock.

Scheduling policy
=================

The downloader runs ``pipeline`` request slots per connected peer. Whenever
a slot is free it calls ``next_chunk(peer_id)``. The scheduler answers with
a chunk index chosen as follows.

1. **Candidates.** A chunk is a candidate for this peer if all hold:

   * we do not have it yet,
   * it is not already requested from anyone (not *in flight*),
   * the peer has it, according to its BITFIELD plus later HAVE messages,
   * the peer has not previously sent us a corrupt copy of it.

2. **Choice among candidates.**

   * ``random``: pick uniformly at random. Random order spreads requests
     over the whole file, so several downloaders pulling from one seeder end
     up holding *different* chunks and can then trade them. Sequential
     order would make every downloader hold the same prefix and leave them
     nothing to offer each other.
   * ``rarest`` (default): pick the candidate that the fewest connected
     peers hold, breaking ties at random. When every source is a full
     seeder all counts are equal and this is exactly the random policy.
     In a mixed swarm it asks a seeder for the chunks nobody else has yet,
     which replicates rare chunks first and so maximises what peers can
     serve one another.

3. **Endgame mode.** If the peer has no candidate, but fewer than
   ``ENDGAME_THRESHOLD`` chunks remain and some of them are in flight with a
   *different* peer, the scheduler issues a duplicate request for one of
   them. Whichever valid copy arrives first wins; the other is discarded.
   Without this, the last chunks of a download wait on whichever peer
   happens to be slowest while every other peer sits idle. Duplicates are
   limited to the last few chunks, and to one extra copy each, because
   every duplicate spends upload capacity twice.

Failure handling
================

``on_chunk_bad`` (hash mismatch)
    The copy is discarded and the chunk returns to the pending pool. The
    sender is recorded in ``excluded[index]`` so the retry goes to a
    *different* peer, and it receives a strike. At ``MAX_STRIKES`` strikes
    the peer is dropped for the rest of the download. One bad chunk can be
    a transient memory or disk error; three is a pattern.

Timeouts (``expire``)
    Every in-flight request carries a deadline of ``request_timeout``
    seconds. The deadline is *pushed forward whenever response data arrives
    from that peer* (``touch``; the connection reports each completed frame
    and each 64 KiB slice of a chunk in transit), so it measures silence, not
    total duration: a chunk trickling in over a rate-limited link is healthy,
    and requests queued behind it in the pipeline must not be punished for
    waiting their turn. A watchdog calls ``expire()`` periodically. When any
    of a peer's requests passes its deadline, *all* of that peer's
    outstanding requests return to the pending pool together, so one period
    of silence counts as exactly one timeout. ``MAX_TIMEOUTS`` consecutive
    timeouts mark the peer dead.

``on_peer_dead`` (socket error, strike-out, or repeated timeouts)
    All of the peer's in-flight chunks return to the pending pool at once
    and the peer is never selected again in this download.

Termination
===========

* Success: ``finished`` becomes true when every chunk is done.
* Failure: ``can_progress()`` becomes false when nothing is in flight and no
  live peer can supply any missing chunk. The driver reports an error if
  that persists (30 s by default) rather than hanging forever.

Because a chunk only leaves the pending pool by being requested, and every
request ends in exactly one of {ok, bad, unavailable, timeout, peer dead},
each of which either completes the chunk or returns it to the pool, no chunk
can be lost or left permanently "in flight".
"""

from __future__ import annotations

import random
import time
from typing import Callable

from .bitfield import Bitfield

REQUEST_TIMEOUT = 5.0   # seconds of silence before an in-flight request is given up
MAX_TIMEOUTS = 3        # consecutive timeouts before a peer is declared dead
MAX_STRIKES = 3         # corrupt chunks before a peer is dropped
ENDGAME_THRESHOLD = 4   # endgame applies when fewer than this many chunks remain
ENDGAME_MAX_HOLDERS = 2  # original request + at most one duplicate

POLICIES = ("rarest", "random")


class DownloadScheduler:
    """Chunk assignment state machine for one download.

    State:
        done        Bitfield of chunks verified and stored.
        in_flight   ``index -> {peer_id: deadline}``. Usually one peer per
                    chunk; two during endgame.
        peer_has    ``peer_id -> Bitfield`` of what each live peer holds.
        excluded    ``index -> {peer_id}`` peers that sent a bad copy.
        strikes     ``peer_id -> count`` of bad chunks received.
        dead        ``peer_id -> reason`` peers dropped for this download.

    Derived state kept incrementally for speed:
        _pending       chunks that are neither done nor in flight.
        _assigned      ``peer_id -> {index}``, the inverse of ``in_flight``.
        _availability  per chunk, how many live peers hold it (rarest-first).

    Invariants:
        * Every chunk is in exactly one of: done, in_flight, _pending.
        * A dead peer appears in no ``in_flight`` entry and is never
          returned a chunk.
        * ``next_chunk(p)`` only returns chunks ``p`` holds.

    Not thread-safe: all calls come from the download's event loop.
    """

    def __init__(
        self,
        num_chunks: int,
        *,
        done: Bitfield | None = None,
        policy: str = "rarest",
        request_timeout: float = REQUEST_TIMEOUT,
        rng: random.Random | None = None,
        clock: Callable[[], float] = time.monotonic,
    ):
        """
        Args:
            num_chunks: Total chunks in the file.
            done: Chunks already on disk when resuming; None = start empty.
            policy: ``"rarest"`` or ``"random"`` (see module docstring).
            request_timeout: Seconds of silence tolerated per request.
            rng: Random source; tests pass a seeded one.
            clock: Monotonic time source; tests pass a fake.
        """
        if policy not in POLICIES:
            raise ValueError(f"unknown policy {policy!r}")
        self.num_chunks = num_chunks
        self.policy = policy
        self.request_timeout = request_timeout
        self._rng = rng or random.Random()
        self._clock = clock

        self.done = Bitfield(num_chunks)
        if done is not None:
            for i in range(num_chunks):
                if done.has(i):
                    self.done.set(i)
        self.in_flight: dict[int, dict[str, float]] = {}
        self.peer_has: dict[str, Bitfield] = {}
        self.excluded: dict[int, set[str]] = {}
        self.strikes: dict[str, int] = {}
        self.dead: dict[str, str] = {}

        self._pending: set[int] = set(self.done.missing())
        self._assigned: dict[str, set[int]] = {}
        self._availability = [0] * num_chunks
        self._timeouts: dict[str, int] = {}

    # ------------------------------------------------------------------
    # Status
    # ------------------------------------------------------------------

    @property
    def finished(self) -> bool:
        """True once every chunk is verified and stored."""
        return self.done.is_complete()

    @property
    def remaining(self) -> int:
        """Chunks not yet done (pending or in flight)."""
        return self.num_chunks - self.done.count()

    def is_live(self, peer_id: str) -> bool:
        """True if the peer is connected and has not been dropped."""
        return peer_id in self.peer_has

    def live_peers(self) -> list[str]:
        """IDs of the peers currently usable as sources."""
        return list(self.peer_has)

    def can_progress(self) -> bool:
        """True if the download can still advance with the peers we have.

        False means every missing chunk is unobtainable right now: no live
        peer holds it, or the only holders already sent us a bad copy.
        """
        if self.finished or self.in_flight:
            return True
        return any(self._obtainable(index, peer) for index in self._pending for peer in self.peer_has)

    def _obtainable(self, index: int, peer_id: str) -> bool:
        """True if ``peer_id`` holds ``index`` and has not already sent a corrupt copy of it."""
        return self.peer_has[peer_id].has(index) and peer_id not in self.excluded.get(index, ())

    # ------------------------------------------------------------------
    # Peer knowledge
    # ------------------------------------------------------------------

    def add_peer(self, peer_id: str, bitfield: Bitfield) -> bool:
        """Register a connected peer and what it holds.

        Returns:
            False (and does nothing) if the peer was dropped earlier in this
            download, or its bitfield is for a different number of chunks.
        """
        if peer_id in self.dead or peer_id in self.peer_has or len(bitfield) != self.num_chunks:
            return False
        own = Bitfield.from_bytes(self.num_chunks, bitfield.to_bytes())  # private copy
        self.peer_has[peer_id] = own
        self._assigned[peer_id] = set()
        for i in range(self.num_chunks):
            if own.has(i):
                self._availability[i] += 1
        return True

    def peer_have(self, peer_id: str, index: int) -> None:
        """Record a HAVE: ``peer_id`` now holds chunk ``index``."""
        has = self.peer_has.get(peer_id)
        if has is not None and 0 <= index < self.num_chunks and not has.has(index):
            has.set(index)
            self._availability[index] += 1

    def peer_lacks(self, peer_id: str, index: int) -> None:
        """The peer answered NO_CHUNK: correct our view and release the request.

        Not a strike: a peer legitimately loses a chunk if its copy fails
        re-verification, and our bitfield for it can simply be stale.
        """
        has = self.peer_has.get(peer_id)
        if has is not None and has.has(index):
            has.clear(index)
            self._availability[index] -= 1
        self._release(index, peer_id)

    # ------------------------------------------------------------------
    # Assignment
    # ------------------------------------------------------------------

    def next_chunk(self, peer_id: str) -> int | None:
        """Choose the next chunk to request from ``peer_id`` and mark it in flight.

        Returns:
            A chunk index, or None if this peer has nothing useful right now
            (the caller waits for a state change and asks again).
        """
        has = self.peer_has.get(peer_id)
        if has is None:  # unknown or dead peer
            return None

        # Step 1: candidates (see module docstring). Iterating the pending
        # set is O(chunks not yet started), which shrinks as the download
        # proceeds; for a 200-chunk file this is negligible.
        candidates = [i for i in self._pending if self._obtainable(i, peer_id)]

        if candidates:
            index = self._choose(candidates)
        else:
            # Step 3: nothing fresh for this peer; maybe duplicate an
            # in-flight chunk if the download is nearly over.
            index = self._endgame_choice(peer_id)
            if index is None:
                return None

        self._pending.discard(index)
        self.in_flight.setdefault(index, {})[peer_id] = self._clock() + self.request_timeout
        self._assigned[peer_id].add(index)
        return index

    def _choose(self, candidates: list[int]) -> int:
        """Step 2: apply the piece-selection policy."""
        if self.policy == "rarest":
            fewest = min(self._availability[i] for i in candidates)
            candidates = [i for i in candidates if self._availability[i] == fewest]
        # Random choice (the whole policy for "random", the tie-break for
        # "rarest") keeps concurrent downloaders from all picking chunk 0.
        return self._rng.choice(candidates)

    def _endgame_choice(self, peer_id: str) -> int | None:
        """Step 3: an in-flight chunk to duplicate on ``peer_id``, or None if endgame does not apply."""
        if self.remaining >= ENDGAME_THRESHOLD:
            return None
        duplicable = [
            index
            for index, holders in self.in_flight.items()
            if peer_id not in holders
            and len(holders) < ENDGAME_MAX_HOLDERS
            and self._obtainable(index, peer_id)
        ]
        return self._rng.choice(duplicable) if duplicable else None

    def _release(self, index: int, peer_id: str) -> None:
        """Remove one (chunk, peer) request; requeue the chunk if nobody else has it in flight."""
        self._assigned.get(peer_id, set()).discard(index)
        holders = self.in_flight.get(index)
        if holders is None:
            return
        holders.pop(peer_id, None)
        if not holders:
            del self.in_flight[index]
            if not self.done.has(index):
                self._pending.add(index)

    # ------------------------------------------------------------------
    # Events
    # ------------------------------------------------------------------

    def on_chunk_ok(self, index: int, peer_id: str) -> list[str]:
        """A verified copy of ``index`` arrived from ``peer_id``.

        Returns:
            Other peers that still have this chunk in flight (endgame
            duplicates). Their requests are now pointless; the caller should
            abandon them.
        """
        self._timeouts[peer_id] = 0  # the peer is clearly responsive
        holders = self.in_flight.pop(index, {})
        for holder in holders:
            self._assigned.get(holder, set()).discard(index)
        self._assigned.get(peer_id, set()).discard(index)
        self._pending.discard(index)
        if not self.done.has(index):
            self.done.set(index)
        return [holder for holder in holders if holder != peer_id]

    def on_chunk_bad(self, index: int, peer_id: str) -> bool:
        """A copy of ``index`` from ``peer_id`` failed its hash check.

        Returns:
            True if this was the peer's final strike and it has been dropped.
        """
        self._timeouts[peer_id] = 0  # it answered, even if wrongly
        self.excluded.setdefault(index, set()).add(peer_id)
        self._release(index, peer_id)
        self.strikes[peer_id] = self.strikes.get(peer_id, 0) + 1
        if self.strikes[peer_id] >= MAX_STRIKES:
            self.on_peer_dead(peer_id, f"sent {MAX_STRIKES} corrupt chunks")
            return True
        return False

    def on_peer_dead(self, peer_id: str, reason: str = "connection lost") -> list[int]:
        """Drop a peer for the rest of the download and requeue its requests.

        Returns:
            The chunk indices that were in flight with the peer.
        """
        has = self.peer_has.pop(peer_id, None)
        if has is None:
            return []
        self.dead[peer_id] = reason
        for i in range(self.num_chunks):
            if has.has(i):
                self._availability[i] -= 1
        orphaned = sorted(self._assigned.pop(peer_id, set()))
        for index in orphaned:
            self._release(index, peer_id)
        return orphaned

    def touch(self, peer_id: str) -> None:
        """Response data arrived from ``peer_id``: push all its deadlines forward."""
        deadline = self._clock() + self.request_timeout
        for index in self._assigned.get(peer_id, ()):
            self.in_flight[index][peer_id] = deadline

    def expire(self) -> tuple[list[tuple[int, str]], list[str]]:
        """Watchdog step: requeue requests whose deadline has passed.

        Returns:
            ``(expired, newly_dead)`` where ``expired`` lists the
            ``(index, peer_id)`` requests given up on, and ``newly_dead`` the
            peers that just reached ``MAX_TIMEOUTS`` consecutive timeouts.
        """
        now = self._clock()
        silent = sorted({
            peer_id
            for holders in self.in_flight.values()
            for peer_id, deadline in holders.items()
            if deadline <= now
        })
        # A peer with one overdue request has sent nothing for a full timeout
        # period, so every request it holds is given up at once. Expiring
        # them one by one could spread a single silence over two watchdog
        # passes and count it as two timeouts.
        expired = [(index, peer_id) for peer_id in silent for index in sorted(self._assigned[peer_id])]
        for index, peer_id in expired:
            self._release(index, peer_id)

        newly_dead: list[str] = []
        for peer_id in silent:
            self._timeouts[peer_id] = self._timeouts.get(peer_id, 0) + 1
            if self._timeouts[peer_id] >= MAX_TIMEOUTS:
                self.on_peer_dead(peer_id, f"{MAX_TIMEOUTS} consecutive timeouts")
                newly_dead.append(peer_id)
        return expired, newly_dead
