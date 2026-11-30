"""Logging for LAN File Drop: human-readable diagnostics and a machine-readable event log.

Two separate channels exist because they have two separate audiences:

* ``logging`` (stderr) is for a person watching a terminal. ``-v`` raises it
  to DEBUG.
* ``EventLog`` writes one JSON object per line to the file given by ``--log``.
  The benchmark harness (``bench/run_bench.py``) and the integration tests
  read this file to learn *what happened*: how long the download took, which
  peer supplied each chunk, how many corrupted chunks were rejected. Parsing
  structured events is far more robust than scraping progress text.

Event line format (every line is a complete JSON object)::

    {"t": 1764489600.123456, "peer": "8f3c1a2e", "event": "chunk_ok",
     "index": 17, "source": "b71d09aa", "bytes": 1048576}

``t`` is wall-clock seconds since the epoch so that logs from different
containers can be merged onto one timeline; ``peer`` is the writer's peer_id.
"""

from __future__ import annotations

import json
import logging
import sys
import time
from typing import IO, Any

# One shared logger namespace so `-v` can switch the whole package at once.
logger = logging.getLogger("lanfiledrop")


def setup_logging(verbose: bool = False) -> None:
    """Configure stderr diagnostics.

    Args:
        verbose: True selects DEBUG (per-chunk and per-datagram detail);
            otherwise WARNING, which keeps the progress line readable.
    """
    logging.basicConfig(
        level=logging.DEBUG if verbose else logging.WARNING,
        format="%(asctime)s %(levelname)-7s %(name)s: %(message)s",
        datefmt="%H:%M:%S",
        stream=sys.stderr,
    )


class EventLog:
    """Append-only JSON-lines event sink.

    Responsibility: give every component a single cheap ``emit()`` call for
    recording protocol-level events.

    Invariants:
        * Each ``emit`` writes exactly one line and flushes it. Flushing per
          event matters: the kill-peer experiment terminates processes with
          ``os._exit`` / ``docker kill``, and buffered events would be lost.
        * With no path configured the log is a no-op, so callers never need
          to check whether logging is enabled.
        * Events are also kept in memory when ``keep`` is set; the integration
          tests use this to assert on behaviour without touching the disk.

    Concurrency: used only from the peer's single event-loop thread, so no
    locking is needed.
    """

    def __init__(self, path: str | None = None, peer_id: str = "", keep: bool = False):
        """Args:
            path: File to append events to, or None to write no file.
            peer_id: Recorded in every event as ``peer``.
            keep: Also retain every record in ``records`` (used by tests).
        """
        self.peer_id = peer_id
        self.records: list[dict[str, Any]] = []
        self._keep = keep
        # Line buffering (buffering=1) is a second safeguard on top of the
        # explicit flush below.
        self._file: IO[str] | None = open(path, "a", buffering=1, encoding="utf-8") if path else None

    def emit(self, event: str, **fields: Any) -> None:
        """Record one event.

        Args:
            event: Short snake_case event name, e.g. ``"chunk_ok"``.
            **fields: JSON-serialisable details for this event.
        """
        if self._file is None and not self._keep:
            return
        record = {"t": round(time.time(), 6), "peer": self.peer_id, "event": event, **fields}
        if self._keep:
            self.records.append(record)
        if self._file is not None:
            self._file.write(json.dumps(record, separators=(",", ":")) + "\n")
            self._file.flush()

    def count(self, event: str) -> int:
        """Number of in-memory records with this event name (tests only)."""
        return sum(1 for r in self.records if r["event"] == event)

    def close(self) -> None:
        """Close the underlying file; further ``emit`` calls become no-ops."""
        if self._file is not None:
            self._file.close()
            self._file = None


def read_events(path: str) -> list[dict[str, Any]]:
    """Load an event log written by ``EventLog``.

    A process killed mid-write can leave a truncated final line, so lines
    that do not parse are skipped rather than treated as fatal.
    """
    events: list[dict[str, Any]] = []
    with open(path, encoding="utf-8") as fh:
        for line in fh:
            line = line.strip()
            if not line:
                continue
            try:
                events.append(json.loads(line))
            except json.JSONDecodeError:
                continue
    return events
