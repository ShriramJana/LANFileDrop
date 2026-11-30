"""PeerTable: what this peer currently believes about the other peers on the LAN.

The table is the hand-off point between the two halves of the system:

    discovery (UDP)  --writes-->  PeerTable  --read by-->  download (TCP)

``DiscoveryService`` records every ANNOUNCE it hears; the downloader asks
"who advertises this file?" and opens TCP connections to the answers.

Data structure::

    dict[peer_id -> PeerInfo(ip, tcp_port, last_seen,
                             files: dict[file_id -> FileAd])]

Keying by ``peer_id`` rather than by IP address lets several peers share one
IP (several processes on one laptop, as in the quick-start demo) and lets a
restarted peer, which generates a new id, be treated as a new peer.

The table is *soft state*: nothing is ever explicitly removed by a message.
Entries simply expire when their announcements stop, which is the only
approach that works when peers can vanish without saying goodbye.
"""

from __future__ import annotations

import time
from dataclasses import dataclass, field
from typing import Any, Callable

# Three missed 2-second announce intervals. One or two lost datagrams are
# normal for UDP broadcast (especially on Wi-Fi) and must not evict a peer.
PEER_TTL = 6.0
MIN_ID_PREFIX = 8  # shortest file_id prefix accepted in a lookup


@dataclass
class FileAd:
    """One file a remote peer advertises, as stated in its ANNOUNCE."""

    file_id: str
    name: str
    size: int
    chunks_total: int
    chunks_have: int
    last_seen: float


@dataclass
class PeerInfo:
    """A remote peer and the files it advertises."""

    peer_id: str
    ip: str
    tcp_port: int
    last_seen: float
    files: dict[str, FileAd] = field(default_factory=dict)


def _valid_ad(ad: Any) -> bool:
    """Structural check of one entry of an ANNOUNCE ``files`` list.

    Announcements arrive from the network and are therefore untrusted; a
    malformed entry is skipped rather than allowed to raise.
    """
    if not isinstance(ad, dict):
        return False
    ints = [ad.get("size"), ad.get("chunks_total"), ad.get("chunks_have")]
    return (
        isinstance(ad.get("file_id"), str)
        and len(ad["file_id"]) == 64
        and isinstance(ad.get("name"), str)
        and all(isinstance(v, int) and not isinstance(v, bool) and v >= 0 for v in ints)
    )


class PeerTable:
    """Soft-state registry of discovered peers.

    Invariants:
        * A peer present in the table was heard from within the last ``ttl``
          seconds, as of the most recent ``expire`` call.
        * Likewise for each individual file advertisement (see ``update``).

    Not thread-safe; used from the event loop only. The clock is injectable
    so expiry can be unit-tested without sleeping.
    """

    def __init__(self, ttl: float = PEER_TTL, clock: Callable[[], float] = time.monotonic):
        """Args:
            ttl: Seconds without an ANNOUNCE before an entry expires.
            clock: Monotonic time source.
        """
        self._ttl = ttl
        self._clock = clock
        self._peers: dict[str, PeerInfo] = {}

    def update(self, peer_id: str, ip: str, tcp_port: int, files: list[Any]) -> bool:
        """Record an ANNOUNCE.

        Args:
            peer_id: Announcing peer's id (from the datagram payload).
            ip: The datagram's *source address*. The payload is never trusted
                for the address: the source address is what actually routes
                back to the sender, and a peer cannot know how others see it.
            tcp_port: The peer's transfer port.
            files: The ``files`` list from the datagram.

        Returns:
            True if this peer was not previously known.

        File ads are merged, not replaced. A peer sharing many files splits
        its list over several datagrams, so one datagram carries only a
        subset; replacing would make the other files flicker in and out.
        Ads that stop being refreshed age out individually in ``expire``.
        """
        now = self._clock()
        peer = self._peers.get(peer_id)
        is_new = peer is None
        if peer is None:
            peer = self._peers[peer_id] = PeerInfo(peer_id, ip, tcp_port, now)
        peer.ip, peer.tcp_port, peer.last_seen = ip, tcp_port, now
        for ad in files:
            if _valid_ad(ad):
                peer.files[ad["file_id"]] = FileAd(
                    ad["file_id"], ad["name"], ad["size"], ad["chunks_total"], ad["chunks_have"], now
                )
        return is_new

    def expire(self) -> list[str]:
        """Drop peers and file ads not refreshed within the TTL.

        Returns:
            The peer_ids that were removed.

        Expiry is only a hint for *choosing* peers. A download in progress
        learns that a peer died much sooner and more reliably from its TCP
        connection (reset or timeout).
        """
        cutoff = self._clock() - self._ttl
        dead = [pid for pid, peer in self._peers.items() if peer.last_seen < cutoff]
        for pid in dead:
            del self._peers[pid]
        for peer in self._peers.values():
            for fid in [fid for fid, ad in peer.files.items() if ad.last_seen < cutoff]:
                del peer.files[fid]
        return dead

    def peers(self) -> list[PeerInfo]:
        """All known peers."""
        return list(self._peers.values())

    def get(self, peer_id: str) -> PeerInfo | None:
        """The entry for ``peer_id``, or None if it is unknown or has expired."""
        return self._peers.get(peer_id)

    def peers_with(self, file_id: str) -> list[PeerInfo]:
        """Peers advertising ``file_id``, those holding the most chunks first.

        Fuller peers are listed first so that when the connection budget
        (``--max-peers``) is smaller than the swarm, it is spent on the
        sources that can supply the most.
        """
        holders = [p for p in self._peers.values() if file_id in p.files]
        holders.sort(key=lambda p: p.files[file_id].chunks_have, reverse=True)
        return holders

    def find_files(self, query: str) -> dict[str, FileAd]:
        """Resolve what the user typed after ``lanfd get`` to advertised files.

        ``query`` matches a file if it equals the file's name, equals its
        full file_id, or is a prefix (at least 8 hex characters) of the
        file_id, in the manner of abbreviated git commit hashes.

        Returns:
            ``{file_id: FileAd}``, one representative ad per distinct file.
            More than one entry means the name is ambiguous (two different
            files share it) and the caller must ask for a file_id.
        """
        matches: dict[str, FileAd] = {}
        for peer in self._peers.values():
            for fid, ad in peer.files.items():
                by_prefix = len(query) >= MIN_ID_PREFIX and fid.startswith(query.lower())
                if ad.name == query or by_prefix:
                    matches.setdefault(fid, ad)
        return matches
