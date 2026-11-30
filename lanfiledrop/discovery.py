"""DiscoveryService: zero-configuration peer discovery over UDP broadcast.

Peers find each other without any address being typed in, any server, or
any prior knowledge of the network. Every peer binds UDP port 50000 and
exchanges two kinds of small JSON datagram on the broadcast address.

ANNOUNCE (every 2 s, and immediately in reply to a DISCOVER)::

    {"v": 1, "type": "ANNOUNCE", "peer_id": "8f3c1a2e", "tcp_port": 50001,
     "files": [{"file_id": "<64 hex>", "name": "dataset.tar",
                "size": 209715200, "chunks_total": 200, "chunks_have": 200}]}

DISCOVER (once, at startup)::

    {"v": 1, "type": "DISCOVER", "peer_id": "b71d09aa"}

Protocol rules:

* The sender's IP is taken from the datagram's source address, never from
  the payload.
* A peer ignores datagrams carrying its own ``peer_id`` (broadcast is
  delivered back to the sender).
* Malformed JSON or an unknown ``v`` is logged and dropped; it must never
  crash the listener, because anyone on the LAN can send to this port.
* Datagrams stay under ~1200 bytes so they fit one Ethernet frame (MTU 1500)
  with no IP fragmentation; a fragmented datagram is lost if any fragment is.
  A long file list is therefore split over several ANNOUNCE datagrams.

Why UDP for discovery when transfers use TCP: discovery has to reach peers
whose addresses are unknown, which only broadcast can do, and broadcast only
exists for UDP. Loss is harmless here because every ANNOUNCE is repeated two
seconds later.
"""

from __future__ import annotations

import asyncio
import json
import socket
import time
from typing import Any, Callable

from .log import EventLog, logger
from .peer_table import PeerTable

DISCOVERY_VERSION = 1
DEFAULT_DISC_PORT = 50000
DEFAULT_BCAST_ADDR = "255.255.255.255"
ANNOUNCE_INTERVAL = 2.0
SWEEP_INTERVAL = 1.0
# Payload budget per datagram: 1500 (Ethernet MTU) - 20 (IP) - 8 (UDP) = 1472
# is the hard limit; 1200 leaves headroom for VPNs and tunnels with smaller MTUs.
MAX_DATAGRAM = 1200


class DiscoveryService(asyncio.DatagramProtocol):
    """Sends and receives discovery datagrams and keeps a ``PeerTable`` current.

    Responsibilities:
        * broadcast DISCOVER once at startup, so a new peer learns about the
          swarm within one round trip instead of waiting up to 2 s for the
          next periodic announcements;
        * broadcast ANNOUNCE periodically and whenever a DISCOVER is heard;
        * feed received ANNOUNCEs into the table and expire stale entries.

    Invariant: no input from the network can raise out of
    ``datagram_received``.

    Concurrency: asyncio calls the protocol methods on the event loop; the
    two background tasks (announce, sweep) run on the same loop.
    """

    def __init__(
        self,
        peer_id: str,
        table: PeerTable,
        *,
        tcp_port: int = 0,
        get_files: Callable[[], list[dict[str, Any]]] | None = None,
        bcast_addr: str = DEFAULT_BCAST_ADDR,
        port: int = DEFAULT_DISC_PORT,
        events: EventLog | None = None,
        announce: bool = True,
    ):
        """
        Args:
            peer_id: This peer's id.
            table: Table to keep up to date.
            tcp_port: This peer's transfer port, advertised in ANNOUNCE.
            get_files: Returns the current ``files`` list for ANNOUNCE. A
                callback rather than a fixed list because ``chunks_have``
                changes continuously during a download.
            bcast_addr: Destination for broadcasts. The limited broadcast
                address 255.255.255.255 works on any single subnet; a
                subnet-directed address (e.g. 192.168.1.255) selects an
                interface on a multi-homed host.
            port: UDP port shared by all peers.
            events: Event log for discovery-latency measurements.
            announce: False makes a listen-only service (``lanfd peers``),
                which observes the LAN without advertising itself.
        """
        self.peer_id = peer_id
        self._table = table
        self._tcp_port = tcp_port
        self._get_files = get_files or (lambda: [])
        self._dest = (bcast_addr, port)
        self._port = port
        self._events = events or EventLog()
        self._announce = announce
        self._transport: asyncio.DatagramTransport | None = None
        self._tasks: list[asyncio.Task] = []
        self._started_at = 0.0

    # -- lifecycle ------------------------------------------------------------

    async def start(self) -> None:
        """Bind the discovery port, send DISCOVER, and start the periodic tasks.

        Raises:
            OSError: the port cannot be bound.
        """
        sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        # Several peers on one machine must all bind the same UDP port.
        # SO_REUSEADDR allows that on Linux and Windows; macOS and the BSDs
        # additionally require SO_REUSEPORT. Broadcast datagrams are
        # delivered to every socket bound this way.
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        if hasattr(socket, "SO_REUSEPORT"):
            try:
                sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEPORT, 1)
            except OSError:
                pass  # defined in the headers but unsupported on this platform
        # The OS refuses to send to a broadcast address unless the socket
        # opts in; this guards ordinary programs against broadcasting by accident.
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_BROADCAST, 1)
        sock.bind(("", self._port))
        sock.setblocking(False)

        loop = asyncio.get_running_loop()
        self._transport, _ = await loop.create_datagram_endpoint(lambda: self, sock=sock)
        self._started_at = time.monotonic()
        self._events.emit("discovery_started")

        self._send({"v": DISCOVERY_VERSION, "type": "DISCOVER", "peer_id": self.peer_id})
        self._tasks.append(asyncio.create_task(self._sweep_loop()))
        if self._announce:
            self._tasks.append(asyncio.create_task(self._announce_loop()))

    async def stop(self) -> None:
        """Cancel the background tasks and close the socket."""
        for task in self._tasks:
            task.cancel()
        await asyncio.gather(*self._tasks, return_exceptions=True)
        self._tasks.clear()
        if self._transport is not None:
            self._transport.close()
            self._transport = None

    # -- sending ----------------------------------------------------------------

    def _send(self, message: dict[str, Any]) -> None:
        """Broadcast one message. Failures are logged, never raised."""
        if self._transport is None:
            return
        try:
            self._transport.sendto(json.dumps(message, separators=(",", ":")).encode("utf-8"), self._dest)
        except OSError as exc:
            # E.g. "network is unreachable" while Wi-Fi reconnects. Discovery
            # is periodic, so the next attempt will simply try again.
            logger.debug("discovery send failed: %s", exc)

    def build_announces(self) -> list[dict[str, Any]]:
        """Build the ANNOUNCE message(s) describing the files we currently share.

        Files are packed greedily: an entry that would push a datagram past
        ``MAX_DATAGRAM`` starts a new one. With no files a single empty
        ANNOUNCE is still produced, so that the peer is visible in
        ``lanfd peers`` before it has anything to offer.
        """
        def new_message() -> dict[str, Any]:
            """An ANNOUNCE with an empty file list."""
            return {"v": DISCOVERY_VERSION, "type": "ANNOUNCE", "peer_id": self.peer_id,
                    "tcp_port": self._tcp_port, "files": []}

        def encoded_len(message: dict[str, Any]) -> int:
            """Size of the message as it would appear on the wire."""
            return len(json.dumps(message, separators=(",", ":")).encode("utf-8"))

        messages = [new_message()]
        for ad in self._get_files():
            current = messages[-1]
            current["files"].append(ad)
            if encoded_len(current) > MAX_DATAGRAM and len(current["files"]) > 1:
                current["files"].pop()
                messages.append(new_message())
                messages[-1]["files"].append(ad)
        return messages

    def send_announce(self) -> None:
        """Broadcast our ANNOUNCE datagram(s) now."""
        for message in self.build_announces():
            self._send(message)

    async def _announce_loop(self) -> None:
        """Broadcast ANNOUNCE every ``ANNOUNCE_INTERVAL`` seconds, starting immediately."""
        while True:
            self.send_announce()
            await asyncio.sleep(ANNOUNCE_INTERVAL)

    async def _sweep_loop(self) -> None:
        """Expire stale table entries once per ``SWEEP_INTERVAL``."""
        while True:
            await asyncio.sleep(SWEEP_INTERVAL)
            for peer_id in self._table.expire():
                logger.debug("peer %s expired", peer_id)

    # -- receiving (asyncio.DatagramProtocol callbacks) ---------------------------

    def datagram_received(self, data: bytes, addr: tuple[str, int]) -> None:
        """Handle one datagram from the LAN."""
        try:
            self._handle(data, addr)
        except Exception:  # noqa: BLE001 - see below
            # Deliberately broad: this port accepts datagrams from every host
            # on the LAN, and no input may take the discovery service down.
            logger.debug("dropping bad discovery datagram from %s", addr[0], exc_info=True)

    def _handle(self, data: bytes, addr: tuple[str, int]) -> None:
        """Validate and act on one datagram. May raise on malformed input; the caller catches."""
        message = json.loads(data.decode("utf-8"))
        if not isinstance(message, dict) or message.get("v") != DISCOVERY_VERSION:
            logger.debug("ignoring datagram with unknown version from %s", addr[0])
            return
        peer_id = message.get("peer_id")
        if not isinstance(peer_id, str) or not peer_id:
            return
        if peer_id == self.peer_id:
            return  # our own broadcast, delivered back to us
        mtype = message.get("type")
        if mtype == "DISCOVER":
            # Reply by broadcast rather than unicast: with several peers on one
            # host sharing this port, a unicast reply reaches only one of the
            # sockets, and a broadcast reply also refreshes everyone else.
            if self._announce:
                self.send_announce()
        elif mtype == "ANNOUNCE":
            tcp_port = message.get("tcp_port")
            files = message.get("files")
            if not isinstance(tcp_port, int) or not 0 < tcp_port < 65536 or not isinstance(files, list):
                return
            # addr[0] is the datagram's source IP: the one address we know
            # routes back to this peer.
            if self._table.update(peer_id, addr[0], tcp_port, files):
                self._events.emit(
                    "peer_discovered", remote=peer_id, ip=addr[0],
                    elapsed=round(time.monotonic() - self._started_at, 4),
                )

    def error_received(self, exc: Exception) -> None:
        """asyncio callback for errors reported on the socket; logged and otherwise ignored."""
        logger.debug("discovery socket error: %s", exc)
