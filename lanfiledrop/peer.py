"""Peer: one LAN File Drop process, with all of its components wired together.

A ``Peer`` owns everything that lives for the duration of the process and is
shared between activities:

    +------------------------------ Peer ------------------------------+
    |  peer_id        8 random hex chars, new on every start           |
    |  files          file_id -> ChunkStore     (the shared registry)  |
    |                                                                  |
    |  DiscoveryService --writes--> PeerTable <--reads-- Download(s)   |
    |        ^  announces `files`                            |         |
    |        |                                               v         |
    |  TransferServer <--serves chunks from-- files <--writes chunks-- |
    |        ^ shares: TokenBucket (upload cap), FaultInjector, EventLog|
    +------------------------------------------------------------------+

The ``files`` registry is the piece that makes this peer-to-peer rather than
client-server. Seeding puts a complete store in it; downloading puts a
partial store in it. The server and discovery do not distinguish the two,
so a peer that is still downloading already announces and serves whatever
it has verified so far.

There are no "seeder" and "downloader" classes: both are this one class,
with ``seed()`` and/or ``download()`` called on it.
"""

from __future__ import annotations

import asyncio
import errno
import secrets
from dataclasses import dataclass
from typing import Any, Callable

from .discovery import DEFAULT_BCAST_ADDR, DEFAULT_DISC_PORT, DiscoveryService
from .download import (DEFAULT_MAX_PEERS, DEFAULT_PIPELINE, DISCOVER_TIMEOUT, STALL_TIMEOUT, Download,
                       DownloadProgress, DownloadResult)
from .faults import FaultInjector
from .log import EventLog, logger
from .manifest import DEFAULT_CHUNK_SIZE, Manifest, build_manifest
from .peer_table import PeerTable
from .ratelimit import TokenBucket
from .server import TransferServer
from .storage import ChunkStore

DEFAULT_TCP_PORT = 50001


@dataclass
class PeerConfig:
    """Settings for one peer; the defaults match the CLI defaults.

    Attributes:
        tcp_port: Transfer port. ``None`` means "prefer 50001, but fall back
            to any free port if it is taken", which lets a second peer start
            on the same machine without flags. An explicit number is strict.
            0 asks the OS for any free port.
        host: Interface the transfer server binds.
        disc_port, bcast_addr: Discovery UDP port and broadcast destination.
        upload_limit: Upload cap in bytes per second, or None for unlimited.
        corrupt_rate, die_after: Fault injection (see ``faults.py``).
    """

    tcp_port: int | None = None
    host: str = "0.0.0.0"
    disc_port: int = DEFAULT_DISC_PORT
    bcast_addr: str = DEFAULT_BCAST_ADDR
    upload_limit: int | None = None
    corrupt_rate: float = 0.0
    die_after: int | None = None


class Peer:
    """A running peer: discovery, transfer server, and shared-file registry.

    Typical use::

        async with Peer(PeerConfig(upload_limit=10 * 2**20)) as peer:
            await peer.seed("dataset.tar")
            await asyncio.Event().wait()        # serve until cancelled

    Invariants:
        * ``files`` is the single registry consulted by the server, by
          discovery, and by downloads; all three hold the same dict object.
        * ``port`` is the TCP port actually bound and is the one announced.

    Concurrency: everything runs on one event loop. ``seed`` and
    ``download`` may be awaited concurrently for different files.
    """

    def __init__(
        self,
        config: PeerConfig | None = None,
        *,
        table: PeerTable | None = None,
        enable_discovery: bool = True,
        events: EventLog | None = None,
        faults: FaultInjector | None = None,
    ):
        """
        Args:
            config: Peer settings.
            table: Peer table to use. Tests inject one they fill by hand.
            enable_discovery: False skips UDP entirely (tests that inject
                the table do not need the network's broadcast support).
            events: Event log; a no-op log is used if omitted.
            faults: Overrides the injector built from ``config`` (tests use
                this to make "dying" abort sockets instead of the process).
        """
        self.config = config or PeerConfig()
        # A fresh random id per start: no registration or coordination is
        # needed, and 32 bits is ample for the handful of peers on one LAN.
        self.peer_id = secrets.token_hex(4)
        self.table = table or PeerTable()
        self.files: dict[str, ChunkStore] = {}
        self.events = events or EventLog()
        self.events.peer_id = self.peer_id
        self.port = 0

        limiter = TokenBucket(self.config.upload_limit) if self.config.upload_limit else None
        self._faults = faults or FaultInjector(self.config.corrupt_rate, self.config.die_after)
        self._server = TransferServer(
            self.peer_id, self.files, limiter=limiter, faults=self._faults, events=self.events
        )
        self._discovery: DiscoveryService | None = None
        self._enable_discovery = enable_discovery

    # -- lifecycle ------------------------------------------------------------

    async def start(self) -> None:
        """Bind the transfer port, then start discovery.

        The server starts first because discovery must announce the port
        that was actually bound.

        Raises:
            OSError: an explicitly requested TCP port, or the discovery
                port, is unavailable.
        """
        self.port = await self._bind_server()
        self.events.emit("peer_started", tcp_port=self.port)
        if self._enable_discovery:
            self._discovery = DiscoveryService(
                self.peer_id, self.table,
                tcp_port=self.port,
                get_files=self.advertised_files,
                bcast_addr=self.config.bcast_addr,
                port=self.config.disc_port,
                events=self.events,
            )
            await self._discovery.start()

    async def _bind_server(self) -> int:
        """Bind the transfer port as ``PeerConfig.tcp_port`` directs; returns the bound port."""
        requested = self.config.tcp_port
        if requested is not None:
            return await self._server.start(self.config.host, requested)
        try:
            return await self._server.start(self.config.host, DEFAULT_TCP_PORT)
        except OSError as exc:
            if exc.errno != errno.EADDRINUSE:
                raise
            # Another peer on this machine holds the default port. Any port
            # works, because peers learn it from our ANNOUNCE.
            logger.info("TCP port %d is in use; using an OS-assigned port", DEFAULT_TCP_PORT)
            return await self._server.start(self.config.host, 0)

    async def stop(self) -> None:
        """Stop discovery and the server, and close every file."""
        if self._discovery is not None:
            await self._discovery.stop()
            self._discovery = None
        await self._server.stop()
        for store in self.files.values():
            store.close()
        self.events.close()

    def crash(self) -> None:
        """Simulate sudden death without exiting the process (tests only).

        Connections are reset rather than closed cleanly, which is what
        remote peers observe when a real peer is killed.
        """
        self._server.abort()

    async def __aenter__(self) -> "Peer":
        """Start the peer on entering ``async with``."""
        await self.start()
        return self

    async def __aexit__(self, *exc_info: Any) -> None:
        """Stop the peer on leaving ``async with``, whether or not an error occurred."""
        await self.stop()

    # -- sharing ----------------------------------------------------------------

    async def seed(self, path: str, chunk_size: int = DEFAULT_CHUNK_SIZE) -> Manifest:
        """Share a local file.

        Hashes the file once to build its manifest (in a worker thread, so
        discovery and transfers stay responsive while a large file is
        hashed) and adds it to the registry. It is servable at once and is
        announced immediately, without waiting for the next discovery cycle.

        Returns:
            The file's manifest; ``manifest.file_id`` identifies it on the LAN.

        Raises:
            OSError: the file cannot be read.
        """
        manifest = await asyncio.to_thread(build_manifest, path, chunk_size)
        self.files[manifest.file_id] = ChunkStore.for_seeding(path, manifest)
        self.events.emit("seeding", file_id=manifest.file_id, name=manifest.name,
                         size=manifest.size, chunks=manifest.num_chunks)
        if self._discovery is not None:
            self._discovery.send_announce()  # do not make downloaders wait up to 2 s
        return manifest

    def advertised_files(self) -> list[dict[str, Any]]:
        """The ``files`` list for ANNOUNCE, reflecting current chunk counts."""
        return [
            {
                "file_id": file_id,
                "name": store.manifest.name,
                "size": store.manifest.size,
                "chunks_total": store.manifest.num_chunks,
                "chunks_have": store.have.count(),
            }
            for file_id, store in self.files.items()
        ]

    # -- downloading --------------------------------------------------------------

    async def download(
        self,
        query: str,
        out_dir: str = ".",
        *,
        max_peers: int = DEFAULT_MAX_PEERS,
        pipeline: int = DEFAULT_PIPELINE,
        policy: str = "rarest",
        request_timeout: float | None = None,
        discover_timeout: float = DISCOVER_TIMEOUT,
        stall_timeout: float = STALL_TIMEOUT,
        on_progress: Callable[[DownloadProgress], None] | None = None,
    ) -> DownloadResult:
        """Download a file from the peers on the LAN and keep sharing it.

        Args:
            query: File name, 64-character file_id, or a file_id prefix.
            out_dir: Where to store the file.
            (remaining arguments: see ``Download.__init__``)

        Returns:
            Details of the completed, verified download. The file stays in
            the registry, so this peer continues to seed it.

        Raises:
            DownloadError, FileExistsError: see ``Download.run``.
        """
        download = Download(
            peer_id=self.peer_id, tcp_port=self.port, table=self.table, files=self.files,
            server=self._server, events=self.events, out_dir=out_dir, max_peers=max_peers,
            pipeline=pipeline, policy=policy, request_timeout=request_timeout,
            discover_timeout=discover_timeout, stall_timeout=stall_timeout, on_progress=on_progress,
        )
        return await download.run(query)
