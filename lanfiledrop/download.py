"""Download: runs one file download from start to verified finish.

``scheduler.py`` decides *what* to request from *whom*; this module is the
part that actually does it. It owns the sockets and tasks for one download:

    resolve name -> fetch + verify manifest -> create .part file
        -> [ supervisor loop + one worker per source peer ] -> final verify -> rename

Task structure while chunks are flowing::

    run()  (supervisor loop, one iteration per state change or 0.25 s tick)
      |-- admits newly discovered peers (up to --max-peers)
      |-- watchdog: scheduler.expire() -> abandon timed-out requests
      |-- stall detection -> DownloadError instead of hanging
      |-- progress callback
      |
      +-- _serve_peer(peer A)         one task per source peer
      |     +-- _slot x pipeline      each: next_chunk -> CHUNK_REQ -> verify -> write
      +-- _serve_peer(peer B)
            +-- _slot x pipeline

Each *slot* is a simple loop that keeps exactly one request outstanding.
Running ``pipeline`` slots over one connection is what implements request
pipelining: the peer always has several requests queued, so it never idles
for a round trip waiting for our next request.

The file being downloaded is registered in the peer's shared file registry
as soon as its ``.part`` file exists. From that moment the local
``TransferServer`` serves every verified chunk and discovery advertises the
growing chunk count, so this downloader is simultaneously a source.
"""

from __future__ import annotations

import asyncio
import time
from dataclasses import dataclass, field
from typing import Callable

from . import protocol as P
from .bitfield import Bitfield
from .client import PeerConnection, RemoteError, RequestAbandoned
from .log import EventLog, logger
from .manifest import Manifest, ManifestError
from .peer_table import PeerInfo, PeerTable
from .scheduler import DownloadScheduler
from .server import TransferServer
from .storage import ChunkHashError, ChunkStore

DEFAULT_MAX_PEERS = 8
# Pipeline 4 requests per connection: with 1 MiB chunks and ~1 ms LAN RTT this
# keeps the pipe full without hoarding chunks a faster peer could serve.
DEFAULT_PIPELINE = 4
DISCOVER_TIMEOUT = 30.0   # how long to wait for someone to advertise the file
STALL_TIMEOUT = 30.0      # how long "no peer can supply a missing chunk" may last
TICK = 0.25               # supervisor wake-up interval (watchdog resolution)
RECONNECT_DELAY = 5.0     # wait before retrying a peer that refused or failed to connect
MANIFEST_ATTEMPTS = 3     # passes over the advertisers when fetching the manifest
MANIFEST_RETRY_DELAY = 1.0
PROGRESS_INTERVAL = 0.5

MIB = 1024 * 1024


class DownloadError(Exception):
    """The download cannot complete; the message says why."""


@dataclass
class DownloadProgress:
    """Snapshot handed to the progress callback."""

    name: str
    chunks_done: int
    chunks_total: int
    bytes_done: int
    size: int
    mb_per_s: float
    bad_chunks: int
    chunks_by_peer: dict[str, int]


@dataclass
class DownloadResult:
    """Outcome of a completed, verified download."""

    path: str
    file_id: str
    size: int
    seconds: float          # wall time from start of run() to verified file
    mb_per_s: float         # MiB of newly fetched data per second of transfer
    bad_chunks: int         # corrupt chunks detected and re-fetched
    verified: bool
    chunks_by_peer: dict[str, int] = field(default_factory=dict)


class Download:
    """Drives one download using a ``DownloadScheduler``.

    Responsibilities: resolve the requested name to a file_id, obtain and
    verify the manifest, connect to sources, run the request slots, enforce
    timeouts, detect stalls, and finalize the file.

    Invariants:
        * Every byte written to disk passed its SHA-256 check
          (``ChunkStore.write_chunk``).
        * Each connected peer has exactly one ``_serve_peer`` task and one
          entry in ``_conns``.

    Concurrency: one event loop. Scheduler state is only mutated between
    awaits, so no locks are needed.
    """

    def __init__(
        self,
        *,
        peer_id: str,
        tcp_port: int,
        table: PeerTable,
        files: dict[str, ChunkStore],
        server: TransferServer | None,
        events: EventLog,
        out_dir: str = ".",
        max_peers: int = DEFAULT_MAX_PEERS,
        pipeline: int = DEFAULT_PIPELINE,
        policy: str = "rarest",
        request_timeout: float | None = None,
        discover_timeout: float = DISCOVER_TIMEOUT,
        stall_timeout: float = STALL_TIMEOUT,
        on_progress: Callable[[DownloadProgress], None] | None = None,
    ):
        """
        Args:
            peer_id, tcp_port: Our identity, sent in HELLO.
            table: Peer table kept current by discovery.
            files: The peer's shared-file registry; the download registers
                itself here so its chunks are served and announced.
            server: Our TransferServer, used to push HAVE (None in tests
                that do not serve).
            events: Event log.
            out_dir: Directory for ``<name>.part`` and the final file.
            max_peers: Maximum simultaneous source connections.
            pipeline: Outstanding CHUNK_REQs per connection.
            policy: Piece selection policy (``rarest`` or ``random``).
            request_timeout: Override the scheduler's silence timeout.
            discover_timeout: Give up if nobody advertises the file in time.
            stall_timeout: Give up if no progress is possible for this long.
            on_progress: Called about twice a second with a ``DownloadProgress``.
        """
        self._peer_id = peer_id
        self._tcp_port = tcp_port
        self._table = table
        self._files = files
        self._server = server
        self._events = events
        self._out_dir = out_dir
        self._max_peers = max_peers
        self._pipeline = max(1, pipeline)
        self._policy = policy
        self._request_timeout = request_timeout
        self._discover_timeout = discover_timeout
        self._stall_timeout = stall_timeout
        self._on_progress = on_progress

        self._file_id = ""
        self._manifest: Manifest | None = None
        self._store: ChunkStore | None = None
        self._sched: DownloadScheduler | None = None
        self._conns: dict[str, PeerConnection] = {}
        self._peer_tasks: dict[str, asyncio.Task] = {}
        self._retry_after: dict[str, float] = {}
        # HAVE messages that arrived before their peer was registered with the
        # scheduler (see _on_have).
        self._early_haves: dict[str, list[int]] = {}
        # Set by a slot when the download cannot continue no matter which
        # peers are available (e.g. the disk is full); raised by the supervisor.
        self._fatal: DownloadError | None = None
        # Set-and-replace event used to wake waiting slots and the supervisor
        # whenever scheduler state changes (see _notify).
        self._changed = asyncio.Event()

        self._chunks_by_peer: dict[str, int] = {}
        self._bytes_fetched = 0
        self._bad_chunks = 0
        self._transfer_started = 0.0

    # ------------------------------------------------------------------
    # Top level
    # ------------------------------------------------------------------

    async def run(self, query: str) -> DownloadResult:
        """Download the file identified by ``query`` (a name, file_id, or id prefix).

        Raises:
            DownloadError: nobody advertises the file, the name is ambiguous,
                no valid manifest could be obtained, the download stalled, or
                final verification failed.
            FileExistsError: the output file already exists.
        """
        started = time.monotonic()
        self._events.emit("download_start", query=query)
        self._file_id = await self._resolve(query)
        manifest = self._manifest = await self._fetch_manifest()
        self._events.emit("manifest_ok", file_id=self._file_id, name=manifest.name,
                          size=manifest.size, chunks=manifest.num_chunks)

        # Creating the .part file may re-hash an earlier partial download,
        # so it runs in a worker thread.
        store = self._store = await asyncio.to_thread(ChunkStore.for_download, self._out_dir, manifest)
        # Registering the store makes this peer a source: verified chunks are
        # served by our TransferServer and advertised by discovery from now on.
        self._files[self._file_id] = store
        sched_args = {} if self._request_timeout is None else {"request_timeout": self._request_timeout}
        self._sched = DownloadScheduler(manifest.num_chunks, done=store.have, policy=self._policy, **sched_args)

        self._transfer_started = time.monotonic()
        try:
            await self._supervise()
        finally:
            await self._close_all_peers()

        try:
            path = await store.finalize()
        except ChunkHashError as exc:
            raise DownloadError(f"{exc}; run the same command again to repair the file") from exc

        seconds = time.monotonic() - started
        result = DownloadResult(
            path=path, file_id=self._file_id, size=manifest.size, seconds=seconds,
            mb_per_s=self._rate(), bad_chunks=self._bad_chunks, verified=True,
            chunks_by_peer=dict(self._chunks_by_peer),
        )
        self._events.emit(
            "download_complete", file_id=self._file_id, name=manifest.name, size=manifest.size,
            seconds=round(seconds, 4), transfer_seconds=round(time.monotonic() - self._transfer_started, 4),
            mb_per_s=round(result.mb_per_s, 3), bad_chunks=self._bad_chunks, verified=True,
            chunks_by_peer=result.chunks_by_peer,
        )
        return result

    def _rate(self) -> float:
        """Average download rate in MiB/s since the transfer phase began."""
        elapsed = time.monotonic() - self._transfer_started
        return self._bytes_fetched / MIB / elapsed if elapsed > 0 else 0.0

    # ------------------------------------------------------------------
    # Phase 1: name -> file_id -> verified manifest
    # ------------------------------------------------------------------

    async def _resolve(self, query: str) -> str:
        """Wait for discovery to find a peer advertising ``query``; return the file_id."""
        deadline = time.monotonic() + self._discover_timeout
        while True:
            matches = self._table.find_files(query)
            if len(matches) == 1:
                return next(iter(matches))
            if len(matches) > 1:
                # Two different files with one name. Guessing could fetch the
                # wrong one, so make the user choose by content hash.
                listing = ", ".join(f"{fid[:16]} ({ad.size} bytes)" for fid, ad in matches.items())
                raise DownloadError(f"'{query}' is ambiguous; pass one of these file_ids instead: {listing}")
            if time.monotonic() >= deadline:
                raise DownloadError(f"no peer on the LAN advertises '{query}'")
            await asyncio.sleep(0.05)

    async def _fetch_manifest(self) -> Manifest:
        """Get the manifest from any advertiser and verify it against the file_id.

        Any peer will do, trusted or not: ``Manifest.from_bytes`` accepts the
        bytes only if they hash to the file_id we asked for. A peer that
        returns a bad manifest is skipped and the next one is tried. The list
        of advertisers is tried up to ``MANIFEST_ATTEMPTS`` times.
        """
        errors: list[str] = []
        for attempt in range(MANIFEST_ATTEMPTS):
            if attempt:
                # A lone source that is momentarily at its connection limit
                # (ERROR BUSY) deserves another try before we give up.
                await asyncio.sleep(MANIFEST_RETRY_DELAY)
            for info in self._table.peers_with(self._file_id):
                conn = PeerConnection(info.ip, info.tcp_port, self._peer_id, self._tcp_port)
                try:
                    await conn.connect()
                    return Manifest.from_bytes(await conn.get_manifest(self._file_id), self._file_id)
                except (OSError, asyncio.TimeoutError, RemoteError, P.ProtocolError, ManifestError) as exc:
                    errors.append(f"{info.peer_id}: {exc}")
                    self._events.emit("manifest_rejected", source=info.peer_id, reason=str(exc))
                finally:
                    await conn.close()
        # dict.fromkeys removes the repeats that several attempts produce.
        reasons = "; ".join(dict.fromkeys(errors)) or "no peers"
        raise DownloadError(f"could not obtain a valid manifest ({reasons})")

    # ------------------------------------------------------------------
    # Phase 2: transfer
    # ------------------------------------------------------------------

    def _notify(self) -> None:
        """Wake everything waiting for a scheduler state change.

        The event is set and immediately replaced by a fresh one. A waiter
        captures the current event *before* inspecting state, so a change
        that happens between its check and its wait still wakes it.
        """
        self._changed.set()
        self._changed = asyncio.Event()

    async def _wait_change(self, event: asyncio.Event, timeout: float) -> None:
        """Sleep until ``event`` is set or ``timeout`` elapses, whichever comes first."""
        try:
            await asyncio.wait_for(event.wait(), timeout)
        except asyncio.TimeoutError:
            pass

    async def _supervise(self) -> None:
        """Supervisor loop: admit peers, run the watchdog, detect stalls, report progress."""
        sched = self._sched
        assert sched is not None
        last_viable = time.monotonic()
        last_report = 0.0
        while not sched.finished:
            changed = self._changed  # capture before looking at state
            if self._fatal is not None:
                raise self._fatal
            self._admit_peers()
            self._run_watchdog()

            now = time.monotonic()
            if sched.can_progress():
                last_viable = now
            elif now - last_viable > self._stall_timeout:
                raise DownloadError(
                    f"stalled: no reachable peer has the {sched.remaining} missing chunk(s) "
                    f"after {self._stall_timeout:.0f} s"
                )
            if now - last_report >= PROGRESS_INTERVAL:
                last_report = now
                self._report_progress()
            await self._wait_change(changed, TICK)
        self._report_progress()

    def _report_progress(self) -> None:
        """Send a progress snapshot to the callback, if one was given."""
        if self._on_progress is None or self._manifest is None or self._sched is None:
            return
        done = self._sched.done.count()
        self._on_progress(DownloadProgress(
            name=self._manifest.name,
            chunks_done=done,
            chunks_total=self._manifest.num_chunks,
            bytes_done=min(self._manifest.size, done * self._manifest.chunk_size),
            size=self._manifest.size,
            mb_per_s=self._rate(),
            bad_chunks=self._bad_chunks,
            chunks_by_peer=dict(self._chunks_by_peer),
        ))

    def _admit_peers(self) -> None:
        """Start a worker for each advertiser we are not yet connected to.

        Called on every supervisor pass, so peers that appear mid-download
        (including other downloaders that have just obtained their first
        chunks) are picked up within a tick.
        """
        assert self._sched is not None
        now = time.monotonic()
        for info in self._table.peers_with(self._file_id):
            if len(self._peer_tasks) >= self._max_peers:
                break
            pid = info.peer_id
            if pid in self._peer_tasks or pid in self._sched.dead or self._retry_after.get(pid, 0) > now:
                continue
            task = asyncio.create_task(self._serve_peer(info))
            self._peer_tasks[pid] = task
            task.add_done_callback(lambda _t, pid=pid: self._peer_tasks.pop(pid, None))

    def _run_watchdog(self) -> None:
        """Requeue requests that have been silent too long; drop peers that keep timing out."""
        assert self._sched is not None
        expired, newly_dead = self._sched.expire()
        for index, pid in expired:
            self._events.emit("chunk_timeout", index=index, source=pid)
            conn = self._conns.get(pid)
            if conn is not None:
                conn.abandon(self._file_id, index)  # wakes the slot waiting on it
        for pid in newly_dead:
            self._peer_gone(pid, self._sched.dead[pid])
        if expired:
            self._notify()

    def _peer_gone(self, pid: str, reason: str) -> None:
        """Common exit path for a failed peer: tell the scheduler, log it, cut the connection."""
        assert self._sched is not None
        if self._sched.is_live(pid):
            self._sched.on_peer_dead(pid, reason)
        elif pid not in self._sched.dead:
            return
        conn = self._conns.pop(pid, None)
        if conn is None:
            return  # already reported
        self._events.emit("peer_dead", source=pid, reason=reason)
        logger.info("dropping peer %s: %s", pid, reason)
        # Aborting fails this peer's other pending requests, so its remaining
        # slots unblock and exit instead of waiting on a dead socket.
        conn.abort()
        self._notify()

    async def _serve_peer(self, info: PeerInfo) -> None:
        """Lifetime of one source peer: connect, learn its bitfield, run the slots."""
        sched, manifest = self._sched, self._manifest
        assert sched is not None and manifest is not None
        pid = info.peer_id
        conn = PeerConnection(
            info.ip, info.tcp_port, self._peer_id, self._tcp_port,
            on_have=lambda fid, index: self._on_have(pid, fid, index),
            # Any received bytes count as liveness for this peer's deadlines.
            on_activity=lambda: sched.touch(pid),
        )
        try:
            try:
                await conn.connect()
                # Tighten the payload cap now that sizes are known. A bitfield
                # can exceed one chunk only for absurdly small chunk sizes,
                # but allow for it rather than break on a legal manifest.
                conn.max_payload = max(manifest.chunk_size, (manifest.num_chunks + 7) // 8)
                total, bits = await conn.get_bitfield(self._file_id)
                if total != manifest.num_chunks:
                    # Checked before decoding, so a bogus count can neither be
                    # used nor make us allocate a bitfield of that size.
                    raise ValueError(f"peer reports {total} chunks, manifest has {manifest.num_chunks}")
                bitfield = Bitfield.from_bytes(total, bits)
            except (OSError, asyncio.TimeoutError, RemoteError, P.ProtocolError, ValueError) as exc:
                # Includes ERROR BUSY. Not counted against the peer: try
                # again later in case a slot frees up or it comes back.
                logger.debug("could not use peer %s: %s", pid, exc)
                self._retry_after[pid] = time.monotonic() + RECONNECT_DELAY
                return
            if not sched.add_peer(pid, bitfield):
                self._retry_after[pid] = time.monotonic() + RECONNECT_DELAY
                return
            # Apply HAVEs that overtook the registration (see _on_have).
            for index in self._early_haves.pop(pid, ()):
                sched.peer_have(pid, index)
            self._conns[pid] = conn
            self._chunks_by_peer.setdefault(pid, 0)
            self._events.emit("peer_connected", source=pid, ip=info.ip, port=info.tcp_port,
                              chunks_have=bitfield.count())
            self._notify()
            await asyncio.gather(*(self._slot(pid, conn) for _ in range(self._pipeline)))
            if not sched.finished and self._fatal is None:
                # The slots only return early when the connection is gone. If
                # it closed while no request was outstanding, no slot saw an
                # error, so the scheduler still believes the peer is usable;
                # correct that here or the stall detector would wait on it.
                self._peer_gone(pid, "connection closed")
        finally:
            self._conns.pop(pid, None)
            await conn.close()

    def _on_have(self, pid: str, file_id: str, index: int) -> None:
        """HAVE from ``pid``: record that it now holds chunk ``index`` of our file."""
        if file_id != self._file_id or self._sched is None:
            return
        if self._sched.is_live(pid):
            self._sched.peer_have(pid, index)
            self._notify()  # an idle slot may now have something to request
        elif pid not in self._sched.dead and len(self._early_haves.get(pid, ())) < self._sched.num_chunks:
            # The peer is not registered yet. A HAVE that follows the BITFIELD
            # in the same TCP segment is delivered by the connection's reader
            # before _serve_peer resumes and calls add_peer. Dropping it would
            # leave us believing the peer lacks that chunk, so keep it until
            # the peer is registered.
            self._early_haves.setdefault(pid, []).append(index)

    async def _slot(self, pid: str, conn: PeerConnection) -> None:
        """One request slot: repeatedly take a chunk from the scheduler and fetch it."""
        sched, store = self._sched, self._store
        assert sched is not None and store is not None
        while not sched.finished and sched.is_live(pid) and not conn.closed:
            changed = self._changed  # capture before asking, to not miss a wake-up
            index = sched.next_chunk(pid)
            if index is None:
                await self._wait_change(changed, 1.0)
                continue

            try:
                data = await conn.get_chunk(self._file_id, index)
            except RequestAbandoned:
                continue  # watchdog or endgame winner already updated the scheduler
            except RemoteError as exc:
                if exc.code == P.ERR_NO_CHUNK:
                    sched.peer_lacks(pid, index)
                    self._notify()
                    continue
                self._peer_gone(pid, f"peer error: {exc}")
                return
            except (ConnectionError, OSError, P.ProtocolError) as exc:
                self._peer_gone(pid, f"connection lost: {exc}")
                return

            try:
                # write_chunk hashes the data and only then writes it.
                is_new = await store.write_chunk(index, data)
            except OSError as exc:
                # Disk full, file removed, permission lost: no other peer can
                # help with that, so end the download with a clear message
                # instead of blaming this peer.
                self._fatal = DownloadError(f"cannot write to {store.path}: {exc}")
                self._notify()
                return
            except ChunkHashError:
                self._bad_chunks += 1
                self._events.emit("chunk_bad", index=index, source=pid)
                struck_out = sched.on_chunk_bad(index, pid)
                self._notify()  # the chunk is pending again for other peers
                if struck_out:
                    self._peer_gone(pid, sched.dead[pid])
                    return
                continue

            for loser in sched.on_chunk_ok(index, pid):
                other = self._conns.get(loser)
                if other is not None:
                    other.abandon(self._file_id, index)
            if is_new:
                self._chunks_by_peer[pid] = self._chunks_by_peer.get(pid, 0) + 1
                self._bytes_fetched += len(data)
                self._events.emit("chunk_ok", index=index, source=pid, bytes=len(data))
                if self._server is not None:
                    # Tell peers downloading from us that this chunk is available.
                    self._server.announce_have(self._file_id, index)
            self._notify()

    async def _close_all_peers(self) -> None:
        """Cancel every peer worker and wait until its connection is closed."""
        tasks = list(self._peer_tasks.values())
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        self._peer_tasks.clear()
        self._conns.clear()
