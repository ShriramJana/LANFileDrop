"""TransferServer: the TCP side of a peer that gives data to others.

Every peer runs one ``TransferServer``, whether it is a seeder with the whole
file or a downloader that so far holds three chunks. It listens on the peer's
TCP port and answers three kinds of request for any file in the peer's
registry (see ``protocol.py`` for the formats):

    MANIFEST_REQ  ->  MANIFEST   the file description
    BITFIELD_REQ  ->  BITFIELD   which chunks this peer has right now
    CHUNK_REQ     ->  CHUNK      one chunk, or ERROR NO_CHUNK

and pushes unsolicited ``HAVE`` messages when the local download completes a
new chunk, so connected clients learn about it without polling.

Design notes:

* One asyncio task per client connection. A connection's requests are
  answered strictly in order: the task reads a request, sends the complete
  response, then reads the next. Pipelined requests wait in the kernel's
  TCP receive buffer meanwhile, which gives natural backpressure: a client
  cannot make the server buffer more than one chunk per connection.
* All connections share one ``TokenBucket`` so ``--upload-limit`` caps the
  peer's total upload rate.
* At most ``max_connections`` clients are served; further ones receive
  ``ERROR BUSY``. This bounds memory and file-descriptor use.
"""

from __future__ import annotations

import asyncio
from typing import Any

from . import protocol as P
from .faults import FaultInjector
from .log import EventLog, logger
from .ratelimit import TokenBucket
from .storage import ChunkHashError, ChunkMissingError, ChunkStore

MAX_CONNECTIONS = 16
# A client that connects but never sends HELLO would otherwise occupy one of
# the limited connection slots forever.
HANDSHAKE_TIMEOUT = 5.0
# Chunk payloads pass through the rate limiter in slices of this size. Small
# slices let several rate-limited connections interleave smoothly (each sees
# a steady trickle) instead of taking turns in whole-chunk bursts, which
# would look like multi-second stalls to the waiting downloaders.
SEND_SLICE = 32 * 1024


class _ClientConn:
    """Server-side state for one accepted connection.

    ``write_lock`` guarantees that frames are never interleaved on the wire:
    a CHUNK is written in many rate-limited slices with awaits in between,
    and a HAVE push for the same client may be triggered during any of them.
    """

    __slots__ = ("writer", "write_lock", "peer_id", "subscriptions", "task")

    def __init__(self, writer: asyncio.StreamWriter):
        """Wrap a freshly accepted connection; ``peer_id`` is filled in by the handshake."""
        self.writer = writer
        self.write_lock = asyncio.Lock()
        self.peer_id = "?"
        # file_ids this client has shown interest in; HAVE is sent only for these.
        self.subscriptions: set[str] = set()
        self.task: asyncio.Task | None = None


class TransferServer:
    """Serves manifests, bitfields and chunks to other peers.

    Attributes:
        port: The TCP port actually bound (valid after ``start``).

    Invariants:
        * Only chunks that the store has verified are ever sent
          (``ChunkStore.read_chunk`` re-hashes on read).
        * ``files`` is the peer's live registry, shared by reference: a file
          registered by a download that started after the server did is
          immediately servable.

    Concurrency: all methods run on the event loop. Each connection has its
    own task; shared state is touched only between awaits.
    """

    def __init__(
        self,
        peer_id: str,
        files: dict[str, ChunkStore],
        *,
        limiter: TokenBucket | None = None,
        faults: FaultInjector | None = None,
        events: EventLog | None = None,
        max_connections: int = MAX_CONNECTIONS,
    ):
        """Args:
            peer_id: Our id, sent in HELLO_ACK.
            files: The peer's shared-file registry (``file_id -> ChunkStore``).
            limiter: Upload cap shared by all connections; None for unlimited.
            faults: Fault injector; inert by default.
            events: Event log for ``chunk_served`` records.
            max_connections: Clients served at once; others receive ``ERROR BUSY``.
        """
        self.peer_id = peer_id
        self.port = 0
        self._files = files
        self._limiter = limiter
        self._faults = faults or FaultInjector()
        self._events = events or EventLog()
        self._max_connections = max_connections
        self._server: asyncio.Server | None = None
        self._conns: set[_ClientConn] = set()
        # Strong references to fire-and-forget HAVE tasks; without them the
        # garbage collector may destroy a task before it runs.
        self._push_tasks: set[asyncio.Task] = set()

    # -- lifecycle ------------------------------------------------------------

    async def start(self, host: str = "0.0.0.0", port: int = 0) -> int:
        """Start listening.

        Args:
            host: Interface to bind; all interfaces by default so peers on
                the LAN can reach us.
            port: TCP port, or 0 to let the OS pick a free one.

        Returns:
            The port actually bound (this is what discovery announces).

        Raises:
            OSError: the port is already in use.
        """
        self._server = await asyncio.start_server(self._handle_client, host, port)
        self.port = self._server.sockets[0].getsockname()[1]
        return self.port

    async def stop(self) -> None:
        """Stop accepting, close every client connection and wait for the handlers."""
        if self._server is None:
            return
        self._server.close()
        for conn in list(self._conns):
            # abort() rather than close(): close() first tries to flush
            # buffered data, and a client that vanished mid-chunk would never
            # acknowledge it, leaving shutdown waiting on that connection.
            conn.writer.transport.abort()
        tasks = [c.task for c in self._conns if c.task is not None] + list(self._push_tasks)
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        await self._server.wait_closed()
        self._server = None

    def abort(self) -> None:
        """Drop the listener and reset every connection immediately.

        Simulates a crashed peer inside a single test process: clients see a
        TCP reset mid-transfer, exactly as they would after ``os._exit``.
        """
        if self._server is not None:
            self._server.close()
        for conn in list(self._conns):
            conn.writer.transport.abort()

    # -- HAVE push ------------------------------------------------------------

    def announce_have(self, file_id: str, index: int) -> None:
        """Tell every interested connected client that chunk ``index`` is now available.

        Fire-and-forget: a slow or dead client must never delay the local
        download that produced the chunk, so each push runs as its own task.
        """
        for conn in self._conns:
            if file_id in conn.subscriptions:
                task = asyncio.create_task(self._push(conn, P.msg_have(file_id, index)))
                self._push_tasks.add(task)
                task.add_done_callback(self._push_tasks.discard)

    async def _push(self, conn: _ClientConn, header: dict[str, Any]) -> None:
        """Send one unsolicited message, ignoring a connection that has gone away."""
        try:
            await self._send(conn, header)
        except (ConnectionError, OSError):
            pass  # the connection's own handler task notices and cleans up

    # -- per-connection handler -------------------------------------------------

    async def _handle_client(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        """Run the full lifetime of one client connection."""
        conn = _ClientConn(writer)
        conn.task = asyncio.current_task()
        if len(self._conns) >= self._max_connections:
            # Refuse politely so the client can tell "busy" from "dead" and
            # try another source instead of counting a failure against us.
            await self._send_and_close(conn, P.msg_error(P.ERR_BUSY, "connection limit reached"))
            return
        self._conns.add(conn)
        try:
            if not await self._handshake(conn, reader):
                return
            while True:
                # max_payload=0: no client-to-server message has a payload, so
                # any frame that claims one is a protocol violation.
                header, _ = await P.read_frame(reader, max_payload=0)
                await self._dispatch(conn, header)
        except P.ProtocolError as exc:
            logger.debug("protocol error from %s: %s", conn.peer_id, exc)
            await self._send_and_close(conn, P.msg_error(P.ERR_BAD_REQUEST, str(exc)))
        except (ConnectionError, OSError, asyncio.TimeoutError):
            pass  # client went away; nothing to report
        finally:
            self._conns.discard(conn)
            writer.close()

    async def _handshake(self, conn: _ClientConn, reader: asyncio.StreamReader) -> bool:
        """Expect HELLO, reply HELLO_ACK. Returns False if the client was rejected."""
        header, _ = await asyncio.wait_for(P.read_frame(reader, max_payload=0), HANDSHAKE_TIMEOUT)
        if header["type"] != P.HELLO:
            await self._send_and_close(conn, P.msg_error(P.ERR_BAD_REQUEST, "expected HELLO"))
            return False
        if header.get("v") != P.PROTOCOL_VERSION:
            # Checked before anything else so that a future protocol version
            # fails with a clear message instead of confusing parse errors.
            await self._send_and_close(
                conn, P.msg_error(P.ERR_VERSION, f"this peer speaks v{P.PROTOCOL_VERSION}", ref_type=P.HELLO)
            )
            return False
        conn.peer_id = P.require_str(header, "peer_id")
        await self._send(conn, P.msg_hello_ack(self.peer_id))
        return True

    async def _dispatch(self, conn: _ClientConn, header: dict[str, Any]) -> None:
        """Answer one request."""
        mtype = header["type"]
        if mtype not in (P.MANIFEST_REQ, P.BITFIELD_REQ, P.CHUNK_REQ):
            raise P.ProtocolError(f"unexpected message type {mtype!r}")
        file_id = P.require_str(header, "file_id")
        store = self._files.get(file_id)
        if store is None:
            await self._send(conn, P.msg_error(P.ERR_UNKNOWN_FILE, "file not shared here", mtype, file_id,
                                               header.get("index") if mtype == P.CHUNK_REQ else None))
            return

        if mtype == P.MANIFEST_REQ:
            await self._send(conn, P.msg_manifest(file_id), store.manifest.to_bytes())
        elif mtype == P.BITFIELD_REQ:
            # Subscribe before taking the snapshot. In the other order, a chunk
            # completed between the snapshot and the subscription would be in
            # neither the BITFIELD nor a HAVE, and the client would never
            # learn that we have it.
            conn.subscriptions.add(file_id)
            await self._send(conn, P.msg_bitfield(file_id, store.manifest.num_chunks), store.have.to_bytes())
        else:
            await self._serve_chunk(conn, store, file_id, P.require_int(header, "index"))

    async def _serve_chunk(self, conn: _ClientConn, store: ChunkStore, file_id: str, index: int) -> None:
        """Answer one CHUNK_REQ with the verified chunk, or with an ERROR if it is unavailable."""
        if index >= store.manifest.num_chunks:
            await self._send(conn, P.msg_error(P.ERR_BAD_REQUEST, "index out of range", P.CHUNK_REQ, file_id, index))
            return
        try:
            data = await store.read_chunk(index)
        except (ChunkMissingError, ChunkHashError, OSError):
            # Normal for a partial seeder: the client's view of our bitfield
            # can be stale, or the chunk failed its re-hash and was withdrawn.
            # A disk read error is reported the same way, so the client asks
            # another peer instead of losing this connection.
            await self._send(conn, P.msg_error(P.ERR_NO_CHUNK, "chunk not available", P.CHUNK_REQ, file_id, index))
            return
        data = self._faults.maybe_corrupt(data)
        await self._send(conn, P.msg_chunk(file_id, index), data, rate_limited=True)
        self._events.emit("chunk_served", file_id=file_id, index=index, to=conn.peer_id, bytes=len(data))
        self._faults.chunk_served()  # does not return if --die-after is reached

    # -- sending ----------------------------------------------------------------

    async def _send(
        self, conn: _ClientConn, header: dict[str, Any], payload: bytes = b"", rate_limited: bool = False
    ) -> None:
        """Write one frame, holding the connection's write lock throughout.

        Only chunk payloads are rate limited. Control messages are a few
        hundred bytes; delaying them behind megabytes of queued chunk data
        would slow down bitfield exchange and HAVE delivery for no benefit.
        """
        async with conn.write_lock:
            conn.writer.write(P.encode_prefix(header, len(payload)))
            if rate_limited and self._limiter is not None:
                view = memoryview(payload)  # slicing a memoryview does not copy
                for offset in range(0, len(view), SEND_SLICE):
                    piece = view[offset:offset + SEND_SLICE]
                    await self._limiter.acquire(len(piece))
                    conn.writer.write(piece)
                    # drain() applies TCP backpressure: if the client reads
                    # slowly we pause here instead of buffering in memory.
                    await conn.writer.drain()
            elif payload:
                conn.writer.write(payload)
            await conn.writer.drain()

    async def _send_and_close(self, conn: _ClientConn, header: dict[str, Any]) -> None:
        """Best-effort final message before dropping a connection."""
        try:
            await self._send(conn, header)
        except (ConnectionError, OSError):
            pass
        conn.writer.close()
