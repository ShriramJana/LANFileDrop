"""PeerConnection: one outbound TCP connection to another peer's TransferServer.

A downloader holds one ``PeerConnection`` per source peer. The connection is
persistent (opening a TCP connection per chunk would add a handshake round
trip and restart TCP slow start for every megabyte) and it is *pipelined*:
several requests can be outstanding at once.

How pipelining is implemented
=============================

    caller A --get_chunk(5)--> [pending: (CHUNK, fid, 5) -> Future A] --CHUNK_REQ 5-->
    caller B --get_chunk(9)--> [pending: (CHUNK, fid, 9) -> Future B] --CHUNK_REQ 9-->
                                                                                server
    reader task <------------------------------- CHUNK 9, CHUNK 5, HAVE 12 --------

Each request registers a ``Future`` in ``_pending`` under a key derived from
the *response* it expects, sends its frame, and awaits the future. A single
background reader task owns the receiving half of the socket: it reads
frames one after another and resolves the matching future. Responses are
matched by ``(type, file_id, index)`` rather than by arrival order, so the
protocol stays correct even if a server answers out of order. ``HAVE``
messages match no request and go to a callback instead.

If the connection breaks, every pending future fails with the same error, so
no caller is ever left waiting on a dead socket.
"""

from __future__ import annotations

import asyncio
import time
from typing import Any, Callable

from . import protocol as P

CONNECT_TIMEOUT = 5.0
CONTROL_TIMEOUT = 5.0  # for MANIFEST / BITFIELD requests

# Which response key an ERROR's ref_type refers to.
_ERROR_REF_TO_RESPONSE = {P.CHUNK_REQ: P.CHUNK, P.MANIFEST_REQ: P.MANIFEST, P.BITFIELD_REQ: P.BITFIELD}


class RemoteError(Exception):
    """The remote peer answered a request with an ERROR message."""

    def __init__(self, code: str, msg: str):
        """Keep ``code`` as an attribute so callers can branch on it (e.g. ``NO_CHUNK``)."""
        super().__init__(f"{code}: {msg}")
        self.code = code
        self.msg = msg


class RequestAbandoned(Exception):
    """The local scheduler gave up on a request (timeout or peer dropped)."""


class PeerConnection:
    """Client side of one peer-to-peer TCP connection.

    Attributes:
        remote_peer_id: The server's peer_id, learned from HELLO_ACK.
        max_payload: Largest payload accepted from this peer. Starts at the
            protocol ceiling (the manifest size is unknown in advance) and is
            tightened by the downloader once the chunk size is known.
        last_activity: Monotonic time of the last bytes received.
        closed: True once the connection is unusable.

    Invariants:
        * At most one pending request per ``(type, file_id, index)`` key.
        * After ``closed`` becomes True, ``_pending`` is empty and every
          future that was in it has an exception set.

    Concurrency: any number of coroutines may issue requests concurrently;
    only the internal reader task reads from the socket. Each request frame
    is handed to the transport in a single ``write`` call, so frames from
    concurrent callers cannot interleave.
    """

    def __init__(
        self,
        host: str,
        port: int,
        my_peer_id: str,
        my_tcp_port: int,
        on_have: Callable[[str, int], None] | None = None,
        on_activity: Callable[[], None] | None = None,
    ):
        """
        Args:
            host, port: The remote peer's TransferServer address.
            my_peer_id, my_tcp_port: Sent in HELLO to identify ourselves.
            on_have: Called as ``on_have(file_id, index)`` for each HAVE push.
            on_activity: Called whenever response data arrives: after each
                complete frame other than HAVE, and after every 64 KiB slice
                of a chunk still in transit. The download watchdog uses it to
                tell "slow but alive" from "silent".
        """
        self.host = host
        self.port = port
        self.remote_peer_id = ""
        self.max_payload = P.MAX_PAYLOAD_LEN
        self.last_activity = time.monotonic()
        self.closed = False
        self._my_peer_id = my_peer_id
        self._my_tcp_port = my_tcp_port
        self._on_have = on_have
        self._on_activity = on_activity
        self._reader: asyncio.StreamReader | None = None
        self._writer: asyncio.StreamWriter | None = None
        self._reader_task: asyncio.Task | None = None
        self._pending: dict[tuple, asyncio.Future] = {}

    # -- lifecycle ------------------------------------------------------------

    async def connect(self, timeout: float = CONNECT_TIMEOUT) -> None:
        """Open the TCP connection and perform the HELLO / HELLO_ACK handshake.

        Raises:
            OSError / asyncio.TimeoutError: the peer is unreachable.
            RemoteError: the peer refused us (``BUSY`` or ``VERSION``).
            ProtocolError: the peer did not answer with HELLO_ACK.
        """
        try:
            self._reader, self._writer = await asyncio.wait_for(
                asyncio.open_connection(self.host, self.port), timeout
            )
            self._writer.write(P.encode_frame(P.msg_hello(self._my_peer_id, self._my_tcp_port)))
            await self._writer.drain()
            header, _ = await asyncio.wait_for(P.read_frame(self._reader, max_payload=0), timeout)
            if header["type"] == P.ERROR:
                raise RemoteError(str(header.get("code")), str(header.get("msg")))
            if header["type"] != P.HELLO_ACK or header.get("v") != P.PROTOCOL_VERSION:
                raise P.ProtocolError("handshake failed: expected HELLO_ACK")
            self.remote_peer_id = P.require_str(header, "peer_id")
        except BaseException:
            self.closed = True
            if self._writer is not None:
                self._writer.close()
            raise
        self._touch()
        self._reader_task = asyncio.create_task(self._read_loop())

    def abort(self, exc: BaseException | None = None) -> None:
        """Synchronously mark the connection closed and fail everything pending.

        Usable from non-async code (callbacks, the download watchdog). The
        reader task ends by itself once the socket is closed; ``close``
        additionally waits for it.
        """
        self.closed = True
        if self._writer is not None:
            self._writer.close()
        pending, self._pending = self._pending, {}
        error = exc or P.ConnectionClosed("connection closed locally")
        for future in pending.values():
            if not future.done():
                future.set_exception(error)

    async def close(self) -> None:
        """Close the connection, fail anything still pending, and reap the reader task."""
        self.abort()
        if self._reader_task is not None:
            self._reader_task.cancel()
            await asyncio.gather(self._reader_task, return_exceptions=True)
            self._reader_task = None

    # -- requests ---------------------------------------------------------------

    async def get_manifest(self, file_id: str, timeout: float = CONTROL_TIMEOUT) -> bytes:
        """Fetch the raw manifest bytes for ``file_id``.

        The bytes are returned unparsed on purpose: the caller must verify
        them against the file_id (``Manifest.from_bytes``) before trusting
        any field.
        """
        _, payload = await asyncio.wait_for(
            self._request((P.MANIFEST, file_id), P.msg_manifest_req(file_id)), timeout
        )
        return payload

    async def get_bitfield(self, file_id: str, timeout: float = CONTROL_TIMEOUT) -> tuple[int, bytes]:
        """Fetch the peer's current bitfield.

        Returns:
            ``(chunks_total, packed_bits)``. Asking also subscribes this
            connection to HAVE pushes for the file.
        """
        header, payload = await asyncio.wait_for(
            self._request((P.BITFIELD, file_id), P.msg_bitfield_req(file_id)), timeout
        )
        return P.require_int(header, "chunks_total"), payload

    async def get_chunk(self, file_id: str, index: int) -> bytes:
        """Request one chunk and wait for it.

        There is deliberately no timeout here. Chunk deadlines belong to the
        download scheduler, which knows about progress on the whole
        connection; it calls ``abandon`` to cancel a request it has given up on.

        Raises:
            RemoteError: e.g. ``NO_CHUNK`` if the peer does not have it.
            RequestAbandoned: the scheduler cancelled the request.
            ConnectionError / ProtocolError: the connection failed.
        """
        _, payload = await self._request((P.CHUNK, file_id, index), P.msg_chunk_req(file_id, index))
        return payload

    def abandon(self, file_id: str, index: int) -> None:
        """Stop waiting for a chunk. A late reply, if any, is silently dropped."""
        future = self._pending.pop((P.CHUNK, file_id, index), None)
        if future is not None and not future.done():
            future.set_exception(RequestAbandoned(f"chunk {index} abandoned"))

    async def _request(self, key: tuple, header: dict[str, Any]) -> tuple[dict[str, Any], bytes]:
        """Register a pending response under ``key``, send ``header``, await the reply."""
        if self.closed or self._writer is None:
            raise P.ConnectionClosed("connection is closed")
        if key in self._pending:
            raise RuntimeError(f"duplicate outstanding request {key}")
        future: asyncio.Future = asyncio.get_running_loop().create_future()
        # Register before sending: the reply cannot arrive before the request
        # is written, but registering first makes that obvious rather than
        # dependent on scheduling order.
        self._pending[key] = future
        try:
            self._writer.write(P.encode_frame(header))
            await self._writer.drain()
            return await future
        finally:
            # Covers timeouts and cancellation: the key must be free for a retry.
            if self._pending.get(key) is future:
                del self._pending[key]

    # -- receiving ----------------------------------------------------------------

    def _touch(self) -> None:
        """Record that response data just arrived and notify the activity callback."""
        self.last_activity = time.monotonic()
        if self._on_activity is not None:
            self._on_activity()

    async def _read_loop(self) -> None:
        """Read frames forever, routing each to the request that awaits it."""
        assert self._reader is not None
        try:
            while True:
                header, payload = await P.read_frame(self._reader, self.max_payload, on_progress=self._touch)
                # HAVE does not count as liveness. It is unsolicited, so a
                # peer that never answers a request could otherwise keep its
                # deadlines alive indefinitely just by announcing chunks.
                if header["type"] != P.HAVE:
                    self._touch()
                self._route(header, payload)
        except (ConnectionError, OSError, P.ProtocolError) as exc:
            # A protocol error is handled like a broken connection: once the
            # framing is suspect, nothing further from this peer is usable.
            self.abort(exc)
        except Exception as exc:  # noqa: BLE001 - see below
            # Deliberately broad. Header fields come from an untrusted peer
            # and can be any JSON value (an unhashable list where a string
            # belongs, for instance). Whatever goes wrong while interpreting
            # them must close this connection cleanly; if this task simply
            # died, every pending request would wait forever.
            self.abort(P.ProtocolError(f"invalid message from peer: {exc!r}"))

    def _route(self, header: dict[str, Any], payload: bytes) -> None:
        """Deliver one received frame to the request that awaits it, or to the HAVE callback.

        Raises:
            ProtocolError: a message type a server must never send, or missing fields.
        """
        mtype = header["type"]
        if mtype == P.HAVE:
            if self._on_have is not None:
                self._on_have(P.require_str(header, "file_id"), P.require_int(header, "index"))
            return
        if mtype == P.CHUNK:
            key: tuple = (P.CHUNK, P.require_str(header, "file_id"), P.require_int(header, "index"))
        elif mtype in (P.MANIFEST, P.BITFIELD):
            key = (mtype, P.require_str(header, "file_id"))
        elif mtype == P.ERROR:
            self._route_error(header)
            return
        else:
            raise P.ProtocolError(f"unexpected message type {mtype!r}")
        future = self._pending.pop(key, None)
        # No pending future means the request was abandoned or already
        # satisfied; the late reply is dropped.
        if future is not None and not future.done():
            future.set_result((header, payload))

    def _route_error(self, header: dict[str, Any]) -> None:
        """Fail the single request an ERROR refers to, or the whole connection."""
        error = RemoteError(str(header.get("code")), str(header.get("msg")))
        response_type = _ERROR_REF_TO_RESPONSE.get(header.get("ref_type"))
        file_id = header.get("file_id")
        if response_type is None or not isinstance(file_id, str):
            # An error we cannot attribute to a request (e.g. BAD_REQUEST for
            # a frame the server could not parse) condemns the connection.
            raise P.ProtocolError(f"peer reported {error}")
        key: tuple = (response_type, file_id)
        if response_type == P.CHUNK:
            key += (header.get("index"),)
        future = self._pending.pop(key, None)
        if future is not None and not future.done():
            future.set_exception(error)
