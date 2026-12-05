"""Transfer protocol: TCP frame format and message vocabulary.

This module is the single source of truth for what travels over a TCP
connection between two peers. ``server.py`` and ``client.py`` never build or
parse frame bytes themselves: they create headers with the ``msg_*`` helpers
here, encode them with ``encode_frame`` (or ``encode_prefix`` when the
payload is streamed separately) and decode with ``read_frame``.

Frame layout
============

TCP is a byte stream with no message boundaries, so every message is wrapped
in a length-prefixed frame::

    +----------------+----------------------+-----------------------+
    | hdr_len (4 B)  | header (hdr_len B)   | payload (0..N B)      |
    | uint32, BE     | UTF-8 JSON object    | raw bytes; length is  |
    |                |                      | header["payload_len"] |
    +----------------+----------------------+-----------------------+

* ``hdr_len`` is an unsigned 32-bit big-endian (network order) integer.
* The header is always a JSON object and always carries ``"type"``.
* ``"payload_len"`` is present only when a binary payload follows; when it is
  absent the payload is empty.

Why JSON header + raw payload: control information stays human-readable
(a Wireshark capture shows ``{"type":"CHUNK_REQ","index":17,...}`` in plain
text, and adding a field never breaks old parsers), while chunk data is sent
as raw bytes. Putting chunk data *inside* JSON would require base64, which
inflates every chunk by 33% and costs CPU on both ends.

Limits: ``hdr_len`` may not exceed 64 KiB and ``payload_len`` may not exceed
the limit the reader passes in (the chunk size once it is known). A frame
over either limit is a protocol error and the connection is closed. Without
these caps a buggy or hostile peer could make us allocate gigabytes by
sending a huge length prefix.

Message types
=============

C = the side that opened the connection (client), S = the listener (server).

    Type          Dir    Header fields                          Payload
    ------------  -----  -------------------------------------  ---------------------
    HELLO         C->S   v, peer_id, tcp_port                   none (first message)
    HELLO_ACK     S->C   v, peer_id                             none
    MANIFEST_REQ  C->S   file_id                                none
    MANIFEST      S->C   file_id, payload_len                   canonical manifest JSON
    BITFIELD_REQ  C->S   file_id                                none
    BITFIELD      S->C   file_id, chunks_total, payload_len     packed bits, MSB-first
    CHUNK_REQ     C->S   file_id, index                         none
    CHUNK         S->C   file_id, index, payload_len            raw chunk bytes
    HAVE          S->C   file_id, index                         none (unsolicited)
    ERROR         S->C   code, msg, [ref_type, file_id, index]  none

``HAVE`` is pushed by a server that is itself still downloading: it tells
each connected client that one more chunk just became available, so clients
do not have to poll the bitfield.

``ERROR`` echoes the failed request's ``file_id`` / ``index`` when they are
known. Requests are pipelined and may be answered out of order, so without
the echo a client could not tell *which* outstanding request failed.

Error codes: UNKNOWN_FILE, NO_CHUNK, BAD_REQUEST, VERSION, BUSY.
"""

from __future__ import annotations

import asyncio
import json
import struct
from typing import Any, Callable

PROTOCOL_VERSION = 1

# --- size limits -----------------------------------------------------------
HEADER_LEN_BYTES = 4
MAX_HEADER_LEN = 64 * 1024
# Absolute ceiling for any payload. It doubles as the largest chunk size a
# manifest may declare, so a CHUNK frame can always be received in one piece.
MAX_PAYLOAD_LEN = 16 * 1024 * 1024
# Payloads are pulled off the socket in slices of this size so the receiver
# can report progress while a large chunk is still arriving (see read_frame).
READ_SLICE = 64 * 1024

# --- message types ---------------------------------------------------------
HELLO = "HELLO"
HELLO_ACK = "HELLO_ACK"
MANIFEST_REQ = "MANIFEST_REQ"
MANIFEST = "MANIFEST"
BITFIELD_REQ = "BITFIELD_REQ"
BITFIELD = "BITFIELD"
CHUNK_REQ = "CHUNK_REQ"
CHUNK = "CHUNK"
HAVE = "HAVE"
ERROR = "ERROR"

# --- error codes -----------------------------------------------------------
ERR_UNKNOWN_FILE = "UNKNOWN_FILE"  # the server does not share this file_id
ERR_NO_CHUNK = "NO_CHUNK"          # the server shares the file but lacks this chunk
ERR_BAD_REQUEST = "BAD_REQUEST"    # malformed or unexpected message
ERR_VERSION = "VERSION"            # protocol version mismatch in HELLO
ERR_BUSY = "BUSY"                  # server is at its connection limit

_HDR_LEN = struct.Struct(">I")  # ">" = big-endian, "I" = uint32


class ProtocolError(Exception):
    """The remote peer violated the framing or message rules.

    The only safe reaction is to close the connection: after a framing error
    we no longer know where the next frame starts.
    """


class ConnectionClosed(ConnectionError):
    """The TCP stream ended (cleanly or mid-frame)."""


# ---------------------------------------------------------------------------
# Encoding
# ---------------------------------------------------------------------------

def encode_prefix(header: dict[str, Any], payload_len: int = 0) -> bytes:
    """Encode everything that precedes the payload: length prefix + JSON header.

    Exposed separately from ``encode_frame`` because the server streams large
    chunk payloads through the upload rate limiter slice by slice and must
    therefore write the prefix and the payload independently.

    Args:
        header: Message header; must contain ``"type"``.
        payload_len: Number of payload bytes the caller will send afterwards.
            ``payload_len`` is written into the header only when non-zero.

    Raises:
        ProtocolError: if the encoded header exceeds ``MAX_HEADER_LEN`` or the
            payload exceeds ``MAX_PAYLOAD_LEN``.
    """
    if "type" not in header:
        raise ProtocolError("header has no 'type'")
    if payload_len:
        if payload_len > MAX_PAYLOAD_LEN:
            raise ProtocolError(f"payload of {payload_len} bytes exceeds the protocol limit")
        header = {**header, "payload_len": payload_len}
    # Compact separators: headers are small, but there is one per chunk.
    raw = json.dumps(header, separators=(",", ":")).encode("utf-8")
    if len(raw) > MAX_HEADER_LEN:
        raise ProtocolError(f"header of {len(raw)} bytes exceeds {MAX_HEADER_LEN}")
    return _HDR_LEN.pack(len(raw)) + raw


def encode_frame(header: dict[str, Any], payload: bytes = b"") -> bytes:
    """Encode one complete frame (prefix + payload) ready for ``writer.write``."""
    return encode_prefix(header, len(payload)) + payload


# ---------------------------------------------------------------------------
# Decoding
# ---------------------------------------------------------------------------

async def _read_exactly(reader: asyncio.StreamReader, n: int) -> bytes:
    """``readexactly`` that reports end-of-stream as ``ConnectionClosed``.

    TCP may deliver a frame in arbitrarily small pieces; ``readexactly``
    hides that by waiting until all ``n`` bytes have arrived.
    """
    try:
        return await reader.readexactly(n)
    except asyncio.IncompleteReadError as exc:
        raise ConnectionClosed("connection closed by peer") from exc


async def read_frame(
    reader: asyncio.StreamReader,
    max_payload: int = MAX_PAYLOAD_LEN,
    on_progress: Callable[[], None] | None = None,
) -> tuple[dict[str, Any], bytes]:
    """Read and validate exactly one frame.

    Args:
        reader: Stream positioned at a frame boundary.
        max_payload: Largest acceptable ``payload_len``. Servers pass 0
            because no client-to-server message carries a payload; a
            downloader passes the chunk size once the manifest is known.
        on_progress: Called after every slice of payload received. The
            downloader uses it as a liveness signal so that a large chunk
            arriving slowly over a rate-limited link is not mistaken for a
            dead peer.

    Returns:
        ``(header, payload)``; ``payload`` is ``b""`` when the frame has none.

    Raises:
        ConnectionClosed: the stream ended before a full frame arrived.
        ProtocolError: bad length, non-JSON header, missing ``type``, or a
            frame over the size limits.
    """
    (hdr_len,) = _HDR_LEN.unpack(await _read_exactly(reader, HEADER_LEN_BYTES))
    # Validate the length *before* reading that many bytes: this check is what
    # stops a bogus 4 GiB prefix from turning into a 4 GiB allocation.
    if hdr_len == 0 or hdr_len > MAX_HEADER_LEN:
        raise ProtocolError(f"header length {hdr_len} outside 1..{MAX_HEADER_LEN}")
    raw = await _read_exactly(reader, hdr_len)
    try:
        header = json.loads(raw.decode("utf-8"))
    except (ValueError, RecursionError) as exc:
        # ValueError covers invalid UTF-8, invalid JSON, and integers too long
        # to convert; RecursionError covers absurdly deep nesting. All are
        # just malformed input from the remote peer.
        raise ProtocolError("header is not valid UTF-8 JSON") from exc
    if not isinstance(header, dict) or not isinstance(header.get("type"), str):
        raise ProtocolError("header must be a JSON object with a string 'type'")

    payload_len = header.get("payload_len", 0)
    # bool is a subclass of int in Python, so exclude it explicitly.
    if not isinstance(payload_len, int) or isinstance(payload_len, bool) or payload_len < 0:
        raise ProtocolError("payload_len must be a non-negative integer")
    if payload_len > max_payload:
        raise ProtocolError(f"payload of {payload_len} bytes exceeds limit of {max_payload}")

    if payload_len == 0:
        return header, b""
    parts: list[bytes] = []
    remaining = payload_len
    while remaining:
        piece = await _read_exactly(reader, min(READ_SLICE, remaining))
        parts.append(piece)
        remaining -= len(piece)
        if on_progress is not None:
            on_progress()
    return header, b"".join(parts)


# ---------------------------------------------------------------------------
# Field validation
# ---------------------------------------------------------------------------

def require_str(header: dict[str, Any], field: str) -> str:
    """Return ``header[field]`` if it is a non-empty string, else raise ProtocolError."""
    value = header.get(field)
    if not isinstance(value, str) or not value:
        raise ProtocolError(f"{header.get('type')}: missing or invalid '{field}'")
    return value


def require_int(header: dict[str, Any], field: str) -> int:
    """Return ``header[field]`` if it is a non-negative integer, else raise ProtocolError."""
    value = header.get(field)
    if not isinstance(value, int) or isinstance(value, bool) or value < 0:
        raise ProtocolError(f"{header.get('type')}: missing or invalid '{field}'")
    return value


# ---------------------------------------------------------------------------
# Header builders: one per message type, mirroring the table in the docstring.
# Building headers in one place keeps field names consistent between the
# sending side and the receiving side.
# ---------------------------------------------------------------------------

def msg_hello(peer_id: str, tcp_port: int) -> dict[str, Any]:
    """First message on every connection: who is calling and which version."""
    return {"type": HELLO, "v": PROTOCOL_VERSION, "peer_id": peer_id, "tcp_port": tcp_port}


def msg_hello_ack(peer_id: str) -> dict[str, Any]:
    """Server's reply to HELLO; confirms the version and names the server."""
    return {"type": HELLO_ACK, "v": PROTOCOL_VERSION, "peer_id": peer_id}


def msg_manifest_req(file_id: str) -> dict[str, Any]:
    """Ask for the manifest of ``file_id``."""
    return {"type": MANIFEST_REQ, "file_id": file_id}


def msg_manifest(file_id: str) -> dict[str, Any]:
    """Header for a MANIFEST frame; the payload is the canonical manifest JSON."""
    return {"type": MANIFEST, "file_id": file_id}


def msg_bitfield_req(file_id: str) -> dict[str, Any]:
    """Ask which chunks of ``file_id`` the server holds; also subscribes to its HAVE pushes."""
    return {"type": BITFIELD_REQ, "file_id": file_id}


def msg_bitfield(file_id: str, chunks_total: int) -> dict[str, Any]:
    """Header for a BITFIELD frame; ``chunks_total`` tells the client how many
    of the payload's bits are meaningful (the last byte may be padded)."""
    return {"type": BITFIELD, "file_id": file_id, "chunks_total": chunks_total}


def msg_chunk_req(file_id: str, index: int) -> dict[str, Any]:
    """Ask for chunk ``index`` of ``file_id``."""
    return {"type": CHUNK_REQ, "file_id": file_id, "index": index}


def msg_chunk(file_id: str, index: int) -> dict[str, Any]:
    """Header for a CHUNK frame; the payload is the raw chunk."""
    return {"type": CHUNK, "file_id": file_id, "index": index}


def msg_have(file_id: str, index: int) -> dict[str, Any]:
    """Unsolicited notice that the sender now holds chunk ``index``."""
    return {"type": HAVE, "file_id": file_id, "index": index}


def msg_error(
    code: str,
    msg: str,
    ref_type: str | None = None,
    file_id: str | None = None,
    index: int | None = None,
) -> dict[str, Any]:
    """Build an ERROR header.

    ``ref_type`` / ``file_id`` / ``index`` identify the request that failed so
    the client can fail exactly that pending request (see module docstring).
    """
    header: dict[str, Any] = {"type": ERROR, "code": code, "msg": msg}
    if ref_type is not None:
        header["ref_type"] = ref_type
    if file_id is not None:
        header["file_id"] = file_id
    if index is not None:
        header["index"] = index
    return header
