"""Unit tests for the frame codec: round-trips, fragmentation, size limits."""

import asyncio
import struct

import pytest

from lanfiledrop import protocol as P
from helpers import run

FID = "ab" * 32

# One example of every message type in the protocol table, with a payload
# where the type carries one.
ALL_MESSAGES = [
    (P.msg_hello("8f3c1a2e", 50001), b""),
    (P.msg_hello_ack("b71d09aa"), b""),
    (P.msg_manifest_req(FID), b""),
    (P.msg_manifest(FID), b'{"v":1}'),
    (P.msg_bitfield_req(FID), b""),
    (P.msg_bitfield(FID, 12), b"\xff\xf0"),
    (P.msg_chunk_req(FID, 7), b""),
    (P.msg_chunk(FID, 7), bytes(range(256)) * 4),
    (P.msg_have(FID, 3), b""),
    (P.msg_error(P.ERR_NO_CHUNK, "not yet", ref_type=P.CHUNK_REQ, file_id=FID, index=9), b""),
]


def reader_with(data: bytes, eof: bool = True) -> asyncio.StreamReader:
    reader = asyncio.StreamReader()
    reader.feed_data(data)
    if eof:
        reader.feed_eof()
    return reader


@pytest.mark.parametrize("header,payload", ALL_MESSAGES, ids=[h["type"] for h, _ in ALL_MESSAGES])
def test_round_trip_every_message_type(header, payload):
    async def go():
        got_header, got_payload = await P.read_frame(reader_with(P.encode_frame(header, payload)))
        assert got_payload == payload
        expected = dict(header)
        if payload:
            expected["payload_len"] = len(payload)
        assert got_header == expected

    run(go())


def test_payload_len_absent_without_payload():
    async def go():
        header, _ = await P.read_frame(reader_with(P.encode_frame(P.msg_chunk_req(FID, 1))))
        assert "payload_len" not in header

    run(go())


def test_partial_reads_across_frame_boundaries():
    """TCP may split frames anywhere; feed two frames one byte at a time."""
    frames = P.encode_frame(P.msg_chunk(FID, 0), b"hello world") + P.encode_frame(P.msg_have(FID, 5))

    async def go():
        reader = asyncio.StreamReader()

        async def feed():
            for i in range(len(frames)):
                reader.feed_data(frames[i:i + 1])
                await asyncio.sleep(0)
            reader.feed_eof()

        feeder = asyncio.create_task(feed())
        h1, p1 = await P.read_frame(reader)
        h2, p2 = await P.read_frame(reader)
        await feeder
        assert (h1["type"], h1["index"], p1) == (P.CHUNK, 0, b"hello world")
        assert (h2["type"], h2["index"], p2) == (P.HAVE, 5, b"")

    run(go())


def test_two_frames_in_one_segment():
    async def go():
        reader = reader_with(P.encode_frame(P.msg_have(FID, 1)) + P.encode_frame(P.msg_have(FID, 2)))
        assert (await P.read_frame(reader))[0]["index"] == 1
        assert (await P.read_frame(reader))[0]["index"] == 2

    run(go())


def test_oversize_header_rejected_before_reading_it():
    async def go():
        # Only the 4-byte prefix is supplied: the limit must trip on the
        # declared length, not after buffering the whole header.
        reader = reader_with(struct.pack(">I", P.MAX_HEADER_LEN + 1), eof=False)
        with pytest.raises(P.ProtocolError):
            await P.read_frame(reader)

    run(go())


def test_zero_length_header_rejected():
    async def go():
        with pytest.raises(P.ProtocolError):
            await P.read_frame(reader_with(struct.pack(">I", 0)))

    run(go())


def test_oversize_payload_rejected():
    async def go():
        frame = P.encode_frame(P.msg_chunk(FID, 0), b"x" * 100)
        with pytest.raises(P.ProtocolError):
            await P.read_frame(reader_with(frame), max_payload=99)
        # Exactly at the limit is fine.
        _, payload = await P.read_frame(reader_with(frame), max_payload=100)
        assert len(payload) == 100

    run(go())


@pytest.mark.parametrize("raw", [b"not json", b"[1,2]", b'{"no_type":1}', b'{"type":5}', b"\xff\xfe"])
def test_malformed_header_rejected(raw):
    async def go():
        with pytest.raises(P.ProtocolError):
            await P.read_frame(reader_with(struct.pack(">I", len(raw)) + raw))

    run(go())


@pytest.mark.parametrize("bad", [-1, "10", 1.5, True])
def test_invalid_payload_len_rejected(bad):
    import json

    async def go():
        raw = json.dumps({"type": "CHUNK", "payload_len": bad}).encode()
        with pytest.raises(P.ProtocolError):
            await P.read_frame(reader_with(struct.pack(">I", len(raw)) + raw + b"x" * 16))

    run(go())


def test_eof_reports_connection_closed():
    async def go():
        with pytest.raises(P.ConnectionClosed):
            await P.read_frame(reader_with(b""))  # clean close between frames
        frame = P.encode_frame(P.msg_chunk(FID, 0), b"0123456789")
        with pytest.raises(P.ConnectionClosed):
            await P.read_frame(reader_with(frame[:-3]))  # peer died mid-payload

    run(go())


def test_progress_callback_fires_per_slice():
    async def go():
        calls = []
        payload = b"z" * (P.READ_SLICE * 2 + 10)
        await P.read_frame(reader_with(P.encode_frame(P.msg_chunk(FID, 0), payload)),
                           on_progress=lambda: calls.append(1))
        assert len(calls) == 3

    run(go())


def test_encode_rejects_oversize_and_typeless_headers():
    with pytest.raises(P.ProtocolError):
        P.encode_frame({"type": "X", "pad": "a" * P.MAX_HEADER_LEN})
    with pytest.raises(P.ProtocolError):
        P.encode_frame({"no": "type"})


def test_require_helpers():
    assert P.require_str({"type": "X", "file_id": "abc"}, "file_id") == "abc"
    assert P.require_int({"type": "X", "index": 0}, "index") == 0
    for header, fn, field in [
        ({"type": "X"}, P.require_str, "file_id"),
        ({"type": "X", "file_id": 5}, P.require_str, "file_id"),
        ({"type": "X", "index": -1}, P.require_int, "index"),
        ({"type": "X", "index": True}, P.require_int, "index"),
    ]:
        with pytest.raises(P.ProtocolError):
            fn(header, field)


@pytest.mark.parametrize("raw", [
    b'{"type":"X","deep":' + b"[" * 30000,                 # nesting far beyond any real message
    b'{"type":"X","n":' + b"9" * 6000 + b"}",              # integer too long to convert
], ids=["deep-nesting", "huge-integer"])
def test_hostile_json_is_a_protocol_error_not_a_crash(raw):
    async def go():
        with pytest.raises(P.ProtocolError):
            await P.read_frame(reader_with(struct.pack(">I", len(raw)) + raw))

    run(go())
