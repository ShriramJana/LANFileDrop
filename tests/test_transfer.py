"""Client <-> server tests over real localhost TCP (no discovery, no scheduler).

Covers the request/response protocol end to end, including a complete
1 seeder -> 1 downloader transfer driven by hand.
"""

import asyncio

import pytest

from lanfiledrop import protocol as P
from lanfiledrop.bitfield import Bitfield
from lanfiledrop.client import PeerConnection, RemoteError, RequestAbandoned
from lanfiledrop.faults import FaultInjector
from lanfiledrop.manifest import Manifest, build_manifest
from lanfiledrop.server import TransferServer
from lanfiledrop.storage import ChunkStore
from helpers import make_file, run

CHUNK = 4096


class Seeder:
    """A TransferServer sharing one freshly generated file on an ephemeral port."""

    def __init__(self, tmp_path, size=10 * CHUNK + 123, **server_kwargs):
        path = tmp_path / "seed.bin"
        self.data = make_file(path, size)
        self.manifest = build_manifest(str(path), chunk_size=CHUNK)
        self.store = ChunkStore.for_seeding(str(path), self.manifest)
        self.files = {self.manifest.file_id: self.store}
        self.server = TransferServer("seedpeer", self.files, **server_kwargs)

    async def __aenter__(self):
        self.port = await self.server.start("127.0.0.1", 0)
        return self

    async def __aexit__(self, *exc):
        await self.server.stop()
        self.store.close()

    def connect(self, **kwargs) -> PeerConnection:
        return PeerConnection("127.0.0.1", self.port, "dlpeer", 0, **kwargs)


def test_one_seeder_one_downloader_file_identical(tmp_path):
    async def go():
        async with Seeder(tmp_path) as seeder:
            conn = seeder.connect()
            await conn.connect()
            assert conn.remote_peer_id == "seedpeer"

            file_id = seeder.manifest.file_id
            manifest = Manifest.from_bytes(await conn.get_manifest(file_id), file_id)
            total, bits = await conn.get_bitfield(file_id)
            assert Bitfield.from_bytes(total, bits).is_complete()

            store = ChunkStore.for_download(str(tmp_path / "out"), manifest)
            for i in range(manifest.num_chunks):
                assert await store.write_chunk(i, await conn.get_chunk(file_id, i))
            final = await store.finalize()
            with open(final, "rb") as fh:
                assert fh.read() == seeder.data
            store.close()
            await conn.close()

    run(go())


def test_pipelined_requests_are_matched_by_index(tmp_path):
    async def go():
        async with Seeder(tmp_path) as seeder:
            conn = seeder.connect()
            await conn.connect()
            fid = seeder.manifest.file_id
            order = [7, 2, 9, 0, 5]
            chunks = await asyncio.gather(*(conn.get_chunk(fid, i) for i in order))
            for i, chunk in zip(order, chunks):
                assert seeder.manifest.verify_chunk(i, chunk)
            await conn.close()

    run(go())


def test_unknown_file_and_missing_chunk_errors(tmp_path):
    async def go():
        async with Seeder(tmp_path) as seeder:
            conn = seeder.connect()
            await conn.connect()
            with pytest.raises(RemoteError) as err:
                await conn.get_manifest("f" * 64)
            assert err.value.code == P.ERR_UNKNOWN_FILE

            fid = seeder.manifest.file_id
            seeder.store.have.clear(3)  # pretend this peer is a partial seeder
            with pytest.raises(RemoteError) as err:
                await conn.get_chunk(fid, 3)
            assert err.value.code == P.ERR_NO_CHUNK
            with pytest.raises(RemoteError) as err:
                await conn.get_chunk(fid, 9999)
            assert err.value.code == P.ERR_BAD_REQUEST
            # The connection survives per-request errors.
            assert seeder.manifest.verify_chunk(4, await conn.get_chunk(fid, 4))
            await conn.close()

    run(go())


def test_have_is_pushed_to_subscribed_clients(tmp_path):
    async def go():
        async with Seeder(tmp_path) as seeder:
            got = []
            conn = seeder.connect(on_have=lambda fid, i: got.append((fid, i)))
            await conn.connect()
            fid = seeder.manifest.file_id
            seeder.server.announce_have(fid, 1)  # before BITFIELD_REQ: not subscribed
            await conn.get_bitfield(fid)
            seeder.server.announce_have(fid, 6)
            await conn.get_chunk(fid, 0)  # round trip so the push has been read
            assert got == [(fid, 6)]
            await conn.close()

    run(go())


def test_version_mismatch_is_refused(tmp_path):
    async def go():
        async with Seeder(tmp_path) as seeder:
            reader, writer = await asyncio.open_connection("127.0.0.1", seeder.port)
            writer.write(P.encode_frame({"type": P.HELLO, "v": 99, "peer_id": "x", "tcp_port": 1}))
            header, _ = await P.read_frame(reader)
            assert (header["type"], header["code"]) == (P.ERROR, P.ERR_VERSION)
            writer.close()

    run(go())


def test_request_with_payload_is_a_protocol_error(tmp_path):
    async def go():
        async with Seeder(tmp_path) as seeder:
            reader, writer = await asyncio.open_connection("127.0.0.1", seeder.port)
            writer.write(P.encode_frame(P.msg_hello("x", 1)))
            assert (await P.read_frame(reader))[0]["type"] == P.HELLO_ACK
            writer.write(P.encode_frame(P.msg_chunk_req("a" * 64, 0), b"unexpected payload"))
            header, _ = await P.read_frame(reader)
            assert (header["type"], header["code"]) == (P.ERROR, P.ERR_BAD_REQUEST)
            assert await reader.read() == b""  # server closed the connection
            writer.close()

    run(go())


def test_busy_beyond_connection_limit(tmp_path):
    async def go():
        async with Seeder(tmp_path, max_connections=2) as seeder:
            a, b, c = seeder.connect(), seeder.connect(), seeder.connect()
            await a.connect()
            await b.connect()
            with pytest.raises(RemoteError) as err:
                await c.connect()
            assert err.value.code == P.ERR_BUSY
            await a.close()
            await asyncio.sleep(0.05)  # let the server notice the freed slot
            d = seeder.connect()
            await d.connect()
            await asyncio.gather(b.close(), d.close())

    run(go())


def test_corrupting_server_is_caught_by_hash(tmp_path):
    async def go():
        async with Seeder(tmp_path, faults=FaultInjector(corrupt_rate=1.0)) as seeder:
            conn = seeder.connect()
            await conn.connect()
            chunk = await conn.get_chunk(seeder.manifest.file_id, 0)
            assert len(chunk) == CHUNK
            assert not seeder.manifest.verify_chunk(0, chunk)
            await conn.close()

    run(go())


def test_server_crash_fails_pending_requests(tmp_path):
    async def go():
        seeder = Seeder(tmp_path)
        # "Dying" aborts the sockets, as a killed process would.
        seeder.server = TransferServer("seedpeer", seeder.files,
                                       faults=FaultInjector(die_after=2, die=lambda: seeder.server.abort()))
        async with seeder:
            conn = seeder.connect()
            await conn.connect()
            fid = seeder.manifest.file_id
            results = await asyncio.gather(*(conn.get_chunk(fid, i) for i in range(5)), return_exceptions=True)
            delivered = [r for r in results if isinstance(r, bytes)]
            failed = [r for r in results if isinstance(r, ConnectionError)]
            assert len(delivered) == 2 and len(failed) == 3
            assert conn.closed
            with pytest.raises(ConnectionError):
                await conn.get_chunk(fid, 9)

    run(go())


def test_abandon_releases_the_waiter(tmp_path):
    async def go():
        async with Seeder(tmp_path) as seeder:
            conn = seeder.connect()
            await conn.connect()
            fid = seeder.manifest.file_id
            task = asyncio.create_task(conn.get_chunk(fid, 1))
            await asyncio.sleep(0)  # request registered, reply not yet read
            conn.abandon(fid, 1)
            with pytest.raises(RequestAbandoned):
                await task
            # The late reply is dropped and the connection keeps working.
            assert seeder.manifest.verify_chunk(2, await conn.get_chunk(fid, 2))
            await conn.close()

    run(go())


def test_connect_to_closed_port_fails_cleanly():
    async def go():
        conn = PeerConnection("127.0.0.1", 1, "dlpeer", 0)
        with pytest.raises(OSError):
            await conn.connect(timeout=2)
        assert conn.closed

    run(go())


def test_malformed_error_closes_the_connection_instead_of_hanging():
    """Header fields are untrusted: an unhashable ``ref_type`` must not kill the reader silently."""
    async def rude_server(reader, writer):
        await P.read_frame(reader)
        writer.write(P.encode_frame(P.msg_hello_ack("rudepeer")))
        await P.read_frame(reader)
        writer.write(P.encode_frame({"type": P.ERROR, "code": "X", "msg": "m", "ref_type": [1], "index": [2]}))
        await reader.read()
        writer.close()

    async def go():
        server = await asyncio.start_server(rude_server, "127.0.0.1", 0)
        conn = PeerConnection("127.0.0.1", server.sockets[0].getsockname()[1], "dlpeer", 0)
        await conn.connect()
        with pytest.raises(P.ProtocolError):
            await asyncio.wait_for(conn.get_chunk("a" * 64, 0), 2)
        assert conn.closed
        await conn.close()
        server.close()

    run(go())
