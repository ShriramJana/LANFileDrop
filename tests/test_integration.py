"""Integration tests: several complete peers in one process, over localhost TCP.

Each peer is a real ``Peer`` (transfer server, storage, scheduler, download
driver). Only UDP discovery is replaced: the tests fill each downloader's
``PeerTable`` by hand, which keeps them independent of whether the machine's
network permits broadcast. Discovery itself is covered in test_discovery.py.
"""

import asyncio
import hashlib
import os
import random

import pytest

from lanfiledrop import protocol as P
from lanfiledrop.bitfield import Bitfield
from lanfiledrop.download import DownloadError
from lanfiledrop.faults import FaultInjector
from lanfiledrop.log import EventLog
from lanfiledrop.peer import Peer, PeerConfig
from helpers import make_file, run

CHUNK = 16 * 1024
NUM_CHUNKS = 64
SIZE = CHUNK * NUM_CHUNKS - 1000  # last chunk is short
# Slow enough that a download lasts a few hundred ms, so every seeder gets a
# share of the work and mid-download events (death, HAVE) really are "mid".
SLOW = 1024 * 1024  # bytes/s per seeder


class Swarm:
    """Creates peers for one test and stops them all afterwards."""

    def __init__(self, tmp_path):
        self.tmp_path = tmp_path
        self.peers: list[Peer] = []
        self.src = str(tmp_path / "source.bin")
        self.data = make_file(self.src, SIZE)

    async def peer(self, faults=None, **config) -> Peer:
        peer = Peer(PeerConfig(tcp_port=0, host="127.0.0.1", **config), enable_discovery=False,
                    events=EventLog(keep=True), faults=faults)
        await peer.start()
        self.peers.append(peer)
        return peer

    async def seeder(self, **kwargs) -> Peer:
        peer = await self.peer(**kwargs)
        await peer.seed(self.src, CHUNK)
        return peer

    def out_dir(self, name="out") -> str:
        return str(self.tmp_path / name)

    def assert_identical(self, path):
        with open(path, "rb") as fh:
            got = fh.read()
        assert hashlib.sha256(got).hexdigest() == hashlib.sha256(self.data).hexdigest()

    async def stop(self):
        await asyncio.gather(*(p.stop() for p in self.peers))


def introduce(downloader: Peer, *sources: Peer) -> None:
    """Stand-in for discovery: tell ``downloader`` about ``sources``."""
    for source in sources:
        downloader.table.update(source.peer_id, "127.0.0.1", source.port, source.advertised_files())


def sources_of(peer: Peer) -> dict[str, int]:
    """How many chunks each source supplied, from the downloader's event log."""
    counts: dict[str, int] = {}
    for event in peer.events.records:
        if event["event"] == "chunk_ok":
            counts[event["source"]] = counts.get(event["source"], 0) + 1
    return counts


def swarm_test(fn):
    """Run an async test body with a Swarm, always cleaning up its peers."""
    def wrapper(tmp_path):
        async def go():
            swarm = Swarm(tmp_path)
            try:
                await fn(swarm)
            finally:
                await swarm.stop()
        run(go())
    wrapper.__name__ = fn.__name__
    wrapper.__doc__ = fn.__doc__
    return wrapper


@swarm_test
async def test_one_seeder_one_downloader(swarm):
    seeder = await swarm.seeder()
    downloader = await swarm.peer()
    introduce(downloader, seeder)

    result = await downloader.download("source.bin", swarm.out_dir())

    swarm.assert_identical(result.path)
    assert result.verified and result.bad_chunks == 0
    assert result.chunks_by_peer == {seeder.peer_id: NUM_CHUNKS}
    assert not os.path.exists(result.path + ".part")


@swarm_test
async def test_three_seeders_all_contribute(swarm):
    seeders = [await swarm.seeder(upload_limit=SLOW) for _ in range(3)]
    downloader = await swarm.peer()
    introduce(downloader, *seeders)

    result = await downloader.download("source.bin", swarm.out_dir())

    swarm.assert_identical(result.path)
    counts = sources_of(downloader)
    assert set(counts) == {s.peer_id for s in seeders}   # chunks came from all three
    assert sum(counts.values()) == NUM_CHUNKS            # and each chunk exactly once
    assert min(counts.values()) >= NUM_CHUNKS // 6       # load is spread, not token


@swarm_test
async def test_download_by_file_id_prefix(swarm):
    seeder = await swarm.seeder()
    downloader = await swarm.peer()
    introduce(downloader, seeder)
    file_id = next(iter(seeder.files))

    result = await downloader.download(file_id[:12], swarm.out_dir())

    assert result.file_id == file_id
    swarm.assert_identical(result.path)


@swarm_test
async def test_corrupting_seeder_is_detected_and_output_is_identical(swarm):
    good = [await swarm.seeder(upload_limit=SLOW) for _ in range(2)]
    bad = await swarm.seeder(upload_limit=SLOW, faults=FaultInjector(corrupt_rate=0.3, rng=random.Random(5)))
    downloader = await swarm.peer()
    introduce(downloader, bad, *good)

    result = await downloader.download("source.bin", swarm.out_dir())

    swarm.assert_identical(result.path)
    bad_events = [e for e in downloader.events.records if e["event"] == "chunk_bad"]
    assert result.bad_chunks == len(bad_events) >= 1
    assert {e["source"] for e in bad_events} == {bad.peer_id}   # only the faulty peer was blamed
    # Every chunk that arrived corrupt was later fetched intact from another peer.
    ok_sources = {e["index"]: e["source"] for e in downloader.events.records if e["event"] == "chunk_ok"}
    assert len(ok_sources) == NUM_CHUNKS
    for event in bad_events:
        assert ok_sources[event["index"]] != bad.peer_id


@swarm_test
async def test_always_corrupt_peer_strikes_out(swarm):
    good = await swarm.seeder(upload_limit=SLOW)
    bad = await swarm.seeder(upload_limit=SLOW, faults=FaultInjector(corrupt_rate=1.0))
    downloader = await swarm.peer()
    introduce(downloader, bad, good)

    result = await downloader.download("source.bin", swarm.out_dir())

    swarm.assert_identical(result.path)
    assert result.chunks_by_peer.get(bad.peer_id, 0) == 0
    assert result.chunks_by_peer[good.peer_id] == NUM_CHUNKS
    # Three strikes; a fourth bad chunk can already be in the pipeline when the third lands.
    assert 3 <= result.bad_chunks <= 4
    dead = [e for e in downloader.events.records if e["event"] == "peer_dead"]
    assert [(e["source"], "corrupt" in e["reason"]) for e in dead] == [(bad.peer_id, True)]


@swarm_test
async def test_seeder_dying_mid_download(swarm):
    healthy = [await swarm.seeder(upload_limit=SLOW) for _ in range(2)]
    # "Dying" resets this peer's sockets, which is what a killed process looks like remotely.
    doomed_faults = FaultInjector(die_after=20, die=lambda: doomed.crash())
    doomed = await swarm.seeder(upload_limit=SLOW, faults=doomed_faults)
    downloader = await swarm.peer()
    introduce(downloader, doomed, *healthy)

    result = await downloader.download("source.bin", swarm.out_dir())

    swarm.assert_identical(result.path)
    assert doomed_faults.served == 20
    counts = sources_of(downloader)
    assert counts[doomed.peer_id] <= 20
    assert sum(counts.values()) == NUM_CHUNKS
    dead = [e for e in downloader.events.records if e["event"] == "peer_dead"]
    assert [e["source"] for e in dead] == [doomed.peer_id]


@swarm_test
async def test_downloader_serves_partial_file_to_second_downloader(swarm):
    seeder = await swarm.seeder(upload_limit=SLOW)
    first = await swarm.peer()
    second = await swarm.peer()
    introduce(first, seeder)

    first_task = asyncio.create_task(first.download("source.bin", swarm.out_dir("first")))
    # Wait until `first` holds part of the file, then point `second` at it alone.
    while not first.files or next(iter(first.files.values())).have.count() < 4:
        await asyncio.sleep(0.01)
    partial = first.advertised_files()[0]
    assert 0 < partial["chunks_have"] < partial["chunks_total"]   # it advertises a partial count
    introduce(second, first)

    second_result = await second.download("source.bin", swarm.out_dir("second"))
    first_result = await first_task

    swarm.assert_identical(first_result.path)
    swarm.assert_identical(second_result.path)
    # `second` never knew the seeder: everything came from the peer that was
    # itself still downloading, announced chunk by chunk through HAVE.
    assert second_result.chunks_by_peer == {first.peer_id: NUM_CHUNKS}


@swarm_test
async def test_two_downloaders_trade_chunks(swarm):
    seeder = await swarm.seeder(upload_limit=SLOW)
    a = await swarm.peer()
    b = await swarm.peer()
    introduce(a, seeder)
    introduce(b, seeder)

    task_a = asyncio.create_task(a.download("source.bin", swarm.out_dir("a")))
    task_b = asyncio.create_task(b.download("source.bin", swarm.out_dir("b")))
    while not (a.files and b.files):
        await asyncio.sleep(0.01)
    introduce(a, b)   # as discovery would, once each announces the file
    introduce(b, a)
    result_a, result_b = await asyncio.gather(task_a, task_b)

    swarm.assert_identical(result_a.path)
    swarm.assert_identical(result_b.path)
    # Each got part of the file from the other instead of all of it from the seeder.
    assert result_a.chunks_by_peer.get(b.peer_id, 0) > 0
    assert result_b.chunks_by_peer.get(a.peer_id, 0) > 0


@swarm_test
async def test_unresponsive_peer_times_out_and_download_completes(swarm):
    """A peer that accepts requests but never answers must not stall the download."""
    good = await swarm.seeder(upload_limit=SLOW)
    file_id = next(iter(good.files))

    async def black_hole(reader, writer):
        try:
            await P.read_frame(reader)                                      # HELLO
            writer.write(P.encode_frame(P.msg_hello_ack("blakhole")))
            await P.read_frame(reader)                                      # BITFIELD_REQ
            writer.write(P.encode_frame(P.msg_bitfield(file_id, NUM_CHUNKS),
                                        Bitfield.full(NUM_CHUNKS).to_bytes()))
            await reader.read()                                             # swallow CHUNK_REQs forever
        except (ConnectionError, P.ProtocolError):
            pass
        finally:
            writer.close()

    server = await asyncio.start_server(black_hole, "127.0.0.1", 0)
    downloader = await swarm.peer()
    introduce(downloader, good)
    downloader.table.update("blakhole", "127.0.0.1", server.sockets[0].getsockname()[1],
                            good.advertised_files())
    try:
        result = await downloader.download("source.bin", swarm.out_dir(), request_timeout=0.2)
    finally:
        server.close()

    swarm.assert_identical(result.path)
    assert result.chunks_by_peer[good.peer_id] == NUM_CHUNKS
    events = downloader.events.records
    assert any(e["event"] == "chunk_timeout" and e["source"] == "blakhole" for e in events)
    assert any(e["event"] == "peer_dead" and "timeouts" in e["reason"] for e in events)


@swarm_test
async def test_resume_after_interruption(swarm):
    seeder = await swarm.seeder(upload_limit=SLOW)
    first = await swarm.peer()
    introduce(first, seeder)
    task = asyncio.create_task(first.download("source.bin", swarm.out_dir()))
    while not first.files or next(iter(first.files.values())).have.count() < 10:
        await asyncio.sleep(0.01)
    task.cancel()
    await asyncio.gather(task, return_exceptions=True)
    await first.stop()
    swarm.peers.remove(first)
    assert os.path.exists(os.path.join(swarm.out_dir(), "source.bin.part"))

    second = await swarm.peer()
    introduce(second, seeder)
    result = await second.download("source.bin", swarm.out_dir())

    swarm.assert_identical(result.path)
    assert sum(result.chunks_by_peer.values()) <= NUM_CHUNKS - 10   # kept chunks were not re-fetched


@swarm_test
async def test_fails_clearly_when_nobody_has_the_file(swarm):
    downloader = await swarm.peer()
    with pytest.raises(DownloadError, match="no peer"):
        await downloader.download("nothing.bin", swarm.out_dir(), discover_timeout=0.2)


@swarm_test
async def test_fails_clearly_instead_of_hanging_when_only_source_dies(swarm):
    faults = FaultInjector(die_after=5, die=lambda: only.crash())
    only = await swarm.seeder(upload_limit=SLOW, faults=faults)
    downloader = await swarm.peer()
    introduce(downloader, only)
    with pytest.raises(DownloadError, match="stalled"):
        await downloader.download("source.bin", swarm.out_dir(), stall_timeout=0.5)
    # What was verified before the failure is kept for a later resume.
    assert os.path.exists(os.path.join(swarm.out_dir(), "source.bin.part"))


@swarm_test
async def test_ambiguous_name_is_reported(swarm):
    seeder = await swarm.seeder()
    other_dir = swarm.tmp_path / "other"
    other_dir.mkdir()
    make_file(other_dir / "source.bin", 5000, seed=99)   # same name, different content
    impostor = await swarm.peer()
    await impostor.seed(str(other_dir / "source.bin"), CHUNK)
    downloader = await swarm.peer()
    introduce(downloader, seeder, impostor)
    with pytest.raises(DownloadError, match="ambiguous"):
        await downloader.download("source.bin", swarm.out_dir())


@swarm_test
async def test_refuses_to_overwrite_existing_output(swarm):
    seeder = await swarm.seeder()
    downloader = await swarm.peer()
    introduce(downloader, seeder)
    os.makedirs(swarm.out_dir())
    with open(os.path.join(swarm.out_dir(), "source.bin"), "wb") as fh:
        fh.write(b"mine")
    with pytest.raises(FileExistsError):
        await downloader.download("source.bin", swarm.out_dir())


@swarm_test
async def test_empty_file(swarm):
    empty = swarm.tmp_path / "empty.bin"
    empty.write_bytes(b"")
    seeder = await swarm.peer()
    await seeder.seed(str(empty), CHUNK)
    downloader = await swarm.peer()
    introduce(downloader, seeder)
    result = await downloader.download("empty.bin", swarm.out_dir())
    assert os.path.getsize(result.path) == 0


async def start_fake_peer(handler):
    """Run a hand-written protocol endpoint; returns ``(server, port)``."""
    server = await asyncio.start_server(handler, "127.0.0.1", 0)
    return server, server.sockets[0].getsockname()[1]


@swarm_test
async def test_have_arriving_with_the_bitfield_is_not_lost(swarm):
    """A peer may send HAVE in the same TCP segment as its BITFIELD; none may be dropped."""
    source = await swarm.seeder()            # only supplies bytes to the fake peer below
    file_id = next(iter(source.files))
    store = source.files[file_id]

    async def announces_late(reader, writer):
        try:
            await P.read_frame(reader)
            writer.write(P.encode_frame(P.msg_hello_ack("lateannc")))
            while True:
                header, _ = await P.read_frame(reader)
                if header["type"] == P.MANIFEST_REQ:
                    writer.write(P.encode_frame(P.msg_manifest(file_id), store.manifest.to_bytes()))
                elif header["type"] == P.BITFIELD_REQ:
                    # "I have nothing", immediately followed by a HAVE for every chunk, in one write.
                    burst = P.encode_frame(P.msg_bitfield(file_id, NUM_CHUNKS), Bitfield(NUM_CHUNKS).to_bytes())
                    burst += b"".join(P.encode_frame(P.msg_have(file_id, i)) for i in range(NUM_CHUNKS))
                    writer.write(burst)
                else:
                    index = header["index"]
                    writer.write(P.encode_frame(P.msg_chunk(file_id, index), await store.read_chunk(index)))
        except (ConnectionError, P.ProtocolError):
            pass
        finally:
            writer.close()

    server, port = await start_fake_peer(announces_late)
    downloader = await swarm.peer()
    ad = dict(source.advertised_files()[0], chunks_have=0)
    downloader.table.update("lateannc", "127.0.0.1", port, [ad])
    try:
        result = await downloader.download("source.bin", swarm.out_dir(), stall_timeout=2.0)
    finally:
        server.close()

    swarm.assert_identical(result.path)
    assert result.chunks_by_peer == {"lateannc": NUM_CHUNKS}


@swarm_test
async def test_have_spam_does_not_keep_a_silent_peer_alive(swarm):
    """Unsolicited HAVEs are not proof of life for requests that are never answered."""
    good = await swarm.seeder(upload_limit=SLOW)
    file_id = next(iter(good.files))

    async def nags_but_never_serves(reader, writer):
        try:
            await P.read_frame(reader)
            writer.write(P.encode_frame(P.msg_hello_ack("naggpeer")))
            await P.read_frame(reader)
            writer.write(P.encode_frame(P.msg_bitfield(file_id, NUM_CHUNKS),
                                        Bitfield.full(NUM_CHUNKS).to_bytes()))
            while True:
                writer.write(P.encode_frame(P.msg_have(file_id, 0)))
                await writer.drain()
                await asyncio.sleep(0.05)
        except (ConnectionError, P.ProtocolError):
            pass
        finally:
            writer.close()

    server, port = await start_fake_peer(nags_but_never_serves)
    downloader = await swarm.peer()
    introduce(downloader, good)
    downloader.table.update("naggpeer", "127.0.0.1", port, good.advertised_files())
    try:
        result = await downloader.download("source.bin", swarm.out_dir(), request_timeout=0.2)
    finally:
        server.close()

    swarm.assert_identical(result.path)
    assert result.chunks_by_peer[good.peer_id] == NUM_CHUNKS
    assert any(e["event"] == "peer_dead" and e["source"] == "naggpeer" and "timeouts" in e["reason"]
               for e in downloader.events.records)


@swarm_test
async def test_peer_with_wrong_chunk_count_is_ignored_without_reconnect_storm(swarm):
    good = await swarm.seeder(upload_limit=SLOW)
    file_id = next(iter(good.files))
    connections = []

    async def miscounts(reader, writer):
        connections.append(1)
        try:
            await P.read_frame(reader)
            writer.write(P.encode_frame(P.msg_hello_ack("miscount")))
            await P.read_frame(reader)
            wrong = NUM_CHUNKS + 8
            writer.write(P.encode_frame(P.msg_bitfield(file_id, wrong), Bitfield.full(wrong).to_bytes()))
            await reader.read()
        except (ConnectionError, P.ProtocolError):
            pass
        finally:
            writer.close()

    server, port = await start_fake_peer(miscounts)
    downloader = await swarm.peer()
    introduce(downloader, good)
    # chunks_have=0 lists it after the real seeder, so the manifest comes from the seeder.
    downloader.table.update("miscount", "127.0.0.1", port, [dict(good.advertised_files()[0], chunks_have=0)])
    try:
        result = await downloader.download("source.bin", swarm.out_dir())
    finally:
        server.close()

    swarm.assert_identical(result.path)
    assert result.chunks_by_peer == {good.peer_id: NUM_CHUNKS}
    assert len(connections) == 1   # tried once, then left alone for the retry delay


@swarm_test
async def test_disk_write_error_fails_the_download_with_a_clear_message(swarm):
    from lanfiledrop.storage import ChunkStore

    seeder = await swarm.seeder()
    downloader = await swarm.peer()
    introduce(downloader, seeder)

    def disk_full(self, index, data):
        raise OSError(28, "No space left on device")

    original = ChunkStore._write_at
    ChunkStore._write_at = disk_full
    try:
        with pytest.raises(DownloadError, match="cannot write"):
            await downloader.download("source.bin", swarm.out_dir(), stall_timeout=2.0)
    finally:
        ChunkStore._write_at = original
    # The seeder was not blamed for our own disk problem.
    assert not any(e["event"] == "peer_dead" for e in downloader.events.records)
