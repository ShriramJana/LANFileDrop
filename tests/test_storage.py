"""Unit tests for ChunkStore: verified writes, serving reads, finalize, resume."""

import os

import pytest

from lanfiledrop.manifest import build_manifest
from lanfiledrop.storage import ChunkHashError, ChunkMissingError, ChunkStore
from helpers import make_file, run

CHUNK = 1000


def setup(tmp_path, size=3500):
    """A source file, its manifest, its raw bytes, and an empty download dir."""
    src = tmp_path / "src" / "data.bin"
    src.parent.mkdir()
    data = make_file(src, size)
    manifest = build_manifest(str(src), chunk_size=CHUNK)
    return manifest, data, str(tmp_path / "out")


def chunk_of(data, i):
    return data[i * CHUNK:(i + 1) * CHUNK]


def test_seeding_store_serves_every_chunk(tmp_path):
    manifest, data, _ = setup(tmp_path)

    async def go():
        store = ChunkStore.for_seeding(str(tmp_path / "src" / "data.bin"), manifest)
        assert store.complete
        for i in range(manifest.num_chunks):
            assert await store.read_chunk(i) == chunk_of(data, i)
        with pytest.raises(PermissionError):
            await store.write_chunk(0, chunk_of(data, 0))
        store.close()

    run(go())


def test_download_out_of_order_then_finalize(tmp_path):
    manifest, data, out = setup(tmp_path)

    async def go():
        store = ChunkStore.for_download(out, manifest)
        assert os.path.getsize(store.path) == manifest.size  # preallocated
        assert store.path.endswith(".part")
        for i in (3, 0, 2, 1):  # last (short) chunk first
            assert await store.write_chunk(i, chunk_of(data, i)) is True
        final = await store.finalize()
        assert final == os.path.join(out, "data.bin")
        assert not os.path.exists(final + ".part")
        with open(final, "rb") as fh:
            assert fh.read() == data
        # Still servable after the rename.
        assert await store.read_chunk(1) == chunk_of(data, 1)
        store.close()

    run(go())


def test_bad_chunk_is_never_written(tmp_path):
    manifest, data, out = setup(tmp_path)

    async def go():
        store = ChunkStore.for_download(out, manifest)
        good = chunk_of(data, 1)
        bad = bytes([good[0] ^ 0xFF]) + good[1:]
        with pytest.raises(ChunkHashError):
            await store.write_chunk(1, bad)
        assert not store.have.has(1)
        with pytest.raises(ChunkMissingError):
            await store.read_chunk(1)  # not servable
        with open(store.path, "rb") as fh:
            fh.seek(CHUNK)
            assert fh.read(CHUNK) == bytes(CHUNK)  # disk untouched (still zeros)
        store.close()

    run(go())


def test_duplicate_write_reports_not_new(tmp_path):
    manifest, data, out = setup(tmp_path)

    async def go():
        store = ChunkStore.for_download(out, manifest)
        assert await store.write_chunk(0, chunk_of(data, 0)) is True
        assert await store.write_chunk(0, chunk_of(data, 0)) is False
        assert store.have.count() == 1
        store.close()

    run(go())


def test_finalize_requires_all_chunks(tmp_path):
    manifest, data, out = setup(tmp_path)

    async def go():
        store = ChunkStore.for_download(out, manifest)
        await store.write_chunk(0, chunk_of(data, 0))
        with pytest.raises(RuntimeError):
            await store.finalize()
        store.close()

    run(go())


def test_finalize_catches_corruption_on_disk(tmp_path):
    manifest, data, out = setup(tmp_path)

    async def go():
        store = ChunkStore.for_download(out, manifest)
        for i in range(manifest.num_chunks):
            await store.write_chunk(i, chunk_of(data, i))
        with open(store.path, "r+b") as fh:  # damage chunk 2 behind the store's back
            fh.seek(2 * CHUNK + 5)
            fh.write(b"\x00\x01\x02")
        with pytest.raises(ChunkHashError):
            await store.finalize()
        assert not store.have.has(2)  # cleared so it can be re-fetched
        assert store.path.endswith(".part")
        store.close()

    run(go())


def test_modified_seed_file_is_not_served(tmp_path):
    manifest, data, _ = setup(tmp_path)
    src = str(tmp_path / "src" / "data.bin")

    async def go():
        store = ChunkStore.for_seeding(src, manifest)
        with open(src, "r+b") as fh:
            fh.write(b"changed!")
        with pytest.raises(ChunkHashError):
            await store.read_chunk(0)
        assert not store.have.has(0)
        assert await store.read_chunk(1) == chunk_of(data, 1)  # others unaffected
        store.close()

    run(go())


def test_resume_keeps_only_chunks_that_verify(tmp_path):
    manifest, data, out = setup(tmp_path)

    async def go():
        first = ChunkStore.for_download(out, manifest)
        await first.write_chunk(0, chunk_of(data, 0))
        await first.write_chunk(2, chunk_of(data, 2))
        first.close()

        resumed = ChunkStore.for_download(out, manifest)
        assert resumed.have.missing() == [1, 3]
        resumed.close()

    run(go())


def test_refuses_to_overwrite_existing_file(tmp_path):
    manifest, _, out = setup(tmp_path)
    os.makedirs(out)
    with open(os.path.join(out, "data.bin"), "wb") as fh:
        fh.write(b"precious")
    with pytest.raises(FileExistsError):
        ChunkStore.for_download(out, manifest)
