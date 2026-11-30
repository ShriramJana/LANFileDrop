"""Unit tests for Manifest: deterministic IDs, tamper rejection, chunk sizing."""

import json

import pytest

from lanfiledrop.manifest import Manifest, ManifestError, build_manifest, sha256_hex
from helpers import make_file


def test_file_id_is_deterministic(tmp_path):
    make_file(tmp_path / "a.bin", 5000)
    m1 = build_manifest(str(tmp_path / "a.bin"), chunk_size=1024)
    m2 = build_manifest(str(tmp_path / "a.bin"), chunk_size=1024)
    assert m1 == m2
    assert m1.file_id == m2.file_id
    assert m1.file_id == sha256_hex(m1.to_bytes())


def test_file_id_depends_on_content_and_chunking(tmp_path):
    make_file(tmp_path / "a.bin", 5000, seed=1)
    make_file(tmp_path / "b.bin", 5000, seed=2)
    a = build_manifest(str(tmp_path / "a.bin"), chunk_size=1024)
    b = build_manifest(str(tmp_path / "b.bin"), chunk_size=1024)
    a_big = build_manifest(str(tmp_path / "a.bin"), chunk_size=2048)
    assert len({a.file_id, b.file_id, a_big.file_id}) == 3


def test_canonical_encoding_is_sorted_and_compact(tmp_path):
    make_file(tmp_path / "a.bin", 100)
    raw = build_manifest(str(tmp_path / "a.bin"), chunk_size=64).to_bytes()
    assert b" " not in raw
    assert list(json.loads(raw)) == ["chunk_size", "hashes", "name", "size", "v"]


def test_last_chunk_sizing(tmp_path):
    data = make_file(tmp_path / "a.bin", 2500)
    m = build_manifest(str(tmp_path / "a.bin"), chunk_size=1000)
    assert m.num_chunks == 3
    assert [m.chunk_len(i) for i in range(3)] == [1000, 1000, 500]
    assert [m.chunk_offset(i) for i in range(3)] == [0, 1000, 2000]
    assert m.verify_chunk(2, data[2000:])
    with pytest.raises(IndexError):
        m.chunk_len(3)


def test_exact_multiple_has_full_last_chunk(tmp_path):
    make_file(tmp_path / "a.bin", 3000)
    m = build_manifest(str(tmp_path / "a.bin"), chunk_size=1000)
    assert m.num_chunks == 3
    assert m.chunk_len(2) == 1000


def test_empty_file_has_no_chunks(tmp_path):
    make_file(tmp_path / "empty.bin", 0)
    m = build_manifest(str(tmp_path / "empty.bin"))
    assert m.num_chunks == 0 and m.size == 0
    assert Manifest.from_bytes(m.to_bytes(), m.file_id) == m


def test_round_trip_through_wire_bytes(tmp_path):
    make_file(tmp_path / "a.bin", 4096)
    m = build_manifest(str(tmp_path / "a.bin"), chunk_size=1024)
    assert Manifest.from_bytes(m.to_bytes(), m.file_id) == m


def test_tampered_manifest_rejected(tmp_path):
    make_file(tmp_path / "a.bin", 4096)
    m = build_manifest(str(tmp_path / "a.bin"), chunk_size=1024)
    obj = json.loads(m.to_bytes())
    obj["hashes"][0] = "0" * 64  # a peer substituting its own chunk hash
    tampered = json.dumps(obj, sort_keys=True, separators=(",", ":")).encode()
    with pytest.raises(ManifestError):
        Manifest.from_bytes(tampered, m.file_id)


def test_non_canonical_manifest_rejected(tmp_path):
    make_file(tmp_path / "a.bin", 100)
    m = build_manifest(str(tmp_path / "a.bin"), chunk_size=64)
    spaced = json.dumps(json.loads(m.to_bytes()), sort_keys=True).encode()  # has whitespace
    with pytest.raises(ManifestError):
        Manifest.from_bytes(spaced, sha256_hex(spaced))


@pytest.mark.parametrize("name", ["../evil", "a/b", "..", "", "c:\\x"])
def test_path_traversal_names_rejected(name):
    m = Manifest(name=name, size=0, chunk_size=1024, hashes=())
    with pytest.raises(ManifestError):
        Manifest.from_bytes(m.to_bytes(), m.file_id)


def test_hash_count_must_match_size():
    m = Manifest(name="x", size=3000, chunk_size=1000, hashes=("a" * 64,) * 2)
    with pytest.raises(ManifestError):
        m.validate()


def test_verify_chunk_detects_corruption_and_truncation(tmp_path):
    data = make_file(tmp_path / "a.bin", 2048)
    m = build_manifest(str(tmp_path / "a.bin"), chunk_size=1024)
    good = data[:1024]
    assert m.verify_chunk(0, good)
    flipped = bytes([good[0] ^ 0xFF]) + good[1:]
    assert not m.verify_chunk(0, flipped)
    assert not m.verify_chunk(0, good[:-1])
    assert not m.verify_chunk(1, good)  # right bytes, wrong position


def test_build_manifest_rejects_bad_chunk_size(tmp_path):
    make_file(tmp_path / "a.bin", 10)
    with pytest.raises(ManifestError):
        build_manifest(str(tmp_path / "a.bin"), chunk_size=0)
