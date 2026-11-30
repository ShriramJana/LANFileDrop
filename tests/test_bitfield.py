"""Unit tests for Bitfield: set/has/count/missing, wire format, odd lengths."""

import pytest

from lanfiledrop.bitfield import Bitfield


def test_starts_empty():
    bf = Bitfield(10)
    assert len(bf) == 10
    assert bf.count() == 0
    assert bf.missing() == list(range(10))
    assert not bf.is_complete()


def test_set_has_count_missing():
    bf = Bitfield(10)
    for i in (0, 3, 9):
        bf.set(i)
    assert [bf.has(i) for i in range(10)] == [True, False, False, True, False, False, False, False, False, True]
    assert bf.count() == 3
    assert bf.missing() == [1, 2, 4, 5, 6, 7, 8]


def test_set_is_idempotent_and_clear_works():
    bf = Bitfield(8)
    bf.set(5)
    bf.set(5)
    assert bf.count() == 1
    bf.clear(5)
    assert not bf.has(5)
    assert bf.count() == 0


def test_msb_first_bit_order():
    # Chunk 0 is the most significant bit of byte 0.
    bf = Bitfield(16)
    bf.set(0)
    assert bf.to_bytes() == b"\x80\x00"
    bf.set(7)
    assert bf.to_bytes() == b"\x81\x00"
    bf.set(8)
    assert bf.to_bytes() == b"\x81\x80"


@pytest.mark.parametrize("n", [0, 1, 7, 8, 9, 15, 16, 17, 200, 203])
def test_wire_round_trip_any_length(n):
    bf = Bitfield(n)
    for i in range(0, n, 3):
        bf.set(i)
    raw = bf.to_bytes()
    assert len(raw) == (n + 7) // 8
    assert Bitfield.from_bytes(n, raw) == bf


def test_full_non_multiple_of_8_keeps_padding_zero():
    bf = Bitfield.full(10)
    assert bf.is_complete()
    assert bf.count() == 10
    # 10 bits set: 0xFF then the top two bits of the second byte.
    assert bf.to_bytes() == b"\xff\xc0"


def test_from_bytes_rejects_wrong_length():
    with pytest.raises(ValueError):
        Bitfield.from_bytes(10, b"\xff")
    with pytest.raises(ValueError):
        Bitfield.from_bytes(10, b"\xff\x00\x00")


def test_from_bytes_rejects_padding_bits():
    # Bit 10 does not exist in a 10-chunk bitfield.
    with pytest.raises(ValueError):
        Bitfield.from_bytes(10, b"\xff\xe0")


def test_out_of_range_index():
    bf = Bitfield(4)
    for bad in (-1, 4):
        with pytest.raises(IndexError):
            bf.set(bad)
        with pytest.raises(IndexError):
            bf.has(bad)
