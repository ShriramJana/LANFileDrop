"""Bitfield: a compact set of chunk indices ("which chunks do I have?").

One bit per chunk, so a 200-chunk file needs 25 bytes instead of a
200-element list. The same structure is used in three places, which is why
it lives in its own module:

* ``storage.ChunkStore`` tracks which chunks are verified on disk,
* ``scheduler.DownloadScheduler`` tracks what each remote peer has,
* the ``BITFIELD`` message carries it on the wire unchanged.

Bit order is MSB-first: chunk 0 is the most significant bit of byte 0::

    byte 0                          byte 1
    bit: 7  6  5  4  3  2  1  0     7  6  5 ...
    chunk 0  1  2  3  4  5  6  7     8  9 10 ...

MSB-first makes a hex dump read left to right in chunk order (0xF0 = the
first four chunks), which is convenient when inspecting a packet capture.
"""

from __future__ import annotations


class Bitfield:
    """Fixed-size set of chunk indices backed by a ``bytearray``.

    Invariants:
        * The size ``n`` never changes after construction.
        * Padding bits in the last byte (when ``n`` is not a multiple of 8)
          are always zero, so ``count()`` and ``to_bytes()`` never need to
          mask them and two equal sets always serialise identically.

    Not thread-safe; each instance is owned by code running on the event loop.
    """

    __slots__ = ("_n", "_bits")

    def __init__(self, n: int):
        """Create an empty bitfield for ``n`` chunks. Raises ValueError if ``n`` is negative."""
        if n < 0:
            raise ValueError("bitfield size must be non-negative")
        self._n = n
        self._bits = bytearray((n + 7) // 8)  # ceil(n / 8) bytes, all zero

    @classmethod
    def full(cls, n: int) -> "Bitfield":
        """A bitfield with every chunk present (what a seeder holds)."""
        bf = cls(n)
        for i in range(n):
            bf.set(i)
        return bf

    @classmethod
    def from_bytes(cls, n: int, data: bytes) -> "Bitfield":
        """Decode a bitfield received from the network.

        Args:
            n: Number of chunks (``chunks_total`` from the BITFIELD header).
            data: Packed bits, MSB-first.

        Raises:
            ValueError: if ``data`` is not exactly ``ceil(n/8)`` bytes or has
                padding bits set. Both indicate a peer that disagrees with us
                about the file, so the bitfield cannot be trusted.
        """
        bf = cls(n)
        if len(data) != len(bf._bits):
            raise ValueError(f"bitfield for {n} chunks must be {len(bf._bits)} bytes, got {len(data)}")
        bf._bits[:] = data
        spare = len(bf._bits) * 8 - n
        if spare and bf._bits[-1] & ((1 << spare) - 1):
            raise ValueError("bitfield has padding bits set")
        return bf

    def _check(self, i: int) -> None:
        """Raise IndexError unless ``0 <= i < n``; a silent wrap-around would mark the wrong chunk."""
        if not 0 <= i < self._n:
            raise IndexError(f"chunk index {i} out of range 0..{self._n - 1}")

    def set(self, i: int) -> None:
        """Mark chunk ``i`` as present."""
        self._check(i)
        # i >> 3 selects the byte; 0x80 >> (i & 7) selects the bit, MSB-first.
        self._bits[i >> 3] |= 0x80 >> (i & 7)

    def clear(self, i: int) -> None:
        """Mark chunk ``i`` as absent."""
        self._check(i)
        self._bits[i >> 3] &= ~(0x80 >> (i & 7)) & 0xFF

    def has(self, i: int) -> bool:
        """True if chunk ``i`` is present."""
        self._check(i)
        return bool(self._bits[i >> 3] & (0x80 >> (i & 7)))

    def count(self) -> int:
        """Number of chunks present (population count over all bytes)."""
        return int.from_bytes(self._bits, "big").bit_count()

    def missing(self) -> list[int]:
        """Indices of absent chunks, ascending."""
        return [i for i in range(self._n) if not self.has(i)]

    def is_complete(self) -> bool:
        """True when every chunk is present."""
        return self.count() == self._n

    def to_bytes(self) -> bytes:
        """Wire encoding: exactly ``ceil(n/8)`` bytes, MSB-first."""
        return bytes(self._bits)

    def __len__(self) -> int:
        """Number of chunks the bitfield covers (not the number present)."""
        return self._n

    def __eq__(self, other: object) -> bool:
        """Equal when both cover the same number of chunks and hold the same ones."""
        return isinstance(other, Bitfield) and self._n == other._n and self._bits == other._bits

    def __repr__(self) -> str:
        """Debug form, e.g. ``Bitfield(12/200)``."""
        return f"Bitfield({self.count()}/{self._n})"
