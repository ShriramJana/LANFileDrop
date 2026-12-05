"""Manifest: the description of a shared file, and the file's identity.

A manifest lists the SHA-256 of every chunk of a file::

    {
      "v": 1,
      "name": "dataset.tar",
      "size": 209715200,
      "chunk_size": 1048576,
      "hashes": ["<sha256 hex of chunk 0>", "<sha256 hex of chunk 1>", "..."]
    }

The file's identifier is the hash of the manifest itself::

    file_id = sha256(canonical_manifest_bytes).hexdigest()

This gives a chain of trust that needs no trusted party:

    file_id  --verifies-->  manifest  --verifies-->  every chunk

A downloader that knows only the 64-character ``file_id`` can fetch the
manifest from *any* peer and check it, then fetch each chunk from *any* peer
and check it against the manifest. A peer that lies about either is detected
immediately. (It is the same idea as a BitTorrent info-hash.)

"Canonical" matters because JSON allows many byte encodings of the same
object (key order, whitespace). The hash is over bytes, so every peer must
produce identical bytes: keys sorted, no whitespace.
"""

from __future__ import annotations

import hashlib
import json
import os
from dataclasses import dataclass
from functools import cached_property

from .protocol import MAX_PAYLOAD_LEN

MANIFEST_VERSION = 1
DEFAULT_CHUNK_SIZE = 1024 * 1024  # 1 MiB
# Large enough that per-chunk overhead (one request, one header, one hash) is
# negligible on a LAN, small enough that losing a chunk to corruption or a
# dead peer wastes at most a fraction of a second of transfer.

_SHA256_HEX_LEN = 64


class ManifestError(ValueError):
    """A manifest failed verification or is structurally invalid."""


def sha256_hex(data: bytes) -> str:
    """SHA-256 of ``data`` as lowercase hex (the form used throughout the protocol)."""
    return hashlib.sha256(data).hexdigest()


@dataclass(frozen=True)
class Manifest:
    """Immutable description of one file.

    Invariants (enforced by ``validate``):
        * ``len(hashes) == ceil(size / chunk_size)``
        * every chunk is exactly ``chunk_size`` bytes except possibly the last
        * ``name`` is a bare file name with no directory components

    Frozen because the ``file_id`` is derived from the contents: mutating a
    manifest after computing its ID would silently break the trust chain.
    """

    name: str
    size: int
    chunk_size: int
    hashes: tuple[str, ...]

    # -- derived properties -------------------------------------------------

    @property
    def num_chunks(self) -> int:
        """Number of chunks in the file (0 for an empty file)."""
        return len(self.hashes)

    def chunk_len(self, index: int) -> int:
        """Length in bytes of chunk ``index`` (the last chunk may be short)."""
        if not 0 <= index < self.num_chunks:
            raise IndexError(f"chunk index {index} out of range")
        if index < self.num_chunks - 1:
            return self.chunk_size
        return self.size - self.chunk_size * (self.num_chunks - 1)

    def chunk_offset(self, index: int) -> int:
        """Byte offset of chunk ``index`` within the file."""
        return index * self.chunk_size

    # -- serialisation ------------------------------------------------------

    def to_bytes(self) -> bytes:
        """Canonical JSON encoding: sorted keys, no whitespace.

        This exact byte string is what is hashed to form the ``file_id`` and
        what is sent as the MANIFEST payload.
        """
        return self._canonical

    # cached_property stores its result in the instance __dict__, which works
    # on a frozen dataclass and is safe precisely because the fields can never
    # change. A large file's manifest is tens of kilobytes and is requested by
    # every downloader, so it is worth encoding and hashing only once.
    @cached_property
    def _canonical(self) -> bytes:
        """The canonical encoding, computed once per manifest."""
        obj = {
            "v": MANIFEST_VERSION,
            "name": self.name,
            "size": self.size,
            "chunk_size": self.chunk_size,
            "hashes": list(self.hashes),
        }
        return json.dumps(obj, sort_keys=True, separators=(",", ":")).encode("utf-8")

    @cached_property
    def file_id(self) -> str:
        """SHA-256 of the canonical encoding; the file's network-wide identity."""
        return sha256_hex(self._canonical)

    @classmethod
    def from_bytes(cls, data: bytes, expected_file_id: str) -> "Manifest":
        """Parse and fully verify a manifest received from an untrusted peer.

        Args:
            data: MANIFEST payload exactly as received.
            expected_file_id: The ID we asked for.

        Raises:
            ManifestError: if the bytes do not hash to ``expected_file_id``
                (tampered or wrong manifest), are not canonical, or describe
                an impossible file.
        """
        # Hash first: it is cheap and rejects any tampering before we spend
        # effort parsing attacker-controlled JSON.
        if sha256_hex(data) != expected_file_id:
            raise ManifestError("manifest does not hash to the requested file_id")
        try:
            obj = json.loads(data.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            raise ManifestError("manifest is not valid UTF-8 JSON") from exc
        if not isinstance(obj, dict) or obj.get("v") != MANIFEST_VERSION:
            raise ManifestError("unsupported manifest version")
        try:
            manifest = cls(
                name=obj["name"],
                size=obj["size"],
                chunk_size=obj["chunk_size"],
                hashes=tuple(obj["hashes"]),
            )
        except (KeyError, TypeError) as exc:
            raise ManifestError("manifest is missing required fields") from exc
        manifest.validate()
        # If re-encoding gives different bytes, we would announce a different
        # file_id than the peer we got it from and split the swarm in two.
        if manifest.to_bytes() != data:
            raise ManifestError("manifest is not in canonical form")
        return manifest

    def validate(self) -> None:
        """Check the structural invariants listed in the class docstring.

        Raises:
            ManifestError: describing the first violated rule.
        """
        if not isinstance(self.name, str) or not _is_safe_name(self.name):
            # The name becomes a path on the downloader's disk. A name such as
            # "../../.bashrc" would let a remote peer write outside the
            # download directory, so only bare file names are accepted.
            raise ManifestError("manifest name must be a plain file name")
        for label, value in (("size", self.size), ("chunk_size", self.chunk_size)):
            if not isinstance(value, int) or isinstance(value, bool) or value < 0:
                raise ManifestError(f"manifest {label} must be a non-negative integer")
        if not 1 <= self.chunk_size <= MAX_PAYLOAD_LEN:
            raise ManifestError(f"chunk_size must be between 1 and {MAX_PAYLOAD_LEN}")
        expected_chunks = -(-self.size // self.chunk_size)  # ceil without floats
        if len(self.hashes) != expected_chunks:
            raise ManifestError(
                f"expected {expected_chunks} chunk hashes for this size, found {len(self.hashes)}"
            )
        for h in self.hashes:
            if not isinstance(h, str) or len(h) != _SHA256_HEX_LEN or not _is_lower_hex(h):
                raise ManifestError("chunk hash is not 64 lowercase hex characters")

    def verify_chunk(self, index: int, data: bytes) -> bool:
        """True if ``data`` is exactly the content of chunk ``index``.

        The length is checked as well as the hash so that a truncated chunk
        is rejected without hashing it.
        """
        return len(data) == self.chunk_len(index) and sha256_hex(data) == self.hashes[index]


def _is_lower_hex(text: str) -> bool:
    """True if every character is a lowercase hexadecimal digit."""
    return all(c in "0123456789abcdef" for c in text)


def _is_safe_name(name: str) -> bool:
    """True if ``name`` is a bare file name usable on any platform."""
    return (
        0 < len(name) <= 255
        and name not in (".", "..")
        and "/" not in name
        and "\\" not in name
        and "\x00" not in name
    )


def build_manifest(path: str, chunk_size: int = DEFAULT_CHUNK_SIZE) -> Manifest:
    """Build the manifest for a local file by streaming it once.

    The file is read one chunk at a time, so memory use is one chunk
    regardless of file size. This is a blocking function; async callers run
    it with ``asyncio.to_thread`` to keep the event loop responsive.

    Args:
        path: File to describe.
        chunk_size: Chunk size in bytes.

    Raises:
        OSError: if the file cannot be read.
        ManifestError: if ``chunk_size`` is out of range.
    """
    # Checked up front: read(0) returns nothing, which would yield an empty
    # manifest for a non-empty file, and read(-1) would load the whole file
    # into memory as a single chunk.
    if not 1 <= chunk_size <= MAX_PAYLOAD_LEN:
        raise ManifestError(f"chunk_size must be between 1 and {MAX_PAYLOAD_LEN}")
    hashes: list[str] = []
    size = 0
    with open(path, "rb") as fh:
        while True:
            chunk = fh.read(chunk_size)
            if not chunk:
                break
            size += len(chunk)
            hashes.append(sha256_hex(chunk))
    manifest = Manifest(
        name=os.path.basename(os.path.abspath(path)),
        size=size,
        chunk_size=chunk_size,
        hashes=tuple(hashes),
    )
    manifest.validate()
    return manifest
