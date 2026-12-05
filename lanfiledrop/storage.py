"""ChunkStore: chunk-addressed, hash-verified access to one file on disk.

A ``ChunkStore`` is the only component that touches file contents. It serves
two roles with one interface:

* **Seeding** an existing complete file (read-only, every chunk present).
* **Downloading** into ``<name>.part``, a file created at its final size so
  that chunks can be written at their final offsets in whatever order they
  arrive from the network. When the last chunk lands the file is verified
  end to end and renamed to ``<name>``.

Because a downloader's store is shared with its own ``TransferServer``, a
chunk becomes servable to other peers the moment it is verified and written.
That is what turns every downloader into a source.

Integrity rule enforced here (and nowhere else, so it cannot be bypassed):

    a chunk is hashed against the manifest BEFORE it is written and
    BEFORE it is served.

A corrupted chunk therefore never reaches the disk and never spreads to
another peer.
"""

from __future__ import annotations

import asyncio
import os
import threading

from .bitfield import Bitfield
from .manifest import Manifest

PART_SUFFIX = ".part"
# O_BINARY exists only on Windows, where it disables newline translation.
_O_BINARY = getattr(os, "O_BINARY", 0)
# POSIX has positional I/O (pread/pwrite): one syscall, no shared file offset,
# so concurrent reads and writes on one descriptor need no locking.
_HAS_POSITIONAL_IO = hasattr(os, "pread") and hasattr(os, "pwrite")


class ChunkHashError(Exception):
    """Chunk data does not match the hash recorded in the manifest."""


class ChunkMissingError(KeyError):
    """A chunk was requested that this store does not (yet) hold."""


class ChunkStore:
    """Verified chunk storage for a single file.

    Attributes:
        manifest: Description of the file (chunk hashes, sizes).
        have: Bitfield of chunks that are verified and readable.
        path: Current location of the data (``.part`` while downloading).

    Invariants:
        * ``have.has(i)`` implies bytes ``[i*chunk_size, ...)`` on disk hash
          to ``manifest.hashes[i]``.
        * Once a store is shared, ``have`` is modified only on the event-loop
          thread. (``for_download`` fills it in while resuming, before the
          store is returned to anyone.)

    Concurrency: the ``async`` methods run blocking disk I/O and hashing in
    worker threads (``asyncio.to_thread``) so that a slow disk never stalls
    the event loop, which must keep servicing sockets. Positional I/O makes
    the concurrent thread access safe; where it is unavailable a lock
    serialises seek+read/write pairs.
    """

    def __init__(self, manifest: Manifest, path: str, have: Bitfield, writable: bool):
        """Open ``path`` for chunk I/O. Use ``for_seeding`` or ``for_download`` instead of
        calling this directly; they establish the correct initial bitfield.
        """
        self.manifest = manifest
        self.path = path
        self.have = have
        self._writable = writable
        self._fd: int | None = os.open(path, (os.O_RDWR if writable else os.O_RDONLY) | _O_BINARY)
        self._io_lock = threading.Lock()  # used only without pread/pwrite

    # -- construction -------------------------------------------------------

    @classmethod
    def for_seeding(cls, path: str, manifest: Manifest) -> "ChunkStore":
        """Open a complete local file for serving.

        The manifest was just built from this file, so every chunk is marked
        present without re-hashing; each chunk is still verified again when
        it is read for serving (see ``read_chunk``).
        """
        return cls(manifest, path, Bitfield.full(manifest.num_chunks), writable=False)

    @classmethod
    def for_download(cls, out_dir: str, manifest: Manifest) -> "ChunkStore":
        """Create (or resume) the ``.part`` file for a download. Blocking.

        If a ``.part`` file of the right size already exists from an
        interrupted run, every chunk in it is re-hashed and the ones that
        verify are kept. Re-hashing instead of trusting a saved bitfield
        means a crash in the middle of a write can never leave a bad chunk
        marked as good.

        Raises:
            FileExistsError: if the final file name is already taken; we
                refuse to overwrite a user's file.
        """
        os.makedirs(out_dir, exist_ok=True)
        final_path = os.path.join(out_dir, manifest.name)
        if os.path.exists(final_path):
            raise FileExistsError(f"{final_path} already exists; choose another --out directory")
        part_path = final_path + PART_SUFFIX
        resuming = os.path.exists(part_path) and os.path.getsize(part_path) == manifest.size

        fd = os.open(part_path, os.O_RDWR | os.O_CREAT | _O_BINARY, 0o644)
        try:
            # Set the final size up front: later chunks can then be written at
            # their own offsets before earlier ones exist.
            os.ftruncate(fd, manifest.size)
        finally:
            os.close(fd)

        store = cls(manifest, part_path, Bitfield(manifest.num_chunks), writable=True)
        if resuming:
            for index in range(manifest.num_chunks):
                if manifest.verify_chunk(index, store._read_at(index)):
                    store.have.set(index)
        return store

    # -- properties ---------------------------------------------------------

    @property
    def file_id(self) -> str:
        """The file's identity (hash of its manifest), under which the store is shared."""
        return self.manifest.file_id

    @property
    def complete(self) -> bool:
        """True when every chunk is present and verified."""
        return self.have.is_complete()

    # -- blocking primitives (run in worker threads) --------------------------

    def _read_at(self, index: int) -> bytes:
        """Read chunk ``index`` from disk without consulting the bitfield."""
        offset, length = self.manifest.chunk_offset(index), self.manifest.chunk_len(index)
        if _HAS_POSITIONAL_IO:
            if self._fd is None:
                raise OSError("chunk store is closed")
            return os.pread(self._fd, length, offset)
        with self._io_lock:
            if self._fd is None:
                raise OSError("chunk store is closed")
            os.lseek(self._fd, offset, os.SEEK_SET)
            return os.read(self._fd, length)

    def _write_at(self, index: int, data: bytes) -> None:
        """Write ``data`` at the offset of chunk ``index``. The caller must already have verified it."""
        offset = self.manifest.chunk_offset(index)
        if _HAS_POSITIONAL_IO:
            if self._fd is None:
                raise OSError("chunk store is closed")
            os.pwrite(self._fd, data, offset)
            return
        with self._io_lock:
            if self._fd is None:
                raise OSError("chunk store is closed")
            os.lseek(self._fd, offset, os.SEEK_SET)
            os.write(self._fd, data)

    def _read_verified(self, index: int) -> bytes:
        """Read chunk ``index`` and check it against the manifest (runs in a worker thread)."""
        data = self._read_at(index)
        if not self.manifest.verify_chunk(index, data):
            raise ChunkHashError(f"chunk {index} on disk no longer matches the manifest")
        return data

    def _verify_and_write(self, index: int, data: bytes) -> None:
        """Hash ``data`` and write it only if the hash matches (runs in a worker thread)."""
        # Hash before write: a corrupted chunk must never become servable, or
        # corruption would spread through the swarm.
        if not self.manifest.verify_chunk(index, data):
            raise ChunkHashError(f"chunk {index} failed SHA-256 verification")
        self._write_at(index, data)

    # -- async API ------------------------------------------------------------

    async def read_chunk(self, index: int) -> bytes:
        """Return the verified bytes of chunk ``index`` for serving.

        The chunk is re-hashed on every read. This catches a seeded file
        that was modified after its manifest was built, and silent disk
        corruption; in both cases the chunk is withdrawn rather than served.

        Raises:
            ChunkMissingError: the chunk is not in ``have``.
            ChunkHashError: the bytes on disk no longer match the manifest.
        """
        if not self.have.has(index):
            raise ChunkMissingError(index)
        try:
            return await asyncio.to_thread(self._read_verified, index)
        except ChunkHashError:
            self.have.clear(index)
            raise

    async def write_chunk(self, index: int, data: bytes) -> bool:
        """Verify ``data`` and, if valid, store it as chunk ``index``.

        Returns:
            True if the chunk is new; False if it was already present (which
            happens when endgame mode fetched the same chunk from two peers;
            the duplicate is simply dropped).

        Raises:
            ChunkHashError: ``data`` does not match the manifest. Nothing is
                written.
        """
        if not self._writable:
            raise PermissionError("store was opened for seeding and is read-only")
        if self.have.has(index):
            return False
        await asyncio.to_thread(self._verify_and_write, index, data)
        # Re-check after the await: a duplicate copy may have finished while
        # this one was being hashed. Both copies are verified and identical,
        # so the double write is harmless, but only one caller is "new".
        if self.have.has(index):
            return False
        self.have.set(index)
        return True

    async def finalize(self) -> str:
        """Verify the whole file, then rename ``<name>.part`` to ``<name>``.

        The final pass re-reads every chunk from disk, so the result is a
        statement about the file as stored, not about data that was once in
        memory.

        Returns:
            Path of the completed file.

        Raises:
            ChunkHashError: a chunk on disk does not verify (its bit is
                cleared so it can be fetched again).
            RuntimeError: called before all chunks are present.
        """
        if not self.complete:
            raise RuntimeError("cannot finalize: download is incomplete")
        if not self.path.endswith(PART_SUFFIX):
            return self.path  # seeding store or already finalized

        def verify_all() -> int | None:
            """Re-read every chunk; return the index of the first that fails, or None."""
            for index in range(self.manifest.num_chunks):
                if not self.manifest.verify_chunk(index, self._read_at(index)):
                    return index
            os.fsync(self._fd)  # make sure the data outlives a power cut
            return None

        bad = await asyncio.to_thread(verify_all)
        if bad is not None:
            self.have.clear(bad)
            raise ChunkHashError(f"chunk {bad} failed final verification")

        final_path = self.path[: -len(PART_SUFFIX)]
        self._writable = False  # from here on the store only serves
        if _HAS_POSITIONAL_IO:
            # POSIX: an open descriptor follows the file through a rename, so
            # the descriptor is simply kept. Chunks being read for other
            # peers at this very moment are unaffected.
            os.replace(self.path, final_path)
        else:
            # Windows cannot rename an open file: close, rename, reopen. The
            # I/O lock keeps a concurrent serving read from using the
            # descriptor while it is closed.
            with self._io_lock:
                os.close(self._fd)
                os.replace(self.path, final_path)
                self._fd = os.open(final_path, os.O_RDONLY | _O_BINARY)
        self.path = final_path
        return final_path

    def close(self) -> None:
        """Release the file descriptor. Safe to call more than once."""
        if self._fd is not None:
            os.close(self._fd)
            self._fd = None
