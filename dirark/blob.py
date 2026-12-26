"""Content-addressed byte storage on top of a dirark archive.

A `BlobStore` exposes a hash-keyed bytes interface over the same on-disk
layout used by `archive_dir`. Writes go to a staging directory keyed by the
blake2b checksum of the payload; `commit` packs staged blobs into the ark's
frames in the order they were written.

Layout::

    <root>/staging/         # flat files: <checksum> -> raw bytes
    <root>/ark/             # standard dirark ark (index.sqlite + data-*.tar.zst)

Both directories are created by the first write that needs them, and reading
never writes: lookups go through a read-only connection to the index, so a
store on a read-only mount reads like any other. A blob being written is a
`_STAGING_TMP` file in staging; `commit` clears those a dead writer left.

A read decodes the frame holding its blob, and decoded frames stay in a
`FrameCache`, so reads in write order decode each frame once. Frames are
FRAME_MB, smaller than archive_dir's: a cold read decodes a whole frame.
`read_many` serves blobs in the order the ark holds them, so reading any set of
blobs, in whatever order they were asked for, decodes each frame at most once.

Concurrency: `write` is safe across processes (atomic rename into staging).
`commit` must run with no concurrent writers or readers — i.e. only after
workers stop.
"""

import os
import shutil
import sqlite3
import tempfile
from collections import deque
from collections.abc import Iterable, Iterator
from concurrent.futures import Future, ThreadPoolExecutor
from contextlib import closing
from itertools import groupby
from pathlib import Path

from .storage import (
    DB_NAME,
    ArkFormatError,
    FrameCache,
    Location,
    Packer,
    digest_bytes,
    locate,
    locate_many,
    open_db,
    read_spans,
    tar_name,
)
from .sync import merge_arks, pull_ark, push_ark

FRAME_MB = 16
_STAGING = "staging"
_ARK = "ark"
# a blob being written; one left by a writer that died is not a staged blob
_STAGING_TMP = ".tmp-"
# frames `read_many` decodes side by side, ahead of the one it yields from
_READ_AHEAD = 4

_Located = list[tuple[bytes, Location]]


def blob_checksum(data: bytes) -> str:
    """Return the BLAKE2b content-address key for ``data``.

    Uses the same BLAKE2b-512 (`hashlib`) as archive_dir, so a blob and an
    archived file with identical content share a checksum and deduplicate
    against each other.
    """
    return digest_bytes(data).hex()


class BlobStore:
    """Content-addressed byte storage over a dirark ark."""

    def __init__(self, root: Path | str) -> None:
        self.root = Path(root)
        self.staging = self.root / _STAGING
        self.ark = self.root / _ARK
        self._db: sqlite3.Connection | None = None
        self._pid = 0
        self._frames = FrameCache()

    def write(self, data: bytes) -> str:
        """Store `data`; return its blake2b checksum. Idempotent."""
        checksum = blob_checksum(data)
        if not self.has(checksum):
            self._atomic_stage(checksum, data)
        return checksum

    def read(self, checksum: str) -> bytes:
        """Return bytes for `checksum`; raise KeyError if unknown.

        The ark is looked up first, so a committed blob costs no staging lookup.
        """
        loc = self._locate(checksum)
        if loc is not None:
            return self._frames.read(self.ark, loc)
        try:
            return (self.staging / checksum).read_bytes()
        except FileNotFoundError:
            raise KeyError(checksum) from None

    def read_many(self, checksums: Iterable[str]) -> Iterator[tuple[str, bytes]]:
        """Yield (checksum, bytes) once per distinct checksum, in storage order.

        Staged blobs come first, then committed ones in the order the ark holds
        them: each frame is decoded once, only as far as its last requested blob,
        _READ_AHEAD frames ahead of the one being yielded, and memory holds the
        requested blobs of those frames alone. Lookups run in chunks. An unknown
        checksum raises KeyError before anything is yielded.
        """
        wanted = {bytes.fromhex(c): c for c in checksums}
        db = self._lookups()
        found = {} if db is None else dict(locate_many(db, list(wanted)))
        staged = [c for key, c in wanted.items() if key not in found]
        if unknown := [c for c in staged if not (self.staging / c).exists()]:
            raise KeyError(unknown[0])
        for c in staged:
            yield c, (self.staging / c).read_bytes()
        located = sorted(found.items(), key=lambda kv: _storage_order(kv[1]))
        frames = [list(g) for _, g in groupby(located, key=lambda kv: _frame(kv[1]))]
        pool = ThreadPoolExecutor(_READ_AHEAD)
        decoding: deque[tuple[_Located, Future[list[bytes]]]] = deque()
        try:
            for blobs in frames:
                decoding.append((blobs, pool.submit(self._decode, blobs)))
                if len(decoding) > _READ_AHEAD:
                    yield from _named(wanted, *decoding.popleft())
            for done in decoding:
                yield from _named(wanted, *done)
        finally:
            pool.shutdown(cancel_futures=True)

    def has(self, checksum: str) -> bool:
        """Return True if `checksum` is staged or committed."""
        return self._locate(checksum) is not None or (self.staging / checksum).exists()

    def commit(self) -> None:
        """Pack staged blobs into the ark in write order; clear staging, the temp
        files of writers that died included."""
        for leftover in self.staging.glob(f"{_STAGING_TMP}*"):
            leftover.unlink()
        staged = sorted(
            ((p.stat(), p) for p in self._staged()), key=lambda sp: sp[0].st_mtime_ns
        )
        if not staged:
            return
        with (
            closing(self._open(readonly=False)) as db,
            Packer(self.ark, db, max_frame_mb=FRAME_MB) as pack,
        ):
            for st, p in staged:
                checksum = bytes.fromhex(p.name)
                if locate(db, checksum) is None:
                    pack.add(checksum, p, st.st_size)
            pack.commit()
        for _, p in staged:
            p.unlink()

    def merge_from(self, other: "BlobStore") -> None:
        """Pull all staged + committed blobs from `other` into self."""
        for p in other._staged():
            if not self.has(p.name):
                self._atomic_stage(p.name, p.read_bytes())
        if (other.ark / DB_NAME).exists():
            merge_arks(other.ark, self.ark, max_frame_mb=FRAME_MB)

    def push(self, remote: str) -> None:
        """Merge committed blobs into the store rooted at `remote`; staging stays.

        A store that has committed nothing still pushes its empty ark, so the
        remote always holds one to pull from.
        """
        self._open(readonly=False).close()
        push_ark(self.ark, f"{remote}/{_ARK}", max_frame_mb=FRAME_MB)

    def pull(self, remote: str) -> None:
        """Merge the committed blobs of the store rooted at `remote` into this one."""
        pull_ark(f"{remote}/{_ARK}", self.ark, max_frame_mb=FRAME_MB)

    def purge(self) -> None:
        if self._db is not None:
            self._db.close()
            self._db = None
        self._frames = FrameCache()
        if self.root.exists():
            shutil.rmtree(self.root)

    def _staged(self) -> list[Path]:
        if not self.staging.exists():
            return []
        return [
            p
            for p in self.staging.iterdir()
            if p.is_file() and not p.name.startswith(_STAGING_TMP)
        ]

    def _atomic_stage(self, checksum: str, data: bytes) -> None:
        self.staging.mkdir(parents=True, exist_ok=True)
        fd, tmp = tempfile.mkstemp(dir=self.staging, prefix=_STAGING_TMP)
        try:
            with os.fdopen(fd, "wb") as f:
                f.write(data)
            os.replace(tmp, self.staging / checksum)
        except BaseException:
            try:
                os.unlink(tmp)
            except FileNotFoundError:
                pass
            raise

    def _decode(self, blobs: _Located) -> list[bytes]:
        """The blobs of one frame, sorted by their start in it."""
        first = blobs[0][1]
        tar = self.ark / tar_name(first.tar)
        spans = [(loc.start, loc.size) for _, loc in blobs]
        with closing(read_spans(tar, first.offset, spans)) as data:
            return list(data)

    def _locate(self, checksum: str) -> Location | None:
        db = self._lookups()
        return None if db is None else locate(db, bytes.fromhex(checksum))

    def _lookups(self) -> sqlite3.Connection | None:
        """This process's read-only connection to the index; None while there is none.

        A connection is not reused across fork.
        """
        if self._db is not None and self._pid == os.getpid():
            return self._db
        index = self.ark / DB_NAME
        # an index without a byte is one whose creator never wrote its schema
        if not index.exists() or not index.stat().st_size:
            return None
        self._db = self._open(readonly=True)
        self._pid = os.getpid()
        return self._db

    def _open(self, *, readonly: bool) -> sqlite3.Connection:
        if not readonly:
            self.ark.mkdir(parents=True, exist_ok=True)
        try:
            return open_db(self.ark / DB_NAME, readonly=readonly)
        except ArkFormatError as e:
            migrate = f"dirark migrate {self.ark} --max-frame-mb {FRAME_MB}"
            raise ArkFormatError(e.path, e.version, migrate) from None


def _named(
    wanted: dict[bytes, str], blobs: _Located, data: Future[list[bytes]]
) -> Iterator[tuple[str, bytes]]:
    return zip((wanted[key] for key, _ in blobs), data.result())


def _frame(loc: Location) -> tuple[int, int]:
    return loc.tar, loc.offset


def _storage_order(loc: Location) -> tuple[int, int, int]:
    return loc.tar, loc.offset, loc.start
