"""SQLite connection management: one serialized writer plus short-lived readers."""

from __future__ import annotations

import logging
import os
import sqlite3
import threading
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path

from netpulse.storage.schema import SCHEMA_SQL, SCHEMA_VERSION

logger = logging.getLogger(__name__)

AUTO_VACUUM_INCREMENTAL = 2
BUSY_TIMEOUT_MS = 5000


class DatabaseClosedError(RuntimeError):
    pass


class Database:
    """Owns netpulse.db.

    Writes are serialized through one connection and a lock, each inside a
    BEGIN IMMEDIATE transaction that rolls back on any error. Reads open their own
    connection, so WAL lets them proceed while a write or maintenance task runs.
    """

    def __init__(self, path: Path) -> None:
        self.path = Path(path)
        self._write_lock = threading.RLock()
        self._writer: sqlite3.Connection | None = None

    def open(self) -> None:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        conn = self._connect()
        # auto_vacuum only takes effect on a new database or after VACUUM.
        fresh = conn.execute("PRAGMA page_count").fetchone()[0] == 0
        conn.execute("PRAGMA auto_vacuum = INCREMENTAL")
        if not fresh and conn.execute("PRAGMA auto_vacuum").fetchone()[0] != AUTO_VACUUM_INCREMENTAL:
            logger.warning(
                "converting existing database to incremental auto_vacuum",
                extra={"event": "db_vacuum_migration"},
            )
            conn.execute("VACUUM")
        mode = conn.execute("PRAGMA journal_mode = WAL").fetchone()[0]
        if str(mode).lower() != "wal":
            conn.close()
            raise RuntimeError(f"SQLite WAL mode is unavailable (journal_mode={mode})")
        conn.execute("PRAGMA synchronous = NORMAL")

        version = conn.execute("PRAGMA user_version").fetchone()[0]
        if version > SCHEMA_VERSION:
            conn.close()
            raise RuntimeError(
                f"database schema version {version} is newer than supported {SCHEMA_VERSION}"
            )
        conn.executescript(SCHEMA_SQL)
        conn.execute(f"PRAGMA user_version = {SCHEMA_VERSION}")
        self._writer = conn

    def _connect(self) -> sqlite3.Connection:
        conn = sqlite3.connect(
            self.path,
            isolation_level=None,
            check_same_thread=False,
            timeout=BUSY_TIMEOUT_MS / 1000,
        )
        conn.row_factory = sqlite3.Row
        conn.execute(f"PRAGMA busy_timeout = {BUSY_TIMEOUT_MS}")
        return conn

    @property
    def is_open(self) -> bool:
        return self._writer is not None

    @contextmanager
    def write(self) -> Iterator[sqlite3.Connection]:
        with self._write_lock:
            conn = self._writer
            if conn is None:
                raise DatabaseClosedError("database is not open")
            conn.execute("BEGIN IMMEDIATE")
            try:
                yield conn
                conn.execute("COMMIT")
            except BaseException:
                # A failed COMMIT (disk full, deferred constraint) leaves the transaction
                # open; without this the writer would be unusable until restart.
                if conn.in_transaction:
                    conn.execute("ROLLBACK")
                raise

    @contextmanager
    def write_autocommit(self) -> Iterator[sqlite3.Connection]:
        """Writer connection outside a transaction, for PRAGMAs such as incremental_vacuum."""
        with self._write_lock:
            if self._writer is None:
                raise DatabaseClosedError("database is not open")
            yield self._writer

    @contextmanager
    def read(self) -> Iterator[sqlite3.Connection]:
        if self._writer is None:
            raise DatabaseClosedError("database is not open")
        conn = self._connect()
        try:
            conn.execute("PRAGMA query_only = ON")
            yield conn
        finally:
            conn.close()

    def size_bytes(self) -> int:
        """On-disk size of the database including its -wal and -shm files."""
        total = 0
        for suffix in ("", "-wal", "-shm"):
            try:
                total += os.stat(f"{self.path}{suffix}").st_size
            except FileNotFoundError:
                pass
        return total

    def close(self) -> None:
        """Wait for any in-flight transaction, checkpoint the WAL, and close. Idempotent."""
        with self._write_lock:
            conn, self._writer = self._writer, None
            if conn is None:
                return
            try:
                conn.execute("PRAGMA wal_checkpoint(TRUNCATE)")
            except sqlite3.Error:
                logger.warning("WAL checkpoint failed during close", exc_info=True)
            finally:
                conn.close()
